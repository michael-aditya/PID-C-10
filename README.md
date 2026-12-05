# PID-C-10 — Industrial Predictive Maintenance: Lini Produksi CNC (Topik 2A)

Pipeline data *end-to-end* untuk pemantauan siber-fisik dan *predictive maintenance* pada **10 mesin CNC (`CNC-01` s/d `CNC-10`)** dengan **30 perangkat sensor simulasi** (`vibration`, `spindle`, dan `production_counter`), dibangun menggunakan Docker Compose untuk Tugas Akhir mata kuliah **Pengolahan dan Integrasi Data (PID)**.

Dokumen spesifikasi topik dan rubrik penilaian dapat dilihat pada [Instructions/TOPIK-2.md](Instructions/TOPIK-2.md), [Agentic Stuff/SPEC.md](Agentic%20Stuff/SPEC.md), dan [Instructions/RUBRIK.md](Instructions/RUBRIK.md).

## Video Demo Sistem

[![Demo Sistem End-to-End PID-C-10 — Predictive Maintenance Lini CNC](https://img.youtube.com/vi/nbtwLvdqsM0/hqdefault.jpg)](https://youtu.be/nbtwLvdqsM0)

> Klik gambar di atas untuk memutar video demo: <https://youtu.be/nbtwLvdqsM0>

---

## 1. Arsitektur End-to-End

```text
Simulator Python (30 sensor, 1 msg/dtk + backfill 7 hari + 6 tipe dirty data)
   │
   ├──(Out-of-Band Audit & Backfill)───────────────────────┐
   │                                                       ▼
   └──MQTT (`mosquitto`)──▶ Bridge Python ──▶ MongoDB (`cnc_raw`: telemetry_raw & injection_audit_log)
                                  │                        │
                                  ▼                        ▼
                        Kafka (`cnc.telemetry.raw`)   Airflow DAG (`cnc_pandas_etl`, @hourly)
                                  │                   + MySQL (`cnc_master`: machine & device)
                                  ▼                        │
                     Spark Structured Streaming            │ (6 aturan DQ, Health Index, OLS RUL 48 jam)
                     (Tumbling window 1m & 10m + alert)    │
                                  │                        ▼
                                  └─────────▶ PostgreSQL (`cnc_dwh`: Star Schema + rt_* tables)
                                                           │
                                                           ▼
                                              Flask Dashboard (`http://localhost:5000`)
```

Diagram teknis yang lebih rinci dengan gaya hitam-putih formal tersedia sebagai
sumber PlantUML di [`diagrams/`](diagrams/): [arsitektur end-to-end](diagrams/architecture-overview.puml),
[alur streaming](diagrams/streaming-ingestion.puml), [batch ETL dan Data Quality](diagrams/batch-etl-quality.puml),
dan [relasi Star Schema](diagrams/warehouse-star-schema.puml).

### Komponen Utama & Tantangan Signature
- **Skala Simulasi**: 10 mesin CNC × 3 sensor = **30 perangkat** (~1 pesan/detik/perangkat pada jalur *live*), ditambah *seeding* otomatis **7 hari data historis** saat *startup* dengan skenario degradasi bertahap pada `CNC-03` (mencapai ambang kritis `7.1 mm/s` dan status `DOWN`), `CNC-07` (`RUL < 48 jam`, memicu `MAINTENANCE_DUE_RUL`), dan `CNC-09` (awal keausan).
- **6 Jenis Data Kotor Terkendali**: `missing_value`, `duplicate`, `out_of_range`, `stuck_sensor` ($\ge 4$ nilai identik berturut-turut), `inconsistent_format`, dan `late_event` (`> 120 detik`), direkonsiliasi terhadap `injection_audit_log`.
- **Master Data & Data Warehouse (Star Schema)**:
  - **MySQL (`cnc_master`)**: Tabel referensi `machine` (10 mesin) dan `device` (30 sensor beserta satuan dan ambang batas).
  - **PostgreSQL (`cnc_dwh`)**: 4 dimensi (`dim_machine`, `dim_sensor`, `dim_time`, `dim_failure_type`), 3 tabel fakta (`fact_machine_hourly`, `fact_downtime_event`, `fact_alert`), tabel rekonsiliasi `dq_audit_summary`, serta tabel *serving* streaming (`rt_window_metrics`, `rt_active_alerts`).
- **Tantangan Signature Topik 2A**:
  1. **Composite Health Index (`0–100`)**: Skor kesehatan komposit berbobot **50% getaran (`vibration_rms_mms`)**, **30% suhu spindel (`spindle_temp_c`)**, dan **20% beban spindel (`load_pct`)**.
  2. **Estimasi RUL (*Remaining Useful Life*)**: Regresi linier OLS pada jendela **48 jam terakhir** tren getaran per jam menuju ambang kritis ISO 10816 (`7.1 mm/s`), dibatasi maksimum `168 jam`, bernilai `0` saat mesin `DOWN`, dan menerbitkan peringatan `MAINTENANCE_DUE_RUL` bila `RUL < 48 jam`.

---

## 2. Pembagian Peran Tim (`PID-C-10`)

| Anggota | Peran & Tanggung Jawab | Komponen Kode Utama |
| :--- | :--- | :--- |
| **Anggota 1 — Michael Aditya Patria Wijanarko (`245150300111011`)** | Ingestion & Stream Processing | `src/simulator/`, `src/bridge/`, `src/mosquitto/`, `src/spark/` (Tiket 01 & 02) |
| **Anggota 2 — Farel Paris Hutajulu (`2451503001111003`)** | Storage, Master Data & Star Schema Warehouse | `src/mysql/`, `src/postgres/`, `src/warehouse/loader.py`, `src/warehouse/repository.py` (Tiket 03 & 04) |
| **Anggota 3 — Ayu Halimatus Sa'diyah (`245150300111012`)** | Orchestration, Data Quality, Signature Analytics & Dashboard | `airflow/`, `src/warehouse/etl.py`, `src/dashboard/`, `laporan.md`, `refleksi/` (Tiket 05 & 06) |

---

## 3. Cara Menjalankan Sistem dari Nol

### Prasyarat
- **Docker Engine** & **Docker Compose v2** (`docker compose version`)
- RAM bebas minimal ~4–6 GB untuk menjalankan seluruh kontainer secara lokal
- Port lokal tersedia: `5000` (Dashboard), `8080` (Airflow), `1883` (MQTT), `9092` (Kafka), `27017` (MongoDB), `3306` (MySQL), `5432` (PostgreSQL)
- Jalankan Docker Compose dari terminal host/WSL dengan Docker Desktop aktif, bukan dari Docker-in-Docker dalam Dev Container.

### Langkah Eksekusi

1. **Masuk ke folder proyek dan periksa Docker**
   ```bash
   cd "/path/ke/ai-driven-coding/Tugas Akhir"
   docker compose version
   docker info
   docker compose config --quiet
   ```
   Ganti path dengan lokasi clone. Semua service memiliki nilai default lokal,
   jadi `.env` opsional. Jika ingin mengubahnya, salin `.env.example` ke `.env`
   dan jangan bagikan atau commit kredensial lokal.

   Untuk laptop dengan RAM terbatas, Anda dapat membangun *image* secara berurutan terlebih dahulu dengan `COMPOSE_PARALLEL_LIMIT=1 docker compose build`, lalu menjalankan layanan secara bertahap.

2. **Nyalakan database dan broker terlebih dahulu**
   ```bash
   docker compose up -d mysql postgres mongodb mosquitto kafka
   docker compose ps -a
   ```
   Tunggu kelima service berstatus `healthy` sebelum lanjut. Jika ada yang
   `unhealthy` atau `exited`, lihat log dengan
   `docker compose logs --tail=80 NAMA_SERVICE`.

3. **Mulai simulator dan bridge**
   ```bash
   docker compose up --build -d simulator bridge
   docker compose logs --tail=60 simulator bridge
   ```
   Tunggu log backfill simulator dan pesan bahwa publikasi live dimulai.
   Simulator menyemai data historis 7 hari jika belum ada, lalu mengirim
   telemetri 30 Device melalui MQTT. Bridge meneruskan data ke Kafka dan
   menyimpan telemetry mentah ke MongoDB.

4. **Mulai Spark Streaming**
   ```bash
   docker compose up --build -d spark-streaming
   docker compose logs --tail=60 spark-streaming
   ```
   Tunggu sampai log menyatakan query window 1m dan 10m dimulai. Beri stream
   waktu 2–3 menit untuk menghasilkan agregasi awal.

5. **Inisialisasi dan mulai Airflow serta dashboard**
   ```bash
   docker compose up --build -d airflow-init
   docker compose ps -a airflow-init
   ```
   Lanjutkan setelah `airflow-init` berstatus `Exited (0)`; itu menandakan
   migrasi selesai. Kemudian jalankan:

   ```bash
   docker compose up --build -d airflow-webserver airflow-scheduler dashboard
   docker compose ps -a
   docker compose exec airflow-scheduler airflow dags list
   docker compose exec airflow-scheduler airflow dags list-import-errors
   docker compose exec airflow-scheduler airflow dags list-runs -d cnc_pandas_etl
   ```

   Pastikan DAG `cnc_pandas_etl` terdaftar dan run terbaru berstatus `success`.
   Jika UI Airflow menampilkan 0 DAG tetapi perintah CLI sudah menampilkan DAG,
   refresh browser dengan Ctrl+Shift+R. Jangan gunakan hasil batch ETL sebelum
   run berhasil.

6. **Buka aplikasi**
   - Dashboard CNC: <http://localhost:5000>. Gunakan untuk melihat status 10
     mesin, Health Index/RUL, tren, downtime/alert, produksi, dan Data Quality.
     Kartu live diperbarui setiap 4 detik.
   - Airflow Web UI: <http://localhost:8080>. Gunakan untuk melihat DAG dan
     status task ETL. Kredensial default lokal: `admin` / `admin` (atau nilai
     yang ditetapkan di `.env`).
   - Alur penggunaan dashboard dan skenario CNC-01/CNC-03/CNC-07/CNC-09
     dijelaskan langkah demi langkah pada [Bab 7 laporan](laporan.md#7-reproduksi-sistem-dan-panduan-demo-dashboard).

7. **Hentikan stack dengan aman**
   ```bash
   docker compose down
   ```
   Tunggu sampai perintah selesai sebelum mematikan Docker Desktop atau laptop.
   Perintah ini mempertahankan volume database dan checkpoint. Jangan tambahkan
   `--volumes` kecuali memang ingin menghapus semua data lokal.

---

## 4. Menjalankan Pengujian (Automated Tests)

### Unit & Seam Tests (Lokal atau via Container Image)
Pasang dependensi Python komponen lalu jalankan suite pengujian:
```bash
python -m pip install -r src/dashboard/requirements.txt -r src/warehouse/requirements.txt
python -m unittest discover -s tests -v
```
Jika tidak ingin memasang `pandas` dan `flask` di Python host, jalankan suite ETL dan Dashboard langsung melalui *image* yang sudah di-*build*:
```bash
python3 -m unittest tests/test_bridge.py tests/test_simulator_seam.py tests/test_simulator_runtime.py tests/test_spark_metrics.py tests/test_end_to_end_t01_t02.py tests/test_database_initialization.py -v
docker compose run --rm --no-deps -v "$PWD/tests:/opt/airflow/tests:ro" -v "$PWD/docker-compose.yml:/opt/airflow/docker-compose.yml:ro" -v "$PWD/airflow/dags:/opt/airflow/airflow/dags:ro" airflow-scheduler python -m unittest discover -s /opt/airflow/tests -p "test_etl_seam.py" -v
docker compose run --rm --no-deps -e PYTHONPATH=/app -v "$PWD/tests:/app/tests:ro" dashboard python -m unittest discover -s /app/tests -p "test_dashboard.py" -v
```

### Warehouse Database Integration Tests (via Docker Compose Profile)
Untuk memverifikasi inisialisasi MySQL + PostgreSQL, *idempotent upsert* `WarehouseLoader`, dan kueri analitik `WarehouseRepository` pada kontainer terisolasi:
```bash
MYSQL_PUBLISHED_PORT=13306 POSTGRES_PUBLISHED_PORT=15432 \
  docker compose --project-name cnc-warehouse-test --profile test run --build --rm warehouse-integration-tests
docker compose --project-name cnc-warehouse-test down --volumes
```

---

## 5. Struktur Direktori & Deliverable

```text
.
├── docker-compose.yml          # Orkestrasi kontainer end-to-end (dengan batas mem_limit)
├── .env.example                # Template variabel lingkungan (tanpa rahasia pribadi)
├── README.md                   # Panduan menjalankan sistem dari nol
├── laporan.md                  # Laporan tertulis (arsitektur, skema, DQ, RUL, temuan, AI disclosure)
├── diagrams/                   # Sumber diagram arsitektur & Star Schema (.puml)
├── refleksi/                   # Refleksi individu per anggota (format: NIM_Nama.md)
├── Instructions/               # Dokumen tugas & rubrik resmi dosen (TOPIK-2.md, RUBRIK.md)
├── Agentic Stuff/              # Artefak perancangan teknis & tiket (SPEC.md, tickets/)
├── airflow/
│   ├── Dockerfile              # Image kustom Airflow + dependensi ETL
│   └── dags/cnc_etl_dag.py     # DAG terjadwal (@hourly) ETL Pandas + Data Quality + RUL
├── src/
│   ├── common/                 # Utilitas sinkronisasi kesiapan TCP antar-layanan
│   ├── mosquitto/              # Konfigurasi broker MQTT Eclipse Mosquitto
│   ├── simulator/              # Simulator 30 sensor CNC, backfill 7 hari & dirty data injector
│   ├── bridge/                 # MQTT-to-Kafka & MongoDB raw ingestion bridge
│   ├── spark/                  # PySpark Structured Streaming (window 1m/10m, Health Index, alert)
│   ├── mysql/init/             # DDL & seed master data OLTP (`machine`, `device`)
│   ├── postgres/init/          # DDL Star Schema (`dim_*`, `fact_*`, `dq_audit_summary`, `rt_*`)
│   ├── warehouse/              # Modul Pandas ETL, DQ rules, OLS RUL, WarehouseLoader & Repository
│   └── dashboard/              # Aplikasi Flask + REST API + UI real-time & historis
└── tests/                      # Unit, seam, dan database integration tests
```
