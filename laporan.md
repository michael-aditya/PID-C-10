# Laporan Proyek Akhir — Predictive Maintenance Lini CNC

## 1. Ringkasan

- Kelompok / anggota: `PID-C-10` — Michael Aditya Patria Wijanarko (`245150300111011`), Farel Paris Hutajulu (`245150301111003`), Ayu Halimatus Sa'diyah (`245150300111012`)
- Topik / varian: Topik 2A — Industrial Predictive Maintenance, lini CNC.
- Periode data warehouse: 2026-11-26 13:00 sampai 2026-12-03 14:00 UTC
  (170 jam pada `dim_time`; analisis harian memakai 2026-11-27 sampai 2026-12-03).
- Snapshot MongoDB: 2026-12-03 sekitar 14:44 UTC.
- Perintah yang digunakan untuk menyalakan layanan secara bertahap:
  `docker compose up -d mysql postgres mongodb mosquitto kafka`,
  `docker compose up -d simulator bridge spark-streaming`,
  `docker compose up -d airflow-init`, kemudian
  `docker compose up -d airflow-webserver airflow-scheduler dashboard`.
- Commit untuk reproduksi: [isi hash commit dari `git log --oneline`]
- Video demo sistem (*end-to-end*): <https://youtu.be/nbtwLvdqsM0> (tautan juga tersedia pada [`link to demo video.md`](link%20to%20demo%20video.md))

[![Demo Sistem End-to-End PID-C-10 — Predictive Maintenance Lini CNC](https://img.youtube.com/vi/nbtwLvdqsM0/hqdefault.jpg)](https://youtu.be/nbtwLvdqsM0)
- Ringkasan hasil dan kendala utama: Pipeline memproses 10 mesin dan 30 perangkat.
  Run ETL `scheduled__2026-12-03T13:00:00+00:00` sukses pada 2026-12-03
  14:02:45 UTC. CNC-03 terukur `DOWN` dengan RUL 0 jam; CNC-07 masih `RUN`
  dengan RUL 28,462 jam. Rekonsiliasi kategori `duplicate` menunjukkan jumlah
  tertangkap lebih besar daripada jumlah injeksi, sehingga hasil dan persentase
  kategori tersebut perlu dijelaskan sebagai selisih rekonsiliasi, bukan tingkat
  keberhasilan di atas 100%. Sistem cukup berat untuk laptop; setelah shutdown
  mendadak, checkpoint Spark tidak lengkap. Folder checkpoint yang terdampak
  dipindahkan ke folder cadangan, tanpa menghapus volume database.

## 2. Arsitektur

```mermaid
flowchart LR
    SIM[Simulator CNC<br/>10 mesin / 30 Device]
    MQTT[Mosquitto MQTT]
    BR[Ingestion Bridge]
    K[Kafka<br/>cnc.telemetry.raw]
    SP[Spark Structured Streaming]
    M[(MongoDB<br/>telemetry_raw + injection_audit_log)]
    MY[(MySQL<br/>machine + device)]
    AF[Airflow DAG<br/>cnc_pandas_etl]
    PG[(PostgreSQL<br/>cnc_dwh + rt_* serving)]
    WEB[Flask Dashboard]

    SIM -->|telemetry live| MQTT
    MQTT -->|subscribe| BR
    BR -->|publish| K
    BR -->|live raw| M
    SIM -->|7-day backfill + audit| M
    K -->|consume stream| SP
    SP -->|window metrics + alerts| PG
    M -->|raw + ground-truth audit| AF
    MY -->|master references| AF
    AF -->|facts + DQ summary| PG
    PG -->|batch + realtime reads| WEB
    WEB -.->|manual refresh via REST API| AF

    classDef mono fill:#ffffff,stroke:#111111,color:#111111,stroke-width:1.5px;
    class SIM,MQTT,BR,K,SP,M,MY,AF,PG,WEB mono;
    linkStyle default stroke:#111111,stroke-width:1.4px;
```

Sumber diagram teknis hitam-putih yang dapat dirender atau diedit tersedia di
[`diagrams/`](diagrams/): [arsitektur end-to-end](diagrams/architecture-overview.puml),
[jalur streaming](diagrams/streaming-ingestion.puml),
[batch ETL dan Data Quality](diagrams/batch-etl-quality.puml), serta
[relasi Star Schema](diagrams/warehouse-star-schema.puml).

Simulator menerbitkan Telemetry Reading dari 10 Machine dan 30 Device. Data
historis hasil backfill disimpan di MongoDB dengan `source="backfill"`, sedangkan
data live masuk melalui MQTT, bridge, dan Kafka serta disimpan di MongoDB dengan
`source="live"`. Injection Audit Log menyimpan ground truth data kotor secara
terpisah dari payload telemetry.

Bridge meneruskan pembacaan MQTT ke Kafka dan MongoDB. Spark Structured Streaming
mengolah stream Kafka dalam window 1 menit dan 10 menit, menyaring nilai di luar
batas fisik, lalu melakukan upsert metrik dan alert ke tabel serving PostgreSQL.
Airflow menjalankan DAG `cnc_pandas_etl` untuk membaca MongoDB dan master data
MySQL, membersihkan serta merekonsiliasi data, menghitung Health Index dan RUL,
lalu memuat Star Schema di PostgreSQL. Dashboard Flask menyajikan data batch dan
streaming serta dapat memicu refresh ETL.

Waktu warehouse disimpan dalam UTC. Pada pengambilan data ini, backfill dan
telemetry live berada di MongoDB, sementara metrik Spark disajikan terpisah di
`rt_window_metrics` dan `rt_active_alerts`. Service database menjadi dependency
readiness bagi service yang menggunakannya. Airflow init selesai dengan exit
code 0; DAG terdaftar dan run scheduled terbaru berstatus success.

## 3. Skema Pesan dan Data Warehouse

Contoh envelope telemetry (tanpa penanda data kotor di payload):

```json
{
  "device_id": "CNC-07-VIB",
  "device_type": "vibration",
  "machine_id": "CNC-07",
  "timestamp": "2026-11-20T09:15:02Z",
  "data": {"vibration_rms_mms": 3.8, "peak_g": 1.2}
}
```

Payload berisi identitas Device dan Machine, timestamp, serta nilai pengukuran
di `data`. Timestamp diolah sebagai event time UTC. Dokumen telemetry yang
terukur pada snapshot MongoDB dibedakan menurut field `source` (`backfill` atau
`live`). Ground truth injeksi dicatat di koleksi `injection_audit_log`, bukan
sebagai dirty-data flag dalam payload.

| Tabel | Grain / relasi | Metrik atau atribut yang digunakan |
|---|---|---|
| `dim_machine` | Satu baris per mesin | model, line, jadwal servis, ambang sensor |
| `dim_sensor` | Satu baris per device | tipe sensor, unit, rentang |
| `dim_time` | Satu baris per jam UTC | kalender, hari, shift produksi |
| `dim_failure_type` | Satu baris per kode kegagalan | kategori, severity, deskripsi |
| `fact_machine_hourly` | Mesin per jam | getaran, suhu, load, parts, Health Index, RUL |
| `fact_downtime_event` | Satu event downtime | waktu mulai/selesai, durasi, tipe kegagalan |
| `fact_alert` | Satu alert per mesin/waktu | kode, severity, nilai, sumber |
| `dq_audit_summary` | Satu run ETL per fault type | injected, caught, unmatched |
| `rt_window_metrics` | Mesin, ukuran window, dan waktu mulai window | metrik agregasi Spark |
| `rt_active_alerts` | Mesin, kode alert, dan waktu window | alert streaming per window |

Natural key dimensi adalah `machine_id`, `device_id`, `hour_start`, dan
`failure_code`. Tabel fakta merujuk ke key dimensi melalui foreign key. Unique
key mencegah duplikasi grain, misalnya mesin-jam untuk
`fact_machine_hourly`, dan kode fault per `run_id` untuk `dq_audit_summary`.
Loader menggunakan upsert `ON CONFLICT` agar pengulangan ETL bersifat idempoten.

**Jumlah data terukur:**

| Sumber / tabel | Baris atau dokumen |
|---|---:|
| MySQL `machine` | 10 |
| MySQL `device` | 30 |
| MongoDB `telemetry_raw` total (snapshot sekitar 14:44 UTC) | 182.397 |
| MongoDB `telemetry_raw`, `source="backfill"` | 61.305 |
| MongoDB `telemetry_raw`, `source="live"` | 121.092 |
| MongoDB `injection_audit_log` | 16.536 |
| PostgreSQL `dim_machine` | 10 |
| PostgreSQL `dim_sensor` | 30 |
| PostgreSQL `dim_time` | 170 |
| PostgreSQL `dim_failure_type` | 6 |
| PostgreSQL `fact_machine_hourly` | 1.700 |
| PostgreSQL `fact_downtime_event` | 1 |
| PostgreSQL `fact_alert` | 193 |
| PostgreSQL `dq_audit_summary` | 12 (dua run, masing-masing enam kategori) |
| PostgreSQL `rt_window_metrics` (snapshot sekitar 14:50 UTC) | 830 |
| PostgreSQL `rt_active_alerts` (snapshot sekitar 14:50 UTC) | 360 |

Jumlah dokumen `live` berubah selama simulator berjalan; angka MongoDB di atas
adalah satu snapshot dan harus selalu dibaca bersama waktu pengambilannya.

## 4. Data Quality

Angka berikut berasal dari run ETL terbaru pada saat query, dengan `run_id`
`024dea2cd90a45639bf00bf660ba9a64`, diproses pada 2026-12-03 14:02:28 UTC.

| Kategori | Injeksi (total) | Tertangkap (total) | Unmatched | Catch rate terhitung |
|---|---:|---:|---:|---:|
| `missing_value` | 2.225 | 2.222 | 3 | 99,87% |
| `duplicate` | 2.042 | 2.997 | 955 | 146,77% |
| `out_of_range` | 2.143 | 2.138 | 5 | 99,77% |
| `stuck_sensor` | 1.928 | 1.924 | 4 | 99,79% |
| `inconsistent_format` | 2.717 | 2.715 | 2 | 99,93% |
| `late_event` | 2.043 | 1.076 | 967 | 52,67% |

ETL mendeteksi dan menangani nilai hilang, duplikasi, nilai di luar batas,
sensor macet, format tidak konsisten, dan event terlambat. Nilai sensor yang
tidak valid diperbaiki menggunakan rolling median; status dinormalisasi dan
collision timestamp dideduplikasi. Pemisahan ini dimaksudkan agar spike nonfisik
tidak disamakan dengan Gradual Degradation yang nyata.

**Catatan rekonsiliasi:** kategori `duplicate` memiliki 2.997 baris tertangkap
untuk 2.042 injeksi. Catch rate 146,77% bukan keberhasilan di atas 100%; ini
menunjukkan jumlah hasil deteksi dan ground truth injeksi tidak cocok. Pada
implementasi saat pengukuran, `unmatched_count` dihitung sebagai nilai absolut
selisih injected dan caught (lihat `src/warehouse/etl.py`), sehingga angka 955
bukan jumlah pasti injeksi yang terlewat. `late_event` juga memiliki 967 selisih
rekonsiliasi. Perbedaan ini dilaporkan apa adanya dan tidak ditafsirkan sebagai
recall/precision tervalidasi. Data yang tersedia belum cukup untuk memastikan
penyebab seluruh selisih tersebut.

## 5. Tantangan Signature

Health Index memakai penalti ternormalisasi getaran, suhu, dan load dengan bobot
50/30/20, dibatasi pada rentang 0–100. RUL menggunakan OLS pada tren getaran per
jam menuju ambang kritis 7,1 mm/s dengan horizon 48 jam dan plafon 168 jam.
Status `DOWN` menghasilkan RUL 0. Tabel berikut merupakan snapshot jam
2026-12-03 14:00 UTC:

| Mesin | Status | Avg vibration (mm/s) | Avg spindle temp (°C) | Avg load (%) | Health Index | RUL (jam) | Temuan / alert |
|---|---|---:|---:|---:|---:|---:|---|
| CNC-01 | RUN | 1,6290 | 44,4753 | 48,6445 | 76,39 | 168,000 | Pembanding sehat; RUL pada plafon |
| CNC-03 | DOWN | 7,4754 | 86,6066 | 88,3426 | 2,91 | 0,000 | Melewati ambang kritis; downtime tidak terencana |
| CNC-07 | RUN | 5,8232 | 69,8280 | 72,3222 | 24,87 | 28,462 | Maintenance due karena RUL < 48 jam |
| CNC-09 | RUN | 4,6407 | 60,3386 | 62,2633 | 41,52 | 82,501 | Degradasi awal; RUL masih di atas 48 jam |

Peringatan dashboard saat screenshot juga menampilkan maintenance due untuk
CNC-03 (RUL 0 jam) dan CNC-07 (RUL 28,5 jam). Dari tren harian, CNC-03
meningkat dari rata-rata getaran 1,799 mm/s pada 27 Nov ke 7,390 mm/s pada
2 Des; CNC-07 meningkat dari 2,561 mm/s ke 5,544 mm/s pada 3 Des. CNC-01
bertahan sekitar 1,5–1,6 mm/s dengan RUL 168 jam. Angka slope OLS terpisah
tidak diekstrak pada pengukuran ini, sehingga laporan hanya menyajikan RUL dan
tren yang terukur, bukan nilai slope yang diasumsikan.

Alert batch dari `fact_alert` berjumlah 90 `MAINTENANCE_DUE_RUL`, 1
`UNPLANNED_DOWNTIME`, 36 `VIB_CRITICAL`, dan 66 `VIB_WARNING`. Pada snapshot
streaming sekitar 14:49 UTC, `rt_active_alerts` berisi 139 `TEMP_HIGH`, 70
`VIB_CRITICAL`, dan 141 `VIB_WARNING`. Tabel streaming menghitung alert per
machine/window; snapshot kode alert dapat berubah saat stream berjalan.
`MAINTENANCE_DUE_RUL` berasal dari hasil batch/dashboard dan tidak muncul pada
rekap kode alert streaming yang diambil.

## 6. Temuan Berbasis Data

Rentang analisis harian adalah 2026-11-27 sampai 2026-12-03. Nilai getaran dan
Health Index adalah rata-rata harian; RUL adalah nilai minimum harian.

| Tanggal | Mesin | Avg vibration (mm/s) | Avg Health Index | Min RUL (jam) |
|---|---|---:|---:|---:|
| 2026-11-27 | CNC-01 | 1,599 | 77,68 | 168,00 |
| 2026-11-27 | CNC-03 | 1,799 | 72,85 | 168,00 |
| 2026-11-27 | CNC-07 | 2,561 | 66,06 | 168,00 |
| 2026-11-27 | CNC-09 | 2,800 | 65,75 | 168,00 |
| 2026-11-28 | CNC-01 | 1,601 | 77,38 | 168,00 |
| 2026-11-28 | CNC-03 | 1,818 | 72,69 | 168,00 |
| 2026-11-28 | CNC-07 | 2,562 | 66,08 | 168,00 |
| 2026-11-28 | CNC-09 | 2,792 | 65,85 | 168,00 |
| 2026-11-29 | CNC-01 | 1,602 | 77,65 | 168,00 |
| 2026-11-29 | CNC-03 | 1,959 | 71,23 | 168,00 |
| 2026-11-29 | CNC-07 | 2,565 | 66,06 | 168,00 |
| 2026-11-29 | CNC-09 | 2,795 | 65,81 | 168,00 |
| 2026-11-30 | CNC-01 | 1,604 | 77,29 | 168,00 |
| 2026-11-30 | CNC-03 | 3,771 | 47,30 | 31,99 |
| 2026-11-30 | CNC-07 | 2,631 | 65,54 | 168,00 |
| 2026-11-30 | CNC-09 | 2,794 | 65,86 | 168,00 |
| 2026-12-01 | CNC-01 | 1,603 | 77,63 | 168,00 |
| 2026-12-01 | CNC-03 | 5,845 | 20,36 | 3,19 |
| 2026-12-01 | CNC-07 | 3,590 | 53,06 | 78,16 |
| 2026-12-01 | CNC-09 | 3,138 | 61,35 | 168,00 |
| 2026-12-02 | CNC-01 | 1,606 | 77,35 | 168,00 |
| 2026-12-02 | CNC-03 | 7,390 | 3,27 | 0,00 |
| 2026-12-02 | CNC-07 | 4,670 | 39,48 | 42,73 |
| 2026-12-02 | CNC-09 | 3,840 | 52,03 | 97,22 |
| 2026-12-03 | CNC-01 | 1,504 | 79,60 | 168,00 |
| 2026-12-03 | CNC-03 | 7,372 | 3,18 | 0,00 |
| 2026-12-03 | CNC-07 | 5,544 | 28,46 | 28,46 |
| 2026-12-03 | CNC-09 | 4,427 | 44,22 | 82,50 |

**1. Degradasi dan prediksi.** CNC-03 mengalami kenaikan getaran tajam dan
RUL mencapai 0 jam pada 2–3 Des; CNC-07 masih `RUN` ketika RUL turun di bawah
48 jam (42,73 jam pada 2 Des dan 28,46 jam pada 3 Des). CNC-09 menunjukkan
kenaikan getaran bertahap, dengan RUL 82,50 jam pada 3 Des. CNC-01 menjadi
pembanding dengan RUL 168 jam selama periode pengamatan.

**2. Downtime dan alert.** Peringkat dari seluruh fakta warehouse saat query:

| Mesin | Unplanned downtime (menit) | Jumlah alert batch |
|---|---:|---:|
| CNC-03 | 1.907,901 (sekitar 31,8 jam) | 137 |
| CNC-07 | 0 | 52 |
| CNC-09 | 0 | 4 |
| CNC-01 | 0 | 0 |
| CNC-02 | 0 | 0 |
| CNC-04 | 0 | 0 |
| CNC-05 | 0 | 0 |
| CNC-06 | 0 | 0 |
| CNC-08 | 0 | 0 |
| CNC-10 | 0 | 0 |

**3. Produksi.** Agregat produksi per shift:

| Shift | Total parts | Rata-rata parts per machine-hour | Baris machine-hour |
|---|---:|---:|---:|
| Shift 1 Pagi | 19.159,5 | 33,6132 | 570 |
| Shift 2 Sore | 19.111,5 | 33,5289 | 570 |
| Shift 3 Malam | 18.859,5 | 33,6777 | 560 |

Perbandingan CNC-03 dan CNC-01 pada Line A selama rentang analisis:

| Mesin | Status | Jam mesin | Total parts | Rata-rata parts/jam |
|---|---|---:|---:|---:|
| CNC-01 | IDLE | 10 | 30 | 3,00 |
| CNC-01 | RUN | 149 | 5.297 | 35,5503 |
| CNC-03 | DOWN | 32 | 3 | 0,09375 |
| CNC-03 | RUN | 127 | 4.572 | 36,00 |

Angka ini menunjukkan produksi CNC-03 saat `DOWN` jauh lebih rendah daripada
saat `RUN`; hasil agregat yang terukur adalah 3 parts pada 32 machine-hour,
bukan nol. Query peringkat alert tidak dibatasi tanggal, sedangkan perbandingan
produksi memakai tujuh tanggal analisis di atas.

## 7. Reproduksi Sistem dan Panduan Demo Dashboard

Bab ini menjelaskan cara menjalankan proyek dari checkout baru, memverifikasi
pipeline, membaca setiap bagian dashboard, mencoba skenario demo, dan
menghentikan sistem tanpa menghapus data. Perintah dijalankan dari folder
`Tugas Akhir/`, yaitu folder yang berisi `docker-compose.yml`. Contoh shell utama
menggunakan Bash (WSL/Linux/macOS); padanan PowerShell diberikan saat sintaksnya
berbeda.

### 7.1 Prasyarat dan pemeriksaan awal

1. Pasang dan jalankan Docker Desktop/Docker Engine dengan Docker Compose v2.
   Di WSL, pastikan integrasi Docker Desktop untuk distro yang dipakai aktif.
   Jalankan perintah Docker dari terminal host/WSL, bukan Docker-in-Docker dalam
   Dev Container.
2. Sediakan sekitar 4–6 GB RAM bebas untuk stack penuh. Tutup aplikasi berat
   bila laptop kehabisan memori.
3. Pastikan port lokal 5000 (dashboard), 8080 (Airflow), 1883 (MQTT), 9092
   (Kafka), 27017 (MongoDB), 3306 (MySQL), dan 5432 (PostgreSQL) tersedia.
4. Buka terminal dan masuk ke direktori proyek yang berisi Compose file:

   ```bash
   cd "/path/ke/ai-driven-coding/Tugas Akhir"
   pwd
   docker compose version
   docker info
   docker compose config --quiet
   ```

   Ganti `/path/ke/ai-driven-coding` dengan lokasi clone proyek di komputer
   yang digunakan. Di PowerShell, gunakan
   `Set-Location "C:\path\ke\ai-driven-coding\Tugas Akhir"`.
   Perintah `docker info` harus menampilkan informasi server Docker; `config
   --quiet` harus selesai tanpa error.
5. Semua service memiliki default lokal dan `.env` bersifat opsional. Jika ingin
   mengubah port atau kredensial, salin `.env.example` menjadi `.env` lalu
   sesuaikan nilainya. Jangan membagikan `.env` berisi kredensial. Kredensial
   default UI Airflow lokal adalah `admin` / `admin`; gunakan hanya di mesin
   lokal tepercaya dan jangan mengekspos port service ke jaringan publik.

Tidak perlu menghapus volume untuk menjalankan checkout baru. Pada clone baru,
volume proyek dibuat saat Compose pertama kali dijalankan. Bila volume dari run
sebelumnya masih ada, Compose akan menggunakannya kembali. Skrip SQL inisialisasi
database berjalan saat volume database kosong; jangan mengasumsikan skrip itu
diulang pada volume yang sudah berisi database.

### 7.2 Start bertahap untuk mengurangi beban awal

Jalankan service sesuai urutan berikut. `up -d` kembali ke prompt sementara
service mulai berjalan; cek status dan log sebelum melanjutkan.

**Tahap A — database, broker, dan transport:**

```bash
docker compose up -d mysql postgres mongodb mosquitto kafka
docker compose ps -a
```

Tunggu sampai `mysql`, `postgres`, `mongodb`, `mosquitto`, dan `kafka` berstatus
`healthy`. Jika salah satu `unhealthy`/`exited`, jangan lanjut dahulu. Periksa
service terkait dengan `docker compose logs --tail=80 NAMA_SERVICE`.

**Tahap B — simulator dan bridge:**

```bash
docker compose up --build -d simulator bridge
docker compose logs --tail=60 simulator bridge
```

Pada cold start, simulator menyemai backfill historis 7 hari satu kali ke
MongoDB jika belum ada, kemudian mengirim sekitar 30 pembacaan live per detik
melalui MQTT. Tunggu log `Backfill summary` dan pesan simulator terhubung serta
mulai menerbitkan data. Bridge harus tetap berjalan untuk meneruskan MQTT ke
Kafka dan menyimpan raw telemetry. Waktu backfill bergantung pada komputer.

**Tahap C — Spark streaming:**

```bash
docker compose up --build -d spark-streaming
docker compose logs --tail=60 spark-streaming
```

Tunggu log yang menyatakan query window 1m dan 10m sudah dimulai. Beri sistem
setidaknya 2–3 menit aliran live agar window event-time dan agregasinya terbentuk.
Jika proses Spark mengalami `Incomplete log file` pada checkpoint setelah
shutdown paksa, jangan hapus volume database. Hentikan Spark terlebih dahulu,
cadangkan hanya folder checkpoint yang disebut error, lalu minta bantuan untuk
memulihkannya. Shutdown normal menggunakan `docker compose down` pada §7.6
mengurangi risiko checkpoint terpotong.

**Tahap D — inisialisasi dan service Airflow:**

Jalankan init setelah database dan backfill tersedia:

```bash
docker compose up -d airflow-init
docker compose ps -a airflow-init
```

Lanjutkan hanya bila `airflow-init` menunjukkan `Exited (0)`; status exited
berkode nol di sini menandakan migrasi database Airflow dan pembuatan akun
selesai, bukan kegagalan. Setelah itu start webserver, scheduler, dan dashboard:

```bash
docker compose up --build -d airflow-webserver airflow-scheduler dashboard
docker compose ps -a
```

Tunggu webserver/dashboard `healthy`, scheduler selesai inisialisasi, dan DAG
terdaftar. Verifikasi dari CLI:

```bash
docker compose exec airflow-scheduler airflow dags list
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags list-runs -d cnc_pandas_etl
```

DAG yang diharapkan adalah `cnc_pandas_etl`, tidak paused. `No data found` pada
import-errors berarti tidak ada error import. Scheduler dapat butuh beberapa
menit untuk memuat DAG; bila UI Airflow menunjukkan 0 DAG sementara CLI sudah
menampilkannya, refresh browser dengan Ctrl+Shift+R. Tunggu run terbaru berstatus
`success` sebelum memakai hasil batch ETL sebagai bukti laporan. Jika run
berstatus `failed`, buka task `extract_clean_analyze_load` → `Logs`, baca error
terakhir, dan perbaiki penyebabnya sebelum trigger ulang.

### 7.3 Pemeriksaan layanan dan URL

Periksa status lengkap:

```bash
docker compose ps -a
```

Dashboard CNC berada di <http://localhost:5000>; Airflow Web UI berada di
<http://localhost:8080>. Keduanya adalah aplikasi berbeda: dashboard untuk
melihat kondisi dan analitik mesin, Airflow untuk menjadwalkan/menelusuri task
ETL.

Periksa endpoint dashboard:

```bash
curl -i http://localhost:5000/health
curl -i http://localhost:5000/api/realtime
curl -i http://localhost:5000/api/historical
curl -i http://localhost:5000/api/data-quality
```

Endpoint yang sehat mengembalikan HTTP 200. Jika `curl` tidak tersedia di
PowerShell, gunakan `curl.exe -i URL`. `/health` menguji aplikasi; tiga endpoint
API berikutnya menguji pembacaan data realtime, historis, dan audit. Dashboard
juga menampilkan pesan error jika API gagal dibaca.

Pemeriksaan database opsional untuk memastikan tabel serving dan fakta terisi:

```bash
docker compose exec -T postgres psql -U cnc_app -d cnc_dwh -c \
  "SELECT 'fact_machine_hourly' AS table_name, COUNT(*) AS rows FROM fact_machine_hourly
   UNION ALL SELECT 'dq_audit_summary', COUNT(*) FROM dq_audit_summary
   UNION ALL SELECT 'rt_window_metrics', COUNT(*) FROM rt_window_metrics
   UNION ALL SELECT 'rt_active_alerts', COUNT(*) FROM rt_active_alerts;"
```

Tabel `fact_machine_hourly` dan `dq_audit_summary` diisi oleh ETL batch;
`rt_window_metrics` dan `rt_active_alerts` diisi oleh Spark. Pada volume kosong,
jalankan pemeriksaan ini setelah pipeline selesai. Jumlah baris real-time
berubah selama stream berjalan, sehingga ini adalah verifikasi bahwa jalur
tersebut menghasilkan data, bukan angka tetap yang harus sama pada setiap
komputer.

### 7.4 Fungsi dashboard CNC

Dashboard mengambil data dari REST API Flask. Panel real-time menggunakan tabel
PostgreSQL `rt_window_metrics`/`rt_active_alerts` untuk stream dan fakta hourly
warehouse untuk RUL terbaru; panel historis serta Data Quality menggunakan
warehouse. Halaman bukan antarmuka Airflow.

1. **Header dan status pembaruan.** Menampilkan nama CNC Reliability, indikator
   monitoring, waktu data realtime terakhir diterima, batas kritis getaran
   7,1 mm/s, dan tombol `Trigger Manual ETL Refresh`.
2. **Banner Maintenance Due.** Menampilkan mesin yang RUL-nya kurang dari 48
   jam. Ini peringatan untuk inspeksi/perawatan, bukan bukti mesin pasti gagal
   pada waktu tersebut.
3. **Status mesin (live / Spark Streaming).** Satu kartu per machine
   (`CNC-01`–`CNC-10`) berisi `RUN`/`IDLE`/`DOWN`, Health Index 0–100,
   estimasi RUL, getaran window 1 menit dan 10 menit, produksi per jam, suhu
   spindle, load, dan waktu window. Data realtime pada bagian ini diperbarui
   berkala setiap 4 detik. Kartu berwarna menyoroti status `DOWN` atau kondisi
   Health Index/RUL yang perlu diperhatikan.
4. **Degradasi getaran dan proyeksi.** Grafik historis menampilkan rata-rata
   getaran per jam dan garis proyeksi ke ambang kritis 7,1 mm/s. Mesin fokus
   CNC-03, CNC-07, dan CNC-09 menunjukkan skenario degradasi.
5. **Health Index harian.** Menampilkan tren harian per machine dalam skala
   0–100; penurunan skor membantu membandingkan kondisi antarmesin.
6. **Ranking downtime dan alert.** Membandingkan total menit Unplanned
   Downtime dan jumlah alert batch per machine. Ranking berasal dari fakta
   warehouse, bukan hitungan alert realtime per-window.
7. **Produksi dan event downtime.** Tabel produksi memperlihatkan baris jam,
   machine, shift, dan parts; tabel event memperlihatkan machine, kode,
   waktu mulai/selesai, durasi, serta status downtime.
8. **Rekonsiliasi Data Quality.** Membandingkan jumlah injeksi dari Injection
   Audit Log dengan temuan ETL untuk enam fault type: missing value, duplicate,
   out of range, stuck sensor, inconsistent format, dan late event. Menampilkan
   injected, caught, unmatched, catch rate, total audit, dan waktu ETL terakhir.

Realtime diperbarui setiap 4 detik. Data historis dan rekonsiliasi dimuat saat
halaman dibuka; setelah ETL selesai, refresh halaman agar kedua bagian tersebut
membaca hasil batch terbaru. Tombol manual memberi respons bahwa run telah
diterima/queued, bukan menunggu ETL selesai. Verifikasi status akhirnya di
Airflow dan jangan menyebut refresh berhasil sampai run berstatus `success`.

### 7.5 Skenario penggunaan dashboard langkah demi langkah

Lakukan skenario di bawah setelah stack hidup, dashboard terbuka di
`http://localhost:5000`, dan run ETL awal berstatus `success`. Untuk melihat
panel historis dan rekonsiliasi, scroll ke bawah pada halaman yang sama. Nilai
live berubah setiap beberapa detik; angka dalam laporan adalah snapshot query
yang sudah dicatat, bukan target yang harus muncul persis saat demo.

**Skenario A — Membaca kondisi seluruh mesin**

1. Pada bagian atas halaman, periksa indikator `LIVE MONITORING` dan waktu
   `Diperbarui`.
2. Pada bagian `Status mesin`, cari kartu `CNC-01`. Baca status, Health Index,
   Estimated RUL, getaran 1m/10m, suhu spindle, dan load.
3. Gunakan CNC-01 sebagai pembanding: pada snapshot laporan statusnya `RUN`,
   Health Index 76,39, getaran rata-rata 1,6290 mm/s, dan RUL 168 jam
   (plafon model).
4. Terangkan bahwa kartu menampilkan hasil simulasi sensor, bukan data dari
   mesin CNC fisik.

**Skenario B — Menunjukkan peringatan sebelum breakdown (CNC-07)**

1. Pada `Status mesin`, cari kartu `CNC-07` dan banner `MAINTENANCE DUE` di
   atas kartu mesin.
2. Periksa bahwa statusnya masih `RUN`, tetapi RUL di bawah 48 jam. Snapshot
   warehouse yang dicatat adalah RUL 28,462 jam dan Health Index 24,87.
3. Scroll ke `Tren dan signature`, lalu bandingkan kenaikan getaran harian
   CNC-07 dengan CNC-01.
4. Jelaskan bahwa peringatan berarti perlu dijadwalkan pemeriksaan sebelum
   proyeksi mencapai ambang kritis; itu bukan kepastian waktu kerusakan.

**Skenario C — Menunjukkan kegagalan dan dampak downtime (CNC-03)**

1. Kembali ke `Status mesin`, cari kartu `CNC-03`. Pada snapshot yang dicatat,
   statusnya `DOWN`, Health Index 2,91, getaran 7,4754 mm/s, dan RUL 0 jam.
2. Tunjuk banner Maintenance Due bila muncul. Scroll ke `Tren dan signature`
   untuk menunjukkan getaran naik melewati batas kritis 7,1 mm/s dan Health
   Index turun.
3. Pada ranking downtime/alert, tunjuk CNC-03 sebagai mesin dengan 1.907,901
   menit downtime dan 137 alert batch dalam hasil query yang dicatat.
4. Pada tabel produksi, bandingkan CNC-03 `DOWN` (3 parts / 32 jam mesin,
   rata-rata 0,09375 parts/jam) dengan status `RUN` (4.572 parts / 127 jam,
   rata-rata 36 parts/jam).

**Skenario D — Membedakan degradasi awal (CNC-09)**

1. Cari kartu `CNC-09` pada `Status mesin`. Snapshot laporan menunjukkan
   status `RUN`, Health Index 41,52, getaran 4,6407 mm/s, dan RUL 82,501 jam.
2. Scroll ke grafik `Degradasi getaran` dan bandingkan kurva CNC-09 dengan
   CNC-07 dan CNC-03.
3. Jelaskan bahwa CNC-09 menunjukkan tren memburuk tetapi RUL snapshot masih
   di atas ambang alert 48 jam, berbeda dari CNC-07.

**Skenario E — Menjelaskan Data Quality dan batas hasil rekonsiliasi**

1. Scroll ke bagian `Rekonsiliasi audit`.
2. Baca keenam kategori dan kolom `Disisipkan`, `Tertangkap`, `Unmatched`,
   serta `Catch rate`.
3. Jelaskan tujuan pemisahan Dirty Data dari Gradual Degradation: nilai
   nonfisik seperti spike perlu ditangani agar tidak memicu kesimpulan kondisi
   mesin yang keliru.
4. Sebutkan hasil aktual dengan jujur: `duplicate` tercatat 2.042 injected
   dan 2.997 caught (146,77%), sedangkan `late_event` memiliki 967 selisih.
   Karena `unmatched_count` dihitung sebagai selisih absolut, angka ini
   menunjukkan rekonsiliasi belum konsisten dan bukan catch rate tervalidasi.

**Skenario F — Menjalankan refresh ETL dari dashboard**

1. Pastikan service `simulator`, `mongodb`, `mysql`, `postgres`,
   `airflow-scheduler`, dan `airflow-webserver` berjalan. Jangan mulai refresh
   baru jika run `cnc_pandas_etl` lain masih `running`.
2. Di bagian atas dashboard klik `Trigger Manual ETL Refresh` satu kali.
   Tombol akan menunjukkan bahwa permintaan diterima/queued; ini belum berarti
   ETL selesai.
3. Buka `http://localhost:8080`, pilih DAG `cnc_pandas_etl`, dan amati run
   terbaru beserta task `extract_clean_analyze_load`.
4. Tunggu run menjadi `success`. Jika `failed`, buka task tersebut, pilih
   `Logs`, dan baca error paling bawah sebelum mencoba perbaikan.
5. Setelah `success`, kembali ke dashboard dan refresh halaman. Bagian
   historis dan Rekonsiliasi Audit sekarang membaca hasil ETL baru; kartu live
   tetap berasal dari stream dan diperbarui berkala.

### 7.6 Shutdown, data yang dipertahankan, dan pemulihan

Setelah demo atau pengambilan data selesai, gunakan:

```bash
docker compose down
```

Tunggu hingga perintah selesai sebelum mematikan Docker Desktop atau laptop.
Perintah ini menghentikan serta menghapus container/network proyek tetapi
mempertahankan named volumes (MongoDB, MySQL, PostgreSQL, Kafka, Spark). Saat
dijalankan lagi, volume yang sama dipakai kembali; backfill simulator
dirancang idempoten dan tidak perlu membuat data historis baru.

Jangan gunakan `docker compose down --volumes` untuk shutdown biasa. Opsi
tersebut menghapus data volume dan hanya boleh digunakan bila memang sengaja
ingin reset database lokal. Pada reset penuh, semua data MongoDB, master data,
warehouse, Kafka, serta checkpoint Spark akan hilang; inisialisasi database
dijalankan lagi pada start berikutnya. Jangan menjalankan `docker system prune`
sebagai prosedur normal.

Jika sistem hanya perlu dihentikan sementara dan container ingin dipertahankan,
gunakan `docker compose stop`; untuk menyalakan kembali service yang sama
gunakan `docker compose start`. Jika hanya ingin meringankan beban selama sesi
demo, hentikan pipeline live setelah ETL sukses:

```bash
docker compose stop simulator bridge spark-streaming airflow-scheduler
```

Dashboard dan Airflow webserver dapat dibiarkan aktif untuk presentasi hasil
yang tersimpan. Perlu dicatat bahwa dashboard membutuhkan PostgreSQL; jangan
stop database sebelum selesai memakai dashboard. Untuk sesi baru setelah
`docker compose down`, ulangi startup bertahap §§7.2–7.3 dan tunggu DAG sukses.

### 7.7 Troubleshooting ringkas

| Gejala | Tindakan aman |
|---|---|
| `docker info` gagal | Pastikan Docker Desktop/Engine hidup dan integrasi WSL aktif; jangan lanjut start service sebelum perintah ini berhasil. |
| Database `unhealthy` | Baca `docker compose logs --tail=80 NAMA_SERVICE`; cek port, memori, dan status Docker Desktop. Jangan hapus volume sebagai langkah diagnosis pertama. |
| Airflow menampilkan 0 DAG | Tunggu scheduler memuat file, jalankan `airflow dags list` dan `airflow dags list-import-errors` di scheduler, lalu hard refresh browser. Pastikan `/opt/airflow/dags/cnc_etl_dag.py` ada. |
| Task ETL gagal dengan `invalid input syntax for type date: "installation_date"` | Ini menandakan loader memakai nama field seolah nilai baris, biasanya karena hasil MySQL `DictCursor` tidak diperlakukan sebagai mapping. Pastikan checkout memuat penanganan mapping pada `_read_mysql_records` di `src/warehouse/loader.py`, rebuild image Airflow dengan `docker compose up --build -d airflow-init airflow-webserver airflow-scheduler`, lalu jalankan ETL sekali lagi setelah DAG siap. |
| Spark gagal dengan `Incomplete log file` pada checkpoint | Shutdown paksa dapat meninggalkan file offset tidak lengkap. Hentikan `spark-streaming`; cadangkan hanya checkpoint window yang disebut log ke nama baru (jangan menimpa cadangan lama), kemudian start Spark lagi. Jangan menghapus volume PostgreSQL/MongoDB atau seluruh `spark_data`. Reset checkpoint dapat membuat stream baru mulai dari offset Kafka terbaru; data batch historis MongoDB tetap terpisah. Jika belum yakin nama/path checkpoint yang tepat, simpan log dan minta bantuan sebelum memindahkan apa pun. |
| Dashboard hidup tetapi panel historis/Data Quality kosong atau lama | Cek status run Airflow dan `/api/historical` serta `/api/data-quality`; tunggu ETL `success`, lalu refresh halaman browser. Bagian realtime dan batch mempunyai sumber data berbeda. |
| Manual trigger menampilkan queued/running | Itu hanya konfirmasi bahwa run diterima. Tunggu status Airflow `success`; jangan klik berulang saat run masih aktif. |
| Laptop terasa berat | Hentikan dengan `docker compose down` secara normal setelah pekerjaan selesai. Untuk meringankan demo hasil tersimpan, ikuti perintah stop pipeline live di §7.6; jangan mematikan laptop paksa saat Spark menulis checkpoint. |

## 8. Pengujian dan Reproduksibilitas

- Perintah start aktual dijalankan bertahap untuk mengurangi lonjakan beban
  laptop; urutan perintah tercantum di Bab 7.
- Suite otomatis dijalankan dengan Python 3.11 di container tes:

  ```bash
  docker run --rm -v "$PWD:/workspace:ro" -w /workspace python:3.11-slim \
    sh -c 'python -m pip install -q -r src/dashboard/requirements.txt -r src/warehouse/requirements.txt && python -m unittest discover -s tests -v'
  ```

- Hasil pada 2026-12-03: 37 tes, 4 dilewati, 0 gagal; suite berakhir `OK`
  dalam 4,689 detik. Tiga tes integrasi database dilewati karena
  `RUN_DB_INTEGRATION` tidak diaktifkan. Satu tes pemeriksaan Compose dilewati
  karena Docker Compose CLI tidak tersedia di container Python tes.
- Airflow run `scheduled__2026-12-03T13:00:00+00:00` berstatus `success`,
  selesai pada 14:02:45 UTC. Run manual pukul 13:44 UTC juga berstatus
  `success`. Run scheduled pukul 12:00 UTC yang gagal adalah run lama dengan
  error pemetaan baris MySQL DictCursor; run berikutnya berhasil setelah
  penanganan DictCursor diperbaiki.
- Dashboard `/` terlihat menampilkan 10 Machine, termasuk CNC-03 `DOWN` dan
  CNC-07 dengan RUL di bawah 48 jam. Dashboard dan Airflow Webserver terpantau
  healthy pada pemeriksaan. Scheduler sempat berstatus `health: starting`,
  tetapi CLI Airflow kemudian menampilkan DAG `cnc_pandas_etl` aktif dan run
  sukses.
- Kendala resource: stack Docker berat untuk laptop saat dijalankan lama.
  Untuk mencegah *swap thrashing* dan kegagalan build pada versi terbaru, kode
  final telah disesuaikan: base image Python dikunci ke `python:3.11-slim-bookworm`
  (untuk OpenJDK 17 PySpark), pembatasan memori kontainer (`mem_limit` pada
  Kafka, MongoDB, Spark, dan Airflow), cache MongoDB dibatasi 512 MB
  (`--wiredTigerCacheSizeGB 0.5`), worker Airflow Webserver diturunkan menjadi `1`,
  Spark dijalankan dengan `local[2]`, *healthcheck* `airflow-scheduler`
  diarahkan ke endpoint ringan `http://localhost:8974/health`, pembacaan MongoDB
  pada DAG menggunakan *cursor* (`batch_size=5000`), serta parsing timestamp pada
  `src/warehouse/etl.py` telah divektorisasi.
  Pada sesi pengukuran 2026-12-03, shutdown mendadak sempat meninggalkan log
  checkpoint Spark 1m dan 10m tidak lengkap; kedua folder checkpoint dipindahkan
  ke folder cadangan dan volume database tetap dipertahankan.
- Video demo end-to-end (Docker Compose startup, aliran streaming & batch, verifikasi database, dan Dashboard Flask): <https://youtu.be/nbtwLvdqsM0>
- Untuk menghentikan sistem tanpa menghapus data:
  `docker compose down`. Jangan menambahkan `--volumes` kecuali memang ingin
  menghapus seluruh volume database dan data lokal.

## 9. Pengungkapan Penggunaan AI

AI generatif digunakan: Ya. Alat: Google Antigravity dan Copilot SDK di VS Code.
Model: [isi nama model spesifik jika diperlukan].

Bagian yang dibantu: perancangan spesifikasi awal, diagnosis kegagalan ETL
terkait MySQL DictCursor dan kompatibilitas image `bookworm`, optimasi batas
resource Docker dan vektorisasi `etl.py`, penambahan tes regresi untuk loader
warehouse, panduan menjalankan stack, pengambilan data empiris dari database,
dan penyusunan draf laporan ini.
Perubahan yang diadopsi dan diverifikasi meliputi penanganan hasil DictCursor
sebagai mapping di `src/warehouse/loader.py`, sanitasi `NaN`/`NaT`, filter
`latest_run` pada `dq_audit_summary`, dan tes regresi di
`tests/test_database_initialization.py` serta pengujian end-to-end Docker Compose.
Anggota meninjau draf, melengkapi identitas/refleksi masing-masing, serta
memastikan dapat menjelaskan dan mempertanggungjawabkan implementasi yang
dikumpulkan.
