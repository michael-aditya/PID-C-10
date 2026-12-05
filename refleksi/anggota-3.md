# Refleksi Anggota 3 — Orchestration, Data Quality & Dashboard

- Nama / NIM: Ayu Halimatus Sa'diyah / 245150300111012
- Tanggung jawab: Tiket 05–06 — Airflow ETL/DQ/signature, Flask dashboard, integrasi dan deliverable.
- Bukti commit / file yang dikerjakan: ** PR #4 (`feat/tiket-6` merged ke `main`), DAG `cnc_pandas_etl`, modul dashboard & REST API di `src/dashboard/`, konfigurasi `Dockerfile` & service `dashboard` di `docker-compose.yml`, unit & integration test di `tests/test_dashboard.py` & `tests/test_dashboard_integration.py` (29 passed), serta dokumentasi `README.md`, `laporan.md`, dan materi presentasi.

## Kontribusi

Pada proyek ini saya bertanggung jawab membangun orkestrasi batch ETL menggunakan Apache Airflow (`cnc_pandas_etl`) serta antarmuka pemantauan berbasis Web Dashboard Flask dan REST API:
- **Pipeline ETL & Data Quality (Tiket 05):** Mengimplementasikan ekstraksi data telemetri mentah (`telemetry_raw`) dan log audit (`injection_audit_log`) dari MongoDB yang digabungkan dengan data master mesin/perangkat dari MySQL. Menerapkan 6 aturan validasi kualitas data (*missing value*, *duplicate*, *out of range*, *stuck sensor*, *inconsistent format*, dan *late event*), melakukan agregasi per jam per mesin, serta memuat hasilnya secara idempoten (`ON CONFLICT`) ke Data Warehouse PostgreSQL (`cnc_dwh`) termasuk tabel rekonsiliasi `dq_audit_summary`.
- **Analitik HI & RUL:** Mengimplementasikan perhitungan skor **Health Index (HI)** berbasis pembobotan (50% getaran, 30% suhu spindle, 20% beban) dan estimasi **Remaining Useful Life (RUL)** menggunakan model regresi linier OLS 48 jam terhadap ambang kritis getaran 7,1 mm/s (dengan aturan khusus `rul_hours = 0` ketika status mesin `DOWN`).
- **Web Dashboard & REST API (Tiket 06):** Membangun aplikasi Flask di `src/dashboard/` untuk memvisualisasikan status kesehatan ke-10 mesin CNC, menampilkan peringatan prioritas `MAINTENANCE_DUE_RUL` (< 48 jam) seperti pada CNC-03 dan CNC-07, menyajikan ringkasan audit kualitas data (`dq_audit_summary`) serta riwayat `fact_downtime_event`, sekaligus menyediakan fitur *Trigger Manual ETL Refresh* langsung dari antarmuka web.

## Kendala dan penyelesaian

- **Kendala 1 — Inkonsistensi Nilai RUL Saat Mesin Berstatus DOWN:** Pada pengujian awal, mesin yang sudah berhenti beroperasi (`DOWN`) masih berpotensi menghasilkan estimasi jam RUL positif dari tren regresi historis jika tidak diberi aturan batas eksplisit.
  - **Diagnosis & Solusi:** Memeriksa hasil query pada tabel fakta dan memvalidasi logika analitik untuk skenario degradasi CNC-03 (getaran > 7,1 mm/s). Saya menambahkan aturan eksplisit agar setiap mesin dengan status `DOWN` otomatis ditetapkan memiliki `rul_hours = 0`, sehingga peringatan perawatan langsung muncul secara akurat di dashboard.
- **Kendala 2 — Rekonsiliasi Ground Truth Injeksi vs. Deteksi ETL:** Pada perhitungan `dq_audit_summary`, selisih antara jumlah gangguan yang diinjeksikan (`injected`) dan yang tertangkap aturan ETL (`caught`) sempat menimbulkan *catch rate* > 100% akibat satu baris data kotor dapat memicu lebih dari satu aturan validasi secara bersamaan.
  - **Diagnosis & Solusi:** Menganalisis log audit per `run_id` dan `fault_type`, mendefinisikan kolom `unmatched` sebagai selisih absolut antara `injected` dan `caught`, serta mencantumkan catatan interpretasi metrik pada dokumentasi dan laporan agar hasil rekonsiliasi tidak disalahartikan sebagai *precision/recall* murni.
- **Kendala 3 — Integrasi Layanan Docker Tanpa Mengganggu Service Anggota Lain:** Penambahan service `dashboard` ke dalam lingkungan multi-container berpotensi menimbulkan konflik *port* atau *dependency* dengan service streaming dan Airflow.
  - **Diagnosis & Solusi:** Mengisolasi konfigurasi container pada `Dockerfile` khusus dashboard dan menambahkan definisi service `dashboard` di `docker-compose.yml` secara modular, lalu memverifikasinya menggunakan 29 skenario pengujian otomatis (`pytest` pada `test_dashboard.py` dan `test_dashboard_integration.py`).

## Pembelajaran

Melalui pengerjaan proyek ini, saya memahami cara merancang arsitektur *hybrid* (Lambda-style) yang menggabungkan pemrosesan *real-time streaming* dan *batch ETL* dalam satu Data Warehouse Star Schema yang konsisten. Saya juga mempelajari pentingnya mekanisme *idempotent upsert* pada proses pemuatan data warehouse agar eksekusi ulang DAG Airflow tidak menciptakan duplikasi fakta maupun dimensi, serta bagaimana menerjemahkan metrik teknis sensor menjadi indikator keputusan perawatan yang mudah dipahami operator melalui REST API dan dashboard web.

## Refleksi kontribusi tim

Integrasi antaranggota berjalan selaras berkat pembagian batas antarmuka data yang jelas sejak awal. Pipeline ETL dan dashboard yang saya kerjakan mengonsumsi langsung skema data mentah MongoDB (`cnc_raw`) serta tabel master MySQL yang dibangun oleh Anggota 1 (simulator, MQTT bridge, dan skema referensi), sekaligus berdampingan dengan tabel *serving* waktu nyata (`rt_window_metrics` dan `rt_active_alerts`) hasil pemrosesan Spark Streaming dari Anggota 2 di dalam database PostgreSQL `cnc_dwh`.

## Penggunaan AI

Alat AI (Gemini) digunakan sebagai asisten pendukung untuk membantu meninjau struktur kode pengujian (`pytest`), merapikan dokumentasi teknis (`README.md`, `laporan.md`, dan file refleksi), serta menyusun naskah presentasi kelompok. Seluruh desain logika ETL, kueri Data Warehouse, implementasi aplikasi Flask, dan verifikasi pengujian dijalankan serta divalidasi secara mandiri.
