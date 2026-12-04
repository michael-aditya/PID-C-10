# Refleksi Anggota 1 — Ingestion & Streaming

- **Nama / NIM**: Michael Aditya Patria Wijanarko / `245150300111011`
- **Tanggung jawab**: Tiket 01–02 — Simulator CNC (10 mesin, 30 perangkat, backfill 7 hari, injeksi 6 jenis data kotor), MQTT-to-Kafka & MongoDB Bridge, serta PySpark Structured Streaming (`1m` & `10m` window + alert real-time).
- **Direktori yang dikerjakan**: `src/simulator/`, `src/bridge/`, `src/mosquitto/`, `src/spark/`, `src/common/`, serta pengujian pada `tests/test_simulator_seam.py`, `tests/test_simulator_runtime.py`, `tests/test_bridge.py`, `tests/test_spark_metrics.py`, dan `tests/test_end_to_end_t01_t02.py`.

## Kontribusi

Saya mengimplementasikan lapisan hulu hingga *stream processing* pada pipeline Topik 2A:
1. **Simulator CNC (`src/simulator/`)**: Menghasilkan telemetri dari 10 mesin CNC × 3 sensor (`vibration`, `spindle`, `production_counter`) dengan laju ~1 pesan/detik/perangkat pada jalur *live*, menyemai data historis 7 hari (*backfill*) ke MongoDB (`source="backfill"`), memodelkan degradasi bertahap pada `CNC-03`, `CNC-07`, dan `CNC-09`, serta menyuntikkan 6 jenis data kotor (`missing_value`, `duplicate`, `out_of_range`, `stuck_sensor`, `inconsistent_format`, `late_event`) dengan pencatatan *ground truth* terpisah pada `injection_audit_log`.
2. **MQTT-to-Kafka & MongoDB Bridge (`src/bridge/`)**: Menerima topik MQTT `sensors/cnc/+/+`, memvalidasi *envelope* JSON, lalu meneruskan pesan ke topik Kafka `cnc.telemetry.raw` dan koleksi mentah MongoDB `telemetry_raw`.
3. **Spark Structured Streaming (`src/spark/`)**: Mengolah aliran Kafka dengan *tumbling window* 1 menit dan 10 menit (*watermark* 2 menit), menyaring lonjakan non-fisik (seperti getaran `500 mm/s`) agar tidak merusak agregat atau memicu alarm palsu, menghitung *Health Index* komposit (50% getaran, 30% suhu, 20% beban), serta menulis metrik dan alert real-time ke PostgreSQL (`rt_window_metrics` dan `rt_active_alerts`).

## Kendala dan Penyelesaian

1. **Build Image Spark Gagal (`openjdk-17-jre-headless` tidak tersedia)**: Tag `python:3.11-slim` terbaru berpindah ke Debian 13 (`trixie`) yang tidak lagi menyediakan paket OpenJDK 17 di repositori default. Masalah diselesaikan dengan mengunci base image ke `python:3.11-slim-bookworm`.
2. **Timeout Jaringan pada Nested Container & Beban Resource Laptop**: Menjalankan Docker di dalam Dev Container menyebabkan timeout antar-kontainer, sedangkan menjalankan seluruh stack di host dengan default memori tak terbatas membuat laptop melambat saat ETL berjalan lama. Solusinya adalah menjalankan stack langsung pada Docker host, membatasi memori kontainer (`mem_limit`), membatasi cache MongoDB (`--wiredTigerCacheSizeGB 0.5`), menurunkan worker Airflow Webserver ke `1`, serta menyetel Spark ke `local[2]`.
3. **Verifikasi Pengujian**: Seluruh 14 unit & integrasi test untuk Tiket 01–02 (`test_bridge.py`, `test_simulator_seam.py`, `test_simulator_runtime.py`, `test_spark_metrics.py`, `test_end_to_end_t01_t02.py`) diverifikasi lulus.

## Pembelajaran

Melalui tugas besar ini, saya dapat memahami secara langsung perbedaan peran dan alur kerja **data streaming** dan **data batching**:
- **Data streaming** digunakan untuk mengirimkan dan mengolah data secara langsung (*real-time*) dengan latensi rendah, sehingga sangat cocok untuk keperluan **alerting** dan **pemantauan kondisi mesin secara real-time** (misalnya mendeteksi lonjakan getaran kritis atau mesin `DOWN` dalam hitungan detik–menit melalui Spark Structured Streaming).
- **Data batching** dalam *Data Warehouse* (melalui Airflow DAG dan Pandas ETL ke Star Schema PostgreSQL) berperan sebagai fondasi **analisis mendalam serta pembacaan tren data historis** (seperti tren 7 hari *Health Index*, estimasi *Remaining Useful Life* berbasis regresi linier 48 jam, peringkat *downtime*, dan produksi per *shift*) yang sangat berguna untuk **pengambilan keputusan perawatan dan operasional ke depan**.

## Refleksi Kontribusi Tim

Komponen hulu yang saya bangun terhubung langsung melalui kontrak skema pesan dan koleksi MongoDB (`telemetry_raw`, `injection_audit_log`) serta tabel serving PostgreSQL (`rt_window_metrics`, `rt_active_alerts`) dengan lapisan penyimpanan & Star Schema yang dikerjakan Anggota 2 serta orkestrasi Airflow ETL, rekonsiliasi Data Quality, dan Dashboard Flask yang dikerjakan Anggota 3.

## Penggunaan AI

AI generatif (Google Antigravity) digunakan sebagai asisten pemrograman untuk membantu merancang struktur modul simulator/bridge/Spark, mendiagnosis kendala *build* Docker (`bookworm`), mengoptimalkan batas resource kontainer, serta menyusun skrip pengujian dan panduan verifikasi demo. Seluruh kode, konfigurasi, dan hasil eksekusi diverifikasi secara langsung melalui *automated test* serta pengujian sistem *end-to-end* di Docker.
