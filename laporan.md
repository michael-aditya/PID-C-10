# Laporan Proyek Akhir — Predictive Maintenance Lini CNC

> Template. Ganti semua teks `[isi ...]` dan lengkapi dengan hasil pengukuran dari
> run final. Jangan menyalin angka contoh atau menyimpulkan hasil yang belum diuji.

## 1. Ringkasan

- Kelompok / anggota: [isi nama dan NIM]
- Topik / varian: Topik 2A — Industrial Predictive Maintenance, lini CNC
- Periode data yang diuji: [tanggal dan zona waktu]
- Perintah / commit untuk mereproduksi: [isi]
- Ringkasan hasil dan kendala utama: [isi]

## 2. Arsitektur

```mermaid
flowchart LR
    SIM[Simulator CNC] -->|MQTT| BR[Bridge]
    BR -->|Kafka| K[cnc.telemetry.raw]
    BR --> M[(MongoDB raw + injection audit)]
    K --> SP[Spark Structured Streaming]
    SP --> RT[(PostgreSQL real-time serving)]
    M --> AF[Airflow DAG + Pandas ETL]
    MY[(MySQL master data)] --> AF
    AF --> DW[(PostgreSQL cnc_dwh star schema)]
    RT --> WEB[Flask Dashboard]
    DW --> WEB
    WEB -->|manual trigger| AF
```

Terangkan aliran data, batas tanggung jawab setiap service, readiness dependency,
serta bagaimana data historis dan streaming dibedakan: [isi].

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

Ground truth injeksi disimpan terpisah di `injection_audit_log`. Jelaskan field
tambahan ingestion yang tersedia serta perlakuan timestamp: [isi].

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

Tambahkan diagram atau uraian relasi foreign key, natural key, dan strategi
upsert warehouse: [isi].

## 4. Data Quality

ETL memeriksa enam kategori berikut. Isi jumlah berdasarkan `/api/data-quality`
atau query langsung ke `dq_audit_summary` setelah run yang dicatat.

| Kategori | Injeksi (total) | Tertangkap (total) | Unmatched | Catch rate |
|---|---:|---:|---:|---:|
| `missing_value` | [isi] | [isi] | [isi] | [isi]% |
| `duplicate` | [isi] | [isi] | [isi] | [isi]% |
| `out_of_range` | [isi] | [isi] | [isi] | [isi]% |
| `stuck_sensor` | [isi] | [isi] | [isi] | [isi]% |
| `inconsistent_format` | [isi] | [isi] | [isi] | [isi]% |
| `late_event` | [isi] | [isi] | [isi] | [isi]% |

Jelaskan deteksi, normalisasi/imputasi, batas fisik, pengelompokan event-time,
serta keterbatasan yang terlihat pada rekonsiliasi: [isi].

## 5. Tantangan Signature

Health Index memakai penalti ternormalisasi getaran, suhu, dan load dengan bobot
50/30/20, dibatasi pada rentang 0–100. RUL menggunakan OLS untuk rata-rata
getaran per jam bersih selama 48 jam terakhir menuju ambang kritis 7.1 mm/s.
Alert `MAINTENANCE_DUE_RUL` aktif saat RUL < 48 jam; bila status mesin `DOWN`,
RUL wajib 0.

| Mesin | Status akhir | Health Index | RUL (jam) | Alert relevan | Bukti / waktu |
|---|---|---:|---:|---|---|
| CNC-03 | [isi] | [isi] | [isi] | `VIB_CRITICAL`, `UNPLANNED_DOWNTIME` | [isi] |
| CNC-07 | [isi] | [isi] | [isi] | `MAINTENANCE_DUE_RUL` | [isi] |
| CNC-09 | [isi] | [isi] | [isi] | [isi] | [isi] |

Jelaskan slope, horizon data yang digunakan, hasil pembanding aktual, dan
perilaku kasus datanya kurang / tren tidak meningkat: [isi].

## 6. Temuan Berbasis Data

1. **Degradasi dan prediksi:** [temuan dengan mesin, rentang waktu, nilai, dan sumber].
2. **Downtime dan alert:** [peringkat/durasi/count aktual serta interpretasi].
3. **Data quality dan produksi:** [temuan aktual dari reconciliation/shift/hourly parts].

Sertakan referensi endpoint, query, atau cuplikan grafik yang mendukung tiap
temuan. Hindari klaim kausal yang tidak ditunjukkan data: [isi].

## 7. Pengujian dan Reproduksibilitas

- Perintah start dan konfigurasi yang dipakai: [isi]
- Hasil `python -m pytest -q`: [jumlah lulus/gagal/skip, waktu, tanggal]
- Status service dan bukti DAG selesai: [isi]
- Kendala resource / port / environment: [isi]
- Prosedur stop dan kebijakan mempertahankan volume: [isi]

## 8. Pengungkapan Penggunaan AI

AI generatif digunakan: [ya/tidak]. Alat: [nama alat/model].

Bagian yang dibantu: [file atau bagian spesifik]. Perubahan yang diadopsi dan
diverifikasi oleh anggota: [isi]. Anggota memahami dan mampu menjelaskan
implementasi yang diserahkan: [isi].
