from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

import pandas as pd

SRC_ROOT = Path(__file__).resolve().parent.parent / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from warehouse.etl import load_cnc_etl_result, run_cnc_etl_pipeline


FAULT_TYPES = (
    "missing_value",
    "duplicate",
    "out_of_range",
    "stuck_sensor",
    "inconsistent_format",
    "late_event",
)


def _fixture():
    start = datetime(2026, 10, 1, tzinfo=timezone.utc)
    raw = []
    audits = []

    def add_audit(fault_type, machine_id, device_id, event_time, field):
        audits.append(
            {
                "fault_type": fault_type,
                "machine_id": machine_id,
                "device_id": device_id,
                "event_timestamp": event_time.isoformat().replace("+00:00", "Z"),
                "affected_field": field,
            }
        )

    for hour in range(60):
        stamp = start + timedelta(hours=hour)
        for machine_id in ("CNC-01", "CNC-03", "CNC-07"):
            down = machine_id == "CNC-03" and hour >= 50
            vibration = (
                7.3 + 0.01 * hour
                if machine_id == "CNC-03" and hour >= 40
                else 3.145 + 0.045 * hour
                if machine_id == "CNC-07"
                else 1.8 + hour * 0.001
            )
            temperature = (
                86.0 + hour * 0.01
                if down
                else (47.0 if machine_id != "CNC-03" else 46.0) + hour * 0.01
            )
            load = 52.0 if not down else 88.0
            status = "DOWN" if down else "RUN"
            samples = [
                (
                    machine_id + "-VIB",
                    "vibration",
                    {"vibration_rms_mms": round(vibration, 4), "peak_g": 1.0},
                ),
                (
                    machine_id + "-SPD",
                    "spindle",
                    {"spindle_temp_c": temperature, "rpm": 8000.0, "load_pct": load},
                ),
                (
                    machine_id + "-PRD",
                    "production_counter",
                    {"parts_count": 1, "status": status},
                ),
            ]
            for device_id, device_type, data in samples:
                event_time = stamp
                ingested_at = stamp + timedelta(seconds=60)
                raw.append(
                    {
                        "device_id": device_id,
                        "device_type": device_type,
                        "machine_id": machine_id,
                        "timestamp": event_time.isoformat().replace("+00:00", "Z"),
                        "ingested_at": ingested_at.isoformat().replace("+00:00", "Z"),
                        "data": dict(data),
                    }
                )

    def reading(device_id, hour):
        return next(
            row
            for row in raw
            if row["device_id"] == device_id
            and row["timestamp"].startswith(
                (start + timedelta(hours=hour)).isoformat()[:13]
            )
        )

    missing = reading("CNC-01-SPD", 2)
    missing["data"]["spindle_temp_c"] = None
    add_audit("missing_value", "CNC-01", "CNC-01-SPD", start + timedelta(hours=2), "spindle_temp_c")

    duplicate = dict(reading("CNC-01-VIB", 3))
    duplicate["data"] = dict(duplicate["data"])
    raw.append(duplicate)
    add_audit("duplicate", "CNC-01", "CNC-01-VIB", start + timedelta(hours=3), "device_id+timestamp")

    outlier = reading("CNC-01-VIB", 4)
    outlier["data"]["vibration_rms_mms"] = 500.0
    add_audit("out_of_range", "CNC-01", "CNC-01-VIB", start + timedelta(hours=4), "vibration_rms_mms")

    stuck_values = [reading("CNC-01-VIB", hour) for hour in range(10, 14)]
    for hour, row in zip(range(10, 14), stuck_values):
        row["data"]["vibration_rms_mms"] = 3.333
        add_audit("stuck_sensor", "CNC-01", "CNC-01-VIB", start + timedelta(hours=hour), "vibration_rms_mms")

    inconsistent_status = reading("CNC-01-PRD", 14)
    inconsistent_status["data"]["status"] = "run"
    add_audit("inconsistent_format", "CNC-01", "CNC-01-PRD", start + timedelta(hours=14), "status")

    missing_counter_status = reading("CNC-01-PRD", 18)
    missing_counter_status["data"]["status"] = None
    add_audit("missing_value", "CNC-01", "CNC-01-PRD", start + timedelta(hours=18), "status")

    inconsistent_timestamp = reading("CNC-01-VIB", 15)
    inconsistent_timestamp["timestamp"] = (start + timedelta(hours=15)).strftime("%Y/%m/%d %H:%M:%S")
    add_audit("inconsistent_format", "CNC-01", "CNC-01-VIB", start + timedelta(hours=15), "timestamp")

    late = reading("CNC-01-SPD", 16)
    late["timestamp"] = (start + timedelta(hours=15, minutes=55)).isoformat().replace("+00:00", "Z")
    late["ingested_at"] = (start + timedelta(hours=16, minutes=5)).isoformat().replace("+00:00", "Z")
    add_audit("late_event", "CNC-01", "CNC-01-SPD", start + timedelta(hours=15, minutes=55), "timestamp")

    machines = [
        {
            "machine_id": machine_id,
            "model": "CNC Test",
            "production_line": "Line A",
            "installation_date": start.date(),
            "service_interval_days": 90,
            "last_service_date": start.date(),
            "vibration_warning_threshold_mms": 4.5,
            "vibration_critical_threshold_mms": 7.1,
            "spindle_temp_warning_threshold_c": 70.0,
            "spindle_temp_critical_threshold_c": 85.0,
        }
        for machine_id in ("CNC-01", "CNC-03", "CNC-07")
    ]
    sensors = [
        {
            "device_id": machine_id + suffix,
            "machine_id": machine_id,
            "device_type": device_type,
            "engineering_unit": "unit",
            "normal_range_min": 0.0,
            "normal_range_max": 100.0,
            "sampling_rate_hz": 1.0,
        }
        for machine_id in ("CNC-01", "CNC-03", "CNC-07")
        for suffix, device_type in (
            ("-VIB", "vibration"),
            ("-SPD", "spindle"),
            ("-PRD", "production_counter"),
        )
    ]
    return raw, audits, machines, sensors


class TestCncEtlSeam(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.result = run_cnc_etl_pipeline(*_fixture())

    def test_returns_all_star_schema_and_audit_datasets(self):
        self.assertEqual(
            set(self.result),
            {
                "dim_machine",
                "dim_sensor",
                "dim_time",
                "dim_failure_type",
                "fact_machine_hourly",
                "fact_downtime_event",
                "fact_alert",
                "dq_audit_summary",
            },
        )
        self.assertEqual(len(self.result["dim_machine"]), 3)
        self.assertEqual(len(self.result["dim_sensor"]), 9)
        self.assertEqual(len(self.result["dim_time"]), 60)
        self.assertEqual(set(self.result["dim_failure_type"]["failure_code"]), {
            "VIB_WARNING", "VIB_CRITICAL", "TEMP_HIGH", "OVERLOAD",
            "MAINTENANCE_DUE_RUL", "UNPLANNED_DOWNTIME",
        })

    def test_detects_and_reconciles_all_six_quality_rules(self):
        summary = self.result["dq_audit_summary"].set_index("fault_type")
        self.assertEqual(set(summary.index), set(FAULT_TYPES))
        for fault_type in FAULT_TYPES:
            self.assertEqual(
                summary.loc[fault_type, "injected_count"],
                summary.loc[fault_type, "caught_count"],
                fault_type,
            )
            self.assertEqual(summary.loc[fault_type, "unmatched_count"], 0, fault_type)
        self.assertEqual(summary.loc["duplicate", "caught_count"], 1)
        self.assertEqual(summary.loc["stuck_sensor", "caught_count"], 4)
        self.assertEqual(summary.loc["inconsistent_format", "caught_count"], 2)

    def test_computes_health_rul_and_machine_signature_alerts(self):
        hourly = self.result["fact_machine_hourly"]
        cnc01_first = hourly.loc[hourly["machine_id"].eq("CNC-01")].iloc[0]
        self.assertEqual(cnc01_first["health_index"], 72.88)
        self.assertEqual(cnc01_first["latest_status"], "RUN")
        cnc01_hour18 = hourly.loc[
            hourly["machine_id"].eq("CNC-01")
            & hourly["hour_start"].eq(pd.Timestamp("2026-10-01T18:00:00Z"))
        ].iloc[0]
        self.assertEqual(cnc01_hour18["latest_status"], "RUN")
        cnc07 = hourly.loc[hourly["machine_id"].eq("CNC-07")].iloc[-1]
        self.assertGreaterEqual(cnc07["health_index"], 0.0)
        self.assertLessEqual(cnc07["health_index"], 100.0)
        self.assertAlmostEqual(cnc07["rul_hours"], 28.9, delta=0.2)

        cnc03_down = hourly.loc[
            hourly["machine_id"].eq("CNC-03") & hourly["latest_status"].eq("DOWN")
        ]
        self.assertFalse(cnc03_down.empty)
        self.assertTrue(cnc03_down["rul_hours"].eq(0.0).all())

        alerts = self.result["fact_alert"]
        self.assertTrue(
            ((alerts["machine_id"] == "CNC-07") & (alerts["failure_code"] == "MAINTENANCE_DUE_RUL")).any()
        )
        self.assertTrue(
            ((alerts["machine_id"] == "CNC-03") & (alerts["failure_code"] == "VIB_CRITICAL")).any()
        )
        self.assertTrue(
            ((alerts["machine_id"] == "CNC-03") & (alerts["failure_code"] == "UNPLANNED_DOWNTIME")).any()
        )
        self.assertTrue(
            ((alerts["machine_id"] == "CNC-03") & (alerts["failure_code"] == "MAINTENANCE_DUE_RUL")).any()
        )
        downtime = self.result["fact_downtime_event"]
        self.assertEqual(downtime.iloc[0]["machine_id"], "CNC-03")
        self.assertEqual(downtime.iloc[0]["failure_code"], "UNPLANNED_DOWNTIME")

    def test_repairs_missing_spikes_and_duplicates_without_filtering_real_degradation(self):
        hourly = self.result["fact_machine_hourly"]
        cnc01 = hourly.loc[hourly["machine_id"].eq("CNC-01")].set_index("hour_start")
        self.assertAlmostEqual(cnc01.loc[pd.Timestamp("2026-10-01T04:00:00Z"), "avg_vibration_mms"], 1.8015)
        self.assertEqual(
            cnc01.loc[pd.Timestamp("2026-10-01T03:00:00Z"), "reading_count"],
            3,
        )
        self.assertTrue(
            pd.notna(cnc01.loc[pd.Timestamp("2026-10-01T02:00:00Z"), "avg_spindle_temp_c"])
        )
        self.assertEqual(
            cnc01.loc[pd.Timestamp("2026-10-01T15:00:00Z"), "reading_count"],
            4,
        )
        self.assertEqual(
            cnc01.loc[pd.Timestamp("2026-10-01T16:00:00Z"), "reading_count"],
            2,
        )
        self.assertGreater(
            hourly.loc[hourly["machine_id"].eq("CNC-07"), "avg_vibration_mms"].iloc[-1],
            4.5,
        )

    def test_airflow_compose_and_dag_are_schedulable_and_triggerable(self):
        root = Path(__file__).resolve().parent.parent
        compose = (root / "docker-compose.yml").read_text(encoding="utf-8")
        dag = (root / "airflow" / "dags" / "cnc_etl_dag.py").read_text(encoding="utf-8")
        self.assertIn("AIRFLOW__CORE__EXECUTOR: LocalExecutor", compose)
        self.assertIn('AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "false"', compose)
        self.assertIn("airflow-scheduler:", compose)
        self.assertIn("airflow-webserver:", compose)
        self.assertIn('"8080:8080"', compose)
        self.assertIn('schedule="@hourly"', dag)
        self.assertIn("catchup=False", dag)
        self.assertIn("is_paused_upon_creation=False", dag)
        self.assertIn('task_id="extract_clean_analyze_load"', dag)

    def test_loader_adapter_uses_existing_warehouse_loader(self):
        expected = {
            "machines": 3,
            "sensors": 9,
            "failure_types": 6,
            "time_rows": 60,
            "hourly_rows": len(self.result["fact_machine_hourly"]),
            "downtime_rows": len(self.result["fact_downtime_event"]),
            "alert_rows": len(self.result["fact_alert"]),
            "dq_rows": 6,
        }
        with patch("warehouse.etl.WarehouseLoader") as loader_type:
            loader_type.return_value.sync_dimensions.return_value = {
                "machines": 3,
                "sensors": 9,
                "failure_types": 6,
            }
            loader_type.return_value.ensure_time_dimension.return_value = 60
            loader_type.return_value.upsert_machine_hourly.return_value = expected["hourly_rows"]
            loader_type.return_value.upsert_downtime_events.return_value = expected["downtime_rows"]
            loader_type.return_value.upsert_alerts.return_value = expected["alert_rows"]
            loader_type.return_value.upsert_dq_audit_summaries.return_value = 6
            actual = load_cnc_etl_result(self.result, object(), object())
            alert_records = loader_type.return_value.upsert_alerts.call_args.args[0]
            self.assertTrue(
                any(
                    row["failure_code"] == "UNPLANNED_DOWNTIME"
                    and row["threshold_value"] is None
                    for row in alert_records
                )
            )
            downtime_records = loader_type.return_value.upsert_downtime_events.call_args.args[0]
            self.assertTrue(
                any(
                    row["status"] == "OPEN" and row["end_time"] is None and row["duration_minutes"] is None
                    for row in downtime_records
                )
            )
        self.assertEqual(actual, expected)


if __name__ == "__main__":
    unittest.main()
