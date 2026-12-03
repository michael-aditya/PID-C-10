from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parent.parent
SRC_ROOT = ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from dashboard.app import create_app
from dashboard.repository import FAULT_TYPES, PostgresDashboardRepository
from simulator import FaultRates, default_machines, generate_telemetry_batch
from warehouse.etl import run_cnc_etl_pipeline


def _master_data():
    machines = [
        {
            "machine_id": profile.machine_id,
            "model": "CNC Test",
            "production_line": "Line A",
            "installation_date": date(2020, 1, 1),
            "service_interval_days": 90,
            "last_service_date": date(2026, 10, 1),
            "vibration_warning_threshold_mms": 4.5,
            "vibration_critical_threshold_mms": 7.1,
            "spindle_temp_warning_threshold_c": 70.0,
            "spindle_temp_critical_threshold_c": 85.0,
        }
        for profile in default_machines()
    ]
    sensors = [
        {
            "device_id": "%s-%s" % (machine["machine_id"], suffix),
            "machine_id": machine["machine_id"],
            "device_type": device_type,
            "engineering_unit": "unit",
            "normal_range_min": 0.0,
            "normal_range_max": 5000.0,
            "sampling_rate_hz": 1.0,
        }
        for machine in machines
        for suffix, device_type in (
            ("VIB", "vibration"),
            ("SPD", "spindle"),
            ("PRD", "production_counter"),
        )
    ]
    return machines, sensors


def _run_seam_one_and_two():
    start = datetime(2026, 10, 1, tzinfo=timezone.utc)
    batch = generate_telemetry_batch(
        machines=default_machines(),
        start_time=start,
        hours=168,
        interval_seconds=3600,
        fault_rates=FaultRates(
            missing_value=0.003,
            duplicate=0.003,
            out_of_range=0.003,
            stuck_sensor=0.02,
            inconsistent_format=0.003,
            late_event=0.003,
        ),
        seed=17,
    )
    readings = [
        {**item.payload, "ingested_at": item.ingested_at}
        for item in batch.items
    ]
    machines, sensors = _master_data()
    result = run_cnc_etl_pipeline(
        readings,
        [entry.to_dict() for entry in batch.audit_entries],
        machines,
        sensors,
    )
    return result


class EtlResultDashboardRepository:
    """Seam adapter that exposes real Seam 2 outputs through the Seam 3 contract."""

    def __init__(self, result):
        self._hourly = result["fact_machine_hourly"].copy()
        self._downtime = result["fact_downtime_event"].copy()
        self._alerts = result["fact_alert"].copy()
        self._audit = result["dq_audit_summary"].copy()
        self._shift_by_hour = dict(
            zip(result["dim_time"]["hour_start"], result["dim_time"]["production_shift"])
        )

    def fetch_realtime(self):
        machines = []
        alerts = []
        for machine_id, rows in self._hourly.groupby("machine_id", sort=True):
            latest = rows.sort_values("hour_start").iloc[-1].to_dict()
            status = latest.get("latest_status") or "UNKNOWN"
            rul = 0.0 if status == "DOWN" else float(latest["rul_hours"])
            machines.append(
                {
                    "machine_id": machine_id,
                    "status": status,
                    "health_index": float(latest["health_index"]),
                    "rul_hours": rul,
                    "window_1m": {},
                    "window_10m": {},
                    "latest_hour": latest,
                }
            )
        for row in self._alerts.to_dict(orient="records"):
            alerts.append(
                {
                    "machine_id": row["machine_id"],
                    "failure_code": row["failure_code"],
                    "severity": row["severity"],
                    "metric_value": row["metric_value"],
                    "threshold_value": row["threshold_value"],
                    "event_timestamp": row["event_timestamp"],
                }
            )
        return {
            "generated_at": datetime.now(timezone.utc),
            "machines": machines,
            "alerts": alerts,
        }

    def fetch_historical(self, start_date, end_date):
        selected = self._hourly.loc[
            self._hourly["hour_start"].dt.date.between(start_date, end_date)
        ]
        trends = selected.to_dict(orient="records")
        daily = (
            selected.assign(calendar_date=selected["hour_start"].dt.date)
            .groupby(["machine_id", "calendar_date"], as_index=False)
            .agg(avg_health_index=("health_index", "mean"), avg_rul_hours=("rul_hours", "mean"))
            .to_dict(orient="records")
        )
        downtime = self._downtime.to_dict(orient="records")
        alert_counts = self._alerts.groupby("machine_id").size().to_dict()
        downtime_by_machine = (
            self._downtime.groupby("machine_id")["duration_minutes"].sum().to_dict()
            if not self._downtime.empty
            else {}
        )
        machine_ids = sorted(self._hourly["machine_id"].unique())
        rankings = [
            {
                "machine_id": machine_id,
                "unplanned_downtime_minutes": float(downtime_by_machine.get(machine_id, 0)),
                "alert_count": int(alert_counts.get(machine_id, 0)),
            }
            for machine_id in machine_ids
        ]
        hourly_parts = [
            {
                "machine_id": row["machine_id"],
                "hour_start": row["hour_start"],
                "production_shift": self._shift_by_hour.get(row["hour_start"]),
                "parts_produced": row["parts_produced"],
            }
            for row in trends
        ]
        return {
            "start_date": start_date,
            "end_date": end_date,
            "critical_vibration_threshold_mms": 7.1,
            "vibration_trends": trends,
            "projections": PostgresDashboardRepository._build_projections(trends),
            "daily_health_trends": daily,
            "downtime_events": downtime,
            "machine_rankings": rankings,
            "hourly_parts": hourly_parts,
        }

    def fetch_data_quality(self):
        summary = self._audit.to_dict(orient="records")
        for row in summary:
            row["catch_rate_pct"] = (
                round(row["caught_count"] * 100.0 / row["injected_count"], 2)
                if row["injected_count"]
                else None
            )
        return {
            "fault_categories": list(FAULT_TYPES),
            "summary": summary,
            "totals": {
                key: int(self._audit[key].sum())
                for key in ("injected_count", "caught_count", "unmatched_count")
            },
        }

    def trigger_etl(self):
        return {"dag_id": "cnc_pandas_etl", "dag_run_id": "integration-test", "state": "queued"}


class TestDashboardPipelineIntegration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.etl_result = _run_seam_one_and_two()
        cls.client = create_app(EtlResultDashboardRepository(cls.etl_result)).test_client()

    def test_simulator_etl_outputs_are_rendered_by_dashboard_http_endpoints(self):
        realtime = self.client.get("/api/realtime")
        self.assertEqual(realtime.status_code, 200)
        self.assertEqual(len(realtime.json["machines"]), 10)
        cnc03 = next(row for row in realtime.json["machines"] if row["machine_id"] == "CNC-03")
        self.assertEqual(cnc03["status"], "DOWN")
        self.assertEqual(cnc03["rul_hours"], 0.0)
        self.assertTrue(
            any(
                row["machine_id"] == "CNC-07"
                and row["failure_code"] == "MAINTENANCE_DUE_RUL"
                for row in realtime.json["alerts"]
            )
        )

        historical = self.client.get(
            "/api/historical?start=2026-10-01&end=2026-10-07"
        )
        self.assertEqual(historical.status_code, 200)
        self.assertTrue(historical.json["vibration_trends"])
        self.assertTrue(historical.json["daily_health_trends"])
        self.assertTrue(historical.json["downtime_events"])
        self.assertTrue(historical.json["hourly_parts"])
        self.assertEqual(
            historical.json["critical_vibration_threshold_mms"], 7.1
        )

        data_quality = self.client.get("/api/data-quality")
        self.assertEqual(data_quality.status_code, 200)
        self.assertEqual(set(data_quality.json["fault_categories"]), set(FAULT_TYPES))
        self.assertEqual(len(data_quality.json["summary"]), 6)


if __name__ == "__main__":
    unittest.main()
