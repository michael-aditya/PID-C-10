from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parent.parent
SRC_ROOT = ROOT / "src"
if str(SRC_ROOT) not in sys.path:
    sys.path.insert(0, str(SRC_ROOT))

from dashboard.app import create_app
from dashboard.repository import DashboardQueryError, PostgresDashboardRepository


class FakeRepository:
    def fetch_realtime(self):
        return {
            "generated_at": datetime(2026, 12, 1, tzinfo=timezone.utc),
            "machines": [
                {
                    "machine_id": "CNC-03",
                    "status": "DOWN",
                    "health_index": Decimal("12.5"),
                    "rul_hours": 0.0,
                    "window_1m": {"avg_vibration_mms": 7.4},
                    "window_10m": {},
                    "latest_hour": {},
                }
            ],
            "alerts": [
                {
                    "machine_id": "CNC-07",
                    "failure_code": "MAINTENANCE_DUE_RUL",
                    "severity": "CRITICAL",
                    "metric_value": 28.9,
                    "threshold_value": 48.0,
                }
            ],
        }

    def fetch_historical(self, start_date, end_date):
        return {
            "start_date": start_date,
            "end_date": end_date,
            "critical_vibration_threshold_mms": 7.1,
            "vibration_trends": [],
            "projections": [],
            "daily_health_trends": [],
            "downtime_events": [],
            "machine_rankings": [],
            "hourly_parts": [],
        }

    def fetch_data_quality(self):
        return {
            "fault_categories": ["missing_value", "duplicate"],
            "summary": [
                {
                    "fault_type": "missing_value",
                    "injected_count": 2,
                    "caught_count": 2,
                    "unmatched_count": 0,
                    "catch_rate_pct": 100.0,
                }
            ],
            "totals": {"injected_count": 2, "caught_count": 2, "unmatched_count": 0},
        }

    def trigger_etl(self):
        return {
            "message": "ETL refresh triggered",
            "dag_id": "cnc_pandas_etl",
            "dag_run_id": "manual-test-run",
            "state": "queued",
        }


class ScriptedCursor:
    def __init__(self, rows, columns=None):
        self._rows = rows
        self.description = (
            [(key,) for key in (list(rows[0]) if rows else columns)]
        )

    def execute(self, _query, _params=None):
        return None

    def fetchall(self):
        if not self._rows:
            return []
        keys = list(self._rows[0])
        return [tuple(row.get(key) for key in keys) for row in self._rows]

    def close(self):
        return None


class ScriptedConnection:
    def __init__(self, response):
        if isinstance(response, tuple):
            self._rows, self._columns = response
        else:
            self._rows, self._columns = response, None

    def cursor(self):
        return ScriptedCursor(self._rows, self._columns)

    def close(self):
        return None


class TestDashboardHttpSeam(unittest.TestCase):
    def setUp(self):
        self.repository = FakeRepository()
        self.client = create_app(self.repository).test_client()

    def test_dashboard_page_and_health_endpoint(self):
        page = self.client.get("/")
        self.assertEqual(page.status_code, 200)
        self.assertIn(b"Machine health overview", page.data)
        self.assertIn(b"Trigger Manual ETL Refresh", page.data)
        self.assertEqual(self.client.get("/health").json, {"status": "ok"})

    def test_realtime_endpoint_exposes_down_rul_and_maintenance_alert(self):
        response = self.client.get("/api/realtime")
        self.assertEqual(response.status_code, 200)
        machine = response.json["machines"][0]
        self.assertEqual(machine["status"], "DOWN")
        self.assertEqual(machine["rul_hours"], 0.0)
        self.assertEqual(
            response.json["alerts"][0]["failure_code"], "MAINTENANCE_DUE_RUL"
        )

    def test_historical_dates_are_validated_and_passed_to_repository(self):
        response = self.client.get("/api/historical?start=2026-11-20&end=2026-11-26")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["start_date"], "2026-11-20")
        self.assertEqual(response.json["end_date"], "2026-11-26")
        self.assertEqual(
            self.client.get("/api/historical?start=2026-12-01&end=2026-11-30").status_code,
            400,
        )
        self.assertEqual(self.client.get("/api/historical?start=not-a-date").status_code, 400)

    def test_data_quality_endpoint_and_manual_etl_trigger(self):
        response = self.client.get("/api/data-quality")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["summary"][0]["catch_rate_pct"], 100.0)

        trigger = self.client.post("/api/trigger-etl")
        self.assertEqual(trigger.status_code, 202)
        self.assertEqual(trigger.json["dag_id"], "cnc_pandas_etl")
        self.assertEqual(trigger.json["state"], "queued")

    def test_database_errors_are_returned_as_actionable_api_errors(self):
        class BrokenRepository(FakeRepository):
            def fetch_realtime(self):
                raise DashboardQueryError("database unavailable")

        response = create_app(BrokenRepository()).test_client().get("/api/realtime")
        self.assertEqual(response.status_code, 503)
        self.assertIn("database unavailable", response.json["details"])


class TestDashboardPostgresAdapter(unittest.TestCase):
    def test_down_status_forces_zero_rul_and_low_rul_emits_maintenance_alert(self):
        rows = [
            [
                {
                    "machine_id": "CNC-03",
                    "window_size": "1m",
                    "window_start": datetime(2026, 11, 30, tzinfo=timezone.utc),
                    "window_end": datetime(2026, 11, 30, 0, 1, tzinfo=timezone.utc),
                    "avg_vibration_mms": 7.4,
                    "health_index": 10.0,
                    "latest_status": "DOWN",
                },
                {
                    "machine_id": "CNC-07",
                    "window_size": "1m",
                    "window_start": datetime(2026, 11, 30, tzinfo=timezone.utc),
                    "window_end": datetime(2026, 11, 30, 0, 1, tzinfo=timezone.utc),
                    "avg_vibration_mms": 5.8,
                    "health_index": 35.0,
                    "latest_status": "RUN",
                },
            ],
            [
                {
                    "machine_id": "CNC-03",
                    "hour_start": datetime(2026, 11, 30, tzinfo=timezone.utc),
                    "rul_hours": 81.0,
                    "latest_status": "DOWN",
                },
                {
                    "machine_id": "CNC-07",
                    "hour_start": datetime(2026, 11, 30, tzinfo=timezone.utc),
                    "rul_hours": 28.9,
                    "latest_status": "RUN",
                },
            ],
            [{"machine_id": "CNC-03"}, {"machine_id": "CNC-07"}],
            ([], ["machine_id", "failure_code", "severity", "metric_value", "threshold_value", "event_timestamp", "source_layer"]),
            ([], ["machine_id", "failure_code", "severity", "metric_value", "threshold_value", "event_timestamp", "source_layer"]),
        ]
        result_sets = iter(rows)
        repository = PostgresDashboardRepository(
            "dsn",
            "http://airflow/api/v1",
            "admin",
            "admin",
            connection_factory=lambda _dsn: ScriptedConnection(next(result_sets)),
        )

        result = repository.fetch_realtime()
        machines = {machine["machine_id"]: machine for machine in result["machines"]}
        self.assertEqual(machines["CNC-03"]["rul_hours"], 0.0)
        self.assertEqual(machines["CNC-07"]["rul_hours"], 28.9)
        self.assertIn(
            ("CNC-07", "MAINTENANCE_DUE_RUL"),
            {(alert["machine_id"], alert["failure_code"]) for alert in result["alerts"]},
        )

    def test_historical_projection_targets_critical_threshold_and_down_rul_is_zero(self):
        origin = datetime(2026, 11, 20, tzinfo=timezone.utc)
        history = [
            {
                "machine_id": "CNC-07",
                "hour_start": origin + timedelta(hours=hour),
                "avg_vibration_mms": 5.0 + hour * 0.05,
                "latest_status": "RUN",
            }
            for hour in range(10)
        ]
        history.extend(
            [
                {
                    "machine_id": "CNC-03",
                    "hour_start": origin + timedelta(hours=hour),
                    "avg_vibration_mms": 7.4,
                    "latest_status": "DOWN",
                }
                for hour in range(2)
            ]
        )
        projections = {
            row["machine_id"]: row
            for row in PostgresDashboardRepository._build_projections(history)
        }
        self.assertEqual(projections["CNC-03"]["rul_hours"], 0.0)
        self.assertEqual(projections["CNC-07"]["projected_vibration_mms"], 7.1)
        self.assertTrue(projections["CNC-07"]["maintenance_due"])


if __name__ == "__main__":
    unittest.main()
