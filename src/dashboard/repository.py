from __future__ import annotations

from base64 import b64encode
from datetime import date, datetime, timedelta, timezone
import json
import math
import os
from typing import Any, Callable, Sequence
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4


FAULT_TYPES = (
    "missing_value",
    "duplicate",
    "out_of_range",
    "stuck_sensor",
    "inconsistent_format",
    "late_event",
)
CRITICAL_VIBRATION_MMS = 7.1
RUL_ALERT_HOURS = 48.0
RUL_CAP_HOURS = 168.0


class AirflowTriggerError(RuntimeError):
    """Raised when Airflow cannot accept a manual DAG run."""


class DashboardQueryError(RuntimeError):
    """Raised when a dashboard PostgreSQL query cannot be completed."""


class PostgresDashboardRepository:
    """Read-only CNC warehouse adapter plus the Airflow manual-trigger client."""

    def __init__(
        self,
        postgres_dsn: str,
        airflow_api_url: str,
        airflow_username: str,
        airflow_password: str,
        connection_factory: Callable[[str], Any] | None = None,
    ) -> None:
        self._postgres_dsn = postgres_dsn
        self._airflow_api_url = airflow_api_url.rstrip("/")
        self._airflow_username = airflow_username
        self._airflow_password = airflow_password
        self._connection_factory = connection_factory

    @classmethod
    def from_environment(cls) -> "PostgresDashboardRepository":
        return cls(
            postgres_dsn=os.getenv(
                "POSTGRES_DSN",
                "postgresql://cnc_app:cnc_app_password@postgres:5432/cnc_dwh",
            ),
            airflow_api_url=os.getenv(
                "AIRFLOW_API_URL", "http://airflow-webserver:8080/api/v1"
            ),
            airflow_username=os.getenv("AIRFLOW_ADMIN_USERNAME", "admin"),
            airflow_password=os.getenv("AIRFLOW_ADMIN_PASSWORD", "admin"),
        )

    def fetch_realtime(self) -> dict[str, Any]:
        windows = self._fetch_all(
            """
            SELECT DISTINCT ON (machine_id, window_size)
                   machine_id, window_size, window_start, window_end,
                   avg_vibration_mms, max_vibration_mms, avg_peak_g,
                   avg_spindle_temp_c, max_spindle_temp_c, avg_rpm, avg_load_pct,
                   parts_produced, parts_per_hour, latest_status, health_index,
                   reading_count, updated_at
            FROM rt_window_metrics
            ORDER BY machine_id, window_size, window_end DESC
            """
        )
        hourly = self._fetch_all(
            """
            SELECT DISTINCT ON (machine.machine_id)
                   machine.machine_id, calendar.hour_start,
                   hourly.avg_vibration_mms, hourly.max_vibration_mms,
                   hourly.avg_peak_g, hourly.avg_spindle_temp_c,
                   hourly.max_spindle_temp_c, hourly.avg_rpm, hourly.avg_load_pct,
                   hourly.parts_produced, hourly.parts_per_hour,
                   hourly.health_index, hourly.rul_hours, hourly.latest_status,
                   hourly.reading_count
            FROM fact_machine_hourly AS hourly
            JOIN dim_machine AS machine USING (machine_key)
            JOIN dim_time AS calendar USING (time_key)
            ORDER BY machine.machine_id, calendar.hour_start DESC
            """
        )
        machine_ids = self._fetch_all(
            "SELECT machine_id FROM dim_machine ORDER BY machine_id"
        )
        active_alerts = self._fetch_all(
            """
            SELECT DISTINCT ON (machine_id, failure_code)
                   machine_id, failure_code, severity, metric_value,
                   threshold_value, window_end AS event_timestamp, source_layer
            FROM rt_active_alerts
            ORDER BY machine_id, failure_code, window_end DESC
            """
        )
        batch_alerts = self._fetch_all(
            """
            SELECT machine.machine_id, failure.failure_code,
                   alert.severity, alert.metric_value, alert.threshold_value,
                   alert.event_timestamp, alert.source_layer
            FROM fact_alert AS alert
            JOIN dim_machine AS machine USING (machine_key)
            JOIN dim_failure_type AS failure USING (failure_type_key)
            WHERE alert.event_timestamp >= CURRENT_TIMESTAMP - INTERVAL '24 hours'
            ORDER BY alert.event_timestamp DESC
            LIMIT 200
            """
        )

        windows_by_machine: dict[str, dict[str, dict[str, Any]]] = {}
        for row in windows:
            windows_by_machine.setdefault(row["machine_id"], {})[row["window_size"]] = row
        hourly_by_machine = {row["machine_id"]: row for row in hourly}

        machines: list[dict[str, Any]] = []
        for machine in machine_ids:
            machine_id = machine["machine_id"]
            machine_windows = windows_by_machine.get(machine_id, {})
            one_minute = machine_windows.get("1m", {})
            ten_minutes = machine_windows.get("10m", {})
            history = hourly_by_machine.get(machine_id, {})
            status = (
                one_minute.get("latest_status")
                or ten_minutes.get("latest_status")
                or history.get("latest_status")
                or "UNKNOWN"
            )
            health = one_minute.get("health_index")
            if health is None:
                health = ten_minutes.get("health_index")
            if health is None:
                health = history.get("health_index")
            rul = 0.0 if status == "DOWN" else history.get("rul_hours")
            machines.append(
                {
                    "machine_id": machine_id,
                    "status": status,
                    "health_index": health,
                    "rul_hours": rul,
                    "window_1m": one_minute,
                    "window_10m": ten_minutes,
                    "latest_hour": history,
                }
            )

        alerts_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        for alert in batch_alerts + active_alerts:
            key = (alert["machine_id"], alert["failure_code"])
            existing = alerts_by_key.get(key)
            timestamp = alert.get("event_timestamp")
            if existing is None or (
                timestamp is not None
                and (existing.get("event_timestamp") is None
                     or timestamp >= existing["event_timestamp"])
            ):
                alerts_by_key[key] = alert

        for machine in machines:
            rul = machine["rul_hours"]
            if rul is not None and float(rul) < RUL_ALERT_HOURS:
                key = (machine["machine_id"], "MAINTENANCE_DUE_RUL")
                alerts_by_key.setdefault(
                    key,
                    {
                        "machine_id": machine["machine_id"],
                        "failure_code": "MAINTENANCE_DUE_RUL",
                        "severity": "CRITICAL",
                        "metric_value": float(rul),
                        "threshold_value": RUL_ALERT_HOURS,
                        "event_timestamp": machine["latest_hour"].get("hour_start"),
                        "source_layer": "BATCH",
                    },
                )

        return {
            "generated_at": datetime.now(timezone.utc),
            "machines": machines,
            "alerts": sorted(
                alerts_by_key.values(),
                key=lambda row: (
                    row["severity"] != "CRITICAL",
                    row["machine_id"],
                    row["failure_code"],
                ),
            ),
        }

    def fetch_historical(self, start_date: date, end_date: date) -> dict[str, Any]:
        vibration_trends = self._fetch_all(
            """
            SELECT machine.machine_id, calendar.hour_start,
                   hourly.avg_vibration_mms, hourly.health_index,
                   hourly.rul_hours, hourly.latest_status, hourly.parts_produced
            FROM fact_machine_hourly AS hourly
            JOIN dim_machine AS machine USING (machine_key)
            JOIN dim_time AS calendar USING (time_key)
            WHERE calendar.calendar_date BETWEEN %s AND %s
            ORDER BY machine.machine_id, calendar.hour_start
            """,
            (start_date, end_date),
        )
        daily_health = self._fetch_all(
            """
            SELECT machine.machine_id, calendar.calendar_date,
                   AVG(hourly.health_index)::double precision AS avg_health_index,
                   AVG(hourly.rul_hours)::double precision AS avg_rul_hours
            FROM fact_machine_hourly AS hourly
            JOIN dim_machine AS machine USING (machine_key)
            JOIN dim_time AS calendar USING (time_key)
            WHERE calendar.calendar_date BETWEEN %s AND %s
            GROUP BY machine.machine_id, calendar.calendar_date
            ORDER BY calendar.calendar_date, machine.machine_id
            """,
            (start_date, end_date),
        )
        downtime_events = self._fetch_all(
            """
            SELECT machine.machine_id, failure.failure_code,
                   event.start_time, event.end_time, event.duration_minutes,
                   event.status, event.description
            FROM fact_downtime_event AS event
            JOIN dim_machine AS machine USING (machine_key)
            JOIN dim_failure_type AS failure USING (failure_type_key)
            WHERE event.start_time::date <= %s
              AND COALESCE(event.end_time::date, CURRENT_DATE) >= %s
            ORDER BY event.start_time DESC
            """,
            (end_date, start_date),
        )
        rankings = self._fetch_all(
            """
            WITH downtime AS (
                SELECT machine_key,
                       SUM(COALESCE(
                           duration_minutes,
                           EXTRACT(EPOCH FROM
                               (COALESCE(end_time, CURRENT_TIMESTAMP) - start_time)
                           ) / 60.0
                       )) AS unplanned_downtime_minutes
                FROM fact_downtime_event
                JOIN dim_failure_type USING (failure_type_key)
                WHERE failure_code = 'UNPLANNED_DOWNTIME'
                GROUP BY machine_key
            ),
            alerts AS (
                SELECT machine_key, COUNT(*) AS alert_count
                FROM fact_alert
                GROUP BY machine_key
            )
            SELECT machine.machine_id,
                   COALESCE(downtime.unplanned_downtime_minutes, 0)
                       AS unplanned_downtime_minutes,
                   COALESCE(alerts.alert_count, 0) AS alert_count
            FROM dim_machine AS machine
            LEFT JOIN downtime USING (machine_key)
            LEFT JOIN alerts USING (machine_key)
            ORDER BY unplanned_downtime_minutes DESC, alert_count DESC,
                     machine.machine_id
            """
        )
        hourly_parts = self._fetch_all(
            """
            SELECT machine.machine_id, calendar.hour_start,
                   calendar.production_shift, SUM(hourly.parts_produced) AS parts_produced
            FROM fact_machine_hourly AS hourly
            JOIN dim_machine AS machine USING (machine_key)
            JOIN dim_time AS calendar USING (time_key)
            WHERE calendar.calendar_date BETWEEN %s AND %s
            GROUP BY machine.machine_id, calendar.hour_start, calendar.production_shift
            ORDER BY calendar.hour_start, machine.machine_id
            """,
            (start_date, end_date),
        )
        return {
            "start_date": start_date,
            "end_date": end_date,
            "critical_vibration_threshold_mms": CRITICAL_VIBRATION_MMS,
            "vibration_trends": vibration_trends,
            "projections": self._build_projections(vibration_trends),
            "daily_health_trends": daily_health,
            "downtime_events": downtime_events,
            "machine_rankings": rankings,
            "hourly_parts": hourly_parts,
        }

    def fetch_data_quality(self) -> dict[str, Any]:
        summary = self._fetch_all(
            """
            WITH categories(sort_order, fault_type) AS (
                VALUES
                    (1, 'missing_value'),
                    (2, 'duplicate'),
                    (3, 'out_of_range'),
                    (4, 'stuck_sensor'),
                    (5, 'inconsistent_format'),
                    (6, 'late_event')
            ),
            latest_run AS (
                SELECT run_id
                FROM dq_audit_summary
                ORDER BY processed_at DESC, audit_summary_key DESC
                LIMIT 1
            ),
            totals AS (
                SELECT fault_type,
                       SUM(injected_count) AS injected_count,
                       SUM(caught_count) AS caught_count,
                       SUM(unmatched_count) AS unmatched_count,
                       MAX(processed_at) AS processed_at
                FROM dq_audit_summary
                JOIN latest_run USING (run_id)
                GROUP BY fault_type
            )
            SELECT categories.fault_type,
                   COALESCE(totals.injected_count, 0) AS injected_count,
                   COALESCE(totals.caught_count, 0) AS caught_count,
                   COALESCE(totals.unmatched_count, 0) AS unmatched_count,
                   COALESCE(totals.injected_count, 0)
                       - COALESCE(totals.caught_count, 0) AS reconciliation_delta,
                   totals.processed_at
            FROM categories
            LEFT JOIN totals USING (fault_type)
            ORDER BY categories.sort_order
            """
        )
        for row in summary:
            injected = int(row["injected_count"])
            caught = int(row["caught_count"])
            row["catch_rate_pct"] = (
                round(caught * 100.0 / injected, 2) if injected else None
            )
        return {
            "fault_categories": list(FAULT_TYPES),
            "summary": summary,
            "totals": {
                "injected_count": sum(int(row["injected_count"]) for row in summary),
                "caught_count": sum(int(row["caught_count"]) for row in summary),
                "unmatched_count": sum(int(row["unmatched_count"]) for row in summary),
            },
        }

    def trigger_etl(self) -> dict[str, Any]:
        dag_run_id = "dashboard__" + datetime.now(timezone.utc).strftime(
            "%Y%m%dT%H%M%S"
        ) + "__" + uuid4().hex[:8]
        unpause_request = Request(
            self._airflow_api_url + "/dags/cnc_pandas_etl",
            data=json.dumps({"is_paused": False}).encode("utf-8"),
            method="PATCH",
            headers=self._airflow_headers(),
        )
        body = json.dumps({"dag_run_id": dag_run_id, "conf": {}}).encode("utf-8")
        request = Request(
            self._airflow_api_url + "/dags/cnc_pandas_etl/dagRuns",
            data=body,
            method="POST",
            headers=self._airflow_headers(),
        )
        try:
            with urlopen(unpause_request, timeout=15):
                pass
            with urlopen(request, timeout=15) as response:
                result = json.loads(response.read().decode("utf-8"))
        except (HTTPError, URLError, TimeoutError, ValueError) as error:
            raise AirflowTriggerError(str(error)) from error
        return {
            "message": "ETL refresh triggered",
            "dag_id": "cnc_pandas_etl",
            "dag_run_id": result.get("dag_run_id", dag_run_id),
            "state": result.get("state", "queued"),
        }

    def _airflow_headers(self) -> dict[str, str]:
        credentials = b64encode(
            ("%s:%s" % (self._airflow_username, self._airflow_password)).encode("utf-8")
        ).decode("ascii")
        return {
            "Authorization": "Basic " + credentials,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    @staticmethod
    def _build_projections(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        by_machine: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            if row.get("avg_vibration_mms") is not None:
                by_machine.setdefault(row["machine_id"], []).append(row)

        projections: list[dict[str, Any]] = []
        for machine_id, history in by_machine.items():
            recent = history[-48:]
            current = recent[-1]
            latest_time = current["hour_start"]
            current_vibration = float(current["avg_vibration_mms"])
            if current.get("latest_status") == "DOWN" or current_vibration >= CRITICAL_VIBRATION_MMS:
                rul = 0.0
            else:
                x_values = [
                    (row["hour_start"] - recent[0]["hour_start"]).total_seconds() / 3600.0
                    for row in recent
                ]
                y_values = [float(row["avg_vibration_mms"]) for row in recent]
                x_mean = sum(x_values) / len(x_values)
                y_mean = sum(y_values) / len(y_values)
                denominator = sum((x - x_mean) ** 2 for x in x_values)
                slope = (
                    sum((x - x_mean) * (y - y_mean) for x, y in zip(x_values, y_values))
                    / denominator
                    if len(recent) >= 2 and denominator > 0
                    else 0.0
                )
                rul = (
                    min(RUL_CAP_HOURS, max(0.0, (CRITICAL_VIBRATION_MMS - current_vibration) / slope))
                    if slope > 0
                    else RUL_CAP_HOURS
                )
            projection_end = latest_time + timedelta(hours=rul)
            projections.append(
                {
                    "machine_id": machine_id,
                    "current_timestamp": latest_time,
                    "current_vibration_mms": current_vibration,
                    "projected_timestamp": projection_end,
                    "projected_vibration_mms": (
                        CRITICAL_VIBRATION_MMS if rul < RUL_CAP_HOURS and rul > 0
                        else current_vibration
                    ),
                    "rul_hours": rul,
                    "maintenance_due": rul < RUL_ALERT_HOURS,
                    "status": current.get("latest_status"),
                }
            )
        return projections

    def _fetch_all(
        self, query: str, params: Sequence[Any] | None = None
    ) -> list[dict[str, Any]]:
        connection = None
        try:
            connection = self._connect()
            cursor = connection.cursor()
            try:
                cursor.execute(query, params)
                if cursor.description is None:
                    raise RuntimeError("Dashboard query did not return column metadata")
                columns = [column[0] for column in cursor.description]
                return [dict(zip(columns, row)) for row in cursor.fetchall()]
            finally:
                cursor.close()
        except DashboardQueryError:
            raise
        except Exception as error:
            raise DashboardQueryError(
                "PostgreSQL dashboard query failed: %s" % error
            ) from error
        finally:
            if connection is not None:
                connection.close()

    def _connect(self) -> Any:
        if self._connection_factory is not None:
            return self._connection_factory(self._postgres_dsn)
        import psycopg2

        return psycopg2.connect(self._postgres_dsn)
