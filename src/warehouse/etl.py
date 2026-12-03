from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable, Mapping
from uuid import uuid4

import pandas as pd

from spark.metrics import compute_health_index, normalize_status

from .loader import FAILURE_TYPES, WarehouseLoader


FAULT_TYPES = (
    "missing_value",
    "duplicate",
    "out_of_range",
    "stuck_sensor",
    "inconsistent_format",
    "late_event",
)
METRIC_FIELDS: dict[str, tuple[str, ...]] = {
    "vibration": ("vibration_rms_mms", "peak_g"),
    "spindle": ("spindle_temp_c", "rpm", "load_pct"),
    "production_counter": ("parts_count",),
}
PRIMARY_SENSOR_FIELDS = {
    "vibration": ("vibration_rms_mms",),
    "spindle": ("spindle_temp_c",),
}
PHYSICAL_BOUNDS = {
    "vibration_rms_mms": (0.0, 25.0),
    "peak_g": (0.0, 15.0),
    "spindle_temp_c": (0.0, 150.0),
    "rpm": (0.0, 20000.0),
    "load_pct": (0.0, 120.0),
    "parts_count": (0.0, 5000.0),
}
RUL_THRESHOLD_MMS = 7.1
RUL_ALERT_HOURS = 48.0
RUL_CAP_HOURS = 168.0


def _records(values: Iterable[Mapping[str, Any]] | pd.DataFrame) -> list[dict[str, Any]]:
    if isinstance(values, pd.DataFrame):
        return values.to_dict(orient="records")
    return [dict(value) for value in values]


def _dataframe_to_records(frame: pd.DataFrame) -> list[dict[str, Any]]:
    """Convert a DataFrame into DB-API-safe Python dictionaries with None instead of NaN/NaT."""
    if frame.empty:
        return []
    cleaned_rows: list[dict[str, Any]] = []
    for raw_row in frame.to_dict(orient="records"):
        row: dict[str, Any] = {}
        for key, value in raw_row.items():
            if isinstance(value, (dict, list, tuple)):
                row[key] = value
            elif pd.isna(value):
                row[key] = None
            elif isinstance(value, pd.Timestamp):
                row[key] = value.to_pydatetime()
            elif hasattr(value, "item") and not isinstance(value, datetime):
                row[key] = value.item()
            else:
                row[key] = value
        cleaned_rows.append(row)
    return cleaned_rows


def _is_iso_timestamp(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() is not None


def _normalize_timestamp(value: Any) -> pd.Timestamp:
    parsed = pd.to_datetime(value, utc=True, format="mixed", errors="coerce")
    if pd.isna(parsed):
        raise ValueError("Invalid telemetry timestamp: %r" % (value,))
    return parsed


def _flatten_readings(
    raw_telemetry_readings: Iterable[Mapping[str, Any]] | pd.DataFrame,
) -> pd.DataFrame:
    flattened: list[dict[str, Any]] = []
    for reading in _records(raw_telemetry_readings):
        data = reading.get("data", {})
        if not isinstance(data, Mapping):
            raise ValueError("Telemetry data must be an object")
        for field in ("device_id", "device_type", "machine_id", "timestamp"):
            if reading.get(field) is None:
                raise ValueError("Telemetry reading is missing %s" % field)
        flattened.append(
            {
                "device_id": reading["device_id"],
                "device_type": reading["device_type"],
                "machine_id": reading["machine_id"],
                "timestamp_raw": reading["timestamp"],
                "timestamp_iso": _is_iso_timestamp(reading["timestamp"]),
                "ingested_at_raw": reading.get("ingested_at", reading["timestamp"]),
                **data,
            }
        )
    if not flattened:
        return pd.DataFrame()

    frame = pd.DataFrame(flattened)
    frame["timestamp"] = frame["timestamp_raw"].map(_normalize_timestamp)
    frame["ingested_at"] = frame["ingested_at_raw"].map(_normalize_timestamp)
    frame["inconsistent_timestamp"] = ~frame["timestamp_iso"]
    frame.sort_values(["device_id", "timestamp"], kind="stable", inplace=True)

    frame["hour_start"] = frame["timestamp"].dt.floor("h")
    return frame.reset_index(drop=True)


def _clean_readings(frame: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int], dict[str, dict[str, int]]]:
    caught = {fault_type: 0 for fault_type in FAULT_TYPES}
    field_counts = {fault_type: {} for fault_type in FAULT_TYPES}
    if frame.empty:
        return frame, caught, field_counts

    caught["duplicate"] = int(
        _flattened_duplicate_count(frame)
    )
    caught["inconsistent_format"] = int(frame["inconsistent_timestamp"].sum())
    frame = frame.copy()
    for field in ("status",) + tuple(PHYSICAL_BOUNDS):
        if field not in frame:
            frame[field] = None

    production_rows = frame["device_type"].eq("production_counter")
    missing_status = production_rows & frame["status"].isna()
    caught["missing_value"] += int(missing_status.sum())
    field_counts["missing_value"]["status"] = int(missing_status.sum())
    status_applicable = production_rows & frame["status"].notna()
    normalized_status = frame["status"].map(normalize_status)
    inconsistent_status = status_applicable & frame["status"].astype(str).ne(normalized_status)
    caught["inconsistent_format"] += int(inconsistent_status.sum())
    frame["status"] = normalized_status.mask(missing_status)
    frame["status"] = frame.groupby("device_id", sort=False)["status"].ffill()
    frame["status"] = frame["status"].fillna("UNKNOWN")
    frame["timestamp"] = frame["timestamp"].map(
        lambda value: value.isoformat().replace("+00:00", "Z")
    )
    frame["timestamp"] = pd.to_datetime(frame["timestamp"], utc=True)
    frame["hour_start"] = frame["timestamp"].dt.floor("h")

    late_mask = (frame["ingested_at"] - frame["timestamp"]).dt.total_seconds().gt(120)
    caught["late_event"] = int(late_mask.sum())

    invalid_masks: dict[str, pd.Series] = {}
    applicable_by_field: dict[str, pd.Series] = {}
    for device_type, fields in METRIC_FIELDS.items():
        device_mask = frame["device_type"].eq(device_type)
        for field in fields:
            if field not in frame.columns:
                continue
            applicable = device_mask
            applicable_by_field[field] = applicable
            original = frame[field]
            numeric = pd.to_numeric(original, errors="coerce")
            frame[field] = numeric

            missing = applicable & numeric.isna()
            caught["missing_value"] += int(missing.sum())
            field_counts["missing_value"][field] = int(missing.sum())

            low, high = PHYSICAL_BOUNDS[field]
            out_of_range = applicable & numeric.notna() & (
                numeric.lt(low) | numeric.gt(high)
            )
            invalid_numeric = applicable & original.notna() & numeric.isna()
            out_of_range |= invalid_numeric
            caught["out_of_range"] += int(out_of_range.sum())
            field_counts["out_of_range"][field] = int(out_of_range.sum())
            invalid_masks[field] = missing | out_of_range

    for device_type, fields in PRIMARY_SENSOR_FIELDS.items():
        device_rows = frame.loc[frame["device_type"].eq(device_type)]
        for field in fields:
            if field not in frame.columns or device_rows.empty:
                continue
            run_ids = device_rows.groupby("device_id", sort=False)[field].transform(
                lambda values: values.ne(values.shift()).cumsum()
            )
            run_lengths = device_rows.groupby(
                [device_rows["device_id"], run_ids], sort=False
            )[field].transform("size")
            stuck_index = device_rows.index[
                run_lengths.ge(4) & device_rows[field].notna()
            ]
            stuck_mask = pd.Series(False, index=frame.index)
            stuck_mask.loc[stuck_index] = True
            invalid_masks[field] = invalid_masks.get(
                field, pd.Series(False, index=frame.index)
            ) | stuck_mask
            caught["stuck_sensor"] += int(stuck_mask.sum())
            field_counts["stuck_sensor"][field] = int(stuck_mask.sum())

    for field, invalid_mask in invalid_masks.items():
        clean_values = frame[field].where(~invalid_mask)
        rolling_median = clean_values.groupby(frame["device_id"], sort=False).transform(
            lambda values: values.rolling(window=5, min_periods=1).median()
        )
        device_median = clean_values.groupby(frame["device_id"], sort=False).transform(
            "median"
        )
        replacement = rolling_median.fillna(device_median).fillna(0.0)
        frame.loc[invalid_mask, field] = replacement.loc[invalid_mask]

    return frame, caught, field_counts


def _flattened_duplicate_count(frame: pd.DataFrame) -> int:
    # Duplicates are removed before the cleaning stage; the count is retained on attrs.
    return int(frame.attrs.get("duplicate_count", 0))


def _ols_rul(history: pd.DataFrame, current_vibration: float, is_down: bool) -> float:
    if is_down or current_vibration >= RUL_THRESHOLD_MMS:
        return 0.0
    recent = history.loc[
        history["hour_start"] > history["hour_start"].max() - pd.Timedelta(hours=48)
    ]
    if len(recent) < 2:
        return RUL_CAP_HOURS

    x = (recent["hour_start"] - recent["hour_start"].min()).dt.total_seconds() / 3600.0
    y = recent["avg_vibration_mms"].astype(float)
    x_mean = float(x.mean())
    y_mean = float(y.mean())
    denominator = float(((x - x_mean) ** 2).sum())
    if denominator == 0.0:
        return RUL_CAP_HOURS
    slope = float((((x - x_mean) * (y - y_mean)).sum()) / denominator)
    if slope <= 0.0:
        return RUL_CAP_HOURS
    return max(0.0, min(RUL_CAP_HOURS, (RUL_THRESHOLD_MMS - current_vibration) / slope))


def _aggregate_hourly(frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return pd.DataFrame()

    base = frame.groupby(["machine_id", "hour_start"], as_index=False).agg(
        reading_count=("device_id", "size")
    )
    measures = {
        "vibration": (
            ("avg_vibration_mms", "vibration_rms_mms", "mean"),
            ("max_vibration_mms", "vibration_rms_mms", "max"),
            ("avg_peak_g", "peak_g", "mean"),
        ),
        "spindle": (
            ("avg_spindle_temp_c", "spindle_temp_c", "mean"),
            ("max_spindle_temp_c", "spindle_temp_c", "max"),
            ("avg_rpm", "rpm", "mean"),
            ("avg_load_pct", "load_pct", "mean"),
        ),
    }
    for device_type, aggregations in measures.items():
        subset = frame.loc[frame["device_type"].eq(device_type)]
        if subset.empty:
            continue
        aggregate_spec = {
            output: pd.NamedAgg(column=field, aggfunc=operation)
            for output, field, operation in aggregations
            if field in subset.columns
        }
        if aggregate_spec:
            grouped = subset.groupby(["machine_id", "hour_start"]).agg(**aggregate_spec)
            base = base.merge(grouped, on=["machine_id", "hour_start"], how="left")

    production = frame.loc[frame["device_type"].eq("production_counter")].copy()
    if not production.empty:
        production_group = production.groupby(["machine_id", "hour_start"]).agg(
            parts_produced=("parts_count", "sum"),
            latest_status=("timestamp", lambda values: values.index[-1]),
        )
        status_by_index = production["status"]
        production_group["latest_status"] = production_group["latest_status"].map(
            status_by_index
        )
        base = base.merge(
            production_group.reset_index(),
            on=["machine_id", "hour_start"],
            how="left",
        )

    for column in (
        "avg_vibration_mms",
        "max_vibration_mms",
        "avg_peak_g",
        "avg_spindle_temp_c",
        "max_spindle_temp_c",
        "avg_rpm",
        "avg_load_pct",
        "parts_produced",
    ):
        if column not in base:
            base[column] = None
    if "latest_status" not in base:
        base["latest_status"] = "UNKNOWN"
    else:
        base["latest_status"] = base["latest_status"].fillna("UNKNOWN")
    base["parts_per_hour"] = base["parts_produced"]
    base["health_index"] = base.apply(
        lambda row: compute_health_index(
            float(row["avg_vibration_mms"]) if pd.notna(row["avg_vibration_mms"]) else None,
            float(row["avg_spindle_temp_c"]) if pd.notna(row["avg_spindle_temp_c"]) else None,
            float(row["avg_load_pct"]) if pd.notna(row["avg_load_pct"]) else None,
        ),
        axis=1,
    )
    base.sort_values(["machine_id", "hour_start"], kind="stable", inplace=True)

    base["rul_hours"] = RUL_CAP_HOURS
    for indices in base.groupby("machine_id", sort=False).groups.values():
        ordered_indices = list(indices)
        for position, index in enumerate(ordered_indices):
            history = base.loc[ordered_indices[: position + 1]]
            vibration = base.at[index, "avg_vibration_mms"]
            status = base.at[index, "latest_status"]
            is_down = status == "DOWN"
            base.at[index, "rul_hours"] = (
                0.0
                if is_down or (pd.notna(vibration) and float(vibration) >= RUL_THRESHOLD_MMS)
                else _ols_rul(history.dropna(subset=["avg_vibration_mms"]), float(vibration), False)
                if pd.notna(vibration)
                else RUL_CAP_HOURS
            )
    return base.reset_index(drop=True)


def _build_dimensions(
    master_machines: Iterable[Mapping[str, Any]] | pd.DataFrame,
    master_sensors: Iterable[Mapping[str, Any]] | pd.DataFrame,
    hours: pd.Series,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    machines = pd.DataFrame(_records(master_machines))
    sensors = pd.DataFrame(_records(master_sensors))
    times: list[dict[str, Any]] = []
    for hour in sorted(hours.dropna().unique()):
        stamp = pd.Timestamp(hour).to_pydatetime().astimezone(timezone.utc)
        weekday = stamp.weekday()
        if 6 <= stamp.hour < 14:
            shift = "Shift 1 Pagi"
        elif 14 <= stamp.hour < 22:
            shift = "Shift 2 Sore"
        else:
            shift = "Shift 3 Malam"
        times.append(
            {
                "hour_start": stamp,
                "calendar_date": stamp.date(),
                "year_number": stamp.year,
                "month_number": stamp.month,
                "day_of_month": stamp.day,
                "day_of_week": weekday,
                "day_name": stamp.strftime("%A"),
                "hour_of_day": stamp.hour,
                "is_weekend": weekday >= 5,
                "production_shift": shift,
            }
        )
    failure_types = pd.DataFrame(
        [definition._asdict() for definition in FAILURE_TYPES]
    )
    return machines, sensors, pd.DataFrame(times), failure_types


def run_cnc_etl_pipeline(
    raw_telemetry_readings: Iterable[Mapping[str, Any]] | pd.DataFrame,
    injection_audit_log: Iterable[Mapping[str, Any]] | pd.DataFrame,
    master_machines: Iterable[Mapping[str, Any]] | pd.DataFrame,
    master_sensors: Iterable[Mapping[str, Any]] | pd.DataFrame,
) -> dict[str, pd.DataFrame]:
    """Run Seam 2: clean telemetry, calculate CNC signatures, and create Star Schema datasets."""
    flattened = _flatten_readings(raw_telemetry_readings)
    duplicate_count = 0
    if not flattened.empty:
        duplicate_count = int(
            flattened.duplicated(["device_id", "timestamp"], keep="first").sum()
        )
        flattened = flattened.drop_duplicates(
            ["device_id", "timestamp"], keep="first"
        ).copy()
    flattened.attrs["duplicate_count"] = duplicate_count

    cleaned, caught, field_counts = _clean_readings(flattened)
    hourly = _aggregate_hourly(cleaned)
    audit = _records(injection_audit_log)
    injected = {
        fault_type: sum(1 for entry in audit if entry.get("fault_type") == fault_type)
        for fault_type in FAULT_TYPES
    }
    run_id = uuid4().hex
    dq_summary = pd.DataFrame(
        [
            {
                "run_id": run_id,
                "fault_type": fault_type,
                "injected_count": injected[fault_type],
                "caught_count": caught[fault_type],
                "unmatched_count": abs(injected[fault_type] - caught[fault_type]),
                "details": {
                    "detected_by_field": field_counts[fault_type],
                    "injected_count": injected[fault_type],
                    "caught_count": caught[fault_type],
                },
            }
            for fault_type in FAULT_TYPES
        ]
    )

    alerts: list[dict[str, Any]] = []
    downtime_events: list[dict[str, Any]] = []
    if not hourly.empty:
        for row in hourly.itertuples(index=False):
            event_time = row.hour_start.to_pydatetime()
            if pd.notna(row.avg_vibration_mms):
                vibration = float(row.avg_vibration_mms)
                if vibration >= RUL_THRESHOLD_MMS:
                    alerts.append(
                        {
                            "machine_id": row.machine_id,
                            "failure_code": "VIB_CRITICAL",
                            "event_timestamp": event_time,
                            "severity": "CRITICAL",
                            "metric_value": vibration,
                            "threshold_value": RUL_THRESHOLD_MMS,
                            "source_layer": "BATCH",
                            "details": {"avg_vibration_mms": vibration},
                        }
                    )
                elif vibration >= 4.5:
                    alerts.append(
                        {
                            "machine_id": row.machine_id,
                            "failure_code": "VIB_WARNING",
                            "event_timestamp": event_time,
                            "severity": "WARNING",
                            "metric_value": vibration,
                            "threshold_value": 4.5,
                            "source_layer": "BATCH",
                            "details": {"avg_vibration_mms": vibration},
                        }
                    )
            if row.rul_hours < RUL_ALERT_HOURS:
                alerts.append(
                    {
                        "machine_id": row.machine_id,
                        "failure_code": "MAINTENANCE_DUE_RUL",
                        "event_timestamp": event_time,
                        "severity": "CRITICAL",
                        "metric_value": float(row.rul_hours),
                        "threshold_value": RUL_ALERT_HOURS,
                        "source_layer": "BATCH",
                        "details": {"rul_hours": float(row.rul_hours)},
                    }
                )

        for machine_id, machine_rows in hourly.groupby("machine_id", sort=False):
            machine_rows = machine_rows.sort_values("hour_start", kind="stable")
            statuses = machine_rows["latest_status"].fillna("UNKNOWN")
            down_rows = machine_rows.loc[statuses.eq("DOWN")]
            if down_rows.empty:
                continue
            starts = down_rows.loc[
                ~statuses.shift(1, fill_value="UNKNOWN").loc[down_rows.index].eq("DOWN")
            ]
            for start in starts.itertuples(index=False):
                later = machine_rows.loc[machine_rows["hour_start"] > start.hour_start]
                recovered = later.loc[later["latest_status"].ne("DOWN")]
                end_time = (
                    recovered.iloc[0]["hour_start"].to_pydatetime()
                    if not recovered.empty
                    else None
                )
                duration = (
                    (end_time - start.hour_start.to_pydatetime()).total_seconds() / 60.0
                    if end_time is not None
                    else None
                )
                downtime_events.append(
                    {
                        "machine_id": machine_id,
                        "failure_code": "UNPLANNED_DOWNTIME",
                        "start_time": start.hour_start.to_pydatetime(),
                        "end_time": end_time,
                        "duration_minutes": duration,
                        "status": "CLOSED" if end_time is not None else "OPEN",
                        "description": "Machine status entered DOWN.",
                    }
                )
                alerts.append(
                    {
                        "machine_id": machine_id,
                        "failure_code": "UNPLANNED_DOWNTIME",
                        "event_timestamp": start.hour_start.to_pydatetime(),
                        "severity": "CRITICAL",
                        "metric_value": 0.0,
                        "threshold_value": None,
                        "source_layer": "BATCH",
                        "details": {"status": "DOWN"},
                    }
                )

    dim_machine, dim_sensor, dim_time, dim_failure_type = _build_dimensions(
        master_machines,
        master_sensors,
        hourly["hour_start"] if not hourly.empty else pd.Series(dtype="datetime64[ns, UTC]"),
    )
    return {
        "dim_machine": dim_machine,
        "dim_sensor": dim_sensor,
        "dim_time": dim_time,
        "dim_failure_type": dim_failure_type,
        "fact_machine_hourly": hourly,
        "fact_downtime_event": pd.DataFrame(downtime_events),
        "fact_alert": pd.DataFrame(alerts),
        "dq_audit_summary": dq_summary,
    }


def load_cnc_etl_result(
    result: Mapping[str, pd.DataFrame],
    mysql_connection: Any,
    postgres_connection: Any,
) -> dict[str, int]:
    """Load Seam 2 datasets using the shared Anggota 2 warehouse loader."""
    loader = WarehouseLoader(mysql_connection, postgres_connection)
    dimension_counts = loader.sync_dimensions()
    hourly = result["fact_machine_hourly"]
    downtime = result["fact_downtime_event"]
    alerts = result["fact_alert"]
    times: list[datetime] = []
    if not hourly.empty:
        times.extend(
            ts.to_pydatetime() if isinstance(ts, pd.Timestamp) else ts
            for ts in hourly["hour_start"].dropna().tolist()
        )
    if not downtime.empty:
        times.extend(
            ts.to_pydatetime() if isinstance(ts, pd.Timestamp) else ts
            for ts in downtime["start_time"].dropna().tolist()
        )
        times.extend(
            ts.to_pydatetime() if isinstance(ts, pd.Timestamp) else ts
            for ts in downtime["end_time"].dropna().tolist()
        )
    if not alerts.empty:
        times.extend(
            ts.to_pydatetime() if isinstance(ts, pd.Timestamp) else ts
            for ts in alerts["event_timestamp"].dropna().tolist()
        )
    time_count = 0
    if times:
        time_count = loader.ensure_time_dimension(min(times), max(times))

    hourly_count = loader.upsert_machine_hourly(_dataframe_to_records(hourly))
    downtime_count = loader.upsert_downtime_events(_dataframe_to_records(downtime))
    alert_count = loader.upsert_alerts(_dataframe_to_records(alerts))
    dq_count = loader.upsert_dq_audit_summaries(
        _dataframe_to_records(result["dq_audit_summary"])
    )
    return {
        **dimension_counts,
        "time_rows": time_count,
        "hourly_rows": hourly_count,
        "downtime_rows": downtime_count,
        "alert_rows": alert_count,
        "dq_rows": dq_count,
    }
