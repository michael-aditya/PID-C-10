from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import logging
import math
from typing import Any, Protocol

from flask import Flask, current_app, jsonify, render_template, request

from .repository import (
    AirflowTriggerError,
    DashboardQueryError,
    PostgresDashboardRepository,
)


class DashboardRepository(Protocol):
    def fetch_realtime(self) -> dict[str, Any]: ...

    def fetch_historical(self, start_date: date, end_date: date) -> dict[str, Any]: ...

    def fetch_data_quality(self) -> dict[str, Any]: ...

    def trigger_etl(self) -> dict[str, Any]: ...


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if hasattr(value, "item"):
        return _json_safe(value.item())
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def create_app(repository: DashboardRepository | None = None) -> Flask:
    """Create the dashboard WSGI application with an injectable repository."""
    app = Flask(__name__)
    app.config["JSON_SORT_KEYS"] = False
    data_repository = repository or PostgresDashboardRepository.from_environment()

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/health")
    def health():
        return jsonify({"status": "ok"})

    @app.get("/api/realtime")
    def realtime():
        try:
            return jsonify(_json_safe(data_repository.fetch_realtime()))
        except DashboardQueryError as error:
            current_app.logger.exception("Unable to read real-time dashboard data")
            return jsonify({"error": "Unable to read real-time data", "details": str(error)}), 503

    @app.get("/api/historical")
    def historical():
        today = datetime.now(timezone.utc).date()
        try:
            end_date = date.fromisoformat(request.args.get("end", today.isoformat()))
            start_date = date.fromisoformat(
                request.args.get("start", (today - timedelta(days=6)).isoformat())
            )
        except ValueError:
            return jsonify({"error": "start and end must be ISO dates (YYYY-MM-DD)"}), 400
        if end_date < start_date:
            return jsonify({"error": "end must be on or after start"}), 400

        try:
            result = data_repository.fetch_historical(start_date, end_date)
            return jsonify(_json_safe(result))
        except DashboardQueryError as error:
            current_app.logger.exception("Unable to read historical dashboard data")
            return jsonify({"error": "Unable to read historical data", "details": str(error)}), 503

    @app.get("/api/data-quality")
    def data_quality():
        try:
            return jsonify(_json_safe(data_repository.fetch_data_quality()))
        except DashboardQueryError as error:
            current_app.logger.exception("Unable to read data-quality audit data")
            return jsonify({"error": "Unable to read data-quality data", "details": str(error)}), 503

    @app.post("/api/trigger-etl")
    def trigger_etl():
        try:
            result = data_repository.trigger_etl()
            return jsonify(_json_safe(result)), 202
        except AirflowTriggerError as error:
            current_app.logger.exception("Airflow rejected the manual ETL trigger")
            return jsonify({"error": "Unable to trigger ETL", "details": str(error)}), 502
        except DashboardQueryError as error:
            current_app.logger.exception("Unable to trigger the manual ETL refresh")
            return jsonify({"error": "Unable to trigger ETL", "details": str(error)}), 503

    return app


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    create_app().run(host="0.0.0.0", port=5000)


if __name__ == "__main__":
    main()
