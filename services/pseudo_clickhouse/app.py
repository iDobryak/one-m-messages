"""Pseudo ClickHouse service.

This service accepts insert-like batch requests, updates observability metrics,
and discards all rows immediately.
"""

from __future__ import annotations

import json
import math
import os
import time
from collections import defaultdict
from dataclasses import dataclass, field
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock
from typing import Any


@dataclass
class SinkState:
    requests_total: int = 0
    requests_ok: int = 0
    requests_error: int = 0
    rows_total: int = 0
    total_value_sum: int = 0
    insert_latency_sum_seconds: float = 0.0
    insert_latency_count: int = 0
    invalid_requests_by_reason: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    rows_per_client: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    value_sum_per_client: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    last_batch_size: int = 0
    lock: Lock = field(default_factory=Lock)

    def record_invalid(self, reason: str) -> None:
        with self.lock:
            self.requests_total += 1
            self.requests_error += 1
            self.invalid_requests_by_reason[reason] += 1

    def record_insert(self, rows: list[dict[str, Any]], latency_seconds: float) -> None:
        with self.lock:
            self.requests_total += 1
            self.requests_ok += 1
            self.rows_total += len(rows)
            self.last_batch_size = len(rows)
            self.insert_latency_sum_seconds += latency_seconds
            self.insert_latency_count += 1
            for row in rows:
                client_name = str(row["client_name"])
                value = int(row["value"])
                self.rows_per_client[client_name] += 1
                self.value_sum_per_client[client_name] += value
                self.total_value_sum += value

    def render_metrics(self) -> str:
        with self.lock:
            lines = [
                "# HELP pseudo_clickhouse_up Process liveness marker",
                "# TYPE pseudo_clickhouse_up gauge",
                "pseudo_clickhouse_up 1",
                "# HELP pseudo_clickhouse_requests_total Total insert requests",
                "# TYPE pseudo_clickhouse_requests_total counter",
                f'pseudo_clickhouse_requests_total{{status="ok"}} {self.requests_ok}',
                f'pseudo_clickhouse_requests_total{{status="error"}} {self.requests_error}',
                "# HELP pseudo_clickhouse_rows_total Total accepted rows",
                "# TYPE pseudo_clickhouse_rows_total counter",
                f"pseudo_clickhouse_rows_total {self.rows_total}",
                "# HELP pseudo_clickhouse_batch_size Last accepted batch size",
                "# TYPE pseudo_clickhouse_batch_size gauge",
                f"pseudo_clickhouse_batch_size {self.last_batch_size}",
                "# HELP pseudo_clickhouse_insert_latency_seconds Mean insert request latency",
                "# TYPE pseudo_clickhouse_insert_latency_seconds gauge",
                (
                    "pseudo_clickhouse_insert_latency_seconds "
                    f"{safe_div(self.insert_latency_sum_seconds, self.insert_latency_count):.9f}"
                ),
                "# HELP pseudo_clickhouse_avg_value Mean accepted value across all rows",
                "# TYPE pseudo_clickhouse_avg_value gauge",
                f"pseudo_clickhouse_avg_value {safe_div(self.total_value_sum, self.rows_total):.9f}",
                "# HELP pseudo_clickhouse_invalid_requests_total Total invalid requests",
                "# TYPE pseudo_clickhouse_invalid_requests_total counter",
                "# HELP pseudo_clickhouse_rows_per_client_total Total accepted rows by client",
                "# TYPE pseudo_clickhouse_rows_per_client_total counter",
                "# HELP pseudo_clickhouse_avg_value_per_client Mean accepted value by client",
                "# TYPE pseudo_clickhouse_avg_value_per_client gauge",
            ]

            for reason, count in sorted(self.invalid_requests_by_reason.items()):
                lines.append(
                    f'pseudo_clickhouse_invalid_requests_total{{reason="{escape_label(reason)}"}} {count}'
                )

            for client_name, count in sorted(self.rows_per_client.items()):
                lines.extend(
                    [
                        (
                            'pseudo_clickhouse_rows_per_client_total'
                            f'{{client_name="{escape_label(client_name)}"}} {count}'
                        ),
                        (
                            'pseudo_clickhouse_avg_value_per_client'
                            f'{{client_name="{escape_label(client_name)}"}} '
                            f"{safe_div(self.value_sum_per_client[client_name], count):.9f}"
                        ),
                    ]
                )

        return "\n".join(lines) + "\n"


STATE = SinkState()


def safe_div(numerator: float | int, denominator: float | int) -> float:
    if denominator == 0:
        return 0.0
    return numerator / denominator


def escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def validate_rows(payload: Any) -> tuple[list[dict[str, Any]] | None, str | None]:
    if not isinstance(payload, dict):
        return None, "payload_not_object"
    rows = payload.get("rows")
    if not isinstance(rows, list):
        return None, "rows_not_list"
    for row in rows:
        if not isinstance(row, dict):
            return None, "row_not_object"
        required = {"client_name", "seq_no", "cur_id", "value", "received_at"}
        missing = required - set(row.keys())
        if missing:
            return None, "missing_fields"
        client_name = str(row["client_name"])
        if not client_name or len(client_name) > 10:
            return None, "invalid_client_name"
        if not isinstance(row["seq_no"], int):
            return None, "invalid_seq_no"
        if not isinstance(row["cur_id"], int):
            return None, "invalid_cur_id"
        if not isinstance(row["value"], int):
            return None, "invalid_value"
    return rows, None


class RequestHandler(BaseHTTPRequestHandler):
    def _write_response(self, status: HTTPStatus, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/healthz":
            self._write_response(HTTPStatus.OK, b"ok\n", "text/plain")
            return
        if self.path == "/metrics":
            body = STATE.render_metrics().encode("utf-8")
            self._write_response(HTTPStatus.OK, body, "text/plain; version=0.0.4")
            return
        self._write_response(HTTPStatus.NOT_FOUND, b"not found\n", "text/plain")

    def do_POST(self) -> None:  # noqa: N802
        if self.path != "/insert":
            self._write_response(HTTPStatus.NOT_FOUND, b"not found\n", "text/plain")
            return

        content_length = int(self.headers.get("Content-Length", "0"))
        started_at = time.perf_counter()
        raw_body = self.rfile.read(content_length)
        try:
            payload = json.loads(raw_body)
        except json.JSONDecodeError:
            STATE.record_invalid("invalid_json")
            body = json.dumps({"status": "error", "error": "invalid_json"}).encode("utf-8")
            self._write_response(HTTPStatus.BAD_REQUEST, body, "application/json")
            return

        rows, reason = validate_rows(payload)
        if reason is not None or rows is None:
            STATE.record_invalid(reason or "invalid_payload")
            body = json.dumps({"status": "error", "error": reason}).encode("utf-8")
            self._write_response(HTTPStatus.BAD_REQUEST, body, "application/json")
            return

        latency_seconds = time.perf_counter() - started_at
        if math.isnan(latency_seconds) or math.isinf(latency_seconds):
            latency_seconds = 0.0
        STATE.record_insert(rows, latency_seconds)
        body = json.dumps({"status": "ok", "accepted_rows": len(rows)}).encode("utf-8")
        self._write_response(HTTPStatus.OK, body, "application/json")


def main() -> None:
    host = os.getenv("PSEUDO_CLICKHOUSE_HOST", "0.0.0.0")
    port = int(os.getenv("PSEUDO_CLICKHOUSE_PORT", "8123"))
    server = ThreadingHTTPServer((host, port), RequestHandler)
    print("pseudo-clickhouse starting")
    print(f"listen={host}:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
