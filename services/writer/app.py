"""Writer service with Redpanda REST consumer and pseudo-sink integration."""

from __future__ import annotations

import json
import os
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from typing import Any
from urllib import error, request


TOPIC_NAME = "ingest.events"


@dataclass
class WriterState:
    batches_ok: int = 0
    batches_error: int = 0
    rows_persisted: int = 0
    retries_total: int = 0
    last_batch_size: int = 0
    last_error: str = ""
    insert_latency_sum_seconds: float = 0.0
    insert_latency_count: int = 0
    consumer_lag: int = 0
    rows_per_client: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    lock: Lock = field(default_factory=Lock)

    def record_success(self, rows: list[dict[str, Any]], latency_seconds: float) -> None:
        with self.lock:
            batch_size = len(rows)
            self.batches_ok += 1
            self.rows_persisted += batch_size
            self.last_batch_size = batch_size
            self.insert_latency_sum_seconds += latency_seconds
            self.insert_latency_count += 1
            self.last_error = ""
            for row in rows:
                client_name = str(row.get("client_name", "unknown"))
                self.rows_per_client[client_name] += 1

    def record_error(self, message: str) -> None:
        with self.lock:
            self.batches_error += 1
            self.last_error = message

    def render_metrics(self) -> bytes:
        with self.lock:
            payload = (
                "# HELP writer_up Process liveness marker\n"
                "# TYPE writer_up gauge\n"
                "writer_up 1\n"
                "# HELP writer_batches_total Total batches sent by outcome\n"
                "# TYPE writer_batches_total counter\n"
                f'writer_batches_total{{status="ok"}} {self.batches_ok}\n'
                f'writer_batches_total{{status="error"}} {self.batches_error}\n'
                "# HELP writer_rows_persisted_total Total rows accepted by sink\n"
                "# TYPE writer_rows_persisted_total counter\n"
                f"writer_rows_persisted_total {self.rows_persisted}\n"
                "# HELP writer_insert_latency_seconds Mean sink request latency\n"
                "# TYPE writer_insert_latency_seconds gauge\n"
                f"writer_insert_latency_seconds {safe_div(self.insert_latency_sum_seconds, self.insert_latency_count):.9f}\n"
                "# HELP writer_retries_total Total writer retries\n"
                "# TYPE writer_retries_total counter\n"
                f"writer_retries_total {self.retries_total}\n"
                "# HELP writer_batch_size Last successful batch size\n"
                "# TYPE writer_batch_size gauge\n"
                f"writer_batch_size {self.last_batch_size}\n"
                "# HELP writer_consumer_lag Estimated consumer lag\n"
                "# TYPE writer_consumer_lag gauge\n"
                f"writer_consumer_lag {self.consumer_lag}\n"
                "# HELP writer_rows_per_client_total Total rows accepted by sink by client\n"
                "# TYPE writer_rows_per_client_total counter\n"
            )
            for client_name, count in sorted(self.rows_per_client.items()):
                payload += (
                    'writer_rows_per_client_total'
                    f'{{client_name="{client_name.replace("\\", "\\\\").replace(chr(34), "\\\"")}"}} {count}\n'
                )
        return payload.encode("utf-8")


STATE = WriterState()


def safe_div(numerator: float | int, denominator: float | int) -> float:
    if denominator == 0:
        return 0.0
    return numerator / denominator


class MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/healthz":
            body = b"ok\n"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path != "/metrics":
            self.send_response(404)
            self.end_headers()
            return
        payload = STATE.render_metrics()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def run_metrics_server(port: int) -> None:
    server = ThreadingHTTPServer(("0.0.0.0", port), MetricsHandler)
    server.serve_forever()


def http_json(method: str, url: str, payload: Any | None, headers: dict[str, str], timeout_seconds: float) -> Any:
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    req = request.Request(url, method=method, data=data, headers=headers)
    with request.urlopen(req, timeout=timeout_seconds) as response:
        body = response.read()
        if not body:
            return None
        return json.loads(body.decode("utf-8"))


def create_consumer(pandaproxy_url: str, group_name: str, timeout_seconds: float) -> str:
    base_url = f"{pandaproxy_url}/consumers/{group_name}"
    payload = {
        "name": f"writer-{uuid.uuid4().hex[:8]}",
        "format": "json",
        "auto.offset.reset": "earliest",
    }
    parsed = http_json(
        "POST",
        base_url,
        payload,
        {
            "Content-Type": "application/vnd.kafka.v2+json",
            "Accept": "application/vnd.kafka.v2+json",
        },
        timeout_seconds,
    )
    if not isinstance(parsed, dict) or "base_uri" not in parsed:
        raise RuntimeError("failed to create consumer")
    return str(parsed["base_uri"])


def subscribe_consumer(base_uri: str, timeout_seconds: float) -> None:
    http_json(
        "POST",
        f"{base_uri}/subscription",
        {"topics": [TOPIC_NAME]},
        {
            "Content-Type": "application/vnd.kafka.v2+json",
            "Accept": "application/vnd.kafka.v2+json",
        },
        timeout_seconds,
    )


def fetch_records(base_uri: str, timeout_seconds: float) -> list[dict[str, Any]]:
    req = request.Request(
        f"{base_uri}/records?timeout=1000&max_bytes=1048576",
        method="GET",
        headers={"Accept": "application/vnd.kafka.json.v2+json"},
    )
    with request.urlopen(req, timeout=timeout_seconds) as response:
        body = response.read()
        if not body:
            return []
        parsed = json.loads(body.decode("utf-8"))
        if not isinstance(parsed, list):
            return []
        return parsed


def post_rows(sink_url: str, rows: list[dict[str, Any]], timeout_seconds: float) -> tuple[bool, str]:
    body = {"rows": rows}
    try:
        parsed = http_json(
            "POST",
            sink_url,
            body,
            {"Content-Type": "application/json", "Accept": "application/json"},
            timeout_seconds,
        )
        if not isinstance(parsed, dict) or parsed.get("status") != "ok":
            return False, "sink_error"
        return True, ""
    except error.HTTPError as exc:
        return False, f"http_{exc.code}"
    except error.URLError as exc:
        return False, f"url_error:{exc.reason}"
    except TimeoutError:
        return False, "timeout"
    except json.JSONDecodeError:
        return False, "invalid_json_response"


def extract_rows(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for record in records:
        value = record.get("value")
        if isinstance(value, dict):
            rows.append(value)
    return rows


def run_consumer_loop(pandaproxy_url: str, sink_url: str, group_name: str, timeout_seconds: float, idle_sleep_seconds: float) -> None:
    while True:
        try:
            base_uri = create_consumer(pandaproxy_url, group_name, timeout_seconds)
            subscribe_consumer(base_uri, timeout_seconds)
            print(f"writer consumer ready base_uri={base_uri}")
            while True:
                records = fetch_records(base_uri, timeout_seconds)
                rows = extract_rows(records)
                if not rows:
                    time.sleep(idle_sleep_seconds)
                    continue
                started_at = time.perf_counter()
                ok, message = post_rows(sink_url, rows, timeout_seconds)
                latency = time.perf_counter() - started_at
                if ok:
                    STATE.record_success(rows, latency)
                    print(f"writer batch ok size={len(rows)}")
                else:
                    STATE.record_error(message)
                    print(f"writer batch error error={message}")
                    time.sleep(idle_sleep_seconds)
        except Exception as exc:  # noqa: BLE001
            STATE.record_error(str(exc))
            print(f"writer consumer error error={exc}")
            time.sleep(idle_sleep_seconds)


def main() -> None:
    metrics_port = int(os.getenv("METRICS_PORT", "9102"))
    sink_url = os.getenv("SINK_URL", "http://localhost:8123/insert")
    pandaproxy_url = os.getenv("PANDAPROXY_URL", "http://localhost:8082")
    consumer_group = os.getenv("WRITER_CONSUMER_GROUP", "writer-group")
    request_timeout_seconds = float(os.getenv("WRITER_REQUEST_TIMEOUT_SEC", "5.0"))
    idle_sleep_seconds = float(os.getenv("WRITER_IDLE_SLEEP_SEC", "1.0"))

    Thread(target=run_metrics_server, args=(metrics_port,), daemon=True).start()

    print("writer starting")
    print(f"metrics=0.0.0.0:{metrics_port}")
    print(f"pandaproxy={pandaproxy_url}")
    print(f"sink_url={sink_url}")
    print(f"consumer_group={consumer_group}")

    run_consumer_loop(
        pandaproxy_url=pandaproxy_url,
        sink_url=sink_url,
        group_name=consumer_group,
        timeout_seconds=request_timeout_seconds,
        idle_sleep_seconds=idle_sleep_seconds,
    )


if __name__ == "__main__":
    main()
