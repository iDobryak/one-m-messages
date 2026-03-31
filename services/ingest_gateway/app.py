"""Async HTTP ingest gateway for the local MVP path."""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from threading import Lock
from typing import Any
from urllib import error
from urllib import parse


TOPIC_NAME = "ingest.events"


@dataclass
class ClientRecord:
    client_name: str
    token: str
    enabled: bool
    allow_dynamic_client_name: bool = False


@dataclass
class IngestState:
    accepted_total: int = 0
    rejected_total: int = 0
    publish_latency_sum_seconds: float = 0.0
    publish_latency_count: int = 0
    ack_latency_sum_seconds: float = 0.0
    ack_latency_count: int = 0
    invalid_by_reason: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    accepted_by_client: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    last_seq_no_by_client: dict[str, int] = field(default_factory=dict)
    open_requests: int = 0
    publish_queue_depth: int = 0
    publish_batch_size_last: int = 0
    publish_batches_total: int = 0
    lock: Lock = field(default_factory=Lock)

    def begin_request(self) -> None:
        with self.lock:
            self.open_requests += 1

    def end_request(self) -> None:
        with self.lock:
            self.open_requests -= 1

    def record_reject(self, reason: str) -> None:
        with self.lock:
            self.rejected_total += 1
            self.invalid_by_reason[reason] += 1

    def record_accept(self, client_name: str, seq_no: int, publish_latency: float, ack_latency: float) -> None:
        with self.lock:
            self.accepted_total += 1
            self.accepted_by_client[client_name] += 1
            self.last_seq_no_by_client[client_name] = seq_no
            self.publish_latency_sum_seconds += publish_latency
            self.publish_latency_count += 1
            self.ack_latency_sum_seconds += ack_latency
            self.ack_latency_count += 1

    def set_publish_queue_depth(self, depth: int) -> None:
        with self.lock:
            self.publish_queue_depth = depth

    def record_publish_batch(self, batch_size: int) -> None:
        with self.lock:
            self.publish_batch_size_last = batch_size
            self.publish_batches_total += 1

    def validate_seq_no(self, client_name: str, seq_no: int) -> bool:
        with self.lock:
            last = self.last_seq_no_by_client.get(client_name)
        if last is None:
            return True
        return seq_no > last

    def get_last_seq_no(self, client_name: str) -> int | None:
        with self.lock:
            return self.last_seq_no_by_client.get(client_name)

    def render_metrics(self) -> bytes:
        with self.lock:
            lines = [
                "# HELP ingest_gateway_up Process liveness marker",
                "# TYPE ingest_gateway_up gauge",
                "ingest_gateway_up 1",
                "# HELP ingest_messages_total Total ingest messages by status and client",
                "# TYPE ingest_messages_total counter",
                f'ingest_messages_total{{status="accepted",client_name="all"}} {self.accepted_total}',
                f'ingest_messages_total{{status="rejected",client_name="all"}} {self.rejected_total}',
                "# HELP ingest_ack_latency_seconds Mean ack latency",
                "# TYPE ingest_ack_latency_seconds gauge",
                f"ingest_ack_latency_seconds {safe_div(self.ack_latency_sum_seconds, self.ack_latency_count):.9f}",
                "# HELP ingest_publish_latency_seconds Mean broker publish latency",
                "# TYPE ingest_publish_latency_seconds gauge",
                (
                    "ingest_publish_latency_seconds "
                    f"{safe_div(self.publish_latency_sum_seconds, self.publish_latency_count):.9f}"
                ),
                "# HELP ingest_open_streams Current open ingest requests",
                "# TYPE ingest_open_streams gauge",
                f"ingest_open_streams {self.open_requests}",
                "# HELP ingest_publish_queue_depth Pending messages waiting for broker publish",
                "# TYPE ingest_publish_queue_depth gauge",
                f"ingest_publish_queue_depth {self.publish_queue_depth}",
                "# HELP ingest_publish_batch_size Last publish batch size sent to broker",
                "# TYPE ingest_publish_batch_size gauge",
                f"ingest_publish_batch_size {self.publish_batch_size_last}",
                "# HELP ingest_publish_batches_total Total publish batches sent to broker",
                "# TYPE ingest_publish_batches_total counter",
                f"ingest_publish_batches_total {self.publish_batches_total}",
                "# HELP ingest_validation_failures_total Total rejected requests by reason",
                "# TYPE ingest_validation_failures_total counter",
            ]
            for reason, count in sorted(self.invalid_by_reason.items()):
                lines.append(
                    f'ingest_validation_failures_total{{reason="{escape_label(reason)}"}} {count}'
                )
            for client_name, count in sorted(self.accepted_by_client.items()):
                lines.append(
                    'ingest_messages_total'
                    f'{{status="accepted",client_name="{escape_label(client_name)}"}} {count}'
                )
        return ("\n".join(lines) + "\n").encode("utf-8")


STATE = IngestState()
CLIENTS_BY_TOKEN: dict[str, ClientRecord] = {}
PUBLISHER_POOL: "PandaproxyPublisherPool | None" = None


def safe_div(numerator: float | int, denominator: float | int) -> float:
    if denominator == 0:
        return 0.0
    return numerator / denominator


def escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def parse_clients_config(path: str) -> dict[str, ClientRecord]:
    token = ""
    client_name = ""
    enabled = True
    allow_dynamic_client_name = False
    records: dict[str, ClientRecord] = {}
    with open(path, "r", encoding="utf-8") as fh:
        for raw_line in fh:
            line = raw_line.strip()
            if not line or line.startswith("#") or line == "clients:":
                continue
            if line.startswith("- "):
                if token and client_name:
                    records[token] = ClientRecord(
                        client_name=client_name,
                        token=token,
                        enabled=enabled,
                        allow_dynamic_client_name=allow_dynamic_client_name,
                    )
                token = ""
                client_name = ""
                enabled = True
                allow_dynamic_client_name = False
                line = line[2:]
                if not line:
                    continue
            if ":" not in line:
                continue
            key, value = line.split(":", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key == "client_name":
                client_name = value
            elif key == "token":
                token = value
            elif key == "enabled":
                enabled = value.lower() == "true"
            elif key == "allow_dynamic_client_name":
                allow_dynamic_client_name = value.lower() == "true"
    if token and client_name:
        records[token] = ClientRecord(
            client_name=client_name,
            token=token,
            enabled=enabled,
            allow_dynamic_client_name=allow_dynamic_client_name,
        )
    return records


def extract_token(headers: dict[str, str]) -> str:
    bearer = headers.get("authorization", "")
    if bearer.startswith("Bearer "):
        return bearer[len("Bearer ") :]
    return headers.get("x-client-token", "")


def resolve_client_name(client: ClientRecord, headers: dict[str, str]) -> tuple[str | None, str | None]:
    if client.allow_dynamic_client_name:
        dynamic_name = headers.get("x-client-name", "").strip()
        if not dynamic_name:
            return None, "missing_client_name_header"
        if len(dynamic_name) > 10:
            return None, "invalid_client_name"
        return dynamic_name, None
    return client.client_name, None


def validate_payload(payload: Any) -> tuple[dict[str, Any] | None, str | None]:
    if not isinstance(payload, dict):
        return None, "payload_not_object"
    for field_name in ("seq_no", "cur_id", "value"):
        if field_name not in payload:
            return None, "missing_fields"
        if not isinstance(payload[field_name], int):
            return None, f"invalid_{field_name}"
    if payload["seq_no"] < 0:
        return None, "invalid_seq_no"
    return payload, None


@dataclass
class PublishRequest:
    client_name: str
    event: dict[str, Any]
    future: asyncio.Future[tuple[bool, str]]


class PandaproxyConnection:
    def __init__(self, pandaproxy_url: str, timeout_seconds: float) -> None:
        parsed = parse.urlsplit(pandaproxy_url)
        if parsed.scheme not in ("http", ""):
            raise RuntimeError("pandaproxy_url must use http")
        self.host = parsed.hostname or "localhost"
        self.port = parsed.port or 80
        self.base_path = parsed.path.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.connection: http.client.HTTPConnection | None = None

    def _get_connection(self) -> http.client.HTTPConnection:
        if self.connection is None:
            connection = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout_seconds)
            connection.connect()
            self.connection = connection
        return self.connection

    def reset(self) -> None:
        if self.connection is not None:
            try:
                self.connection.close()
            except OSError:
                pass
        self.connection = None

    def publish_batch(self, batch: list[PublishRequest]) -> list[tuple[bool, str]]:
        if not batch:
            return []

        produce_path = f"{self.base_path}/topics/{TOPIC_NAME}" if self.base_path else f"/topics/{TOPIC_NAME}"
        body = json.dumps(
            {
                "records": [
                    {
                        "key": item.client_name,
                        "value": item.event,
                    }
                    for item in batch
                ]
            }
        ).encode("utf-8")
        headers = {
            "Content-Type": "application/vnd.kafka.json.v2+json",
            "Accept": "application/vnd.kafka.v2+json",
            "Connection": "keep-alive",
        }

        try:
            connection = self._get_connection()
            connection.request("POST", produce_path, body=body, headers=headers)
            response = connection.getresponse()
            response_body = response.read()
            if response.status not in (200, 202):
                self.reset()
                return [(False, f"http_{response.status}") for _ in batch]
            parsed = json.loads(response_body.decode("utf-8"))
            offsets = parsed.get("offsets", [])
            if not isinstance(offsets, list):
                return [(False, "invalid_broker_response") for _ in batch]
            if not offsets:
                return [(True, "") for _ in batch]
            if any(not isinstance(offset, dict) for offset in offsets):
                return [(False, "invalid_broker_response") for _ in batch]
            if any(offset.get("error_code") is not None for offset in offsets):
                return [(False, "broker_offset_error") for _ in batch]
            return [(True, "") for _ in batch]
        except error.HTTPError as exc:
            self.reset()
            return [(False, f"http_{exc.code}") for _ in batch]
        except error.URLError as exc:
            self.reset()
            return [(False, f"url_error:{exc.reason}") for _ in batch]
        except (http.client.HTTPException, ConnectionError, OSError):
            self.reset()
            return [(False, "connection_error") for _ in batch]
        except TimeoutError:
            self.reset()
            return [(False, "timeout") for _ in batch]
        except json.JSONDecodeError:
            self.reset()
            return [(False, "invalid_broker_response") for _ in batch]


class PandaproxyPublisherPool:
    def __init__(
        self,
        pandaproxy_url: str,
        timeout_seconds: float,
        worker_count: int,
        max_batch_size: int,
        max_batch_wait_ms: int,
    ) -> None:
        self.pandaproxy_url = pandaproxy_url
        self.timeout_seconds = timeout_seconds
        self.worker_count = max(1, worker_count)
        self.max_batch_size = max(1, max_batch_size)
        self.max_batch_wait_ms = max(0, max_batch_wait_ms)
        self.queue: asyncio.Queue[PublishRequest] = asyncio.Queue()
        self.tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        for worker_index in range(self.worker_count):
            task = asyncio.create_task(self._worker(worker_index), name=f"pandaproxy-publisher-{worker_index}")
            self.tasks.append(task)

    async def publish(self, client_name: str, event: dict[str, Any]) -> tuple[bool, str]:
        loop = asyncio.get_running_loop()
        future: asyncio.Future[tuple[bool, str]] = loop.create_future()
        await self.queue.put(PublishRequest(client_name=client_name, event=event, future=future))
        STATE.set_publish_queue_depth(self.queue.qsize())
        return await future

    async def _worker(self, _worker_index: int) -> None:
        connection = PandaproxyConnection(self.pandaproxy_url, self.timeout_seconds)
        try:
            while True:
                first = await self.queue.get()
                batch = [first]
                deadline = time.perf_counter() + (self.max_batch_wait_ms / 1000.0)
                while len(batch) < self.max_batch_size:
                    remaining = deadline - time.perf_counter()
                    if remaining <= 0:
                        break
                    try:
                        item = await asyncio.wait_for(self.queue.get(), timeout=remaining)
                    except TimeoutError:
                        break
                    batch.append(item)

                STATE.set_publish_queue_depth(self.queue.qsize())
                STATE.record_publish_batch(len(batch))
                results = await asyncio.to_thread(connection.publish_batch, batch)
                if len(results) != len(batch):
                    results = [(False, "publish_result_count_mismatch") for _ in batch]

                for item, result in zip(batch, results):
                    if not item.future.done():
                        item.future.set_result(result)
                    self.queue.task_done()
        finally:
            connection.reset()


async def publish_to_broker(client_name: str, event: dict[str, Any]) -> tuple[bool, str]:
    if PUBLISHER_POOL is None:
        return False, "publisher_not_initialized"
    return await PUBLISHER_POOL.publish(client_name, event)


def build_response(status_code: int, reason: str, body: bytes, content_type: str, keep_alive: bool) -> bytes:
    connection_value = "keep-alive" if keep_alive else "close"
    headers = [
        f"HTTP/1.1 {status_code} {reason}",
        f"Content-Type: {content_type}",
        f"Content-Length: {len(body)}",
        f"Connection: {connection_value}",
        "",
        "",
    ]
    return "\r\n".join(headers).encode("utf-8") + body


def json_response(status_code: int, payload: dict[str, Any], keep_alive: bool) -> bytes:
    reason = {
        200: "OK",
        400: "Bad Request",
        401: "Unauthorized",
        404: "Not Found",
        409: "Conflict",
        503: "Service Unavailable",
    }.get(status_code, "OK")
    body = json.dumps(payload).encode("utf-8")
    return build_response(status_code, reason, body, "application/json", keep_alive)


def text_response(status_code: int, text: bytes, keep_alive: bool, content_type: str = "text/plain") -> bytes:
    reason = {
        200: "OK",
        404: "Not Found",
    }.get(status_code, "OK")
    return build_response(status_code, reason, text, content_type, keep_alive)


async def process_request(method: str, path: str, headers: dict[str, str], body: bytes, keep_alive: bool) -> bytes:
    if method == "GET" and path == "/healthz":
        return text_response(200, b"ok\n", keep_alive)
    if method == "GET" and path == "/metrics":
        return text_response(200, STATE.render_metrics(), keep_alive, "text/plain; version=0.0.4")
    if method != "POST" or path != "/ingest":
        return text_response(404, b"not found\n", keep_alive)

    STATE.begin_request()
    started_at = time.perf_counter()
    try:
        token = extract_token(headers)
        client = CLIENTS_BY_TOKEN.get(token)
        if client is None or not client.enabled:
            STATE.record_reject("auth_failed")
            return json_response(401, {"status": "error", "error_code": "AUTH_FAILED"}, keep_alive)

        resolved_client_name, client_name_error = resolve_client_name(client, headers)
        if client_name_error is not None or resolved_client_name is None:
            STATE.record_reject(client_name_error or "invalid_client_name")
            return json_response(400, {"status": "error", "error_code": "INVALID_CLIENT_NAME"}, keep_alive)

        try:
            payload = json.loads(body.decode("utf-8"))
        except json.JSONDecodeError:
            STATE.record_reject("invalid_json")
            return json_response(400, {"status": "error", "error_code": "INVALID_PAYLOAD"}, keep_alive)

        validated, reason = validate_payload(payload)
        if reason is not None or validated is None:
            STATE.record_reject(reason or "invalid_payload")
            return json_response(400, {"status": "error", "error_code": "INVALID_PAYLOAD"}, keep_alive)

        seq_no = int(validated["seq_no"])
        if not STATE.validate_seq_no(resolved_client_name, seq_no):
            STATE.record_reject("out_of_order_seq")
            last_seq_no = STATE.get_last_seq_no(resolved_client_name)
            next_seq_no = 1 if last_seq_no is None else last_seq_no + 1
            return json_response(
                409,
                {
                    "status": "error",
                    "error_code": "OUT_OF_ORDER_SEQ",
                    "last_seq_no": last_seq_no,
                    "next_seq_no": next_seq_no,
                },
                keep_alive,
            )

        event = {
            "client_name": resolved_client_name,
            "seq_no": seq_no,
            "cur_id": int(validated["cur_id"]),
            "value": int(validated["value"]),
            "received_at": datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z"),
            "ingest_node_id": os.getenv("INGEST_NODE_ID", "ing-local-01"),
        }
        publish_started_at = time.perf_counter()
        ok, message = await publish_to_broker(
            client_name=resolved_client_name,
            event=event,
        )
        publish_latency = time.perf_counter() - publish_started_at
        if not ok:
            STATE.record_reject("broker_unavailable")
            return json_response(
                503,
                {"status": "error", "error_code": "BROKER_UNAVAILABLE", "detail": message},
                keep_alive,
            )

        ack_latency = time.perf_counter() - started_at
        STATE.record_accept(resolved_client_name, seq_no, publish_latency, ack_latency)
        return json_response(
            200,
            {"status": "ok", "seq_no": seq_no, "server_time": event["received_at"]},
            keep_alive,
        )
    finally:
        STATE.end_request()


async def handle_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    while True:
        try:
            request_line = await reader.readline()
            if not request_line:
                break
            request_line = request_line.decode("utf-8").strip()
            if not request_line:
                continue
            parts = request_line.split()
            if len(parts) != 3:
                writer.write(text_response(400, b"bad request\n", False))
                await writer.drain()
                break
            method, target, _version = parts
            path = target.split("?", 1)[0]

            headers: dict[str, str] = {}
            while True:
                line = await reader.readline()
                if not line or line in (b"\r\n", b"\n"):
                    break
                decoded = line.decode("utf-8").strip()
                if ":" in decoded:
                    key, value = decoded.split(":", 1)
                    headers[key.strip().lower()] = value.strip()

            content_length = int(headers.get("content-length", "0"))
            body = await reader.readexactly(content_length) if content_length > 0 else b""
            keep_alive = headers.get("connection", "").lower() != "close"
            response = await process_request(method, path, headers, body, keep_alive)
            writer.write(response)
            await writer.drain()
            if not keep_alive:
                break
        except asyncio.IncompleteReadError:
            break
        except Exception:
            writer.write(text_response(500, b"internal error\n", False))
            await writer.drain()
            break

    writer.close()
    await writer.wait_closed()


async def main() -> None:
    host = os.getenv("INGEST_HOST", "0.0.0.0")
    port = int(os.getenv("INGEST_PORT", "8080"))
    clients_config = os.getenv("CLIENTS_CONFIG_PATH", "configs/clients.example.yaml")
    pandaproxy_url = os.getenv("PANDAPROXY_URL", "http://localhost:8082")
    request_timeout_seconds = float(os.getenv("BROKER_REQUEST_TIMEOUT_SEC", "5.0"))
    publish_workers = int(os.getenv("INGEST_PUBLISH_WORKERS", "4"))
    publish_batch_size = int(os.getenv("INGEST_PUBLISH_BATCH_SIZE", "32"))
    publish_batch_wait_ms = int(os.getenv("INGEST_PUBLISH_BATCH_WAIT_MS", "2"))
    global CLIENTS_BY_TOKEN
    global PUBLISHER_POOL
    CLIENTS_BY_TOKEN = parse_clients_config(clients_config)
    PUBLISHER_POOL = PandaproxyPublisherPool(
        pandaproxy_url=pandaproxy_url,
        timeout_seconds=request_timeout_seconds,
        worker_count=publish_workers,
        max_batch_size=publish_batch_size,
        max_batch_wait_ms=publish_batch_wait_ms,
    )
    await PUBLISHER_POOL.start()

    server = await asyncio.start_server(handle_connection, host, port)
    print("ingest-gateway starting")
    print(f"listen={host}:{port}")
    print(f"pandaproxy={pandaproxy_url}")
    print(f"clients_config={clients_config}")
    print(f"loaded_clients={len(CLIENTS_BY_TOKEN)}")
    print(f"publish_workers={publish_workers}")
    print(f"publish_batch_size={publish_batch_size}")
    print(f"publish_batch_wait_ms={publish_batch_wait_ms}")
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
