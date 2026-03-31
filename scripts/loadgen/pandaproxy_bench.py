"""Direct Pandaproxy benchmark for local throughput isolation."""

from __future__ import annotations

import argparse
import http.client
import json
import time
from dataclasses import dataclass
from threading import Event, Lock, Thread
from urllib import parse


TOPIC_NAME = "ingest.events"


@dataclass
class BenchResult:
    sent: int
    ok: int
    errors: int
    latency_sum_seconds: float
    latency_count: int


class BenchStats:
    def __init__(self) -> None:
        self.sent = 0
        self.ok = 0
        self.errors = 0
        self.latency_sum_seconds = 0.0
        self.latency_count = 0
        self.lock = Lock()

    def record_attempt(self) -> None:
        with self.lock:
            self.sent += 1

    def record_success(self, latency_seconds: float) -> None:
        with self.lock:
            self.ok += 1
            self.latency_sum_seconds += latency_seconds
            self.latency_count += 1

    def record_error(self) -> None:
        with self.lock:
            self.errors += 1

    def snapshot(self) -> BenchResult:
        with self.lock:
            return BenchResult(
                sent=self.sent,
                ok=self.ok,
                errors=self.errors,
                latency_sum_seconds=self.latency_sum_seconds,
                latency_count=self.latency_count,
            )


class PersistentPandaproxySender:
    def __init__(self, pandaproxy_url: str, timeout_seconds: float) -> None:
        parsed = parse.urlsplit(pandaproxy_url)
        if parsed.scheme not in ("http", ""):
            raise SystemExit("pandaproxy-url must use http")
        self.host = parsed.hostname or "localhost"
        self.port = parsed.port or 80
        self.base_path = parsed.path.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.connection: http.client.HTTPConnection | None = None

    def _get_connection(self) -> http.client.HTTPConnection:
        if self.connection is None:
            self.connection = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout_seconds)
        return self.connection

    def reset(self) -> None:
        if self.connection is not None:
            try:
                self.connection.close()
            except OSError:
                pass
        self.connection = None

    def send(self, key: str, value: dict[str, int | str]) -> tuple[bool, str]:
        path = f"{self.base_path}/topics/{TOPIC_NAME}" if self.base_path else f"/topics/{TOPIC_NAME}"
        body = json.dumps({"records": [{"key": key, "value": value}]}).encode("utf-8")
        headers = {
            "Content-Type": "application/vnd.kafka.json.v2+json",
            "Accept": "application/vnd.kafka.v2+json",
            "Connection": "keep-alive",
        }
        try:
            connection = self._get_connection()
            connection.request("POST", path, body=body, headers=headers)
            response = connection.getresponse()
            raw_body = response.read()
            if response.status not in (200, 202):
                self.reset()
                return False, f"http_{response.status}"
            parsed = json.loads(raw_body.decode("utf-8"))
            offsets = parsed.get("offsets", [])
            if not isinstance(offsets, list):
                self.reset()
                return False, "invalid_broker_response"
            if any(not isinstance(item, dict) or item.get("error_code") is not None for item in offsets):
                return False, "broker_offset_error"
            return True, ""
        except (OSError, TimeoutError, http.client.HTTPException, json.JSONDecodeError):
            self.reset()
            return False, "transport_error"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Direct Pandaproxy benchmark")
    parser.add_argument("--pandaproxy-url", default="http://localhost:8082", help="Pandaproxy base URL")
    parser.add_argument("--client-name-prefix", default="pp", help="Key/value client prefix")
    parser.add_argument("--parallel-clients", type=int, default=1, help="Number of concurrent benchmark workers")
    parser.add_argument("--total-rate", type=int, default=0, help="Total target request rate across all workers")
    parser.add_argument("--max-speed", action="store_true", help="Send as fast as possible")
    parser.add_argument("--total-messages", type=int, default=10000, help="Successful messages to send per worker; 0 means run forever")
    parser.add_argument("--request-timeout-sec", type=float, default=5.0, help="HTTP request timeout")
    parser.add_argument("--progress-interval-seconds", type=float, default=2.0, help="Progress print interval")
    parser.add_argument("--log-every", type=int, default=1000, help="Per-worker success progress interval; 0 disables")
    return parser.parse_args()


def build_client_names(prefix: str, parallel_clients: int) -> list[str]:
    if parallel_clients == 1:
        return [prefix]
    width = len(str(parallel_clients))
    return [f"{prefix}{index:0{width}d}" for index in range(1, parallel_clients + 1)]


def build_intervals(parallel_clients: int, total_rate: int, max_speed: bool) -> list[float]:
    if max_speed:
        return [0.0 for _ in range(parallel_clients)]
    if total_rate <= 0:
        raise SystemExit("use --max-speed or provide positive --total-rate")
    base_rate = total_rate // parallel_clients
    remainder = total_rate % parallel_clients
    per_client_rates = [base_rate + (1 if index < remainder else 0) for index in range(parallel_clients)]
    if any(rate <= 0 for rate in per_client_rates):
        raise SystemExit("total-rate is too low for the requested parallel client count")
    return [1.0 / rate for rate in per_client_rates]


def worker_loop(
    worker_index: int,
    client_name: str,
    interval: float,
    args: argparse.Namespace,
    stats: BenchStats,
    stop_event: Event,
) -> None:
    sender = PersistentPandaproxySender(args.pandaproxy_url, args.request_timeout_sec)
    seq_no = 1
    ok_count = 0
    next_send_at = time.perf_counter()
    print(f"pandaproxy worker #{worker_index} started client_name={client_name}")
    while not stop_event.is_set():
        if interval > 0:
            sleep_for = next_send_at - time.perf_counter()
            if sleep_for > 0 and stop_event.wait(sleep_for):
                break
        payload = {
            "client_name": client_name,
            "seq_no": seq_no,
            "cur_id": seq_no % 1000,
            "value": seq_no % 100,
            "received_at": "2026-01-01T00:00:00Z",
            "ingest_node_id": "pandaproxy-bench",
        }
        started_at = time.perf_counter()
        stats.record_attempt()
        ok, detail = sender.send(client_name, payload)
        latency = time.perf_counter() - started_at
        if ok:
            ok_count += 1
            seq_no += 1
            stats.record_success(latency)
            if args.log_every and ok_count % args.log_every == 0:
                print(f"progress worker={client_name} ok={ok_count} last_seq_no={seq_no - 1}")
        else:
            stats.record_error()
            print(f"error worker={client_name} seq_no={seq_no} detail={detail}")
        if args.total_messages and ok_count >= args.total_messages:
            break
        if interval > 0:
            next_send_at += interval


def print_progress(elapsed_seconds: float, before: BenchResult, after: BenchResult) -> None:
    sent_delta = after.sent - before.sent
    ok_delta = after.ok - before.ok
    error_delta = after.errors - before.errors
    inflight_now = after.sent - after.ok - after.errors
    ack_rate = 0.0 if elapsed_seconds <= 0 else ok_delta / elapsed_seconds
    error_ratio = 0.0 if sent_delta <= 0 else error_delta / sent_delta
    latency_sum_delta = after.latency_sum_seconds - before.latency_sum_seconds
    latency_count_delta = after.latency_count - before.latency_count
    avg_latency = 0.0 if latency_count_delta <= 0 else latency_sum_delta / latency_count_delta
    print(
        "pandaproxy bench progress "
        f"elapsed={elapsed_seconds:.1f}s "
        f"inflight={inflight_now} "
        f"ack_rate={ack_rate:.2f} "
        f"avg_latency={avg_latency:.4f} "
        f"error_ratio={error_ratio:.4f}"
    )


def main() -> None:
    args = parse_args()
    if args.parallel_clients <= 0:
        raise SystemExit("parallel-clients must be positive")
    if args.total_rate < 0:
        raise SystemExit("total-rate must be zero or positive")
    if args.max_speed and args.total_rate > 0:
        raise SystemExit("total-rate cannot be combined with --max-speed")
    if args.total_messages < 0:
        raise SystemExit("total-messages must be zero or positive")
    if args.progress_interval_seconds <= 0:
        raise SystemExit("progress-interval-seconds must be positive")

    client_names = build_client_names(args.client_name_prefix, args.parallel_clients)
    intervals = build_intervals(args.parallel_clients, args.total_rate, args.max_speed)
    stats = BenchStats()
    stop_event = Event()
    workers: list[Thread] = []

    print("pandaproxy bench starting")
    print(f"pandaproxy_url={args.pandaproxy_url}")
    print(f"parallel_clients={args.parallel_clients}")
    print(f"total_rate={args.total_rate}")
    print(f"max_speed={args.max_speed}")
    print(f"total_messages={args.total_messages}")

    for index, client_name in enumerate(client_names, start=1):
        thread = Thread(
            target=worker_loop,
            args=(index, client_name, intervals[index - 1], args, stats, stop_event),
            daemon=False,
        )
        thread.start()
        workers.append(thread)

    started_at = time.perf_counter()
    baseline = stats.snapshot()
    while any(thread.is_alive() for thread in workers):
        time.sleep(args.progress_interval_seconds)
        current = stats.snapshot()
        print_progress(time.perf_counter() - started_at, baseline, current)

    stop_event.set()
    for thread in workers:
        thread.join()

    finished = stats.snapshot()
    total_elapsed = time.perf_counter() - started_at
    print_progress(total_elapsed, baseline, finished)
    print(
        "pandaproxy bench result "
        f"elapsed={total_elapsed:.2f}s "
        f"sent={finished.sent - baseline.sent} "
        f"ok={finished.ok - baseline.ok} "
        f"errors={finished.errors - baseline.errors}"
    )


if __name__ == "__main__":
    main()
