"""HTTP load-generating client for the local MVP path."""

from __future__ import annotations

import argparse
import http.client
import json
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Lock, Thread
from typing import Any
from urllib import error, parse


class ClientMetrics:
    def __init__(self) -> None:
        self.sent_attempts = 0
        self.acks = 0
        self.errors = 0
        self.ack_latency_sum_seconds = 0.0
        self.ack_latency_count = 0
        self.client_group = "unknown"
        self.parallel_clients = 1
        self.lock = Lock()

    def configure(self, client_group: str, parallel_clients: int) -> None:
        with self.lock:
            self.client_group = client_group
            self.parallel_clients = parallel_clients

    def record_attempt(self) -> None:
        with self.lock:
            self.sent_attempts += 1

    def record_ack(self, latency_seconds: float) -> None:
        with self.lock:
            self.acks += 1
            self.ack_latency_sum_seconds += latency_seconds
            self.ack_latency_count += 1

    def record_error(self) -> None:
        with self.lock:
            self.errors += 1

    def render(self) -> bytes:
        with self.lock:
            avg_latency = 0.0 if self.ack_latency_count == 0 else self.ack_latency_sum_seconds / self.ack_latency_count
            payload = (
                "# HELP test_client_up Process liveness marker\n"
                "# TYPE test_client_up gauge\n"
                "test_client_up 1\n"
                "# HELP test_client_parallel_clients Number of logical clients in this process\n"
                "# TYPE test_client_parallel_clients gauge\n"
                f'test_client_parallel_clients{{client_group="{self.client_group}"}} {self.parallel_clients}\n'
                "# HELP test_client_sent_attempts_total Total attempted sends\n"
                "# TYPE test_client_sent_attempts_total counter\n"
                f'test_client_sent_attempts_total{{client_group="{self.client_group}"}} {self.sent_attempts}\n'
                "# HELP test_client_acks_total Total successful acknowledgements\n"
                "# TYPE test_client_acks_total counter\n"
                f'test_client_acks_total{{client_group="{self.client_group}"}} {self.acks}\n'
                "# HELP test_client_errors_total Total client-side send errors\n"
                "# TYPE test_client_errors_total counter\n"
                f'test_client_errors_total{{client_group="{self.client_group}"}} {self.errors}\n'
                "# HELP test_client_ack_latency_seconds Mean acknowledgement latency\n"
                "# TYPE test_client_ack_latency_seconds gauge\n"
                f'test_client_ack_latency_seconds{{client_group="{self.client_group}"}} {avg_latency:.9f}\n'
            )
        return payload.encode("utf-8")


METRICS = ClientMetrics()


@dataclass
class SendResult:
    ok: bool
    status_code: int
    payload: dict[str, Any] | None
    raw_message: str


@dataclass
class WorkerConfig:
    client_name: str
    interval: float
    initial_seq_no: int


@dataclass
class RunSnapshot:
    sent_attempts: int
    acks: int
    errors: int
    ack_latency_sum_seconds: float
    ack_latency_count: int


@dataclass
class RoundResult:
    parallel_clients: int
    target_rate: int
    measured_seconds: float
    ack_rate: float
    error_ratio: float
    avg_ack_latency: float
    success: bool = False


class RunStats:
    def __init__(self) -> None:
        self.sent_attempts = 0
        self.acks = 0
        self.errors = 0
        self.ack_latency_sum_seconds = 0.0
        self.ack_latency_count = 0
        self.lock = Lock()

    def record_attempt(self) -> None:
        with self.lock:
            self.sent_attempts += 1

    def record_ack(self, latency_seconds: float) -> None:
        with self.lock:
            self.acks += 1
            self.ack_latency_sum_seconds += latency_seconds
            self.ack_latency_count += 1

    def record_error(self) -> None:
        with self.lock:
            self.errors += 1

    def snapshot(self) -> RunSnapshot:
        with self.lock:
            return RunSnapshot(
                sent_attempts=self.sent_attempts,
                acks=self.acks,
                errors=self.errors,
                ack_latency_sum_seconds=self.ack_latency_sum_seconds,
                ack_latency_count=self.ack_latency_count,
            )


class PersistentHttpSender:
    def __init__(self, server_url: str, timeout_seconds: float) -> None:
        parsed = parse.urlsplit(server_url)
        if parsed.scheme not in ("http", "https"):
            raise SystemExit("server-url must use http or https")
        self.scheme = parsed.scheme
        self.host = parsed.hostname or "localhost"
        self.port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self.path = parsed.path or "/"
        if parsed.query:
            self.path = f"{self.path}?{parsed.query}"
        self.timeout_seconds = timeout_seconds
        self.connection: http.client.HTTPConnection | http.client.HTTPSConnection | None = None

    def _new_connection(self) -> http.client.HTTPConnection | http.client.HTTPSConnection:
        connection_cls = http.client.HTTPSConnection if self.scheme == "https" else http.client.HTTPConnection
        return connection_cls(self.host, self.port, timeout=self.timeout_seconds)

    def _get_connection(self) -> http.client.HTTPConnection | http.client.HTTPSConnection:
        if self.connection is None:
            self.connection = self._new_connection()
        return self.connection

    def reset(self) -> None:
        if self.connection is not None:
            try:
                self.connection.close()
            except OSError:
                pass
        self.connection = None

    def send(self, auth_token: str, payload: dict[str, Any], client_name_header: str | None) -> SendResult:
        headers = {
            "Content-Type": "application/json",
            "Authorization": f"Bearer {auth_token}",
            "Connection": "keep-alive",
        }
        if client_name_header is not None:
            headers["X-Client-Name"] = client_name_header

        body = json.dumps(payload).encode("utf-8")
        try:
            connection = self._get_connection()
            connection.request("POST", self.path, body=body, headers=headers)
            response = connection.getresponse()
            raw_body = response.read()
            parsed, raw_message = parse_response_payload(raw_body)
            ok = response.status == 200 and isinstance(parsed, dict) and parsed.get("status") == "ok"
            return SendResult(ok=ok, status_code=response.status, payload=parsed, raw_message=raw_message)
        except error.HTTPError as exc:
            parsed, raw_message = parse_response_payload(exc.read())
            self.reset()
            return SendResult(ok=False, status_code=exc.code, payload=parsed, raw_message=raw_message or f"http_{exc.code}")
        except error.URLError as exc:
            self.reset()
            return SendResult(ok=False, status_code=0, payload=None, raw_message=f"url_error:{exc.reason}")
        except http.client.RemoteDisconnected:
            self.reset()
            return SendResult(ok=False, status_code=0, payload=None, raw_message="remote_disconnected")
        except ConnectionResetError:
            self.reset()
            return SendResult(ok=False, status_code=0, payload=None, raw_message="connection_reset")
        except ConnectionAbortedError:
            self.reset()
            return SendResult(ok=False, status_code=0, payload=None, raw_message="connection_aborted")
        except BrokenPipeError:
            self.reset()
            return SendResult(ok=False, status_code=0, payload=None, raw_message="broken_pipe")
        except TimeoutError:
            self.reset()
            return SendResult(ok=False, status_code=0, payload=None, raw_message="timeout")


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
        payload = METRICS.render()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def run_metrics_server(port: int) -> None:
    server = ThreadingHTTPServer(("0.0.0.0", port), MetricsHandler)
    server.serve_forever()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Test ingest client")
    parser.add_argument("--client-name", required=True, help="Client identifier up to 10 chars; acts as prefix when parallel-clients > 1")
    parser.add_argument("--messages-per-second", type=int, default=0, help="Per-client target send rate; ignored in --max-speed mode")
    parser.add_argument("--total-rate", type=int, default=0, help="Total target send rate across all logical clients")
    parser.add_argument("--total-messages", type=int, default=0, help="Per-client acknowledged messages to send; 0 means run indefinitely")
    parser.add_argument("--start-seq-no", type=int, default=1, help="Initial sequence number per logical client")
    parser.add_argument("--server-url", default="http://localhost:8080/ingest", help="HTTP ingest endpoint")
    parser.add_argument("--auth-token", required=True, help="Static auth token mapped to client_name on ingest side")
    parser.add_argument("--request-timeout-sec", type=float, default=5.0, help="HTTP request timeout")
    parser.add_argument("--metrics-port", type=int, default=9201, help="Client metrics port")
    parser.add_argument("--max-speed", action="store_true", help="Send as fast as possible without pacing sleep")
    parser.add_argument("--log-every", type=int, default=1000, help="Print progress every N successful ACKs; 0 disables periodic progress logs")
    parser.add_argument("--parallel-clients", type=int, default=1, help="Number of logical clients to run concurrently")
    parser.add_argument("--max-inflight-per-worker", type=int, default=1, help="Extra logical send lanes per configured worker; implemented as additional client names to preserve seq ordering")
    parser.add_argument("--autotune-target-rate", type=int, default=0, help="Target total acknowledged rate to reach by automatically tuning parallel clients")
    parser.add_argument("--autotune-discover-capacity", action="store_true", help="Automatically search for the highest sustainable total acknowledged rate")
    parser.add_argument("--autotune-max-clients", type=int, default=100, help="Maximum logical clients to try in autotune mode")
    parser.add_argument("--autotune-start-rate", type=int, default=100, help="Initial target total rate for capacity discovery mode")
    parser.add_argument("--autotune-rate-step", type=int, default=100, help="Target total rate increment for capacity discovery mode")
    parser.add_argument("--autotune-max-rate", type=int, default=20000, help="Upper bound for target total rate in capacity discovery mode")
    parser.add_argument("--autotune-round-seconds", type=float, default=8.0, help="Measurement duration per autotune round")
    parser.add_argument("--autotune-warmup-seconds", type=float, default=2.0, help="Warmup duration before each autotune measurement")
    parser.add_argument("--autotune-progress-interval-seconds", type=float, default=2.0, help="Progress print interval during autotune")
    parser.add_argument("--autotune-success-ratio", type=float, default=0.95, help="Required measured/target throughput ratio to consider the target reached")
    parser.add_argument("--autotune-max-error-ratio", type=float, default=0.01, help="Maximum tolerated error ratio for an autotune round")
    parser.add_argument("--autotune-max-ack-latency-sec", type=float, default=1.0, help="Maximum tolerated average ack latency for an autotune round")
    return parser.parse_args()


def parse_response_payload(raw_body: bytes) -> tuple[dict[str, Any] | None, str]:
    text = raw_body.decode("utf-8") if raw_body else ""
    if not text:
        return None, ""
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return None, text
    if isinstance(parsed, dict):
        return parsed, text
    return None, text


def build_client_names(prefix: str, parallel_clients: int) -> list[str]:
    if parallel_clients == 1:
        if len(prefix) > 10:
            raise SystemExit("client name must be 10 characters or fewer")
        return [prefix]

    width = len(str(parallel_clients))
    if len(prefix) + width > 10:
        raise SystemExit("client name prefix is too long for the requested parallel client count")
    return [f"{prefix}{index:0{width}d}" for index in range(1, parallel_clients + 1)]


def resolve_effective_parallel_clients(parallel_clients: int, max_inflight_per_worker: int) -> int:
    return parallel_clients * max_inflight_per_worker


def run_worker_loop(
    worker_index: int,
    config: WorkerConfig,
    args: argparse.Namespace,
    use_dynamic_header: bool,
    stop_event: Event,
    run_stats: RunStats | None,
    seq_state: dict[str, int] | None,
) -> None:
    client_name = config.client_name
    seq_no = config.initial_seq_no
    acks = 0
    sender = PersistentHttpSender(args.server_url, args.request_timeout_sec)
    next_send_at = time.perf_counter()
    print(f"client #{worker_index} started client_name={client_name} start_seq_no={seq_no}")
    while not stop_event.is_set():
        if config.interval > 0:
            now = time.perf_counter()
            sleep_for = next_send_at - now
            if sleep_for > 0 and stop_event.wait(sleep_for):
                break
        payload = {
            "seq_no": seq_no,
            "cur_id": seq_no % 1000,
            "value": seq_no % 100,
        }
        started_at = time.perf_counter()
        METRICS.record_attempt()
        if run_stats is not None:
            run_stats.record_attempt()
        result = sender.send(
            args.auth_token,
            payload,
            client_name if use_dynamic_header else None,
        )
        if result.ok:
            acks += 1
            ack_latency = time.perf_counter() - started_at
            METRICS.record_ack(ack_latency)
            if run_stats is not None:
                run_stats.record_ack(ack_latency)
            if args.log_every and acks % args.log_every == 0:
                print(f"progress client={client_name} acks={acks} last_seq_no={seq_no}")
            seq_no += 1
        else:
            METRICS.record_error()
            if run_stats is not None:
                run_stats.record_error()
            if result.status_code == 409 and isinstance(result.payload, dict):
                next_seq_no = result.payload.get("next_seq_no")
                if isinstance(next_seq_no, int) and next_seq_no > seq_no:
                    print(f"resync client={client_name} seq_no={seq_no} -> {next_seq_no}")
                    seq_no = next_seq_no
                else:
                    print(f"error client={client_name} seq_no={seq_no} detail={result.raw_message or 'http_409'}")
            else:
                print(f"error client={client_name} seq_no={seq_no} detail={result.raw_message or f'http_{result.status_code}'}")
        if args.total_messages and acks >= args.total_messages:
            break
        if config.interval > 0:
            next_send_at += config.interval
    if seq_state is not None:
        seq_state[client_name] = seq_no


def build_intervals(parallel_clients: int, messages_per_second: int, total_rate: int, max_speed: bool) -> list[float]:
    client_names = [str(index) for index in range(parallel_clients)]
    if max_speed:
        return [0.0 for _ in client_names]
    if total_rate > 0:
        base_rate = total_rate // parallel_clients
        remainder = total_rate % parallel_clients
        per_client_rates = [
            base_rate + (1 if index < remainder else 0)
            for index in range(parallel_clients)
        ]
        if any(rate <= 0 for rate in per_client_rates):
            raise SystemExit("total-rate is too low for the requested parallel client count")
        return [1.0 / rate for rate in per_client_rates]
    return [1.0 / messages_per_second for _ in client_names]


def start_workers(
    worker_configs: list[WorkerConfig],
    args: argparse.Namespace,
    use_dynamic_header: bool,
    stop_event: Event,
    run_stats: RunStats | None,
    seq_state: dict[str, int] | None,
) -> list[Thread]:
    workers: list[Thread] = []
    for index, config in enumerate(worker_configs, start=1):
        thread = Thread(
            target=run_worker_loop,
            args=(index, config, args, use_dynamic_header, stop_event, run_stats, seq_state),
            daemon=False,
        )
        thread.start()
        workers.append(thread)
    return workers


def finish_workers(workers: list[Thread], stop_event: Event) -> None:
    stop_event.set()
    for thread in workers:
        thread.join()


def compute_round_result(parallel_clients: int, target_rate: int, measured_seconds: float, before: RunSnapshot, after: RunSnapshot) -> RoundResult:
    ack_delta = after.acks - before.acks
    attempt_delta = after.sent_attempts - before.sent_attempts
    error_delta = after.errors - before.errors
    latency_sum_delta = after.ack_latency_sum_seconds - before.ack_latency_sum_seconds
    latency_count_delta = after.ack_latency_count - before.ack_latency_count
    ack_rate = 0.0 if measured_seconds <= 0 else ack_delta / measured_seconds
    error_ratio = 0.0 if attempt_delta <= 0 else error_delta / attempt_delta
    avg_ack_latency = 0.0 if latency_count_delta <= 0 else latency_sum_delta / latency_count_delta
    return RoundResult(
        parallel_clients=parallel_clients,
        target_rate=target_rate,
        measured_seconds=measured_seconds,
        ack_rate=ack_rate,
        error_ratio=error_ratio,
        avg_ack_latency=avg_ack_latency,
    )


def print_round_result(result: RoundResult) -> None:
    per_client_rate = 0.0 if result.parallel_clients <= 0 else result.target_rate / result.parallel_clients
    print(
        "autotune round "
        f"clients={result.parallel_clients} "
        f"target_rate={result.target_rate} "
        f"target_per_client={per_client_rate:.2f} "
        f"ack_rate={result.ack_rate:.2f} "
        f"avg_ack_latency={result.avg_ack_latency:.4f} "
        f"error_ratio={result.error_ratio:.4f}"
    )


def is_round_success(result: RoundResult, success_ratio: float, max_error_ratio: float, max_ack_latency_sec: float) -> bool:
    return (
        result.ack_rate >= result.target_rate * success_ratio
        and result.error_ratio <= max_error_ratio
        and result.avg_ack_latency <= max_ack_latency_sec
    )


def print_autotune_progress(
    stage: str,
    elapsed_seconds: float,
    parallel_clients: int,
    target_rate: int,
    snapshot_before: RunSnapshot,
    snapshot_now: RunSnapshot,
) -> None:
    attempts_delta = snapshot_now.sent_attempts - snapshot_before.sent_attempts
    ack_delta = snapshot_now.acks - snapshot_before.acks
    error_delta = snapshot_now.errors - snapshot_before.errors
    inflight_now = snapshot_now.sent_attempts - snapshot_now.acks - snapshot_now.errors
    live_ack_rate = 0.0 if elapsed_seconds <= 0 else ack_delta / elapsed_seconds
    live_error_ratio = 0.0 if attempts_delta <= 0 else error_delta / attempts_delta
    latency_sum_delta = snapshot_now.ack_latency_sum_seconds - snapshot_before.ack_latency_sum_seconds
    latency_count_delta = snapshot_now.ack_latency_count - snapshot_before.ack_latency_count
    live_avg_latency = 0.0 if latency_count_delta <= 0 else latency_sum_delta / latency_count_delta
    per_client_rate = 0.0 if parallel_clients <= 0 else target_rate / parallel_clients
    print(
        "autotune progress "
        f"stage={stage} "
        f"elapsed={elapsed_seconds:.1f}s "
        f"clients={parallel_clients} "
        f"target_rate={target_rate} "
        f"target_per_client={per_client_rate:.2f} "
        f"inflight={inflight_now} "
        f"ack_rate={live_ack_rate:.2f} "
        f"avg_ack_latency={live_avg_latency:.4f} "
        f"error_ratio={live_error_ratio:.4f}"
    )


def wait_with_progress(
    stage: str,
    duration_seconds: float,
    progress_interval_seconds: float,
    parallel_clients: int,
    target_rate: int,
    run_stats: RunStats,
) -> None:
    if duration_seconds <= 0:
        return

    started_at = time.perf_counter()
    snapshot_before = run_stats.snapshot()
    last_report_elapsed = 0.0
    while True:
        elapsed = time.perf_counter() - started_at
        if elapsed >= duration_seconds:
            snapshot_now = run_stats.snapshot()
            print_autotune_progress(stage, duration_seconds, parallel_clients, target_rate, snapshot_before, snapshot_now)
            return
        sleep_for = min(progress_interval_seconds, duration_seconds - elapsed)
        time.sleep(sleep_for)
        elapsed = time.perf_counter() - started_at
        if elapsed - last_report_elapsed >= progress_interval_seconds or elapsed >= duration_seconds:
            snapshot_now = run_stats.snapshot()
            print_autotune_progress(stage, elapsed, parallel_clients, target_rate, snapshot_before, snapshot_now)
            last_report_elapsed = elapsed


def run_autotune_round(
    args: argparse.Namespace,
    parallel_clients: int,
    target_rate: int,
    base_client_names: list[str],
    seq_state: dict[str, int],
) -> RoundResult:
    effective_parallel_clients = resolve_effective_parallel_clients(parallel_clients, args.max_inflight_per_worker)
    per_client_rate = target_rate / effective_parallel_clients
    print(
        "autotune reconfigure "
        f"stage=prepare_round "
        f"workers={parallel_clients} "
        f"logical_clients={effective_parallel_clients} "
        f"target_rate={target_rate} "
        f"target_per_client={per_client_rate:.2f}"
    )
    client_names = base_client_names[:effective_parallel_clients]
    intervals = build_intervals(
        parallel_clients=effective_parallel_clients,
        messages_per_second=0,
        total_rate=target_rate,
        max_speed=False,
    )
    worker_configs = [
        WorkerConfig(
            client_name=client_name,
            interval=intervals[index],
            initial_seq_no=seq_state[client_name],
        )
        for index, client_name in enumerate(client_names)
    ]
    # Autotune rounds always use generated client names from the shared pool.
    use_dynamic_header = True
    run_stats = RunStats()
    stop_event = Event()
    METRICS.configure(args.client_name, effective_parallel_clients)
    workers = start_workers(worker_configs, args, use_dynamic_header, stop_event, run_stats, seq_state)
    try:
        wait_with_progress(
            stage="warmup",
            duration_seconds=args.autotune_warmup_seconds,
            progress_interval_seconds=args.autotune_progress_interval_seconds,
            parallel_clients=effective_parallel_clients,
            target_rate=target_rate,
            run_stats=run_stats,
        )
        before = run_stats.snapshot()
        wait_with_progress(
            stage="measure",
            duration_seconds=args.autotune_round_seconds,
            progress_interval_seconds=args.autotune_progress_interval_seconds,
            parallel_clients=effective_parallel_clients,
            target_rate=target_rate,
            run_stats=run_stats,
        )
        after = run_stats.snapshot()
    finally:
        finish_workers(workers, stop_event)

    result = compute_round_result(
        parallel_clients=effective_parallel_clients,
        target_rate=target_rate,
        measured_seconds=args.autotune_round_seconds,
        before=before,
        after=after,
    )
    result.success = is_round_success(
        result,
        success_ratio=args.autotune_success_ratio,
        max_error_ratio=args.autotune_max_error_ratio,
        max_ack_latency_sec=args.autotune_max_ack_latency_sec,
    )
    print_round_result(result)
    return result


def run_autotune(args: argparse.Namespace) -> int:
    if args.parallel_clients > args.autotune_max_clients:
        raise SystemExit("parallel-clients cannot exceed autotune-max-clients")

    max_clients = args.autotune_max_clients
    max_logical_clients = resolve_effective_parallel_clients(max_clients, args.max_inflight_per_worker)
    base_client_names = build_client_names(args.client_name, max_logical_clients)
    seq_state = {
        client_name: args.start_seq_no
        for client_name in base_client_names
    }
    best_result: RoundResult | None = None
    round_results: list[RoundResult] = []
    success_threshold = args.autotune_target_rate * args.autotune_success_ratio
    target_reached = False

    for parallel_clients in range(args.parallel_clients, max_clients + 1):
        result = run_autotune_round(
            args=args,
            parallel_clients=parallel_clients,
            target_rate=args.autotune_target_rate,
            base_client_names=base_client_names,
            seq_state=seq_state,
        )
        round_results.append(result)

        if best_result is None or result.ack_rate > best_result.ack_rate:
            best_result = result

        if result.ack_rate >= success_threshold and result.success:
            target_reached = True
            break

        if parallel_clients < max_clients:
            next_clients = parallel_clients + 1
            next_per_client_rate = args.autotune_target_rate / next_clients
            print(
                "autotune reconfigure "
                f"stage=increase_parallel_clients "
                f"from_clients={parallel_clients} "
                f"to_clients={next_clients} "
                f"target_rate={args.autotune_target_rate} "
                f"next_target_per_client={next_per_client_rate:.2f}"
            )

    if best_result is None:
        print("autotune failed: no rounds completed")
        return 1

    best_per_client = best_result.target_rate / best_result.parallel_clients
    if target_reached:
        print(
            "autotune result "
            f"status=target_reached "
            f"best_clients={best_result.parallel_clients} "
            f"best_per_client_rate={best_per_client:.2f} "
            f"measured_ack_rate={best_result.ack_rate:.2f} "
            f"avg_ack_latency={best_result.avg_ack_latency:.4f} "
            f"error_ratio={best_result.error_ratio:.4f}"
        )
        return 0

    print(
        "autotune result "
        f"status=target_not_reached "
        f"best_clients={best_result.parallel_clients} "
        f"best_per_client_rate={best_per_client:.2f} "
        f"measured_ack_rate={best_result.ack_rate:.2f} "
        f"avg_ack_latency={best_result.avg_ack_latency:.4f} "
        f"error_ratio={best_result.error_ratio:.4f}"
    )
    return 1


def run_capacity_discovery(args: argparse.Namespace) -> int:
    if args.parallel_clients > args.autotune_max_clients:
        raise SystemExit("parallel-clients cannot exceed autotune-max-clients")

    max_clients = args.autotune_max_clients
    max_logical_clients = resolve_effective_parallel_clients(max_clients, args.max_inflight_per_worker)
    base_client_names = build_client_names(args.client_name, max_logical_clients)
    seq_state = {
        client_name: args.start_seq_no
        for client_name in base_client_names
    }
    current_clients = args.parallel_clients
    current_target_rate = args.autotune_start_rate
    best_success: RoundResult | None = None

    while current_target_rate <= args.autotune_max_rate and current_clients <= max_clients:
        result = run_autotune_round(
            args=args,
            parallel_clients=current_clients,
            target_rate=current_target_rate,
            base_client_names=base_client_names,
            seq_state=seq_state,
        )

        if result.success:
            if best_success is None or result.ack_rate > best_success.ack_rate:
                best_success = result
            next_target_rate = current_target_rate + args.autotune_rate_step
            if next_target_rate > args.autotune_max_rate:
                break
            print(
                "autotune reconfigure "
                f"stage=increase_target_rate "
                f"clients={current_clients} "
                f"from_target_rate={current_target_rate} "
                f"to_target_rate={next_target_rate} "
                f"next_target_per_client={next_target_rate / current_clients:.2f}"
            )
            current_target_rate = next_target_rate
            continue

        if current_clients < max_clients:
            next_clients = current_clients + 1
            print(
                "autotune reconfigure "
                f"stage=increase_parallel_clients "
                f"from_clients={current_clients} "
                f"to_clients={next_clients} "
                f"target_rate={current_target_rate} "
                f"next_target_per_client={current_target_rate / next_clients:.2f}"
            )
            current_clients = next_clients
            continue

        break

    if best_success is None:
        print(
            "autotune result "
            "status=capacity_not_found "
            f"start_rate={args.autotune_start_rate} "
            f"max_clients={args.autotune_max_clients}"
        )
        return 1

    print(
        "autotune result "
        "status=capacity_estimate "
        f"capacity_ack_rate={best_success.ack_rate:.2f} "
        f"best_clients={best_success.parallel_clients} "
        f"best_target_rate={best_success.target_rate} "
        f"best_per_client_rate={best_success.target_rate / best_success.parallel_clients:.2f} "
        f"avg_ack_latency={best_success.avg_ack_latency:.4f} "
        f"error_ratio={best_success.error_ratio:.4f}"
    )
    return 0


def main() -> None:
    args = parse_args()
    if args.parallel_clients <= 0:
        raise SystemExit("parallel-clients must be positive")
    if args.max_inflight_per_worker <= 0:
        raise SystemExit("max-inflight-per-worker must be positive")
    if args.total_rate < 0:
        raise SystemExit("total-rate must be zero or positive")
    if args.messages_per_second < 0:
        raise SystemExit("messages-per-second must be zero or positive")
    if args.autotune_target_rate < 0:
        raise SystemExit("autotune-target-rate must be zero or positive")
    if args.autotune_start_rate <= 0:
        raise SystemExit("autotune-start-rate must be positive")
    if args.autotune_rate_step <= 0:
        raise SystemExit("autotune-rate-step must be positive")
    if args.autotune_max_rate <= 0:
        raise SystemExit("autotune-max-rate must be positive")
    if args.max_speed and args.total_rate > 0:
        raise SystemExit("total-rate cannot be combined with --max-speed")
    if args.total_rate > 0 and args.messages_per_second > 0:
        raise SystemExit("use either --messages-per-second or --total-rate, not both")
    if args.autotune_target_rate > 0 and args.total_rate > 0:
        raise SystemExit("autotune-target-rate cannot be combined with --total-rate")
    if args.autotune_target_rate > 0 and args.messages_per_second > 0:
        raise SystemExit("autotune-target-rate cannot be combined with --messages-per-second")
    if args.autotune_target_rate > 0 and args.max_speed:
        raise SystemExit("autotune-target-rate cannot be combined with --max-speed")
    if args.autotune_target_rate > 0 and args.total_messages > 0:
        raise SystemExit("autotune-target-rate cannot be combined with --total-messages")
    if args.autotune_discover_capacity and args.autotune_target_rate > 0:
        raise SystemExit("autotune-discover-capacity cannot be combined with --autotune-target-rate")
    if args.autotune_discover_capacity and args.total_rate > 0:
        raise SystemExit("autotune-discover-capacity cannot be combined with --total-rate")
    if args.autotune_discover_capacity and args.messages_per_second > 0:
        raise SystemExit("autotune-discover-capacity cannot be combined with --messages-per-second")
    if args.autotune_discover_capacity and args.max_speed:
        raise SystemExit("autotune-discover-capacity cannot be combined with --max-speed")
    if args.autotune_discover_capacity and args.total_messages > 0:
        raise SystemExit("autotune-discover-capacity cannot be combined with --total-messages")
    if not args.max_speed and args.total_rate == 0 and args.messages_per_second <= 0:
        if args.autotune_target_rate <= 0 and not args.autotune_discover_capacity:
            raise SystemExit("messages per second must be positive unless --max-speed or --total-rate is used")
    if args.log_every < 0:
        raise SystemExit("log-every must be zero or positive")
    if args.autotune_round_seconds <= 0:
        raise SystemExit("autotune-round-seconds must be positive")
    if args.autotune_warmup_seconds < 0:
        raise SystemExit("autotune-warmup-seconds must be zero or positive")
    if args.autotune_progress_interval_seconds <= 0:
        raise SystemExit("autotune-progress-interval-seconds must be positive")
    if args.autotune_max_clients <= 0:
        raise SystemExit("autotune-max-clients must be positive")
    if args.autotune_success_ratio <= 0 or args.autotune_success_ratio > 1:
        raise SystemExit("autotune-success-ratio must be in (0, 1]")
    if args.autotune_max_error_ratio < 0 or args.autotune_max_error_ratio > 1:
        raise SystemExit("autotune-max-error-ratio must be in [0, 1]")
    if args.autotune_max_ack_latency_sec <= 0:
        raise SystemExit("autotune-max-ack-latency-sec must be positive")

    Thread(target=run_metrics_server, args=(args.metrics_port,), daemon=True).start()

    print("test-client starting")
    print(f"client_name={args.client_name}")
    print(f"parallel_clients={args.parallel_clients}")
    print(f"max_inflight_per_worker={args.max_inflight_per_worker}")
    print(
        "effective_logical_clients="
        f"{resolve_effective_parallel_clients(args.parallel_clients, args.max_inflight_per_worker)}"
    )
    print(f"messages_per_second={args.messages_per_second}")
    print(f"total_rate={args.total_rate}")
    print(f"autotune_target_rate={args.autotune_target_rate}")
    print(f"autotune_discover_capacity={args.autotune_discover_capacity}")
    print(f"max_speed={args.max_speed}")
    print(f"total_messages={args.total_messages}")
    print(f"server_url={args.server_url}")
    print(f"metrics=0.0.0.0:{args.metrics_port}")
    if args.autotune_target_rate > 0:
        print(f"autotune_max_clients={args.autotune_max_clients}")
        print(f"autotune_round_seconds={args.autotune_round_seconds}")
        print(f"autotune_warmup_seconds={args.autotune_warmup_seconds}")
        print(f"autotune_progress_interval_seconds={args.autotune_progress_interval_seconds}")
        raise SystemExit(run_autotune(args))
    if args.autotune_discover_capacity:
        print(f"autotune_max_clients={args.autotune_max_clients}")
        print(f"autotune_start_rate={args.autotune_start_rate}")
        print(f"autotune_rate_step={args.autotune_rate_step}")
        print(f"autotune_max_rate={args.autotune_max_rate}")
        print(f"autotune_round_seconds={args.autotune_round_seconds}")
        print(f"autotune_warmup_seconds={args.autotune_warmup_seconds}")
        print(f"autotune_progress_interval_seconds={args.autotune_progress_interval_seconds}")
        raise SystemExit(run_capacity_discovery(args))

    effective_parallel_clients = resolve_effective_parallel_clients(args.parallel_clients, args.max_inflight_per_worker)
    client_names = build_client_names(args.client_name, effective_parallel_clients)
    intervals = build_intervals(
        parallel_clients=effective_parallel_clients,
        messages_per_second=args.messages_per_second,
        total_rate=args.total_rate,
        max_speed=args.max_speed,
    )
    use_dynamic_header = effective_parallel_clients > 1
    METRICS.configure(args.client_name, effective_parallel_clients)
    if use_dynamic_header:
        print("dynamic_client_name_header=true")

    worker_configs = [
        WorkerConfig(
            client_name=client_name,
            interval=intervals[index],
            initial_seq_no=args.start_seq_no,
        )
        for index, client_name in enumerate(client_names)
    ]
    stop_event = Event()
    workers = start_workers(worker_configs, args, use_dynamic_header, stop_event, None, None)
    for thread in workers:
        thread.join()

    print("finished all client workers")


if __name__ == "__main__":
    main()
