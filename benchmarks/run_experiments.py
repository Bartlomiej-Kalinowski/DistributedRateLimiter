from __future__ import annotations

import argparse
import csv
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Sequence
from urllib.parse import quote
import uuid

import requests

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from config import MAX_REQUESTS  # noqa: E402
from rate_limit_keys import naive_window_key, sliding_window_key  # noqa: E402
from test_cluster import (  # noqa: E402
    owner_service_for_slot,
    parse_cluster_nodes,
)

CLUSTER_COMPOSE = ROOT / "docker" / "docker-compose.yml"
STANDALONE_COMPOSE = ROOT / "docker" / "docker-compose.standalone.yml"
APP_URLS = ("http://localhost:8000", "http://localhost:8001", "http://localhost:8002")
CLUSTER_SERVICES = tuple(f"valkey-{index}" for index in range(1, 7))
APP_SERVICES = ("app", "app-2", "app-3")

RESULT_FIELDS = (
    "experiment",
    "topology",
    "scenario",
    "workload",
    "requests_total",
    "requests_completed",
    "duration_s",
    "throughput_rps",
    "latency_mean_ms",
    "latency_p50_ms",
    "latency_p95_ms",
    "latency_p99_ms",
    "latency_max_ms",
    "status_counts",
    "transport_errors",
    "degraded_responses",
    "expected_accepted",
    "actual_accepted",
    "incorrect_over_admissions",
    "incorrect_under_admissions",
    "state_preserved",
    "recovery_time_s",
    "final_owner",
    "notes",
)


class ExperimentError(RuntimeError):
    pass


@dataclass(frozen=True)
class Observation:
    status: int | None
    latency_ms: float
    degraded: bool = False
    error: str = ""
    count: int | None = None


def command(
    args: Sequence[str],
    *,
    env: dict[str, str] | None = None,
    check: bool = True,
) -> str:
    try:
        result = subprocess.run(
            list(args),
            cwd=ROOT,
            env=env,
            check=check,
            capture_output=True,
            text=True,
        )
    except subprocess.CalledProcessError as exc:
        details = (exc.stderr or exc.stdout).strip()
        raise ExperimentError(
            f"Command failed ({exc.returncode}): {' '.join(args)}\n{details}"
        ) from exc
    return result.stdout.strip()


def compose_file(topology: str) -> Path:
    if topology == "cluster":
        return CLUSTER_COMPOSE
    if topology == "standalone":
        return STANDALONE_COMPOSE
    raise ValueError(f"Unknown topology: {topology}")


def compose(
    topology: str,
    *args: str,
    extra_file: Path | None = None,
    env: dict[str, str] | None = None,
    check: bool = True,
) -> str:
    cli = ["docker", "compose", "-f", str(compose_file(topology))]
    if topology == "standalone":
        cli[2:2] = ["-p", "distributed-rate-limiter-standalone"]
    if extra_file is not None:
        cli.extend(["-f", str(extra_file)])
    cli.extend(args)
    return command(cli, env=env, check=check)


def percentile(values: Sequence[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, math.ceil(fraction * len(ordered)) - 1)
    return ordered[index]


def summarize_observations(
    *,
    experiment: str,
    topology: str,
    scenario: str,
    workload: str,
    observations: Sequence[Observation],
    duration_s: float,
    expected_accepted: int | None = None,
    state_preserved: bool | None = None,
    recovery_time_s: float | None = None,
    final_owner: str = "",
    notes: str = "",
) -> dict[str, Any]:
    completed = sum(observation.status is not None for observation in observations)
    latencies = [observation.latency_ms for observation in observations]
    statuses = Counter(
        str(observation.status)
        for observation in observations
        if observation.status is not None
    )
    actual_accepted = statuses["200"]
    incorrect_over = 0
    incorrect_under = 0
    if expected_accepted is not None:
        incorrect_over = max(0, actual_accepted - expected_accepted)
        incorrect_under = max(0, expected_accepted - actual_accepted)
    return {
        "experiment": experiment,
        "topology": topology,
        "scenario": scenario,
        "workload": workload,
        "requests_total": len(observations),
        "requests_completed": completed,
        "duration_s": round(duration_s, 6),
        "throughput_rps": round(completed / duration_s, 3) if duration_s else 0.0,
        "latency_mean_ms": round(statistics.fmean(latencies), 3) if latencies else 0.0,
        "latency_p50_ms": round(percentile(latencies, 0.50), 3),
        "latency_p95_ms": round(percentile(latencies, 0.95), 3),
        "latency_p99_ms": round(percentile(latencies, 0.99), 3),
        "latency_max_ms": round(max(latencies), 3) if latencies else 0.0,
        "status_counts": dict(sorted(statuses.items())),
        "transport_errors": len(observations) - completed,
        "degraded_responses": sum(observation.degraded for observation in observations),
        "expected_accepted": expected_accepted,
        "actual_accepted": actual_accepted,
        "incorrect_over_admissions": incorrect_over,
        "incorrect_under_admissions": incorrect_under,
        "state_preserved": state_preserved,
        "recovery_time_s": (
            round(recovery_time_s, 6) if recovery_time_s is not None else None
        ),
        "final_owner": final_owner,
        "notes": notes,
    }


def write_results(output_dir: Path, rows: Sequence[dict[str, Any]], config: dict[str, Any]) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at": datetime.now(UTC).isoformat(),
        "configuration": config,
        "results": list(rows),
    }
    temporary_json = output_dir / "results.json.tmp"
    temporary_csv = output_dir / "results.csv.tmp"
    final_json = output_dir / "results.json"
    final_csv = output_dir / "results.csv"

    temporary_json.write_text(
        json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8"
    )
    with temporary_csv.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=RESULT_FIELDS)
        writer.writeheader()
        for row in rows:
            serialized = {field: row.get(field) for field in RESULT_FIELDS}
            serialized["status_counts"] = json.dumps(
                serialized["status_counts"], sort_keys=True
            )
            writer.writerow(serialized)

    temporary_json.replace(final_json)
    temporary_csv.replace(final_csv)


def wait_for_apps(timeout: float = 45.0) -> None:
    deadline = time.monotonic() + timeout
    pending = set(APP_URLS)
    while pending and time.monotonic() < deadline:
        for url in tuple(pending):
            try:
                if requests.get(f"{url}/docs", timeout=2).status_code == 200:
                    pending.remove(url)
            except requests.RequestException:
                pass
        if pending:
            time.sleep(0.25)
    if pending:
        raise ExperimentError(f"Application instances did not become ready: {pending}")


def topology_running(topology: str) -> bool:
    marker = "valkey-1" if topology == "cluster" else "valkey-standalone"
    output = compose(topology, "ps", "-q", marker, check=False)
    return bool(output.strip())


def switch_topology(topology: str, *, build: bool = False) -> None:
    other = "standalone" if topology == "cluster" else "cluster"
    if topology_running(other):
        compose(other, "down", "-t", "1", check=False)
    args = ["up", "-d"]
    if build:
        args.append("--build")
    compose(topology, *args)
    if topology == "cluster":
        wait_for_cluster()
    else:
        wait_for_apps()


def send_request(
    url: str,
    client_id: str,
    *,
    endpoint: str = "increment",
    request_timeout: float = 5.0,
) -> Observation:
    started = time.perf_counter()
    try:
        response = requests.post(
            f"{url}/client/{quote(client_id, safe='')}/{endpoint}",
            timeout=request_timeout,
        )
        body_count = None
        if response.content:
            try:
                value = response.json().get("requests_numb")
                body_count = int(value) if value is not None else None
            except (ValueError, AttributeError, TypeError):
                pass
        return Observation(
            status=response.status_code,
            latency_ms=(time.perf_counter() - started) * 1000,
            degraded=response.headers.get("X-RateLimit-Degraded") == "fail-open",
            count=body_count,
        )
    except requests.RequestException as exc:
        return Observation(
            status=None,
            latency_ms=(time.perf_counter() - started) * 1000,
            error=f"{type(exc).__name__}: {exc}",
        )


def reset_client(client_id: str, base_url: str = APP_URLS[0]) -> None:
    response = requests.post(
        f"{base_url}/client/{quote(client_id, safe='')}", timeout=5
    )
    response.raise_for_status()


def run_batch(
    client_ids: Sequence[str],
    *,
    endpoint: str,
    max_workers: int,
    target_rps: float | None,
    request_timeout: float,
) -> tuple[list[Observation], float]:
    started = time.monotonic()
    origin = time.monotonic()

    def work(index: int, client_id: str) -> Observation:
        if target_rps is not None:
            scheduled = origin + index / target_rps
            delay = scheduled - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        return send_request(
            APP_URLS[index % len(APP_URLS)],
            client_id,
            endpoint=endpoint,
            request_timeout=request_timeout,
        )

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        observations = list(
            executor.map(
                lambda item: work(item[0], item[1]),
                enumerate(client_ids),
            )
        )
    return observations, time.monotonic() - started


def cluster_seed() -> str:
    for service in CLUSTER_SERVICES:
        try:
            if compose(
                "cluster",
                "exec",
                "-T",
                service,
                "valkey-cli",
                "--raw",
                "cluster",
                "info",
            ).find("cluster_state:ok") >= 0:
                return service
        except (ExperimentError, subprocess.CalledProcessError):
            pass
    raise ExperimentError("No healthy cluster seed is available.")


def cluster_nodes() -> list[dict[str, object]]:
    raw = compose(
        "cluster",
        "exec",
        "-T",
        cluster_seed(),
        "valkey-cli",
        "--raw",
        "cluster",
        "nodes",
    )
    return parse_cluster_nodes(raw)


def key_owner(client_id: str) -> tuple[str, int, str]:
    key = sliding_window_key(client_id)
    seed = cluster_seed()
    slot = int(
        compose(
            "cluster",
            "exec",
            "-T",
            seed,
            "valkey-cli",
            "--raw",
            "cluster",
            "keyslot",
            key,
        )
    )
    owner = owner_service_for_slot(cluster_nodes(), slot)
    return key, slot, owner


def stored_count(client_id: str, algorithm: str) -> int | None:
    seed = cluster_seed()
    key = (
        naive_window_key(client_id)
        if algorithm == "naive"
        else sliding_window_key(client_id)
    )
    operation = ("GET", key) if algorithm == "naive" else ("ZCARD", key)
    raw = compose(
        "cluster",
        "exec",
        "-T",
        seed,
        "valkey-cli",
        "--raw",
        "-c",
        *operation,
    )
    try:
        return int(raw)
    except ValueError:
        return None


def container_id(topology: str, service: str) -> str:
    container = compose(topology, "ps", "-q", service)
    if not container:
        raise ExperimentError(f"Cannot find container for service {service}.")
    return container


def wait_for_cluster(timeout: float = 45.0) -> None:
    deadline = time.monotonic() + timeout
    last_error = ""
    while time.monotonic() < deadline:
        try:
            cluster_seed()
            nodes = cluster_nodes()
            masters = [
                node
                for node in nodes
                if "master" in node["flags"] and "fail" not in node["flags"]
            ]
            if len(nodes) == 6 and len(masters) == 3:
                wait_for_apps()
                probes = [
                    send_request(
                        APP_URLS[index % len(APP_URLS)],
                        f"bench-readiness-{uuid.uuid4()}-{index}",
                        request_timeout=2,
                    )
                    for index in range(30)
                ]
                if all(probe.status == 200 for probe in probes):
                    return
                last_error = (
                    "Readiness probes failed: "
                    + str(Counter(probe.status for probe in probes))
                )
        except (ExperimentError, subprocess.CalledProcessError) as exc:
            last_error = str(exc)
        time.sleep(0.5)
    raise ExperimentError(f"Cluster did not recover: {last_error}")


def run_concurrency(args: argparse.Namespace) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    switch_topology("cluster", build=args.build)
    for scenario, endpoint in (
        ("atomic_lua", "increment"),
        ("naive_get_set", "increment/naive"),
    ):
        client_id = f"bench-concurrency-{scenario}-{uuid.uuid4()}"
        reset_client(client_id)
        observations, elapsed = run_batch(
            [client_id] * args.requests,
            endpoint=endpoint,
            max_workers=min(args.concurrency, args.requests),
            target_rps=None,
            request_timeout=args.request_timeout,
        )
        final_count = stored_count(
            client_id, "naive" if endpoint == "increment/naive" else "atomic"
        )
        notes = f"final_count={final_count}"
        row = summarize_observations(
            experiment="concurrency",
            topology="cluster",
            scenario=scenario,
            workload=f"same_client requests={args.requests}",
            observations=observations,
            duration_s=elapsed,
            expected_accepted=MAX_REQUESTS,
            notes=notes,
        )
        if scenario == "atomic_lua" and row["actual_accepted"] != MAX_REQUESTS:
            row["notes"] += "; atomic_limit_assertion=failed"
        rows.append(row)
        reset_client(client_id)
    return rows


def poll_status(
    client_id: str,
    timeout: float,
    interval: float,
) -> tuple[Observation, float]:
    deadline = time.monotonic() + timeout
    observations: list[Observation] = []
    started = time.monotonic()
    while time.monotonic() < deadline:
        request_started = time.perf_counter()
        try:
            response = requests.get(
                f"{APP_URLS[0]}/client/{quote(client_id, safe='')}", timeout=3
            )
            observation = Observation(
                response.status_code,
                (time.perf_counter() - request_started) * 1000,
                response.headers.get("X-RateLimit-Degraded") == "fail-open",
                count=response.json().get("requests_numb")
                if response.status_code == 200
                else None,
            )
            if response.status_code == 200:
                return observation, time.monotonic() - started
        except requests.RequestException as exc:
            observation = Observation(
                None,
                (time.perf_counter() - request_started) * 1000,
                error=f"{type(exc).__name__}: {exc}",
            )
        observations.append(observation)
        time.sleep(interval)
    if observations:
        return observations[-1], time.monotonic() - started
    return Observation(None, 0, error="No status request attempted."), 0.0


def run_replication(args: argparse.Namespace) -> list[dict[str, Any]]:
    switch_topology("cluster", build=args.build)
    client_id = f"bench-replication-{uuid.uuid4()}"
    reset_client(client_id)
    initial = send_request(
        APP_URLS[0], client_id, request_timeout=args.request_timeout
    )
    if initial.status != 200:
        raise ExperimentError(f"Pre-failure write failed with status {initial.status}.")
    _, _, owner = key_owner(client_id)
    started = time.monotonic()
    compose("cluster", "stop", owner)
    try:
        final, recovery_time = poll_status(
            client_id, args.recovery_timeout, args.poll_interval
        )
        observations = [initial, final]
        preserved = final.status == 200 and final.count == 1
        nodes = cluster_nodes()
        nodes_after = [
            node for node in nodes if "master" in node["flags"] and "fail" not in node["flags"]
        ]
        final_owner = owner_service_for_slot(
            nodes_after,
            key_owner(client_id)[1],
        )
        row = summarize_observations(
            experiment="replication",
            topology="cluster",
            scenario="post_write_primary_kill",
            workload="one_accepted_write",
            observations=observations,
            duration_s=time.monotonic() - started,
            state_preserved=preserved,
            recovery_time_s=recovery_time,
            final_owner=final_owner,
            notes=f"stopped_primary={owner}; final_status={final.status}; final_count={final.count}",
        )
        row["notes"] += "" if preserved else "; state_loss_observed"
        return [row]
    finally:
        compose("cluster", "start", owner)
        wait_for_cluster(args.recovery_timeout)


def recreate_apps(
    topology: str,
    *,
    failure_mode: str,
    socket_timeout: float,
) -> None:
    temporary_directory = Path(tempfile.mkdtemp(prefix="valkey-benchmark-"))
    temporary = temporary_directory / "override.yml"
    environment = {
        "FAILURE_MODE": failure_mode,
        "VALKEY_CONNECT_TIMEOUT": str(socket_timeout),
        "VALKEY_SOCKET_TIMEOUT": str(socket_timeout),
    }
    temporary.write_text(
        "services:\n"
        + "".join(
            f"  {service}:\n"
            f"    environment:\n"
            f"      FAILURE_MODE: {failure_mode}\n"
            f"      VALKEY_CONNECT_TIMEOUT: \"{socket_timeout}\"\n"
            f"      VALKEY_SOCKET_TIMEOUT: \"{socket_timeout}\"\n"
            for service in APP_SERVICES
        ),
        encoding="utf-8",
    )
    env = os.environ.copy()
    env.update(environment)
    try:
        compose(
            topology,
            "up",
            "-d",
            "--force-recreate",
            *APP_SERVICES,
            extra_file=temporary,
            env=env,
        )
        wait_for_apps()
    finally:
        temporary.unlink(missing_ok=True)
        temporary_directory.rmdir()


def restore_apps(topology: str) -> None:
    compose(topology, "up", "-d", "--force-recreate", *APP_SERVICES)
    wait_for_apps()


def run_slow(args: argparse.Namespace) -> list[dict[str, Any]]:
    switch_topology("cluster", build=args.build)
    rows: list[dict[str, Any]] = []
    for mode in ("closed", "open"):
        client_id = f"bench-slow-{mode}-{uuid.uuid4()}"
        reset_client(client_id)
        _, _, owner = key_owner(client_id)
        try:
            recreate_apps(
                "cluster", failure_mode=mode, socket_timeout=args.slow_timeout
            )
            pause_ms = max(1, int(args.pause_seconds * 1000))
            compose(
                "cluster",
                "exec",
                "-T",
                owner,
                "valkey-cli",
                "--raw",
                "client",
                "pause",
                str(pause_ms),
                "ALL",
            )
            started = time.monotonic()
            observations, elapsed = run_batch(
                [client_id] * args.slow_requests,
                endpoint="increment",
                max_workers=min(args.concurrency, args.slow_requests),
                target_rps=None,
                request_timeout=args.request_timeout,
            )
            scenario = f"client_pause_{pause_ms}ms"
            row = summarize_observations(
                experiment="slow",
                topology="cluster",
                scenario=f"{mode}_{scenario}",
                workload=f"requests={args.slow_requests}; timeout={args.slow_timeout}s",
                observations=observations,
                duration_s=elapsed,
                notes=f"paused_owner={owner}; pause_elapsed={time.monotonic() - started:.3f}s",
            )
            if mode == "closed" and row["status_counts"].get("503", 0) == 0:
                row["notes"] += "; expected_503_not_observed"
            if mode == "open" and row["degraded_responses"] == 0:
                row["notes"] += "; expected_degraded_header_not_observed"
            rows.append(row)
        finally:
            restore_apps("cluster")
    return rows


def network_name(topology: str, service: str) -> tuple[str, str]:
    container = container_id(topology, service)
    raw = command(
        [
            "docker",
            "inspect",
            "-f",
            "{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}",
            container,
        ]
    )
    networks = [value for value in raw.split() if value]
    if not networks:
        raise ExperimentError(f"No Docker network found for {service}.")
    return container, networks[0]


def run_partition(args: argparse.Namespace) -> list[dict[str, Any]]:
    switch_topology("cluster", build=args.build)
    client_id = f"bench-partition-{uuid.uuid4()}"
    reset_client(client_id)
    initial = send_request(APP_URLS[0], client_id)
    if initial.status != 200:
        raise ExperimentError("Initial partition counter write failed.")
    _, _, owner = key_owner(client_id)
    container, network = network_name("cluster", owner)
    observations: list[Observation] = [initial]
    disconnected = False
    started = time.monotonic()
    try:
        command(["docker", "network", "disconnect", network, container])
        disconnected = True
        batch, batch_duration = run_batch(
            [f"{client_id}-probe-{index}" for index in range(args.partition_requests)],
            endpoint="increment",
            max_workers=min(args.concurrency, args.partition_requests),
            target_rps=args.partition_rps,
            request_timeout=args.request_timeout,
        )
        observations.extend(batch)
        partition_duration = batch_duration
    finally:
        if disconnected:
            command(["docker", "network", "connect", network, container], check=False)
        wait_for_cluster(args.recovery_timeout)

    final, recovery_time = poll_status(
        client_id, args.recovery_timeout, args.poll_interval
    )
    observations.append(final)
    preserved = final.status == 200 and final.count == 1
    row = summarize_observations(
        experiment="partition",
        topology="cluster",
        scenario="primary_network_disconnect",
        workload=f"probe_requests={args.partition_requests}",
        observations=observations,
        duration_s=time.monotonic() - started,
        state_preserved=preserved,
        recovery_time_s=recovery_time,
        final_owner=key_owner(client_id)[2],
        notes=(
            f"partitioned_service={owner}; partition_probe_duration={partition_duration:.3f}s; "
            f"final_status={final.status}; final_count={final.count}"
        ),
    )
    return [row]


def run_scaling(args: argparse.Namespace) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for topology in ("standalone", "cluster"):
        switch_topology(topology, build=args.build)
        for rps in args.scaling_rps:
            for client_count in args.scaling_clients:
                scenario_id = uuid.uuid4()
                clients = [
                    f"bench-scale-{topology}-{scenario_id}-{index}"
                    for index in range(client_count)
                ]
                observations, elapsed = run_batch(
                    clients,
                    endpoint="increment",
                    max_workers=min(args.concurrency, len(clients)),
                    target_rps=rps,
                    request_timeout=args.request_timeout,
                )
                rows.append(
                    summarize_observations(
                        experiment="scaling",
                        topology=topology,
                        scenario=f"rps={rps}",
                        workload=f"unique_clients={client_count}; target_rps={rps}",
                        observations=observations,
                        duration_s=elapsed,
                        expected_accepted=client_count,
                    )
                )
    return rows


def parse_int_list(value: str) -> list[int]:
    try:
        parsed = [int(item.strip()) for item in value.split(",") if item.strip()]
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected a comma-separated integer list") from exc
    if not parsed or any(item <= 0 for item in parsed):
        raise argparse.ArgumentTypeError("all values must be positive")
    return parsed


def parse_float_list(value: str) -> list[float]:
    try:
        parsed = [float(item.strip()) for item in value.split(",") if item.strip()]
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected a comma-separated number list") from exc
    if not parsed or any(item <= 0 for item in parsed):
        raise argparse.ArgumentTypeError("all values must be positive")
    return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run distributed Valkey rate-limiter experiments."
    )
    parser.add_argument(
        "--experiment",
        choices=("all", "concurrency", "replication", "slow", "partition", "scaling"),
        default="all",
    )
    parser.add_argument("--output", type=Path)
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--concurrency", type=int, default=200)
    parser.add_argument("--request-timeout", type=float, default=5.0)
    parser.add_argument("--recovery-timeout", type=float, default=45.0)
    parser.add_argument("--poll-interval", type=float, default=0.5)
    parser.add_argument("--slow-requests", type=int, default=30)
    parser.add_argument("--slow-timeout", type=float, default=0.25)
    parser.add_argument("--pause-seconds", type=float, default=2.0)
    parser.add_argument("--partition-requests", type=int, default=30)
    parser.add_argument("--partition-rps", type=float, default=15.0)
    parser.add_argument("--scaling-rps", type=parse_float_list, default=[25.0, 75.0])
    parser.add_argument("--scaling-clients", type=parse_int_list, default=[20, 60])
    parser.add_argument("--build", action="store_true")
    return parser


def validate_args(args: argparse.Namespace) -> None:
    positive_values = (
        args.requests,
        args.concurrency,
        args.request_timeout,
        args.recovery_timeout,
        args.poll_interval,
        args.slow_requests,
        args.slow_timeout,
        args.pause_seconds,
        args.partition_requests,
        args.partition_rps,
    )
    if any(value <= 0 for value in positive_values):
        raise ExperimentError("All counts, timeouts, intervals, and rates must be positive.")
    if args.slow_timeout >= args.pause_seconds:
        raise ExperimentError(
            "VALKEY socket timeout must be shorter than the CLIENT PAUSE duration."
        )


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    try:
        validate_args(args)
        timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        output_dir = (
            args.output
            if args.output is not None
            else ROOT / "benchmarks" / "results" / timestamp
        )
        rows: list[dict[str, Any]] = []
        runners = {
            "concurrency": run_concurrency,
            "replication": run_replication,
            "slow": run_slow,
            "partition": run_partition,
            "scaling": run_scaling,
        }
        selected = runners if args.experiment == "all" else {args.experiment: runners[args.experiment]}
        for name, runner in selected.items():
            print(f"Running experiment: {name}")
            rows.extend(runner(args))
            write_results(
                output_dir,
                rows,
                {
                    "experiment": args.experiment,
                    "requests": args.requests,
                    "concurrency": args.concurrency,
                    "request_timeout": args.request_timeout,
                    "slow_timeout": args.slow_timeout,
                    "pause_seconds": args.pause_seconds,
                    "scaling_rps": args.scaling_rps,
                    "scaling_clients": args.scaling_clients,
                },
            )
        if not rows:
            raise ExperimentError("No experiment results were produced.")
        print(f"Results written to {output_dir / 'results.csv'}")
        print(f"Results written to {output_dir / 'results.json'}")
        return 0
    except (
        ExperimentError,
        requests.RequestException,
        subprocess.CalledProcessError,
        ValueError,
    ) as exc:
        print(f"Experiment failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if topology_running("standalone"):
            compose("standalone", "down", "-t", "1", check=False)
        if not topology_running("cluster"):
            compose("cluster", "up", "-d", check=False)


if __name__ == "__main__":
    raise SystemExit(main())
