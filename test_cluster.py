from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid
from urllib.parse import quote

import requests

from config import MAX_REQUESTS
from rate_limit_keys import client_keys, sliding_window_key

COMPOSE_FILE = "docker/docker-compose.yml"
APP_URLS = ("http://localhost:8000", "http://localhost:8001", "http://localhost:8002")
VALKEY_SERVICES = tuple(f"valkey-{index}" for index in range(1, 7))


def compose(*args: str, check: bool = True) -> str:
    result = subprocess.run(
        ["docker", "compose", "-f", COMPOSE_FILE, *args],
        check=check,
        capture_output=True,
        text=True,
    )
    return result.stdout.strip()


def valkey_cli(service: str, *args: str) -> str:
    return compose("exec", "-T", service, "valkey-cli", "--raw", *args)


def parse_cluster_info(raw: str) -> dict[str, str]:
    result: dict[str, str] = {}
    for line in raw.splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            result[key.strip()] = value.strip()
    return result


def parse_cluster_nodes(raw: str) -> list[dict[str, object]]:
    nodes: list[dict[str, object]] = []
    for line in raw.splitlines():
        fields = line.split()
        if len(fields) < 8:
            continue
        address_parts = fields[1].split(",")
        address = address_parts[0].split("@")[0]
        announced_host = (
            address_parts[1].split("@")[0].rstrip()
            if len(address_parts) > 1 and address_parts[1]
            else address.split(":")[0]
        )
        flags = set(fields[2].split(","))
        master_id = fields[3]
        nodes.append(
            {
                "id": fields[0],
                "address": address,
                "service": announced_host,
                "flags": flags,
                "master_id": master_id,
                "link_state": fields[7],
                "slots": fields[8:],
            }
        )
    return nodes


def get_healthy_node(excluded: set[str] | None = None) -> tuple[str, str]:
    excluded = excluded or set()
    last_error = ""
    for service in VALKEY_SERVICES:
        if service in excluded:
            continue
        try:
            info = valkey_cli(service, "cluster", "info")
            if parse_cluster_info(info).get("cluster_state") == "ok":
                return service, info
        except subprocess.CalledProcessError as exc:
            last_error = exc.stderr.strip()
    raise AssertionError(f"No healthy Valkey cluster node is available. {last_error}")


def count_assigned_slots(nodes: Sequence[dict[str, object]]) -> int:
    slots: set[int] = set()
    for node in nodes:
        for raw_range in node["slots"]:
            if raw_range.startswith("["):
                continue
            match = re.fullmatch(r"(\d+)-(\d+)", str(raw_range))
            if match:
                slots.update(range(int(match.group(1)), int(match.group(2)) + 1))
                continue
            if str(raw_range).isdigit():
                slots.add(int(raw_range))
    return len(slots)


def verify_topology() -> None:
    service, info_raw = get_healthy_node()
    info = parse_cluster_info(info_raw)
    nodes = parse_cluster_nodes(valkey_cli(service, "cluster", "nodes"))
    masters = [
        node for node in nodes if "master" in node["flags"] and "fail" not in node["flags"]
    ]
    replicas = [
        node
        for node in nodes
        if ({"slave", "replica"} & node["flags"]) and "fail" not in node["flags"]
    ]

    if len(nodes) != 6 or len(masters) != 3 or len(replicas) != 3:
        raise AssertionError(
            "Expected six healthy nodes with three masters and three replicas; "
            f"got {len(nodes)} nodes, {len(masters)} masters, {len(replicas)} replicas.\n"
            f"{valkey_cli(service, 'cluster', 'nodes')}"
        )
    if info.get("cluster_slots_assigned") != "16384":
        raise AssertionError(f"Not all hash slots are assigned: {info_raw}")
    if count_assigned_slots(nodes) != 16384:
        raise AssertionError("The master slot ranges do not cover all 16,384 slots.")
    if info.get("cluster_slots_fail") != "0":
        raise AssertionError(f"The cluster reports failed slots: {info_raw}")

    master_ids = {str(master["id"]) for master in masters}
    for replica in replicas:
        if replica["master_id"] not in master_ids or replica["link_state"] != "connected":
            raise AssertionError(f"Replica is not linked to a healthy master: {replica}")
    replicated_master_ids = {str(replica["master_id"]) for replica in replicas}
    if replicated_master_ids != master_ids:
        raise AssertionError(
            "Every primary must have exactly one reachable replica; "
            f"replicated primaries={replicated_master_ids}, primaries={master_ids}."
        )

    example_keys = ("rate:client:A", "rate:client:B", "rate:client:C")
    for key in example_keys:
        slot = int(valkey_cli(service, "cluster", "keyslot", key))
        owner = owner_service_for_slot(nodes, slot)
        print(f"Hash-slot routing: {key} -> slot {slot} -> {owner}")

    tagged_keys = client_keys("locality-check")
    tagged_slots = [
        int(valkey_cli(service, "cluster", "keyslot", key)) for key in tagged_keys
    ]
    if len(set(tagged_slots)) != 1:
        raise AssertionError(
            "Hash-tagged keys for one client must share a slot; "
            f"keys={tagged_keys}, slots={tagged_slots}."
        )
    print(
        "Hash-tag locality verified: "
        f"{', '.join(tagged_keys)} -> slot {tagged_slots[0]}."
    )

    print(
        "Topology verified: cluster_state=ok, 3 masters, 3 connected replicas, "
        "16384 slots assigned."
    )


def wait_for_apps(timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    pending = set(APP_URLS)
    while pending and time.monotonic() < deadline:
        for base_url in tuple(pending):
            try:
                if requests.get(f"{base_url}/docs", timeout=2).status_code == 200:
                    pending.remove(base_url)
            except requests.RequestException:
                pass
        if pending:
            time.sleep(0.5)

    if pending:
        raise AssertionError(f"Application instances did not become ready: {pending}")


def verify_shared_limit() -> None:
    client_id = f"cluster-smoke-{uuid.uuid4()}"
    encoded_client_id = quote(client_id, safe="")
    try:
        reset = requests.post(
            f"{APP_URLS[0]}/client/{encoded_client_id}", timeout=5
        )
        reset.raise_for_status()

        statuses: dict[int, int] = {}
        for request_number in range(MAX_REQUESTS + 10):
            base_url = APP_URLS[request_number % len(APP_URLS)]
            response = requests.post(
                f"{base_url}/client/{encoded_client_id}/increment", timeout=5
            )
            statuses[response.status_code] = statuses.get(response.status_code, 0) + 1

        if statuses.get(200) != MAX_REQUESTS or statuses.get(429) != 10:
            raise AssertionError(
                f"Global limit was not enforced across app instances: {statuses}"
            )
        print(
            f"Shared limit verified across 3 app instances: "
            f"{statuses.get(200)} accepted, {statuses.get(429)} rejected."
        )
    finally:
        requests.post(
            f"{APP_URLS[-1]}/client/{encoded_client_id}", timeout=5
        ).raise_for_status()


def verify_abuse_detection() -> None:
    client_id = f"cluster-abuse-{uuid.uuid4()}"
    encoded_client_id = quote(client_id, safe="")
    try:
        requests.post(
            f"{APP_URLS[0]}/client/{encoded_client_id}", timeout=5
        ).raise_for_status()

        for request_number in range(MAX_REQUESTS):
            response = requests.post(
                f"{APP_URLS[request_number % len(APP_URLS)]}"
                f"/client/{encoded_client_id}/increment",
                timeout=5,
            )
            if response.status_code != 200:
                raise AssertionError(
                    "Client reached the limit too early during abuse verification: "
                    f"request={request_number + 1}, status={response.status_code}."
                )

        for blocked_request in range(10):
            response = requests.post(
                f"{APP_URLS[blocked_request % len(APP_URLS)]}"
                f"/client/{encoded_client_id}/increment",
                timeout=5,
            )
            if response.status_code != 429:
                raise AssertionError(
                    "Expected HTTP 429 before the abuse ban was active: "
                    f"blocked_request={blocked_request + 1}, "
                    f"status={response.status_code}."
                )

        banned = requests.post(
            f"{APP_URLS[-1]}/client/{encoded_client_id}/increment", timeout=5
        )
        if banned.status_code != 403:
            raise AssertionError(
                f"Expected HTTP 403 after the abuse threshold; got {banned.status_code}."
            )
        retry_after = int(banned.headers.get("Retry-After", "0"))
        if not 1 <= retry_after <= 60:
            raise AssertionError(f"Invalid abuse ban Retry-After value: {retry_after}.")

        log_contents = "".join(
            path.read_text(encoding="utf-8")
            for path in Path("logs").glob("app*.log")
            if path.exists()
        )
        if '"event": "ABUSE_DETECTED"' not in log_contents:
            raise AssertionError("ABUSE_DETECTED was not written to an application log.")

        print(
            "Abuse detection verified: 10 blocked requests created a ban, "
            f"next request returned 403, Retry-After={retry_after}s, "
            "and ABUSE_DETECTED was logged."
        )
    finally:
        requests.post(
            f"{APP_URLS[-1]}/client/{encoded_client_id}", timeout=5
        ).raise_for_status()


def owner_service_for_slot(nodes: Sequence[dict[str, object]], slot: int) -> str:
    for node in nodes:
        if "master" not in node["flags"]:
            continue
        for raw_range in node["slots"]:
            if raw_range.startswith("["):
                continue
            match = re.fullmatch(r"(\d+)-(\d+)", str(raw_range))
            if match and int(match.group(1)) <= slot <= int(match.group(2)):
                return str(node["service"])
            if str(raw_range).isdigit() and int(str(raw_range)) == slot:
                return str(node["service"])
    raise AssertionError(f"No primary owns hash slot {slot}.")


def verify_primary_failover() -> None:
    client_id = f"cluster-failover-{uuid.uuid4()}"
    encoded_client_id = quote(client_id, safe="")
    seed, _ = get_healthy_node()
    response = requests.post(
        f"{APP_URLS[0]}/client/{encoded_client_id}/increment", timeout=5
    )
    response.raise_for_status()
    slot = int(
        valkey_cli(seed, "cluster", "keyslot", sliding_window_key(client_id))
    )
    nodes = parse_cluster_nodes(valkey_cli(seed, "cluster", "nodes"))
    owner = owner_service_for_slot(nodes, slot)
    started_at = time.monotonic()

    compose("stop", owner)
    try:
        replacement_seen = False
        application_recovered = False
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            try:
                healthy, _ = get_healthy_node(excluded={owner})
                current_nodes = parse_cluster_nodes(
                    valkey_cli(healthy, "cluster", "nodes")
                )
                new_owner = owner_service_for_slot(current_nodes, slot)
                if new_owner != owner:
                    replacement_seen = True

                for base_url in APP_URLS:
                    try:
                        status = requests.get(
                            f"{base_url}/client/{encoded_client_id}", timeout=3
                        )
                        if (
                            status.status_code == 200
                            and status.json().get("requests_numb") == 1
                        ):
                            application_recovered = True
                            break
                    except requests.RequestException:
                        pass
                if replacement_seen and application_recovered:
                    break
            except (AssertionError, subprocess.CalledProcessError):
                pass
            time.sleep(0.5)

        elapsed = time.monotonic() - started_at
        if not replacement_seen or not application_recovered:
            raise AssertionError(
                "Primary failover did not complete within 45 seconds; "
                f"replacement_seen={replacement_seen}, "
                f"application_recovered={application_recovered}."
            )
        print(
            f"Primary failover verified for {owner}; replacement and application "
            f"recovery completed in {elapsed:.2f}s."
        )
    finally:
        compose("start", owner)
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            try:
                get_healthy_node()
                break
            except AssertionError:
                time.sleep(0.5)


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify the Docker Valkey cluster.")
    parser.add_argument(
        "--failover",
        action="store_true",
        help="Also stop the primary owning a test key and verify replica promotion.",
    )
    args = parser.parse_args()

    try:
        verify_topology()
        wait_for_apps()
        verify_shared_limit()
        verify_abuse_detection()
        if args.failover:
            verify_primary_failover()
        return 0
    except (AssertionError, requests.RequestException, subprocess.CalledProcessError) as exc:
        print(f"Cluster verification failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
