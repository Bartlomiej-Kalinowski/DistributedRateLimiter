from __future__ import annotations

import os
from collections.abc import Sequence

from valkey import Valkey
from valkey.cluster import ClusterNode, ValkeyCluster
from valkey.exceptions import ValkeyError

from app_settings import AppSettings

def parse_cluster_nodes(value: str) -> list[tuple[str, int]]:
    if not value.strip():
        raise ValueError("VALKEY_CLUSTER_NODES must contain at least one host:port pair.")

    nodes: list[tuple[str, int]] = []
    for raw_node in value.split(","):
        node = raw_node.strip()
        if not node or ":" not in node:
            raise ValueError(
                f"Invalid Valkey cluster node '{raw_node}'; expected host:port."
            )

        host, raw_port = node.rsplit(":", 1)
        if not host:
            raise ValueError(f"Invalid Valkey cluster node '{raw_node}'; host is empty.")

        try:
            port = int(raw_port)
        except ValueError as exc:
            raise ValueError(
                f"Invalid Valkey cluster node '{raw_node}'; port must be an integer."
            ) from exc

        if not 1 <= port <= 65535:
            raise ValueError(
                f"Invalid Valkey cluster node '{raw_node}'; port is out of range."
            )
        nodes.append((host, port))

    return nodes


def _connect_cluster(
    nodes: Sequence[tuple[str, int]],
    settings: AppSettings,
) -> ValkeyCluster:
    startup_nodes = [ClusterNode(host=host, port=port) for host, port in nodes]
    try:
        client = ValkeyCluster(
            startup_nodes=startup_nodes,
            decode_responses=True,
            require_full_coverage=True,
            socket_connect_timeout=settings.valkey_connect_timeout,
            socket_timeout=settings.valkey_socket_timeout,
        )
        client.ping()
        return client
    except (OSError, ValkeyError) as exc:
        configured_nodes = ", ".join(f"{host}:{port}" for host, port in nodes)
        raise ConnectionError(
            f"Could not connect to the Valkey cluster through {configured_nodes}."
        ) from exc


def create_valkey_client(settings: AppSettings) -> Valkey | ValkeyCluster:
    mode = os.getenv("VALKEY_MODE", "standalone").strip().lower()
    if mode == "cluster":
        nodes = parse_cluster_nodes(os.getenv("VALKEY_CLUSTER_NODES", ""))
        return _connect_cluster(nodes, settings)

    if mode != "standalone":
        raise ValueError("VALKEY_MODE must be either 'standalone' or 'cluster'.")

    host = os.getenv("VALKEY_HOST", "localhost")
    port_value = os.getenv("VALKEY_PORT", "6379")
    try:
        port = int(port_value)
    except ValueError as exc:
        raise ValueError("VALKEY_PORT must be an integer.") from exc

    return Valkey(
        host=host,
        port=port,
        db=0,
        decode_responses=True,
        socket_connect_timeout=settings.valkey_connect_timeout,
        socket_timeout=settings.valkey_socket_timeout,
    )
