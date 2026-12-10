from __future__ import annotations

import unittest

from test_cluster import (
    count_assigned_slots,
    owner_service_for_slot,
    parse_cluster_info,
    parse_cluster_nodes as parse_cluster_output,
)
from rate_limit_keys import client_keys
from valkey_connection import parse_cluster_nodes as parse_seed_nodes


class ParseClusterNodesTest(unittest.TestCase):
    def test_parses_multiple_nodes_and_whitespace(self) -> None:
        self.assertEqual(
            parse_seed_nodes("valkey-1:6379, valkey-2:6380"),
            [("valkey-1", 6379), ("valkey-2", 6380)],
        )

    def test_rejects_empty_configuration(self) -> None:
        with self.assertRaisesRegex(ValueError, "at least one"):
            parse_seed_nodes("")

    def test_rejects_missing_port(self) -> None:
        with self.assertRaisesRegex(ValueError, "expected host:port"):
            parse_seed_nodes("valkey-1")

    def test_rejects_empty_host(self) -> None:
        with self.assertRaisesRegex(ValueError, "host is empty"):
            parse_seed_nodes(":6379")

    def test_rejects_non_numeric_port(self) -> None:
        with self.assertRaisesRegex(ValueError, "port must be an integer"):
            parse_seed_nodes("valkey-1:cluster")

    def test_rejects_port_out_of_range(self) -> None:
        with self.assertRaisesRegex(ValueError, "out of range"):
            parse_seed_nodes("valkey-1:70000")


class ClusterOutputParsingTest(unittest.TestCase):
    def test_parses_cluster_info(self) -> None:
        self.assertEqual(
            parse_cluster_info("cluster_state:ok\r\ncluster_slots_assigned:16384\r\n"),
            {"cluster_state": "ok", "cluster_slots_assigned": "16384"},
        )

    def test_counts_slots_and_finds_owner(self) -> None:
        nodes = parse_cluster_output(
            "master-id valkey-1:6379@16379,valkey-1 master - 0 0 1 connected "
            "0-5460\n"
            "master-id-2 valkey-2:6379@16379,valkey-2 master - 0 0 2 connected "
            "5461-10922\n"
            "master-id-3 valkey-3:6379@16379,valkey-3 master - 0 0 3 connected "
            "10923-16383\n"
        )

        self.assertEqual(count_assigned_slots(nodes), 16384)
        self.assertEqual(owner_service_for_slot(nodes, 10923), "valkey-3")

    def test_prefers_announced_hostname_for_compose_service(self) -> None:
        nodes = parse_cluster_output(
            "master-id 172.19.0.2:6379@16379,valkey-2 master - 0 0 2 "
            "connected 0-16383\n"
        )

        self.assertEqual(nodes[0]["address"], "172.19.0.2:6379")
        self.assertEqual(nodes[0]["service"], "valkey-2")


class RateLimitKeysTest(unittest.TestCase):
    def test_builds_tagged_keys_for_all_modes(self) -> None:
        self.assertEqual(
            client_keys("client:A"),
            (
                "rate:{client:A}:sliding",
                "rate:{client:A}:fixed",
                "rate:{client:A}:naive",
                "rate:{client:A}:abuse",
                "rate:{client:A}:banned",
            ),
        )

    def test_all_modes_share_the_same_hash_tag(self) -> None:
        tags = [key.partition("{")[2].partition("}")[0] for key in client_keys("A")]

        self.assertEqual(tags, ["A", "A", "A", "A", "A"])


if __name__ == "__main__":
    unittest.main()
