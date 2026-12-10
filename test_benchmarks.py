from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path

from benchmarks.run_experiments import (
    Observation,
    parse_float_list,
    parse_int_list,
    percentile,
    summarize_observations,
    write_results,
)


class MetricSummaryTest(unittest.TestCase):
    def test_summarizes_statuses_latency_and_accuracy(self) -> None:
        observations = [
            Observation(200, 10),
            Observation(200, 20, degraded=True),
            Observation(429, 30),
            Observation(None, 40, error="timeout"),
        ]

        row = summarize_observations(
            experiment="concurrency",
            topology="cluster",
            scenario="atomic",
            workload="requests=4",
            observations=observations,
            duration_s=2,
            expected_accepted=1,
        )

        self.assertEqual(row["requests_completed"], 3)
        self.assertEqual(row["throughput_rps"], 1.5)
        self.assertEqual(row["status_counts"], {"200": 2, "429": 1})
        self.assertEqual(row["transport_errors"], 1)
        self.assertEqual(row["degraded_responses"], 1)
        self.assertEqual(row["incorrect_over_admissions"], 1)
        self.assertEqual(row["latency_p95_ms"], 40)

    def test_percentile_uses_nearest_rank(self) -> None:
        self.assertEqual(percentile([1, 2, 3, 4, 5], 0.50), 3)
        self.assertEqual(percentile([1, 2, 3, 4, 5], 0.95), 5)
        self.assertEqual(percentile([], 0.95), 0.0)


class OutputSerializationTest(unittest.TestCase):
    def test_writes_json_and_csv_with_same_rows(self) -> None:
        row = summarize_observations(
            experiment="scaling",
            topology="standalone",
            scenario="rps=25",
            workload="unique_clients=20",
            observations=[Observation(200, 12)],
            duration_s=1,
            expected_accepted=1,
        )
        with tempfile.TemporaryDirectory() as directory:
            output_dir = Path(directory)
            write_results(output_dir, [row], {"experiment": "scaling"})

            payload = json.loads((output_dir / "results.json").read_text())
            with (output_dir / "results.csv").open(newline="", encoding="utf-8") as handle:
                csv_rows = list(csv.DictReader(handle))

        self.assertEqual(payload["results"], [row])
        self.assertEqual(len(csv_rows), 1)
        self.assertEqual(csv_rows[0]["experiment"], "scaling")
        self.assertEqual(json.loads(csv_rows[0]["status_counts"]), {"200": 1})


class ArgumentParsingTest(unittest.TestCase):
    def test_parses_positive_integer_and_float_lists(self) -> None:
        self.assertEqual(parse_int_list("20, 60"), [20, 60])
        self.assertEqual(parse_float_list("25,75.5"), [25.0, 75.5])

    def test_rejects_non_positive_lists(self) -> None:
        with self.assertRaises(Exception):
            parse_int_list("0,10")
        with self.assertRaises(Exception):
            parse_float_list("-1,25")


if __name__ == "__main__":
    unittest.main()
