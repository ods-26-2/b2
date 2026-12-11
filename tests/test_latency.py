from __future__ import annotations

import csv
import json
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

import run_latency
from tests.integration.flows import build_flows
from tests.integration.kafka_client import publish_and_measure


class LatencyTests(unittest.TestCase):
    def test_builds_only_flows_with_kafka_replies_and_blocks_s1_without_source(self):
        with patch.dict(os.environ, {}, clear=True):
            flows = build_flows()

        self.assertEqual(
            [flow.component for flow in flows],
            ["I2", "I9", "S1", "P6", "P7", "S2", "S3", "S4", "S5", "S6"],
        )
        self.assertTrue(flows[2].blocked_reason.startswith("Defina ODS_TEST_SOURCE_ID"))

    def test_requires_both_broker_endpoints(self):
        with self.assertRaisesRegex(RuntimeError, "ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS"):
            run_latency._configured_brokers({})
        with self.assertRaisesRegex(RuntimeError, "ODS_KAFKA_JETSON_BOOTSTRAP_SERVERS"):
            run_latency._configured_brokers(
                {"ODS_KAFKA_NUVEM_BOOTSTRAP_SERVERS": "cloud-test:9093"}
            )

    def test_enables_s1_flow_for_configured_test_source(self):
        with patch.dict(os.environ, {"ODS_TEST_SOURCE_ID": "test-source"}, clear=True):
            flows = build_flows()

        s1_flow = next(flow for flow in flows if flow.component == "S1")
        request = s1_flow.request
        if request is None:
            self.fail("S1 flow should be enabled for a configured test source.")
        self.assertEqual(request["source_id"], "test-source")
        self.assertFalse(s1_flow.blocked_reason)

    def test_measures_publish_to_correlated_response_without_reading_payload(self):
        state: dict[str, object] = {}
        response = {
            "correlation_id": "request-id",
            "payload": {"unexpected": object().__class__.__name__},
        }

        class FakeRecord:
            def error(self):
                return None

            def value(self):
                return json.dumps(response).encode("utf-8")

        class FakeConsumer:
            def __init__(self, _config):
                self.polled = False

            def subscribe(self, topics):
                state["topics"] = topics

            def assignment(self):
                return ["partition"]

            def poll(self, _timeout):
                if self.polled:
                    return None
                self.polled = True
                return FakeRecord()

            def close(self):
                state["closed"] = True

        class FakeProducer:
            def __init__(self, _config):
                pass

            def poll(self, _timeout):
                pass

            def produce(self, topic, *, key, value, callback):
                state["sent"] = (topic, key, json.loads(value.decode("utf-8")))
                callback(None, None)

            def flush(self, _timeout):
                return 0

        fake_kafka = types.ModuleType("confluent_kafka")
        fake_kafka.Consumer = FakeConsumer
        fake_kafka.Producer = FakeProducer
        fake_kafka.KafkaError = type("KafkaError", (), {"_PARTITION_EOF": -191})
        request = {"message_id": "request-id", "payload": {"request": True}}
        with (
            patch.dict(os.environ, {"ODS_KAFKA_BOOTSTRAP_SERVERS": "fake:9092"}),
            patch.dict(sys.modules, {"confluent_kafka": fake_kafka}),
            patch("tests.integration.kafka_client.time.perf_counter", side_effect=[2.0, 2.125]),
        ):
            received, latency_ms = publish_and_measure(
                "input",
                request,
                "output",
                lambda message: message.get("correlation_id") == request["message_id"],
                timeout=1,
            )

        self.assertEqual(state["topics"], ["output"])
        self.assertEqual(state["sent"], ("input", b"request-id", request))
        self.assertEqual(received, response)
        self.assertEqual(latency_ms, 125)
        self.assertTrue(state["closed"])

    def test_writes_latency_report(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            record = {
                "broker": "nuvem",
                "component": "S4",
                "flow": "clip query",
                "result": "MEDIDO",
                "latency_ms": "12.345",
                "detail": "",
            }
            report_path = Path(temporary_directory) / "report.csv"
            with patch.object(run_latency, "REPORT_PATH", report_path):
                run_latency._write_report([record])
            with report_path.open(encoding="utf-8-sig", newline="") as report:
                rows = list(csv.DictReader(report, delimiter=";"))
            self.assertEqual(rows[0]["Latência (ms)"], "12.345")
            self.assertEqual(rows[0]["Barramento"], "nuvem")


if __name__ == "__main__":
    unittest.main()
