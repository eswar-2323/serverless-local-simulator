import json
import os
import random
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

os.environ["SLS_DB"] = ":memory:"  # tests never touch the real history database
import server  # noqa: E402
from sls import events  # noqa: E402


def sequence(seed, n):
    rng = random.Random(seed)
    return [json.dumps(server.random_request(rng), sort_keys=True) for _ in range(n)]


class SeededRandomness(unittest.TestCase):
    def test_same_seed_same_events(self):
        self.assertEqual(sequence(7, 100), sequence(7, 100))

    def test_different_seed_different_events(self):
        self.assertNotEqual(sequence(7, 100), sequence(8, 100))

    def test_every_random_request_is_runnable(self):
        handlers, labels = set(server.function_list()), set()
        for raw in sequence(1, 400):
            req = json.loads(raw)
            labels.add(req["label"])
            self.assertIn(req["handler"], handlers)
            self.assertIn(req["source"], events.SOURCES)
            self.assertIn(req["delivery"], ("direct", "async", "queue"))
            if req["delivery"] != "queue":  # the event must build without errors
                self.assertIsInstance(events.build(req["source"], **req["event_params"]), dict)
        self.assertEqual(len(labels), 8)  # all eight event kinds show up

    def test_live_reset_clears_history_and_reports_seed(self):
        server.live_step()
        self.assertEqual(server.live_reset(42), 42)
        self.assertEqual(len(server.RUNS), 0)
        self.assertEqual(server.LIVE["seed"], 42)

    def test_replaying_a_seed_replays_the_outcomes(self):
        def outcomes():
            server.live_reset(2026)
            for _ in range(12):
                server.live_step()
            return [(r["summary"]["label"], r["summary"]["final"], r["summary"].get("http")) for r in server.RUNS]
        self.assertEqual(outcomes(), outcomes())


class ErrorFeed(unittest.TestCase):
    def setUp(self):
        server.live_reset(1)

    def test_named_cloud_fault_reaches_the_error_list(self):
        server.run_invocation({"source": "s3", "handler": "functions.examples.resize_image", "delivery": "async",
                               "fail_first": 1, "fault_type": "ThrottlingException"})
        items = server.collect_errors()
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["type"], "ThrottlingException")
        self.assertEqual(items[0]["message"], "Rate exceeded")
        self.assertEqual(items[0]["outcome"], "retried")
        self.assertTrue(items[0]["injected"])

    def test_http_error_response_is_listed_as_rejected(self):
        run = server.run_invocation({"source": "apigw", "handler": "functions.examples.get_user", "delivery": "direct",
                                     "event_params": {"path": "/users", "query": {"id": "999"}}})
        self.assertEqual(run["summary"]["http"], 404)
        item = server.collect_errors()[0]
        self.assertEqual((item["type"], item["outcome"]), ("HTTP 404", "rejected"))
        self.assertIn("user 999 not found", item["message"])

    def test_successful_responses_are_not_errors(self):
        server.run_invocation({"source": "apigw", "handler": "functions.handlers.api_hello", "delivery": "direct"})
        self.assertEqual(server.collect_errors(), [])

    def test_error_ids_are_unique_and_stable(self):
        for _ in range(25):
            server.live_step()
        ids = [i["id"] for i in server.collect_errors()]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertEqual(ids, [i["id"] for i in server.collect_errors()])

    def test_stats_add_up(self):
        for _ in range(25):
            server.live_step()
        st = server.stats()
        self.assertEqual(st["errors"], st["retried"] + st["dead_lettered"] + st["rejected"] + st["failed"])
        self.assertEqual(st["runs"], 25)


if __name__ == "__main__":
    unittest.main()
