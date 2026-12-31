import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sls import events, runtime, semantics  # noqa: E402

H = "functions.handlers."


class EventShapes(unittest.TestCase):
    def test_every_source_builds(self):
        for name in events.SOURCES:
            self.assertIsInstance(events.build(name), dict, name)

    def test_required_fields(self):
        self.assertEqual(events.build("apigw")["version"], "2.0")
        self.assertEqual(events.build("s3")["Records"][0]["eventSource"], "aws:s3")
        self.assertEqual(events.build("sqs")["Records"][0]["attributes"]["ApproximateReceiveCount"], "1")
        self.assertEqual(events.build("sns")["Records"][0]["Sns"]["Type"], "Notification")
        self.assertEqual(events.build("dynamodb")["Records"][0]["eventSource"], "aws:dynamodb")
        self.assertEqual(events.build("schedule")["detail-type"], "Scheduled Event")

    def test_unknown_source(self):
        with self.assertRaises(KeyError):
            events.build("nope")


class Runtime(unittest.TestCase):
    def test_success_with_logs(self):
        r = runtime.invoke(H + "api_hello", events.build("apigw", query={"name": "kl"}))
        self.assertEqual(r["status"], "success")
        self.assertEqual(r["response"]["statusCode"], 200)
        self.assertTrue(any("name=kl" in line for line in r["logs"]))

    def test_error_is_captured(self):
        r = runtime.invoke(H + "always_fail", {})
        self.assertEqual(r["status"], "error")
        self.assertEqual(r["error"]["type"], "RuntimeError")

    def test_timeout(self):
        r = runtime.invoke(H + "slow", {}, timeout_s=1)
        self.assertEqual(r["status"], "timeout")

    def test_missing_handler(self):
        r = runtime.invoke("functions.handlers.nope", {})
        self.assertEqual(r["status"], "error")


class AsyncRetries(unittest.TestCase):
    def test_recovers_after_injected_faults(self):
        out = semantics.invoke_async(H + "echo", {}, fail_first=2)
        self.assertEqual(out["final"], "success")
        self.assertEqual(len(out["attempts"]), 3)

    def test_gives_up_after_two_retries(self):
        out = semantics.invoke_async(H + "always_fail", {"x": 1})
        self.assertEqual(out["final"], "failed")
        self.assertEqual(len(out["attempts"]), 3)  # 1 try + 2 retries
        self.assertEqual(out["dead_letter"], {"x": 1})


class SqsSemantics(unittest.TestCase):
    def test_partial_failure_and_dlq(self):
        out = semantics.run_sqs(H + "sqs_worker", ["ok", "flaky", "poison", "ok"], max_receive_count=3)
        self.assertEqual(sorted(out["delivered"]), ["flaky", "ok", "ok"])
        self.assertEqual(out["dead_letter"], ["poison"])
        self.assertEqual(out["left_in_queue"], [])
        # first poll: ok, ok deleted; flaky and poison go back
        first = out["polls"][0]
        self.assertEqual(sorted(first["returned_to_queue"]), ["flaky", "poison"])
        self.assertEqual(len(out["polls"]), 3)

    def test_no_message_lost_or_duplicated(self):
        bodies = ["ok", "flaky", "poison", "ok", "ok"]
        out = semantics.run_sqs(H + "sqs_worker", bodies, batch_size=2)
        self.assertEqual(sorted(out["delivered"] + out["dead_letter"] + out["left_in_queue"]), sorted(bodies))

    def test_whole_batch_fails_on_handler_error(self):
        out = semantics.run_sqs(H + "always_fail", ["a", "b"], max_receive_count=2)
        self.assertEqual(sorted(out["dead_letter"]), ["a", "b"])
        self.assertEqual(out["delivered"], [])


if __name__ == "__main__":
    unittest.main()
