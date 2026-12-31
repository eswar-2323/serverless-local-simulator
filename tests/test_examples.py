import json
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

os.environ["SLS_DB"] = ":memory:"  # tests never touch the real history database
import server  # noqa: E402
from sls import events, runtime  # noqa: E402

E = "functions.examples."


def call(name, event, **kw):
    return runtime.invoke(E + name, event, **kw)


class ExampleHandlers(unittest.TestCase):
    def test_create_order_valid(self):
        r = call("create_order", events.apigw_http("POST", "/orders", body={"item": "pen", "qty": 3}))
        self.assertEqual(r["status"], "success")
        self.assertEqual(r["response"]["statusCode"], 201)
        self.assertEqual(json.loads(r["response"]["body"])["qty"], 3)

    def test_create_order_validation_is_a_400_not_an_error(self):
        r = call("create_order", events.apigw_http("POST", "/orders", body={"item": "pen", "qty": 0}))
        self.assertEqual(r["status"], "success")
        self.assertEqual(r["response"]["statusCode"], 400)

    def test_create_order_crash_is_a_function_error(self):
        r = call("create_order", events.apigw_http("POST", "/orders", body={"item": "crash", "qty": 1}))
        self.assertEqual(r["status"], "error")
        self.assertEqual(r["error"]["type"], "RuntimeError")

    def test_get_user_404(self):
        r = call("get_user", events.apigw_http(path="/users", query={"id": "999"}))
        self.assertEqual(r["response"]["statusCode"], 404)

    def test_resize_image_skips_and_limits(self):
        self.assertEqual(call("resize_image", events.s3_put(key="a/notes.txt"))["status"], "success")
        self.assertEqual(call("resize_image", events.s3_put(key="a/x.jpg", size=1024))["status"], "success")
        too_big = call("resize_image", events.s3_put(key="a/x.jpg", size=12 * 1024 * 1024))
        self.assertEqual(too_big["status"], "error")

    def test_stream_processor_reports_bad_record(self):
        ev = events.dynamodb_stream(items=[{"id": "1", "status": "NEW"}, {"id": "2", "status": "BAD"}])
        r = call("stream_processor", ev)
        failures = r["response"]["batchItemFailures"]
        self.assertEqual(len(failures), 1)
        self.assertEqual(failures[0]["itemIdentifier"], ev["Records"][1]["dynamodb"]["SequenceNumber"])

    def test_sns_and_schedule(self):
        self.assertEqual(call("notify_subscribers", events.sns(message='{"type": "x"}'))["response"]["notified"], 1)
        self.assertEqual(call("nightly_report", events.eventbridge_schedule())["response"]["rows"], 128)

    def test_time_aware_stops_before_timeout(self):
        r = call("time_aware", {}, timeout_s=2)
        self.assertEqual(r["status"], "success")
        self.assertTrue(r["response"]["stopped_early"])


class DiscoveryAndPresets(unittest.TestCase):
    def test_discovers_handlers_in_every_module(self):
        names = server.function_list()
        self.assertIn("functions.handlers.api_hello", names)
        self.assertIn("functions.examples.create_order", names)
        self.assertFalse(any(".__" in n or n.split(".")[-1].startswith("_") for n in names))

    def test_every_preset_points_at_a_real_handler(self):
        names = set(server.function_list())
        for source, items in server.presets().items():
            self.assertIn(source, events.SOURCES)
            for p in items:
                self.assertIn(p["handler"], names, p["name"])
                self.assertIsInstance(p["event"], dict)


class CodeEndpointGuardrails(unittest.TestCase):
    def test_read_roundtrip(self):
        data = server.read_code("functions.examples")
        self.assertEqual(data["path"], "functions/examples.py")
        self.assertIn("def create_order", data["text"])

    def test_rejects_unsafe_module_names(self):
        for bad in ["../server", "functions/../server", "functions.", "os.path", "functions.nope", "", None, "functions.__init__"]:
            with self.assertRaises(ValueError, msg=repr(bad)):
                server.read_code(bad)

    def test_syntax_error_is_rejected_and_file_untouched(self):
        before = server.read_code("functions.examples")["text"]
        with self.assertRaises(ValueError) as ctx:
            server.write_code("functions.examples", before + "\ndef broken(:\n")
        self.assertIn("line", str(ctx.exception))
        self.assertEqual(server.read_code("functions.examples")["text"], before)

    def test_valid_save_roundtrips(self):
        before = server.read_code("functions.examples")["text"]
        try:
            server.write_code("functions.examples", before + "\n# edited in a test\n")
            self.assertIn("# edited in a test", server.read_code("functions.examples")["text"])
        finally:
            server.write_code("functions.examples", before)
        self.assertEqual(server.read_code("functions.examples")["text"], before)


if __name__ == "__main__":
    unittest.main()
