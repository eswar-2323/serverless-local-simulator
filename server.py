"""Local event gateway + dashboard. Run: python server.py  ->  http://localhost:8000"""
import ast
import datetime
import json
import os
import random
import re
import sys
import threading
from urllib.parse import parse_qs, urlparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)

from sls import events, semantics, store  # noqa: E402

LOCK = threading.Lock()
# Run history lives in SQLite (data/history.db, or $SLS_DB) and is loaded into memory at startup.
STORE = store.Store(os.environ.get("SLS_DB") or os.path.join(ROOT, "data", "history.db"))
RUNS = STORE.load_runs()

# Three ready-made events the Overview page can simulate with one click.
SCENARIOS = [
    {
        "id": "order-api",
        "title": "Order API request",
        "blurb": "A customer calls GET /hello through API Gateway. The handler answers on the first attempt.",
        "source": "apigw",
        "handler": "functions.handlers.api_hello",
        "delivery": "direct",
        "event_params": {"query": {"name": "capstone"}},
    },
    {
        "id": "invoice-upload",
        "title": "Invoice upload",
        "blurb": "A file lands in S3. The first two deliveries fail with injected faults, so Lambda retries and the third attempt succeeds.",
        "source": "s3",
        "handler": "functions.handlers.s3_logger",
        "delivery": "async",
        "fail_first": 2,
        "event_params": {"bucket": "invoices", "key": "2026/10/invoice-1042.pdf", "size": 48213},
    },
    {
        "id": "payment-queue",
        "title": "Payment queue",
        "blurb": "Four payments arrive in one SQS batch. One succeeds late, one never succeeds, and the batch is retried until the bad message reaches the dead-letter queue.",
        "source": "sqs",
        "handler": "functions.handlers.sqs_worker",
        "delivery": "queue",
        "bodies": ["ok", "flaky", "poison", "ok"],
    },
]
SCENARIO_META = ("id", "title", "blurb")


FUNC_DIR = os.path.join(ROOT, "functions")
MODULE_RE = re.compile(r"^functions\.[a-z][a-z0-9_]*$")


def _module_path(module):
    if not MODULE_RE.match(module or ""):
        raise ValueError("invalid module name")
    path = os.path.join(FUNC_DIR, module.split(".")[1] + ".py")
    if not os.path.isfile(path):
        raise ValueError(f"no such module: {module}")
    return path


def function_list():
    """Every top-level function taking (event, context) in functions/*.py, found by parsing, not importing."""
    files = sorted((f for f in os.listdir(FUNC_DIR) if f.endswith(".py") and not f.startswith("_")),
                   key=lambda f: (f != "handlers.py", f))
    names = []
    for f in files:
        try:
            with open(os.path.join(FUNC_DIR, f), encoding="utf-8") as fh:
                tree = ast.parse(fh.read())
        except SyntaxError:
            continue  # a file with a syntax error is skipped until it is fixed
        for node in tree.body:
            if isinstance(node, ast.FunctionDef) and not node.name.startswith("_") and len(node.args.args) >= 2:
                names.append(f"functions.{f[:-3]}.{node.name}")
    return names


def read_code(module):
    path = _module_path(module)
    with open(path, encoding="utf-8") as f:
        return {"module": module, "path": os.path.relpath(path, ROOT).replace(os.sep, "/"), "text": f.read()}


def write_code(module, text):
    path = _module_path(module)
    try:
        compile(text, path, "exec")
    except SyntaxError as exc:
        raise ValueError(f"Syntax error on line {exc.lineno}: {exc.msg}") from None
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    os.replace(tmp, path)
    return read_code(module)


def presets():
    """Ready-made event variations per source, including ones that should fail."""
    mb = 1024 * 1024
    return {
        "apigw": [
            {"name": "GET /hello?name=Khan", "handler": "functions.handlers.api_hello",
             "event": events.apigw_http(query={"name": "Khan"})},
            {"name": "POST /orders, valid", "handler": "functions.examples.create_order",
             "event": events.apigw_http("POST", "/orders", body={"item": "notebook", "qty": 2})},
            {"name": "POST /orders, qty 0 (expect 400)", "handler": "functions.examples.create_order",
             "event": events.apigw_http("POST", "/orders", body={"item": "notebook", "qty": 0})},
            {"name": "POST /orders, item crash (handler raises)", "handler": "functions.examples.create_order",
             "event": events.apigw_http("POST", "/orders", body={"item": "crash", "qty": 1})},
            {"name": "GET /users?id=42", "handler": "functions.examples.get_user",
             "event": events.apigw_http(path="/users", query={"id": "42"})},
            {"name": "GET /users?id=999 (expect 404)", "handler": "functions.examples.get_user",
             "event": events.apigw_http(path="/users", query={"id": "999"})},
        ],
        "s3": [
            {"name": "cat.jpg, 2 MB", "handler": "functions.examples.resize_image",
             "event": events.s3_put(key="photos/cat.jpg", size=2 * mb)},
            {"name": "cat.jpg, 12 MB (too large, raises)", "handler": "functions.examples.resize_image",
             "event": events.s3_put(key="photos/cat.jpg", size=12 * mb)},
            {"name": "notes.txt (skipped)", "handler": "functions.examples.resize_image",
             "event": events.s3_put(key="docs/notes.txt", size=900)},
        ],
        "sqs": [
            {"name": "Three messages, one poison", "handler": "functions.handlers.sqs_worker",
             "event": events.sqs(["ok", "poison", "ok"])},
        ],
        "sns": [
            {"name": "Plain text message", "handler": "functions.examples.notify_subscribers",
             "event": events.sns(message="Maintenance window at 9 pm")},
            {"name": "JSON message", "handler": "functions.examples.notify_subscribers",
             "event": events.sns(message=json.dumps({"type": "order.created", "id": 42}))},
        ],
        "dynamodb": [
            {"name": "Two inserts", "handler": "functions.examples.stream_processor",
             "event": events.dynamodb_stream()},
            {"name": "Middle record has status BAD", "handler": "functions.examples.stream_processor",
             "event": events.dynamodb_stream(items=[{"id": "1", "status": "NEW"}, {"id": "2", "status": "BAD"}, {"id": "3", "status": "NEW"}])},
        ],
        "schedule": [
            {"name": "Nightly report rule", "handler": "functions.examples.nightly_report",
             "event": events.eventbridge_schedule("nightly-report")},
        ],
    }


def run_invocation(req):
    source = req.get("source", "apigw")
    delivery = req.get("delivery", "direct")
    handler = req["handler"]
    kw = {"timeout_s": float(req.get("timeout_s", 3))}
    fail_first = int(req.get("fail_first", 0))
    fault_type = req.get("fault_type", "InjectedFault")
    event = None
    if delivery == "queue":
        bodies = [b for b in req.get("bodies", []) if str(b).strip()]
        result = semantics.run_sqs(
            handler, bodies,
            batch_size=int(req.get("batch_size", 10)),
            max_receive_count=int(req.get("max_receive_count", 3)),
            fail_first=fail_first, fault_type=fault_type, **kw,
        )
    else:
        event = req.get("event") or events.build(source, **req.get("event_params", {}))
        if delivery == "async":
            result = semantics.invoke_async(handler, event, fail_first=fail_first, fault_type=fault_type, **kw)
        else:
            single = semantics._attempt(handler, event, 1, fail_first, fault_type, **kw)
            result = {"mode": "direct", "final": single["status"], "attempts": [dict(single, attempt=1)], "dead_letter": None}
    summary = {"source": source, "handler": handler, "delivery": delivery, "final": result.get("final")}
    if req.get("label"):
        summary["label"] = req["label"]
    if delivery == "queue":
        summary["final"] = "dead-lettered" if result["dead_letter"] else "all-delivered"
        summary["detail"] = f"{len(result['delivered'])} delivered, {len(result['dead_letter'])} in DLQ, {len(result['polls'])} poll{'s' if len(result['polls']) != 1 else ''}"
    else:
        attempts = result["attempts"]
        failed = sum(1 for a in attempts if a["status"] != "success")
        detail = f"{len(attempts)} attempt{'s' if len(attempts) != 1 else ''}"
        if failed:
            detail += f", {failed} failed ({attempts[-1]['error']['type'] if attempts[-1]['status'] != 'success' else attempts[0]['error']['type']})"
        response = attempts[-1].get("response")
        if isinstance(response, dict) and isinstance(response.get("statusCode"), int):
            summary["http"] = response["statusCode"]
            detail += f", HTTP {response['statusCode']}"
        summary["detail"] = detail
    run = {
        "id": len(RUNS) + 1,
        "time": datetime.datetime.now().strftime("%H:%M:%S"),
        "summary": summary,
        "result": result,
        "event": event,
    }
    RUNS.append(run)
    STORE.add_run(run)
    return run


def _http_message(response):
    try:
        return json.loads(response.get("body") or "{}").get("error") or ""
    except (ValueError, AttributeError):
        return ""


def collect_errors():
    """Flatten every failure from every run into one list, newest first."""
    items = []
    for run in reversed(RUNS):
        res, s = run["result"], run["summary"]
        base = {"run_id": run["id"], "time": run["time"], "source": s["source"],
                "handler": s["handler"].split(".")[-1], "delivery": s["delivery"],
                "scenario": s.get("label") or s["handler"].split(".")[-1]}
        found = []
        if res["mode"] == "sqs":
            for p in res["polls"]:
                r = p["result"]
                if r["status"] != "success":
                    found.append({"kind": "invocation", "label": f"Poll {p['poll']}", "status": r["status"],
                                  "type": r["error"]["type"], "message": r["error"]["message"],
                                  "outcome": "dead-lettered" if p["moved_to_dlq"] else "retried",
                                  "injected": bool(r.get("injected")), "trace": r["error"].get("trace", []),
                                  "logs": r.get("logs", [])})
                    continue
                for body, outcome in [(b, "retried") for b in p["returned_to_queue"]] + [(b, "dead-lettered") for b in p["moved_to_dlq"]]:
                    rc = next(m["receive_count"] for m in p["messages"] if m["body"] == body)
                    text = (f"'{body}' was reported in batchItemFailures on receive {rc} and returned to the queue."
                            if outcome == "retried" else
                            f"'{body}' failed on receive {rc}, reached the max receive count and moved to the dead-letter queue.")
                    found.append({"kind": "message", "label": f"Poll {p['poll']}", "status": "partial",
                                  "type": "BatchItemFailure", "message": text, "outcome": outcome,
                                  "injected": False, "trace": [], "logs": r.get("logs", []), "subject": body})
        else:
            last = len(res["attempts"])
            for a in res["attempts"]:
                if a["status"] == "success":
                    response = a.get("response")
                    if isinstance(response, dict) and isinstance(response.get("statusCode"), int) and response["statusCode"] >= 400:
                        code = response["statusCode"]
                        found.append({"kind": "response", "label": f"Attempt {a['attempt']}", "status": "http",
                                      "type": f"HTTP {code}",
                                      "message": f"The handler answered HTTP {code}" + (f": {_http_message(response)}." if _http_message(response) else "."),
                                      "outcome": "rejected", "injected": False, "trace": [], "logs": a.get("logs", [])})
                    continue
                if s["delivery"] == "direct":
                    outcome = "failed"
                elif a["attempt"] == last:
                    outcome = "dead-lettered"
                else:
                    outcome = "retried"
                found.append({"kind": "invocation", "label": f"Attempt {a['attempt']}", "status": a["status"],
                              "type": a["error"]["type"], "message": a["error"]["message"], "outcome": outcome,
                              "injected": bool(a.get("injected")), "trace": a["error"].get("trace", []),
                              "logs": a.get("logs", [])})
        for n, item in enumerate(found):
            items.append({**base, **item, "id": f"{run['id']}-{n}"})
    return items


def stats():
    items = collect_errors()
    invocations = sum(len(r["result"].get("attempts") or r["result"].get("polls") or []) for r in RUNS)
    count = lambda outcome: sum(1 for i in items if i["outcome"] == outcome)  # noqa: E731
    return {
        "runs": len(RUNS),
        "invocations": invocations,
        "errors": len(items),
        "retried": count("retried"),
        "dead_lettered": count("dead-lettered"),
        "rejected": count("rejected"),
        "failed": count("failed"),
    }


# ---- live simulation: seeded random events and faults ----------------------------------------

NAMES = ["Asha", "Ravi", "Meera", "Kiran", "Zoya", "Imran", "Lakshmi", "Dev"]
ITEMS = ["notebook", "pen", "laptop", "bag", "charger", "lamp"]
CLOUD_FAULTS = [f for f in semantics.FAULTS if f != "InjectedFault"]
LIVE = {"seed": None, "rng": None, "count": 0}


def live_reset(seed=None):
    """Start a fresh random sequence. The same seed always produces the same events and faults."""
    seed = random.randrange(1000, 10000) if seed in (None, "") else int(seed)
    LIVE.update(seed=seed, rng=random.Random(seed), count=0)
    RUNS.clear()
    STORE.clear_runs()
    STORE.set_meta("live", {"seed": seed, "count": 0})
    return seed


def random_request(rng):
    """One random event: a source, a handler, how it is delivered, and (sometimes) a cloud fault."""
    kind = rng.choices(["hello", "order", "user", "upload", "queue", "sns", "schedule", "timeout"],
                       weights=[20, 22, 12, 16, 14, 6, 5, 3])[0]
    fault = rng.choice(CLOUD_FAULTS)
    if kind == "hello":
        return {"label": "GET /hello", "source": "apigw", "handler": "functions.handlers.api_hello", "delivery": "direct",
                "event_params": {"query": {"name": rng.choice(NAMES)}},
                "fail_first": 1 if rng.random() < 0.06 else 0, "fault_type": fault}
    if kind == "order":
        roll = rng.random()
        item = "crash" if roll < 0.08 else rng.choice(ITEMS)
        qty = rng.choice([0, -1]) if 0.08 <= roll < 0.28 else rng.randint(1, 5)
        return {"label": "POST /orders", "source": "apigw", "handler": "functions.examples.create_order", "delivery": "direct",
                "event_params": {"method": "POST", "path": "/orders", "body": {"item": item, "qty": qty}}}
    if kind == "user":
        return {"label": "GET /users", "source": "apigw", "handler": "functions.examples.get_user", "delivery": "direct",
                "event_params": {"path": "/users", "query": {"id": rng.choice(["42", "7", "42", "7", "13", "999"])}}}
    if kind == "upload":
        big = rng.random() < 0.15  # oversized images make resize_image raise on every attempt
        ext = rng.choice(["jpg", "png"]) if big else rng.choice(["jpg", "png", "jpg", "txt", "pdf"])
        folder = "photos" if ext in ("jpg", "png") else "docs"
        size = rng.randint(11_000_000, 15_000_000) if big else rng.randint(40_000, 6_000_000)
        key = f"{folder}/{rng.choice(['cat', 'receipt', 'banner', 'scan', 'avatar'])}-{rng.randint(100, 999)}.{ext}"
        return {"label": "S3 upload", "source": "s3", "handler": "functions.examples.resize_image", "delivery": "async",
                "event_params": {"bucket": "uploads", "key": key, "size": size},
                "fail_first": rng.choices([0, 1, 2], [70, 20, 10])[0], "fault_type": fault}
    if kind == "queue":
        bodies = [rng.choices(["ok", "flaky", "poison"], [70, 15, 15])[0] for _ in range(rng.randint(2, 6))]
        return {"label": "SQS batch", "source": "sqs", "handler": "functions.handlers.sqs_worker", "delivery": "queue",
                "bodies": bodies, "fail_first": 1 if rng.random() < 0.10 else 0, "fault_type": fault}
    if kind == "sns":
        message = rng.choice(["Maintenance window at 9 pm", json.dumps({"type": "order.created", "id": rng.randint(1, 999)}), "Deploy finished"])
        return {"label": "SNS notification", "source": "sns", "handler": "functions.examples.notify_subscribers", "delivery": "direct",
                "event_params": {"topic": "alerts", "subject": "Update", "message": message}}
    if kind == "schedule":
        return {"label": "Scheduled report", "source": "schedule", "handler": "functions.examples.nightly_report", "delivery": "direct",
                "event_params": {"rule": "nightly-report"}}
    return {"label": "GET /report (slow)", "source": "apigw", "handler": "functions.handlers.slow", "delivery": "direct",
            "timeout_s": round(rng.uniform(0.5, 1.0), 1), "event_params": {"path": "/report"}}


def live_step():
    LIVE["count"] += 1
    run = run_invocation(random_request(LIVE["rng"]))
    STORE.set_meta("live", {"seed": LIVE["seed"], "count": LIVE["count"]})
    return run


def live_restore():
    """After a restart, pick the random sequence up where it stopped: same seed, same position."""
    saved = STORE.get_meta("live")
    if not saved:
        return live_reset()
    rng = random.Random(saved["seed"])
    for _ in range(saved["count"]):
        random_request(rng)  # replay the draws so the next event continues the sequence
    LIVE.update(seed=saved["seed"], rng=rng, count=saved["count"])


live_restore()


class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def _page(self, code=200):
        with open(os.path.join(ROOT, "ui", "index.html"), "rb") as f:
            self._send(code, f.read(), "text/html; charset=utf-8")

    def do_GET(self):
        path = self.path.split("?")[0]
        query = parse_qs(urlparse(self.path).query)
        if path in ("/", "/index.html"):
            return self._page()
        if path == "/healthz":  # used by the Docker health check
            return self._send(200, {"status": "ok"})
        if path == "/api/sources":
            return self._send(200, {k: {"description": d, "sample": b()} for k, (b, d) in events.SOURCES.items()})
        if path == "/api/functions":
            return self._send(200, function_list())
        if path == "/api/presets":
            return self._send(200, presets())
        if path == "/api/storage":
            return self._send(200, STORE.info())
        if path == "/api/live":
            return self._send(200, {"seed": LIVE["seed"], "count": LIVE["count"]})
        if path == "/api/code":
            try:
                return self._send(200, read_code(query.get("module", [""])[0]))
            except ValueError as exc:
                return self._send(400, {"error": str(exc)})
        if path == "/api/scenarios":
            return self._send(200, [{k: v for k, v in sc.items() if k not in ("event_params",)} for sc in SCENARIOS])
        if path == "/api/runs":
            return self._send(200, [r["summary"] | {"id": r["id"], "time": r["time"]} for r in reversed(RUNS)])
        if path == "/api/errors":
            return self._send(200, {"summary": stats(), "items": collect_errors()})
        if path == "/api/stats":
            return self._send(200, stats())
        if path.startswith("/api/"):
            return self._send(404, {"error": f"no such endpoint: {path}"})
        self._page(404)  # the page renders its own "no route" screen for unknown paths

    def do_POST(self):
        path = self.path.split("?")[0]
        try:
            if path == "/api/invoke":
                req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
                with LOCK:
                    return self._send(200, run_invocation(req))
            if path.startswith("/api/scenarios/") and path.endswith("/run"):
                sid = path.split("/")[3]
                sc = next((s for s in SCENARIOS if s["id"] == sid), None)
                if sc is None:
                    return self._send(404, {"error": f"unknown scenario: {sid}"})
                with LOCK:
                    return self._send(200, run_invocation({k: v for k, v in sc.items() if k not in SCENARIO_META}))
            if path == "/api/code":
                req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
                try:
                    with LOCK:
                        return self._send(200, write_code(req.get("module"), req.get("text", "")))
                except ValueError as exc:
                    return self._send(400, {"error": str(exc)})
            if path == "/api/live/step":
                with LOCK:
                    return self._send(200, live_step())
            if path == "/api/live/seed":
                req = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
                try:
                    with LOCK:
                        return self._send(200, {"seed": live_reset(req.get("seed"))})
                except (TypeError, ValueError):
                    return self._send(400, {"error": "seed must be a whole number"})
            if path == "/api/reset":
                with LOCK:
                    RUNS.clear()
                    STORE.clear_runs()
                return self._send(200, {"ok": True})
            self._send(404, {"error": f"no such endpoint: {path}"})
        except Exception as exc:  # noqa: BLE001
            self._send(400, {"error": f"{type(exc).__name__}: {exc}"})

    def log_message(self, fmt, *args):
        pass


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    # Local runs stay on loopback. The Docker image sets HOST=0.0.0.0 so the published port is reachable.
    host = os.environ.get("HOST", "127.0.0.1")
    print(f"Serverless local simulator on http://localhost:{port} (listening on {host})", flush=True)
    ThreadingHTTPServer((host, port), Handler).serve_forever()
