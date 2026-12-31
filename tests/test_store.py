import json
import os
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from sls.store import Store  # noqa: E402


def _run(db, code):
    """Run `code` in a fresh interpreter (like a server restart) against the given database file."""
    env = dict(os.environ, SLS_DB=db)
    out = subprocess.run([sys.executable, "-c", "import server, json\n" + code], cwd=ROOT, env=env,
                         capture_output=True, text=True, timeout=120)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout.strip().splitlines()[-1])


class StoreTests(unittest.TestCase):
    def test_runs_survive_reopen(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "sub", "h.db")  # missing folder is created
            s = Store(path)
            run = {"id": 1, "time": "10:00:00", "summary": {"source": "s3", "handler": "x.y", "delivery": "async", "final": "error"},
                   "result": {"mode": "async", "attempts": []}, "event": {"a": 1}}
            s.add_run(run)
            s.set_meta("live", {"seed": 5, "count": 3})
            s2 = Store(path)
            self.assertEqual(s2.load_runs(), [run])
            self.assertEqual(s2.get_meta("live"), {"seed": 5, "count": 3})
            self.assertEqual(s2.info()["runs"], 1)

    def test_clear(self):
        s = Store(":memory:")
        s.add_run({"id": 1, "time": "t", "summary": {}, "result": {}, "event": None})
        s.clear_runs()
        self.assertEqual(s.load_runs(), [])


class RestartTests(unittest.TestCase):
    def test_history_and_sequence_continue_after_restart(self):
        with tempfile.TemporaryDirectory() as d:
            db = os.path.join(d, "h.db")
            label = "[(r['id'], r['summary']['label'], r['summary']['final']) for r in server.RUNS]"
            _run(db, "server.live_reset(77)\nfor _ in range(5): server.live_step()\nprint(json.dumps(1))")
            after = _run(db, f"server.live_step()\nprint(json.dumps([len(server.RUNS), server.LIVE['seed'], {label}]))")
            self.assertEqual(after[0], 6)          # 5 saved runs were reloaded, one more added
            self.assertEqual(after[1], 77)         # same seed
            control = _run(":memory:", f"server.live_reset(77)\nfor _ in range(6): server.live_step()\nprint(json.dumps([6, 77, {label}]))")
            self.assertEqual(after[2], control[2])  # identical to an uninterrupted run of 6 events

    def test_clear_history_persists(self):
        with tempfile.TemporaryDirectory() as d:
            db = os.path.join(d, "h.db")
            _run(db, "server.live_reset(3)\nserver.live_step()\nserver.RUNS.clear()\nserver.STORE.clear_runs()\nprint(json.dumps(1))")
            self.assertEqual(_run(db, "print(json.dumps(len(server.RUNS)))"), 0)


if __name__ == "__main__":
    unittest.main()
