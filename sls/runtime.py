"""Local runtime emulation: run a handler in an isolated process, like a fresh container."""
import json
import os
import subprocess
import sys
import time
import uuid

from .runner import MARK

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _text(value):
    if value is None:
        return ""
    return value.decode(errors="replace") if isinstance(value, bytes) else value


def _lines(text):
    return [line for line in _text(text).splitlines() if line.strip()]


def invoke(handler, event, timeout_s=3.0, memory_mb=128, function_name="local-fn"):
    """Invoke handler ("module.function") once. Returns a result dict.

    status is one of: success | error | timeout
    """
    request_id = str(uuid.uuid4())
    payload = json.dumps(
        {
            "event": event,
            "timeout_s": timeout_s,
            "context": {"function_name": function_name, "memory_mb": memory_mb, "request_id": request_id},
        }
    )
    env = dict(os.environ, PYTHONPATH=ROOT, PYTHONUNBUFFERED="1")
    start = time.monotonic()
    result = {"request_id": request_id, "handler": handler}
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "sls.runner", handler],
            input=payload,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            cwd=ROOT,
            env=env,
        )
    except subprocess.TimeoutExpired as exc:
        result.update(
            status="timeout",
            error={
                "type": "Task.TimedOut",
                "message": f"Task timed out after {timeout_s:.2f} seconds",
            },
            logs=_lines(exc.stderr),
        )
        result["duration_ms"] = round((time.monotonic() - start) * 1000)
        return result

    result["duration_ms"] = round((time.monotonic() - start) * 1000)
    result["logs"] = _lines(proc.stderr)
    marker_line = next((l for l in proc.stdout.splitlines() if l.startswith(MARK)), None)
    if marker_line is None:  # process crashed before reporting (e.g. import error)
        result.update(
            status="error",
            error={"type": "Runtime.ExitError", "message": f"runtime exited with code {proc.returncode}"},
        )
        return result
    out = json.loads(marker_line[len(MARK):])
    if out["ok"]:
        result.update(status="success", response=out["response"])
    else:
        result.update(status="error", error=out["error"])
    return result
