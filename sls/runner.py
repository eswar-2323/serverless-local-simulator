"""Child-process entry point: python -m sls.runner <module.function>

Reads {"event", "context", "timeout_s"} as JSON on stdin, runs the handler and
prints one marker line with the JSON result. Handler prints go to stderr (logs).
"""
import importlib
import json
import sys
import time
import traceback

MARK = "__SLS_RESULT__"


class Context:
    def __init__(self, meta, timeout_s):
        self._deadline = time.monotonic() + timeout_s
        self.function_name = meta["function_name"]
        self.function_version = "$LATEST"
        self.memory_limit_in_mb = meta["memory_mb"]
        self.aws_request_id = meta["request_id"]
        self.invoked_function_arn = f"arn:aws:lambda:ap-south-1:123456789012:function:{meta['function_name']}"
        self.log_group_name = f"/aws/lambda/{meta['function_name']}"
        self.log_stream_name = "local/[$LATEST]" + meta["request_id"][:8]

    def get_remaining_time_in_millis(self):
        return max(0, int((self._deadline - time.monotonic()) * 1000))


def main():
    spec = sys.argv[1]
    data = json.load(sys.stdin)
    real_stdout = sys.stdout
    sys.stdout = sys.stderr  # handler print() output becomes the invocation log
    try:
        module_name, func_name = spec.rsplit(".", 1)
        handler = getattr(importlib.import_module(module_name), func_name)
        response = handler(data["event"], Context(data["context"], data["timeout_s"]))
        out = {"ok": True, "response": response}
    except Exception as exc:  # noqa: BLE001 - mirror Lambda: any exception is an invocation error
        out = {
            "ok": False,
            "error": {
                "type": type(exc).__name__,
                "message": str(exc),
                "trace": traceback.format_exc().splitlines(),
            },
        }
    real_stdout.write("\n" + MARK + json.dumps(out, default=str) + "\n")
    real_stdout.flush()


if __name__ == "__main__":
    main()
