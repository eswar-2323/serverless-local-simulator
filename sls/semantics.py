"""First-cut failure semantics (prototype of the O3 contribution).

- invoke_async: Lambda asynchronous invocation. Up to 2 retries, backoff 1 min then 2 min
  (scaled by time_scale so local runs stay fast), then the event goes to a dead-letter store.
- run_sqs: SQS event source mapping. A failed batch (or the items reported in
  batchItemFailures) becomes visible again, ApproximateReceiveCount grows, and a message
  that reaches maxReceiveCount is moved to the DLQ.

fail_first=N is built-in fault injection: the first N invocations fail with InjectedFault
before the handler runs, so retry paths can be exercised deterministically.
"""
import time
import uuid

from . import events, runtime

ASYNC_BACKOFF_S = (60, 120)

# Cloud-side failures the simulator can inject, with the message AWS would report.
FAULTS = {
    "InjectedFault": None,
    "ThrottlingException": "Rate exceeded",
    "ServiceUnavailable": "The service is temporarily unable to handle the request",
    "Runtime.OutOfMemory": "Function ran out of memory",
    "EC2ThrottledException": "Execution environment could not be provisioned, retry later",
}


def _attempt(handler, event, n_invocation, fail_first, fault_type="InjectedFault", **kw):
    if n_invocation <= fail_first:
        message = FAULTS.get(fault_type) or f"fault injected on invocation {n_invocation}"
        return {
            "request_id": str(uuid.uuid4()),
            "handler": handler,
            "status": "error",
            "error": {"type": fault_type, "message": message},
            "logs": [],
            "duration_ms": 0,
            "injected": True,
        }
    return runtime.invoke(handler, event, **kw)


def invoke_async(handler, event, max_retries=2, time_scale=0.0, fail_first=0, fault_type="InjectedFault", **kw):
    attempts = []
    for n in range(1, max_retries + 2):
        result = _attempt(handler, event, n, fail_first, fault_type, **kw)
        result["attempt"] = n
        attempts.append(result)
        if result["status"] == "success":
            return {"mode": "async", "final": "success", "attempts": attempts, "dead_letter": None}
        if n <= max_retries:
            delay = ASYNC_BACKOFF_S[min(n - 1, len(ASYNC_BACKOFF_S) - 1)]
            result["next_retry_after_s"] = delay
            time.sleep(delay * time_scale)
    return {"mode": "async", "final": "failed", "attempts": attempts, "dead_letter": event}


def _failed_ids(result, batch):
    """Which messages of the batch go back to the queue after this invocation."""
    if result["status"] != "success":
        return [m["messageId"] for m in batch]  # whole batch fails
    response = result.get("response")
    if isinstance(response, dict) and "batchItemFailures" in response:
        listed = {f["itemIdentifier"] for f in response["batchItemFailures"]}
        return [m["messageId"] for m in batch if m["messageId"] in listed]
    return []


def run_sqs(handler, bodies, batch_size=10, max_receive_count=3, fail_first=0, fault_type="InjectedFault", max_polls=50, **kw):
    queue = [{"messageId": str(uuid.uuid4()), "body": b, "receive_count": 0} for b in bodies]
    delivered, dlq, polls = [], [], []
    invocation = 0
    while queue and len(polls) < max_polls:
        batch, queue = queue[:batch_size], queue[batch_size:]
        for m in batch:
            m["receive_count"] += 1
        event = events.sqs(list(batch))
        invocation += 1
        result = _attempt(handler, event, invocation, fail_first, fault_type, **kw)
        failed = set(_failed_ids(result, batch))
        poll = {
            "poll": len(polls) + 1,
            "status": result["status"],
            "messages": [{"body": m["body"], "receive_count": m["receive_count"]} for m in batch],
            "returned_to_queue": [],
            "moved_to_dlq": [],
            "deleted": [],
            "result": result,
        }
        for m in batch:
            if m["messageId"] not in failed:
                delivered.append(m["body"])
                poll["deleted"].append(m["body"])
            elif m["receive_count"] >= max_receive_count:
                dlq.append(m["body"])
                poll["moved_to_dlq"].append(m["body"])
            else:
                queue.append(m)  # visible again after the visibility timeout
                poll["returned_to_queue"].append(m["body"])
        polls.append(poll)
    return {"mode": "sqs", "delivered": delivered, "dead_letter": dlq, "left_in_queue": [m["body"] for m in queue], "polls": polls}
