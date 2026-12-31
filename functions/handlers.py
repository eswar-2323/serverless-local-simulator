"""Sample handlers. Write your own here, or point the simulator at any module.function."""
import json
import time


def api_hello(event, context):
    name = (event.get("queryStringParameters") or {}).get("name", "world")
    print(f"[{context.aws_request_id}] api_hello name={name}")
    return {
        "statusCode": 200,
        "headers": {"content-type": "application/json"},
        "body": json.dumps({"message": f"hello {name}"}),
    }


def s3_logger(event, context):
    for rec in event["Records"]:
        s3 = rec["s3"]
        print(f"object created: s3://{s3['bucket']['name']}/{s3['object']['key']} ({s3['object']['size']} bytes)")
    return {"processed": len(event["Records"])}


def sqs_worker(event, context):
    """body 'ok' succeeds, 'poison' always fails, 'flaky' fails until its 3rd receive."""
    failures = []
    for rec in event["Records"]:
        body = rec["body"]
        receives = int(rec["attributes"]["ApproximateReceiveCount"])
        if body == "poison" or (body == "flaky" and receives < 3):
            print(f"FAILED {body!r} (receive #{receives})")
            failures.append({"itemIdentifier": rec["messageId"]})
        else:
            print(f"processed {body!r} (receive #{receives})")
    return {"batchItemFailures": failures}


def echo(event, context):
    """Works for any event source: reports how many records arrived."""
    count = len(event.get("Records", [])) or 1
    print(f"received {count} record(s); remaining time {context.get_remaining_time_in_millis()} ms")
    return {"records": count, "keys": sorted(event.keys())}


def always_fail(event, context):
    raise RuntimeError("boom: unhandled error in handler")


def slow(event, context):
    print("sleeping 10s, longer than the timeout")
    time.sleep(10)
