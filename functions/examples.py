"""More example handlers. Edit anything here, or edit it from the Event lab in the browser.

Every run starts a fresh process, so a saved change applies on the very next run.
Signature for all handlers: def name(event, context)
"""
import json
import time
import zlib


def _http(status, body):
    return {"statusCode": status, "headers": {"content-type": "application/json"}, "body": json.dumps(body)}


# ---- API Gateway ------------------------------------------------------------

def create_order(event, context):
    """POST /orders. Validates the JSON body and answers with a proper HTTP status."""
    try:
        order = json.loads(event.get("body") or "{}")
    except json.JSONDecodeError:
        return _http(400, {"error": "body must be valid JSON"})
    item, qty = order.get("item"), order.get("qty", 0)
    if not item or not isinstance(qty, int) or qty <= 0:
        print(f"rejected order: item={item!r} qty={qty!r}")
        return _http(400, {"error": "item is required and qty must be a positive integer"})
    if item == "crash":
        raise RuntimeError("database connection lost")  # unhandled: Lambda reports a function error
    order_id = f"ord-{zlib.crc32(item.encode()) % 10000:04d}"
    print(f"created {order_id} for {qty} x {item}")
    return _http(201, {"orderId": order_id, "item": item, "qty": qty})


def get_user(event, context):
    """GET /users?id=42. Returns 404 for unknown ids."""
    users = {"42": {"name": "Ada"}, "7": {"name": "Linus"}}
    user_id = (event.get("queryStringParameters") or {}).get("id")
    user = users.get(user_id)
    if user is None:
        print(f"user {user_id!r} not found")
        return _http(404, {"error": f"user {user_id} not found"})
    return _http(200, {"id": user_id, **user})


# ---- S3 ---------------------------------------------------------------------

def resize_image(event, context):
    """Skips non-images, fails on files over 10 MB, otherwise 'resizes'."""
    for rec in event["Records"]:
        key, size = rec["s3"]["object"]["key"], rec["s3"]["object"]["size"]
        if not key.lower().endswith((".jpg", ".jpeg", ".png")):
            print(f"skipping {key}: not an image")
            continue
        if size > 10 * 1024 * 1024:
            raise ValueError(f"{key} is {size} bytes; the limit is 10 MB")
        print(f"resized {key} ({size} bytes) -> thumbnails/{key.split('/')[-1]}")
    return {"ok": True}


# ---- SNS --------------------------------------------------------------------

def notify_subscribers(event, context):
    """Handles both plain-text and JSON messages."""
    for rec in event["Records"]:
        message = rec["Sns"]["Message"]
        try:
            data = json.loads(message)
            print(f"structured message of type {data.get('type')!r}")
        except json.JSONDecodeError:
            print(f"text message: {message}")
    return {"notified": len(event["Records"])}


# ---- DynamoDB Streams -------------------------------------------------------

def stream_processor(event, context):
    """Reports records with status BAD in batchItemFailures (partial batch response)."""
    failures = []
    for rec in event["Records"]:
        image = rec["dynamodb"].get("NewImage", {})
        status = image.get("status", {}).get("S")
        print(f"{rec['eventName']} id={image.get('id', {}).get('S')} status={status}")
        if status == "BAD":
            failures.append({"itemIdentifier": rec["dynamodb"]["SequenceNumber"]})
    return {"batchItemFailures": failures}


# ---- EventBridge schedule ---------------------------------------------------

def nightly_report(event, context):
    print(f"report triggered by {event['resources'][0]} at {event['time']}")
    return {"rows": 128}


# ---- Using the context object -----------------------------------------------

def time_aware(event, context):
    """Works until about 0.8 s before the timeout, then returns what it finished."""
    done = 0
    while context.get_remaining_time_in_millis() > 800:
        time.sleep(0.2)
        done += 1
    print(f"stopping early with {context.get_remaining_time_in_millis()} ms left")
    return {"processed": done, "stopped_early": True}
