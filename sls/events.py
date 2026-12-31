"""Builders for AWS-shaped event payloads (the O2 reference: multiple event source types).

Each builder returns a dict that matches the structure a real Lambda receives
from that event source. Keyword arguments let you override the interesting fields.
"""
import base64
import datetime
import hashlib
import json
import time
import uuid

REGION = "ap-south-1"
ACCOUNT = "123456789012"


def _iso(ms=False):
    fmt = "%Y-%m-%dT%H:%M:%S.000Z" if ms else "%Y-%m-%dT%H:%M:%SZ"
    return datetime.datetime.now(datetime.timezone.utc).strftime(fmt)


def _md5(text):
    return hashlib.md5(text.encode()).hexdigest()


def apigw_http(method="GET", path="/hello", query=None, body=None, headers=None):
    """API Gateway HTTP API, payload format 2.0."""
    query = query or {}
    route = f"{method} {path}"
    return {
        "version": "2.0",
        "routeKey": route,
        "rawPath": path,
        "rawQueryString": "&".join(f"{k}={v}" for k, v in query.items()),
        "headers": {"content-type": "application/json", "host": "localhost", **(headers or {})},
        "queryStringParameters": query or None,
        "requestContext": {
            "accountId": ACCOUNT,
            "apiId": "localapi",
            "domainName": f"localapi.execute-api.{REGION}.amazonaws.com",
            "http": {
                "method": method,
                "path": path,
                "protocol": "HTTP/1.1",
                "sourceIp": "127.0.0.1",
                "userAgent": "sls-local/0.1",
            },
            "requestId": uuid.uuid4().hex[:8],
            "routeKey": route,
            "stage": "$default",
            "time": _iso(),
            "timeEpoch": int(time.time() * 1000),
        },
        "body": json.dumps(body) if body is not None else None,
        "isBase64Encoded": False,
    }


def s3_put(bucket="demo-bucket", key="uploads/report.csv", size=2048):
    """S3 ObjectCreated:Put notification."""
    return {
        "Records": [
            {
                "eventVersion": "2.1",
                "eventSource": "aws:s3",
                "awsRegion": REGION,
                "eventTime": _iso(ms=True),
                "eventName": "ObjectCreated:Put",
                "userIdentity": {"principalId": "AWS:LOCALUSER"},
                "requestParameters": {"sourceIPAddress": "127.0.0.1"},
                "responseElements": {
                    "x-amz-request-id": uuid.uuid4().hex[:16].upper(),
                    "x-amz-id-2": base64.b64encode(uuid.uuid4().bytes).decode(),
                },
                "s3": {
                    "s3SchemaVersion": "1.0",
                    "configurationId": "local-notification",
                    "bucket": {
                        "name": bucket,
                        "ownerIdentity": {"principalId": "LOCALOWNER"},
                        "arn": f"arn:aws:s3:::{bucket}",
                    },
                    "object": {
                        "key": key,
                        "size": size,
                        "eTag": _md5(key),
                        "sequencer": uuid.uuid4().hex[:18].upper(),
                    },
                },
            }
        ]
    }


def sqs(bodies=("hello",), queue="demo-queue"):
    """SQS event source mapping batch.

    Each item may be a plain string or a dict with body / messageId / receive_count.
    """
    records = []
    for item in bodies:
        if not isinstance(item, dict):
            item = {"body": str(item)}
        body = item["body"]
        now_ms = str(int(time.time() * 1000))
        records.append(
            {
                "messageId": item.get("messageId", str(uuid.uuid4())),
                "receiptHandle": base64.b64encode(uuid.uuid4().bytes).decode(),
                "body": body,
                "attributes": {
                    "ApproximateReceiveCount": str(item.get("receive_count", 1)),
                    "SentTimestamp": now_ms,
                    "SenderId": "AIDALOCALUSER",
                    "ApproximateFirstReceiveTimestamp": now_ms,
                },
                "messageAttributes": {},
                "md5OfBody": _md5(body),
                "eventSource": "aws:sqs",
                "eventSourceARN": f"arn:aws:sqs:{REGION}:{ACCOUNT}:{queue}",
                "awsRegion": REGION,
            }
        )
    return {"Records": records}


def sns(topic="demo-topic", subject="Test", message="hello from SNS"):
    """SNS notification delivered to Lambda."""
    topic_arn = f"arn:aws:sns:{REGION}:{ACCOUNT}:{topic}"
    return {
        "Records": [
            {
                "EventSource": "aws:sns",
                "EventVersion": "1.0",
                "EventSubscriptionArn": f"{topic_arn}:{uuid.uuid4()}",
                "Sns": {
                    "Type": "Notification",
                    "MessageId": str(uuid.uuid4()),
                    "TopicArn": topic_arn,
                    "Subject": subject,
                    "Message": message,
                    "Timestamp": _iso(ms=True),
                    "SignatureVersion": "1",
                    "MessageAttributes": {},
                },
            }
        ]
    }


def dynamodb_stream(table="orders", items=None):
    """DynamoDB Streams batch (NEW_AND_OLD_IMAGES)."""
    items = items or [{"id": "1", "status": "NEW"}, {"id": "2", "status": "NEW"}]
    arn = f"arn:aws:dynamodb:{REGION}:{ACCOUNT}:table/{table}/stream/2026-01-01T00:00:00.000"
    records = []
    for i, item in enumerate(items):
        image = {k: {"S": str(v)} for k, v in item.items()}
        records.append(
            {
                "eventID": uuid.uuid4().hex,
                "eventName": "INSERT",
                "eventVersion": "1.1",
                "eventSource": "aws:dynamodb",
                "awsRegion": REGION,
                "dynamodb": {
                    "ApproximateCreationDateTime": int(time.time()),
                    "Keys": {"id": image.get("id", {"S": str(i)})},
                    "NewImage": image,
                    "SequenceNumber": str(100000000000000000000 + i),
                    "SizeBytes": 64,
                    "StreamViewType": "NEW_AND_OLD_IMAGES",
                },
                "eventSourceARN": arn,
            }
        )
    return {"Records": records}


def eventbridge_schedule(rule="every-5-minutes"):
    """EventBridge scheduled (cron/rate) event."""
    rule_arn = f"arn:aws:events:{REGION}:{ACCOUNT}:rule/{rule}"
    return {
        "version": "0",
        "id": str(uuid.uuid4()),
        "detail-type": "Scheduled Event",
        "source": "aws.events",
        "account": ACCOUNT,
        "time": _iso(),
        "region": REGION,
        "resources": [rule_arn],
        "detail": {},
    }


SOURCES = {
    "apigw": (apigw_http, "API Gateway HTTP API (payload v2.0)"),
    "s3": (s3_put, "S3 ObjectCreated:Put notification"),
    "sqs": (sqs, "SQS batch via event source mapping"),
    "sns": (sns, "SNS topic notification"),
    "dynamodb": (dynamodb_stream, "DynamoDB Streams batch"),
    "schedule": (eventbridge_schedule, "EventBridge scheduled rule"),
}


def build(source, **params):
    if source not in SOURCES:
        raise KeyError(f"unknown event source: {source}")
    return SOURCES[source][0](**params)
