"""Exercise HookRelay through its local Compose HTTP APIs."""
import base64
import concurrent.futures
from datetime import datetime
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid


def local(port_var, default):
    return f"http://127.0.0.1:{os.getenv(port_var, default)}"


OPS = local("OPS_PORT", "8081")
INGEST = local("INGEST_PORT", "8080")
MAILPIT = local("MAILPIT_PORT", "8025")
RABBIT = local("RABBITMQ_UI_PORT", "15672")
ADMIN = "Bearer " + os.getenv("OPS_API_KEY", "hookrelay-local-dev-ops-key-00000000")
BROKER = "Basic " + base64.b64encode(b"hookrelay:hookrelay").decode()


def call(base, path, *, method="GET", body=None, auth=None, expect=200, trace=None):
    headers = {}
    if auth:
        headers["Authorization"] = auth
    if trace:
        headers["X-Trace-ID"] = trace
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        response = urllib.request.urlopen(request, timeout=8)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        raw = response.read()
        assert response.code == expect, (method, path, response.code, raw)
        if trace:
            assert response.headers.get("X-Trace-ID") == trace
        return json.loads(raw) if raw and "application/json" in response.headers.get("Content-Type", "") else raw


def wait_for(check, description, seconds=25):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        outcome = check()
        if outcome:
            return outcome
        time.sleep(0.15)
    raise AssertionError(f"Timed out waiting for {description}")


def run():
    suffix = uuid.uuid4().hex[:12]
    trace = uuid.uuid4().hex
    tenant = call(OPS, "/v1/tenants", method="POST", auth=ADMIN, body={"name": f"smoke-{suffix}"}, expect=201)
    tenant_id = tenant["id"]
    query = f"?tenant_id={tenant_id}"
    key = f"Bearer {tenant['api_key']}"
    recipient = f"smoke-{suffix}@example.test"

    def endpoint(mode, event_type, expect=201, host="chaos-receiver:8080"):
        return call(OPS, "/v1/endpoints", method="POST", auth=ADMIN, expect=expect, body={
            "tenant_id": tenant_id, "url": f"http://{host}/{mode}", "subscribed_events": [event_type],
        })

    def submit(name, payload=None, *, email=False, auth=key, expect=202):
        event = {
            "tenant_id": tenant_id, "event_id": name, "event_type": f"test.{name}",
            "payload": {"number": 1} if payload is None else payload,
        }
        if email:
            event["email_recipient"] = recipient
        return call(INGEST, "/v1/events", auth=auth, method="POST", body=event, expect=expect, trace=trace)

    def deliveries(extra=""):
        return call(OPS, "/v1/deliveries" + query + extra, auth=ADMIN)

    def find(name, outcome, channel="WEBHOOK"):
        return next((d for d in deliveries()["items"] if
                     (d["event_id"], d["status"], d["channel"]) == (name, outcome, channel)), None)

    def attempts(delivery_id, extra=""):
        return call(OPS, f"/v1/deliveries/{delivery_id}/attempts" + query + extra, auth=ADMIN)

    def rabbit(path, **kwargs):
        return call(RABBIT, "/api/" + path, auth=BROKER, **kwargs)

    endpoint("ok", "test.ok", expect=400, host="127.0.0.1")
    ok = endpoint("ok", "test.ok")
    endpoint("flaky", "test.flaky")
    endpoint("rate-limit", "test.rate")
    dead = endpoint("dead", "test.dead")
    endpoint("unavailable", "test.unavailable")
    endpoint("slow", "test.slow")
    endpoint("ok", "test.fast")

    rotation = f"/v1/endpoints/{ok['id']}"
    staged = call(OPS, rotation + "/rotate-secret" + query, method="POST", auth=ADMIN)
    assert staged["signing_secret_next"] != ok["signing_secret"]
    assert call(OPS, rotation + "/rotate-secret" + query, method="POST", auth=ADMIN) == staged

    submit("ok", auth="Bearer wrong-key", expect=401)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(lambda _: submit("ok", email=True), range(6)))
    assert all(result["status"] == "queued" for result in results)
    submit("ok", {"number": 2}, email=True, expect=409)
    webhook = wait_for(lambda: find("ok", "DELIVERED"), "webhook delivery")
    email = wait_for(lambda: find("ok", "DELIVERED", "EMAIL"), "email delivery")
    assert email["provider_message_id"]
    search = urllib.parse.quote(f"to:{recipient}")
    wait_for(lambda: call(MAILPIT, "/api/v1/search?query=" + search).get("total", 0), "Mailpit email")
    assert len(deliveries()["items"]) == 2

    exchange = "exchanges/%2F/hookrelay.deliveries/publish"
    broker_message = {"delivery_id": webhook["id"], "version": 1, "route": "WEBHOOK", "trace_id": trace}
    assert rabbit(exchange, method="POST", body={
        "properties": {}, "routing_key": "WEBHOOK", "payload": json.dumps(broker_message), "payload_encoding": "string",
    })["routed"]
    call(OPS, rotation + "/promote-secret" + query, method="POST", auth=ADMIN)
    assert len(attempts(webhook["id"])["items"]) == 1

    submit("flaky")
    flaky = wait_for(lambda: find("flaky", "DELIVERED"), "two retries after HTTP 503")
    assert [a["status_code"] for a in attempts(flaky["id"])["items"]] == [204, 503, 503]

    submit("rate")
    limited = wait_for(lambda: find("rate", "DELIVERED"), "retry after HTTP 429")
    first = attempts(limited["id"], "&limit=1")
    assert first["has_more"] and first["items"][0]["status_code"] == 204
    second = attempts(limited["id"], f"&limit=1&cursor={first['next_cursor']}")
    assert not second["has_more"] and second["items"][0]["status_code"] == 429
    newer = datetime.fromisoformat(first["items"][0]["attempted_at"].replace("Z", "+00:00"))
    older = datetime.fromisoformat(second["items"][0]["attempted_at"].replace("Z", "+00:00"))
    assert (newer - older).total_seconds() >= 1

    before_dlq = rabbit("queues/%2F/hookrelay.WEBHOOK.DLQ").get("messages", 0)
    submit("dead")
    failed = wait_for(lambda: find("dead", "DLQ"), "410 to DLQ")
    wait_for(lambda: rabbit("queues/%2F/hookrelay.WEBHOOK.DLQ").get("messages", 0) > before_dlq, "broker DLQ message")
    replay = f"/v1/deliveries/{failed['id']}/replay" + query
    call(OPS, replay, method="POST", auth=ADMIN, expect=409)
    call(OPS, f"/v1/endpoints/{dead['id']}" + query, method="PATCH", auth=ADMIN, expect=204,
         body={"url": "http://chaos-receiver:8080/ok", "status": "ACTIVE"})
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        def replay_status(_):
            try:
                call(OPS, replay, method="POST", auth=ADMIN, expect=202)
            except AssertionError as error:
                assert error.args[0][2] == 409, error
                return 409
            return 202
        assert sorted(pool.map(replay_status, range(2))) == [202, 409]
    restored = wait_for(lambda: find("dead", "DELIVERED"), "successful replay")
    assert restored["id"] == failed["id"] and restored["run"] == 2
    assert [(a["run"], a["status_code"]) for a in attempts(restored["id"])["items"]] == [(2, 204), (1, 410)]

    submit("unavailable")
    submit("slow")
    submit("fast")
    wait_for(lambda: find("fast", "DELIVERED"), "healthy endpoint while the slow endpoint is in flight", seconds=4)
    wait_for(lambda: find("slow", "RETRYING"), "timeout scheduled for retry")
    first = deliveries("&limit=1&channel=WEBHOOK")
    second = deliveries(f"&limit=1&channel=WEBHOOK&cursor={first['next_cursor']}")
    assert first["items"][0]["id"] != second["items"][0]["id"]
    other = call(OPS, "/v1/tenants", method="POST", auth=ADMIN, body={"name": f"other-{suffix}"}, expect=201)
    assert call(OPS, f"/v1/deliveries?tenant_id={other['id']}", auth=ADMIN)["items"] == []
    call(OPS, f"/v1/deliveries/{webhook['id']}/attempts?tenant_id={other['id']}", auth=ADMIN, expect=404)
    assert "hookrelay_events_total" in call(INGEST, "/metrics").decode()
    assert len(attempts(webhook["id"])["items"]) == 1
    exhausted = wait_for(lambda: find("unavailable", "DLQ"), "attempt limit reached", seconds=35)
    assert exhausted["attempt_count"] == int(os.getenv("MAX_ATTEMPTS", "6"))
    assert all(a["status_code"] == 503 for a in attempts(exhausted["id"])["items"])
    print("HookRelay smoke test passed")


if __name__ == "__main__":
    run()
