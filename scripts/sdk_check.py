"""Check that the official OpenAI Python client works against Flowgate with
only a base URL and key change (tests T1-11 and T2-18), and that a quota
refusal reaches it as RateLimitError (T3-15).

It first makes a tenant and key of its own through the admin API.

    pip install -r scripts/requirements-sdk.txt
    python scripts/sdk_check.py http://localhost:8080

FLOWGATE_ADMIN_KEY overrides the dev-only admin key of docker-compose.yml.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request

import openai

DEV_ADMIN_KEY = "fga_dev_only_not_for_production"


def admin(base: str, method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    req = urllib.request.Request(
        base + "/admin/v1" + path,
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={"Authorization": "Bearer " + os.environ.get("FLOWGATE_ADMIN_KEY", DEV_ADMIN_KEY)},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.load(resp)
    except urllib.error.HTTPError as e:
        return e.code, json.load(e)


def main() -> int:
    base = (sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080").rstrip("/").removesuffix("/v1")

    status, _ = admin(base, "POST", "/model-aliases", {"name": "chat-large", "backend_model": "model-v1"})
    assert status in (201, 409), status
    status, tenant = admin(base, "POST", "/tenants", {"name": f"sdk-check-{time.time_ns()}"})
    assert status == 201, tenant
    status, key = admin(base, "POST", f"/tenants/{tenant['id']}/keys", {"name": "sdk-check"})
    assert status == 201, key

    client = openai.OpenAI(base_url=base + "/v1", api_key=key["key"], max_retries=0, timeout=30)
    messages = [{"role": "user", "content": "Say hello"}]
    five_tokens = {"mock": {"completion_tokens": 5}}

    models = [m.id for m in client.models.list()]
    assert "chat-large" in models, models

    resp = client.chat.completions.create(model="chat-large", messages=messages, extra_body=five_tokens)
    assert resp.choices[0].message.content, resp
    assert resp.usage is not None and resp.usage.completion_tokens == 5, resp.usage

    chunks = list(
        client.chat.completions.create(
            model="chat-large",
            messages=messages,
            stream=True,
            stream_options={"include_usage": True},
            extra_body=five_tokens,
        )
    )
    text = "".join(c.choices[0].delta.content or "" for c in chunks if c.choices)
    assert text, chunks
    usage = chunks[-1].usage
    assert usage is not None and usage.completion_tokens == 5, chunks[-1]

    try:
        client.chat.completions.create(model="no-such-model", messages=messages)
    except openai.NotFoundError as e:
        assert e.code == "model_not_found", e
    else:
        raise AssertionError("an unknown model must raise NotFoundError")

    bad = openai.OpenAI(base_url=base + "/v1", api_key="fg_wrong", max_retries=0, timeout=30)
    try:
        bad.models.list()
    except openai.AuthenticationError as e:
        assert e.code == "invalid_api_key", e
    else:
        raise AssertionError("a bad key must raise AuthenticationError")

    # A request its tenant's bucket can never hold: a 429, which the client
    # raises as RateLimitError (T3-15).
    status, quota = admin(base, "PUT", f"/tenants/{tenant['id']}/quota", {"tokens_per_minute": 6000, "burst_tokens": 100})
    assert status == 200, quota
    try:
        client.chat.completions.create(model="chat-large", messages=messages, max_tokens=500)
    except openai.RateLimitError as e:
        assert e.code == "request_exceeds_quota_capacity", e
    else:
        raise AssertionError("a request over the quota must raise RateLimitError")

    print(
        f"ok: openai {openai.__version__}; models {models}; non-stream and stream gave 5 tokens each; "
        "bad key refused; over-quota request raised RateLimitError"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
