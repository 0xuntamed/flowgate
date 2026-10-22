"""Check that the official OpenAI Python client works against Flowgate with
only a base URL change (Phase 1 acceptance check, test T1-11).

    pip install -r scripts/requirements-sdk.txt
    python scripts/sdk_check.py http://localhost:8080/v1
"""

import sys

import openai


def main() -> int:
    base_url = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080/v1"
    client = openai.OpenAI(base_url=base_url, api_key="unused", max_retries=0, timeout=30)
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

    print(f"ok: openai {openai.__version__}; models {models}; non-stream and stream gave 5 tokens each")
    return 0


if __name__ == "__main__":
    sys.exit(main())
