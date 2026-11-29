#!/usr/bin/env python3
"""Check a warmed RouteCache PPU gateway within 30 seconds."""

import argparse
import json
import os
import sys
import threading
import time
import urllib.request
from uuid import uuid4


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sse_events(response):
    fields = []
    for line in response:
        line = line.rstrip(b"\r\n")
        if not line and fields:
            yield b"\n".join(fields)
            fields.clear()
        elif line.startswith(b"data:"):
            fields.append(line[5:].removeprefix(b" "))
    require(not fields, "SSE event ended without a delimiter")


def read_stream(response):
    require(response.headers.get_content_type() == "text/event-stream", "SSE Content-Type missing")
    content = []
    finish = None
    usage = None
    done = False
    for data in sse_events(response):
        require(not done, "SSE data after [DONE]")
        if data == b"[DONE]":
            done = True
            continue
        event = json.loads(data)
        require(not event.get("error"), "SSE error event")
        choices = event["choices"]
        if event.get("usage") is not None:
            require(choices == [] and finish is not None and usage is None, "invalid SSE usage tail")
            usage = event["usage"]
        for choice in choices:
            require(finish is None, "SSE choice after finish_reason")
            content.append(choice["delta"].get("content") or "")
            finish = choice.get("finish_reason")
    answer = "".join(content)
    require(done and finish in {"stop", "length"} and answer.strip(), "SSE missing content, finish_reason or [DONE]")
    return answer, finish, usage


def check(args):
    deadline = time.monotonic() + 30
    base = args.gateway_url.rstrip("/").removesuffix("/v1")
    headers = {"Authorization": f"Bearer {args.api_key}", "Content-Type": "application/json"}
    batch = uuid4().hex

    def request(path, payload=None):
        timeout = deadline - time.monotonic()
        require(timeout > 0, "30-second deadline exceeded")
        body = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
        return urllib.request.urlopen(urllib.request.Request(base + path, body, headers), timeout=timeout)

    def chat(prompt, scope, stream=False):
        data = {
            "model": args.model,
            "messages": [
                {"role": "system", "content": f"用简短中文回答。冒烟检查 {batch} {scope}。"},
                {"role": "user", "content": prompt},
            ],
            "temperature": 0,
            "max_tokens": 128,
            "stream": stream,
        }
        if stream:
            data["stream_options"] = {"include_usage": True}
        with request("/v1/chat/completions", data) as response:
            require(response.status == 200, "chat completions status is not 200")
            if stream:
                text, finish, usage = read_stream(response)
            else:
                choice = json.load(response)["choices"][0]
                text, finish, usage = choice["message"]["content"], choice["finish_reason"], None
                require(isinstance(text, str) and text.strip() and finish in {"stop", "length"}, "incomplete JSON reply")
            return response.headers, text, finish, usage

    with request("/readyz") as response:
        require(response.status == 200, "/readyz status is not 200")
    print("PASS /readyz", flush=True)

    exact = "土星最明显的外观特征是什么？"
    _, seed, _, _ = chat(exact, "精确")
    hit, answer, _, _ = chat(exact, "精确")
    require(hit.get("X-Cache-Status") == "HIT" and answer == seed, "exact repeat did not replay its answer")
    print("PASS exact HIT", flush=True)

    _, seed, finish, _ = chat("交接档案时怎样填写移交清单？", "语义", stream=True)
    require(finish == "stop", "semantic seed did not finish with stop")
    time.sleep(0.8)  # The semantic profile is indexed asynchronously.
    hit, answer, _, _ = chat("档案移交清单应该如何填写？", "语义", stream=True)
    require(hit.get("X-Cache-Status") == "HIT" and hit.get("X-Cache-Layer") == "L3" and answer == seed,
            "Chinese paraphrase did not replay from L3")
    print("PASS Chinese paraphrase L3", flush=True)

    prompt = "以下是重复的测试填充内容。读完后用一句话确认收到。\n" + " test" * 20_500
    _, _, _, usage = chat(prompt, "长输入", stream=True)
    require(isinstance(usage, dict) and usage.get("prompt_tokens", 0) >= 20_000,
            "backend usage did not confirm 20,000 input tokens")
    print(f"PASS long input {usage['prompt_tokens']} tokens and complete SSE", flush=True)


def deadline_expired():
    print("FAIL 30-second deadline exceeded", file=sys.stderr, flush=True)
    os._exit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway-url", required=True)
    parser.add_argument("--api-key", required=True)
    parser.add_argument("--model", required=True)
    args = parser.parse_args()
    watchdog = threading.Timer(30, deadline_expired)
    watchdog.daemon = True
    watchdog.start()
    try:
        check(args)
    except (OSError, ValueError, KeyError, IndexError, TypeError) as error:
        print(f"FAIL {error}", file=sys.stderr)
        return 1
    finally:
        watchdog.cancel()
    return 0


if __name__ == "__main__":
    sys.exit(main())
