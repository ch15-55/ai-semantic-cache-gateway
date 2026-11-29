"""ASGI middleware for the two local vLLM pooling endpoints."""

import json


class PoolingRequestLimits:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        path = scope.get("path")
        rerank = path in ("/rerank", "/v1/rerank", "/v2/rerank")
        if scope["type"] != "http" or scope["method"] != "POST" or not (rerank or path == "/v1/embeddings"):
            await self.app(scope, receive, send)
            return

        raw = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            raw.extend(message.get("body", b""))
            if len(raw) > 1 << 20:
                await send({"type": "http.response.start", "status": 413, "headers": []})
                await send({"type": "http.response.body", "body": b"L3 request exceeds 1 MiB"})
                return
            if not message.get("more_body"):
                break

        try:
            payload = json.loads(raw)
            if isinstance(payload, dict):
                limit = payload.get("truncate_prompt_tokens")
                payload["truncate_prompt_tokens"] = min(limit, 512) if type(limit) is int and limit > 0 else 512
                payload["truncation_side"] = "right"
                if rerank:
                    payload["use_activation"] = False
                raw = json.dumps(payload, ensure_ascii=True).encode()
        except (ValueError, UnicodeError):
            pass  # Leave malformed payload error handling to vLLM.

        headers = [(key, val) for key, val in scope["headers"] if key.lower() != b"content-length"]
        scope = dict(scope, headers=[*headers, (b"content-length", str(len(raw)).encode())])
        buffered = True

        async def receive_body():
            nonlocal buffered
            if buffered:
                buffered = False
                return {"type": "http.request", "body": bytes(raw), "more_body": False}
            return await receive()

        await self.app(scope, receive_body, send)
