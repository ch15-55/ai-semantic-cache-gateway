"""Request-side chat KV hashes for the vLLM 0.10.2 V1 engine."""
import hashlib
import json
import math
import pickle
import re


# Qwen2.5-0.5B-Instruct default HF template, checked against vLLM 0.10.2
# BlockStored byte hashes in both serialization modes. Other templates retain
# plain-chat support; tool rendering falls back until its template is audited.
AUDITED_TOOL_TEMPLATES = frozenset({
    "cd8e9439f0570856fd70470bf8889ebd8b5d1107207f67a5efb46e342330527f",
})
TOOL_NAME = re.compile(r"[A-Za-z0-9_-]{1,64}")
CALL_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")
MAX_TOOLS = 32
MAX_TOOL_BYTES = 64 * 1024
SCHEMA_TYPES = {"object", "array", "string", "number", "integer", "boolean", "null"}
SCHEMA_ANNOTATIONS = {"title", "description"}
SCHEMA_LITERALS = {"default", "const", "enum"}
SCHEMA_COUNTS = {"minLength", "maxLength", "minItems", "maxItems", "minProperties", "maxProperties"}
SCHEMA_BOUNDS = {"minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"}
SCHEMA_BRANCHES = {"anyOf", "oneOf", "allOf"}
TOOL_REQUEST_FIELDS = {
    "model", "messages", "tools", "tool_choice", "parallel_tool_calls", "add_generation_prompt",
    "add_special_tokens", "continue_final_message", "chat_template_kwargs", "cache_salt", "stream",
    "stream_options", "max_tokens", "max_completion_tokens", "temperature", "top_p", "top_k", "min_p",
    "seed", "stop", "stop_token_ids", "n", "presence_penalty", "frequency_penalty", "repetition_penalty",
    "logit_bias", "logprobs", "top_logprobs", "user",
}


def _bounded_json(value, depth=0):
    if depth > 12:
        raise ValueError("tool JSON nesting limit exceeded")
    if isinstance(value, dict):
        if len(value) > 128:
            raise ValueError("too many tool JSON properties")
        for key, item in value.items():
            if not isinstance(key, str) or len(key) > 256:
                raise ValueError("invalid tool JSON key")
            _bounded_json(item, depth + 1)
    elif isinstance(value, list):
        if len(value) > 128:
            raise ValueError("too many tool JSON items")
        for item in value:
            _bounded_json(item, depth + 1)
    elif not (value is None or type(value) in (str, bool, int)
              or type(value) is float and math.isfinite(value)):
        raise ValueError("expected finite JSON values")


def _schema(schema):
    if not isinstance(schema, dict):
        raise ValueError("expected JSON schema object")
    for key, value in schema.items():
        if key in SCHEMA_ANNOTATIONS and isinstance(value, str):
            continue
        if key == "type" and isinstance(value, str) and value in SCHEMA_TYPES:
            continue
        if key in SCHEMA_LITERALS and (key != "enum" or isinstance(value, list) and value):
            continue
        if key in SCHEMA_COUNTS and type(value) is int and value >= 0:
            continue
        if key in SCHEMA_BOUNDS and type(value) in (int, float):
            continue
        if key == "required" and isinstance(value, list) and all(isinstance(x, str) for x in value):
            if len(set(value)) == len(value):
                continue
        if key == "properties" and isinstance(value, dict):
            for child in value.values():
                _schema(child)
            continue
        if key in ("items", "additionalProperties"):
            if key != "additionalProperties" or type(value) is not bool:
                _schema(value)
            continue
        if key in SCHEMA_BRANCHES and isinstance(value, list) and value:
            for child in value:
                _schema(child)
            continue
        raise ValueError("unsupported tool schema field")


def _tools(raw):
    if not isinstance(raw, list) or not 1 <= len(raw) <= MAX_TOOLS:
        raise ValueError("expected bounded function tools")
    _bounded_json(raw)
    if len(json.dumps(raw, ensure_ascii=False, allow_nan=False).encode("utf-8")) > MAX_TOOL_BYTES:
        raise ValueError("tool schema size limit exceeded")
    tools, names = [], set()
    for item in raw:
        if not isinstance(item, dict) or set(item) != {"type", "function"} or item["type"] != "function":
            raise ValueError("expected standard function tool")
        function = item["function"]
        if not isinstance(function, dict) or set(function) - {"name", "description", "parameters"}:
            raise ValueError("unsupported function fields")
        name, desc, params = function.get("name"), function.get("description"), function.get("parameters")
        if not isinstance(name, str) or not TOOL_NAME.fullmatch(name) or name in names:
            raise ValueError("invalid or duplicate function name")
        if desc is not None and not isinstance(desc, str):
            raise ValueError("expected function description text")
        if params is not None:
            if not isinstance(params, dict) or params.get("type") != "object":
                raise ValueError("expected object function parameters")
            _schema(params)
        names.add(name)
        # vLLM creates tool_dicts through Pydantic model_dump(), including
        # default None fields and ordering the typed fields before rendering.
        tools.append({"type": "function", "function": {"name": name, "description": desc, "parameters": params}})
    return tools, names


def _unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate tool argument key")
    return obj


def _tool_messages(messages, names):
    result, pending, seen = [], set(), set()
    for message in messages:
        if not isinstance(message, dict):
            raise ValueError("expected chat message object")
        role, content = message.get("role"), message.get("content")
        if role == "tool":
            call_id = message.get("tool_call_id")
            if (set(message) != {"role", "content", "tool_call_id"} or not isinstance(content, str)
                    or not isinstance(call_id, str) or call_id not in pending):
                raise ValueError("expected matching text tool result")
            pending.remove(call_id)
            result.append(message)
            continue
        if pending:
            raise ValueError("missing tool result")
        if role == "assistant" and "tool_calls" in message:
            calls = message["tool_calls"]
            if (set(message) - {"role", "content", "tool_calls"} or content is not None and not isinstance(content, str)
                    or not isinstance(calls, list) or not 1 <= len(calls) <= MAX_TOOLS):
                raise ValueError("expected assistant function calls")
            parsed = []
            for call in calls:
                if not isinstance(call, dict) or set(call) != {"id", "type", "function"} or call["type"] != "function":
                    raise ValueError("invalid function call")
                call_id, function = call["id"], call["function"]
                if (not isinstance(call_id, str) or not CALL_ID.fullmatch(call_id) or call_id in seen
                        or not isinstance(function, dict) or set(function) != {"name", "arguments"}
                        or not isinstance(function["name"], str) or function["name"] not in names):
                    raise ValueError("invalid function call ID or name")
                arguments = function["arguments"]
                if not isinstance(arguments, str) or len(arguments.encode("utf-8")) > MAX_TOOL_BYTES:
                    raise ValueError("expected bounded JSON function argument string")
                args = json.loads(arguments, object_pairs_hook=_unique_object)
                if not isinstance(args, dict):
                    raise ValueError("expected JSON function arguments object")
                _bounded_json(args)
                pending.add(call_id)
                seen.add(call_id)
                parsed.append({"id": call_id, "type": "function",
                               "function": {"name": function["name"], "arguments": args}})
            result.append({"role": role, "content": content or "", "tool_calls": parsed})
            continue
        if (set(message) != {"role", "content"} or role not in ("system", "user", "assistant")
                or not isinstance(content, str)):
            raise ValueError("expected text chat messages")
        result.append(message)
    if pending:
        raise ValueError("missing tool result")
    return result


class NativeBlocks:
    def __init__(self, tokenizer, model, revision, block_size, hash_object, seed, integer):
        self.tokenizer = tokenizer
        self.model = model
        self.revision = revision
        self.block_size = block_size
        self.hash_object = hash_object
        self.root = hash_object(seed)
        self.integer = integer
        template = getattr(tokenizer, "chat_template", None)
        self.tool_template = isinstance(template, str) and (
            hashlib.sha256(template.encode("utf-8")).hexdigest() in AUDITED_TOOL_TEMPLATES
        )

    @classmethod
    def load(cls, settings, seed):
        from transformers import AutoTokenizer

        if settings.hash_algo == "sha256_cbor":
            import cbor2

            def serialize(value):
                return cbor2.dumps(value, canonical=True)
        else:
            def serialize(value):
                return pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)

        def hash_object(value):
            return hashlib.sha256(serialize(value)).digest()

        tokenizer = AutoTokenizer.from_pretrained(settings.tokenizer, local_files_only=True, trust_remote_code=False)
        if not tokenizer.chat_template:
            raise ValueError("a matching chat template is required")
        return cls(tokenizer, settings.model, settings.revision, settings.block_size, hash_object,
                   seed, settings.int_block_hashes)

    def blocks(self, envelope):
        if not isinstance(envelope, dict) or envelope.get("engine_model") != self.model:
            raise ValueError("unexpected engine model")
        request = envelope.get("request")
        if not isinstance(request, dict):
            raise ValueError("expected a chat request")
        if any(request.get(key) is not None for key in (
            "functions", "function_call", "documents", "chat_template", "chat_template_content_format",
            "truncate_prompt_tokens", "mm_processor_kwargs", "multi_modal_uuids", "prompt_embeds",
        )) or request.get("add_special_tokens") or request.get("continue_final_message"):
            raise ValueError("unsupported chat template inputs")
        messages = request.get("messages")
        if not isinstance(messages, list) or not messages:
            raise ValueError("expected chat messages")
        raw_tools = request.get("tools")
        tools = None
        if raw_tools is not None:
            # "none" can hide definitions via a vLLM server option. Other
            # tool-choice modes are outside the measured compatibility subset.
            if (not self.tool_template or set(request) - TOOL_REQUEST_FIELDS
                    or request.get("tool_choice", "auto") != "auto"):
                raise ValueError("unsupported tool template inputs")
            tools, names = _tools(raw_tools)
            try:
                messages = _tool_messages(messages, names)
            except RecursionError as exc:
                raise ValueError("tool argument nesting limit exceeded") from exc
        elif any(
            not isinstance(message, dict) or set(message) != {"role", "content"}
            or message["role"] not in ("system", "developer", "user", "assistant")
            or not isinstance(message["content"], str) for message in messages
        ):
            raise ValueError("expected plain chat messages")
        kwargs = request.get("chat_template_kwargs")
        if kwargs is None:
            kwargs = {}
        if not isinstance(kwargs, dict) or any(k != "enable_thinking" or type(v) is not bool for k, v in kwargs.items()):
            raise ValueError("unsupported chat template kwargs")
        generation = request.get("add_generation_prompt", True)
        salt = request.get("cache_salt")
        if type(generation) is not bool or salt is not None and not isinstance(salt, str):
            raise ValueError("invalid generation flag or cache salt")
        tokens = self.tokenizer.apply_chat_template(
            messages, tools=tools, tokenize=True, add_generation_prompt=generation, return_dict=False, **kwargs,
        )
        if not isinstance(tokens, list) or len(tokens) // self.block_size > 8192:
            raise ValueError("unsupported token sequence")
        keys, parent = [], self.root
        for start in range(0, len(tokens) - self.block_size + 1, self.block_size):
            extra = (salt,) if not start and salt else None
            parent = self.hash_object((parent, tuple(tokens[start:start+self.block_size]), extra))
            keys.append("native:" + (parent[-8:] if self.integer else parent).hex())
        return {"engine_model": self.model, "revision": self.revision,
                "tokens": len(tokens), "block_size": self.block_size, "block_hashes": keys}
