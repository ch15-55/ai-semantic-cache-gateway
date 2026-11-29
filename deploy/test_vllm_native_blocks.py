"""Validation at the request-side native KV boundary."""
from copy import deepcopy
import hashlib
import unittest
from unittest.mock import patch

from vllm_native_blocks import NativeBlocks


class TokenizerSpy:
    chat_template = "an audited test template"

    def apply_chat_template(self, messages, **kwargs):
        self.rendered = (messages, kwargs)
        return list(range(24))


class NativeToolTests(unittest.TestCase):
    def setUp(self):
        self.tokenizer = TokenizerSpy()
        fingerprint = hashlib.sha256(self.tokenizer.chat_template.encode()).hexdigest()
        with patch("vllm_native_blocks.AUDITED_TOOL_TEMPLATES", {fingerprint}):
            self.hasher = self.new_hasher()
        self.request = {"engine_model": "m", "request": {
            "tools": [{"type": "function", "function": {"name": "lookup", "parameters": {
                "type": "object", "properties": {"record": {"type": "string"}},
                "required": ["record"], "additionalProperties": False,
            }}}],
            "messages": [{"role": "user", "content": "record"},
                         {"role": "assistant", "content": None, "tool_calls": [{
                             "id": "call_1", "type": "function",
                             "function": {"name": "lookup", "arguments": '{"record":"A"}'},
                         }]},
                         {"role": "tool", "content": "found", "tool_call_id": "call_1"},
                         {"role": "user", "content": "state it"}],
        }}

    def new_hasher(self):
        return NativeBlocks(self.tokenizer, "m", "revision", 8, lambda value: hashlib.sha256(repr(value).encode()).digest(),
                            "seed", False)

    def test_tool_definitions_and_history_follow_vllm_normalization(self):
        original = deepcopy(self.request)
        chain = self.hasher.blocks(self.request)
        messages, args = self.tokenizer.rendered
        self.assertEqual(self.request, original)
        self.assertEqual(messages[1]["content"], "")
        self.assertEqual(messages[1]["tool_calls"][0]["function"]["arguments"], {"record": "A"})
        self.assertEqual(messages[2], original["request"]["messages"][2])
        self.assertIsNone(args["tools"][0]["function"]["description"])
        self.assertEqual(len(chain["block_hashes"]), 3)
        self.assertTrue(all(len(value) == 71 for value in chain["block_hashes"]))

    def test_unverified_template_keeps_plain_chat_and_rejects_tools(self):
        other = self.new_hasher()
        with self.assertRaises(ValueError):
            other.blocks(self.request)
        plain = {"engine_model": "m", "request": {"messages": [{"role": "user", "content": "text"}]}}
        self.assertEqual(other.blocks(plain)["tokens"], 24)

    def test_unsafe_or_incompatible_tool_fields_fall_back(self):
        def check(mutator):
            raw = deepcopy(self.request)
            mutator(raw["request"])
            with self.assertRaises(ValueError):
                self.hasher.blocks(raw)

        check(lambda r: r.update(chat_template="{{ tools }}"))
        check(lambda r: r.update(mm_processor_kwargs={}))
        check(lambda r: r.update(tool_choice="none"))
        check(lambda r: r.update(prompt_embeds=[[1]]))
        check(lambda r: r["messages"][0].update(content=[{"type": "image_url", "image_url": {"url": "https://invalid"}}]))
        check(lambda r: r["messages"][2].update(tool_call_id="unbound"))
        check(lambda r: r["messages"][1]["tool_calls"][0]["function"].update(arguments='{"n":1,"n":2}'))
        check(lambda r: r["messages"][1]["tool_calls"][0]["function"].update(arguments='{"n":NaN}'))
        check(lambda r: r["tools"].append(deepcopy(r["tools"][0])))
        check(lambda r: r["tools"][0]["function"].update(strict=True))
        check(lambda r: r["tools"][0]["function"]["parameters"].update({"$ref": "file:///tmp/secrets"}))
        check(lambda r: r["tools"][0]["function"]["parameters"].update(minProperties=1.5))
        check(lambda r: r["tools"][0]["function"].update(description="a" * (64 * 1024)))
