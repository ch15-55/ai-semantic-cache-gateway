package cache

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestSemanticMarginIgnoresOnlyM11TransportMetadata(t *testing.T) {
	// M11's real wire contract: SSE is reconstructed as this complete JSON,
	// not an SSE frame list or a kind/body envelope (see interfaces/api.md).
	stored, err := os.ReadFile("testdata/m11-stored-chat-completion.json")
	if err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, stored); err != nil {
		t.Fatal(err)
	}
	original := append([]byte(nil), stored...)
	changed := strings.NewReplacer("chatcmpl-test-rectangle-area-48x32", "chatcmpl-other", "1794400000", "1794400001", `"prompt_tokens":24`, `"prompt_tokens":25`, `"total_tokens":36`, `"total_tokens":37`).Replace(compact.String())
	candidates := []semanticCandidate{{entry: semanticEntry{Value: stored}, semantic: .95, rerank: .95}, {entry: semanticEntry{Value: []byte(changed)}, semantic: .94, rerank: .96}}
	finalizeCandidates(candidates)
	if margin := semanticMargin(candidates); margin < .08 {
		t.Fatalf("transport metadata still competes with the same M11 answer: margin=%v", margin)
	}
	for _, change := range []struct{ name, old, replacement string }{
		{"actual_number", "1536", "1537"},
		{"finish_reason", `"finish_reason":"length"`, `"finish_reason":"stop"`},
		{"model", `"model":"test-l3-retrieval"`, `"model":"other-model"`},
	} {
		t.Run(change.name, func(t *testing.T) {
			candidates[1].entry.Value = []byte(strings.Replace(changed, change.old, change.replacement, 1))
			if margin := semanticMargin(candidates); margin >= .08 {
				t.Fatal("a real M11 answer difference was ignored")
			}
		})
	}
	if !bytes.Equal(stored, original) {
		t.Fatal("identity comparison modified the cached response")
	}
}

func semanticIdentityTestResponse(choices string) []byte {
	return []byte(`{"id":"a","created":1,"model":"m","object":"chat.completion","choices":` + choices + `}`)
}

func TestSemanticAnswerIdentityPreservesEveryAnswerField(t *testing.T) {
	for _, pair := range []struct{ name, first, second string }{
		{"text", `{"role":"assistant","content":"one"}`, `{"role":"assistant","content":"two"}`},
		{"structured_number_precision", `{"role":"assistant","content":[{"type":"text","number":9007199254740992}]}`, `{"role":"assistant","content":[{"type":"text","number":9007199254740993}]}`},
		{"structured_string", `{"role":"assistant","content":"{\"result\":1536}"}`, `{"role":"assistant","content":"{\"result\":1537}"}`},
		{"tool_id", `{"role":"assistant","content":null,"tool_calls":[{"id":"call-a","type":"function","function":{"name":"f","arguments":"{}"}}]}`, `{"role":"assistant","content":null,"tool_calls":[{"id":"call-b","type":"function","function":{"name":"f","arguments":"{}"}}]}`},
		{"tool_arguments", `{"role":"assistant","content":null,"function_call":{"name":"f","arguments":"{\"x\":1}"}}`, `{"role":"assistant","content":null,"function_call":{"name":"f","arguments":"{\"x\":2}"}}`},
		{"refusal", `{"role":"assistant","content":null,"refusal":"declined"}`, `{"role":"assistant","content":null,"refusal":"allowed"}`},
		{"audio", `{"role":"assistant","content":null,"audio":{"id":"a","data":"first"}}`, `{"role":"assistant","content":null,"audio":{"id":"a","data":"second"}}`},
		{"annotation", `{"role":"assistant","content":"same","annotations":[{"url":"first"}]}`, `{"role":"assistant","content":"same","annotations":[{"url":"second"}]}`},
	} {
		t.Run(pair.name, func(t *testing.T) {
			choices := func(message string) string { return `[{"index":0,"message":` + message + `,"finish_reason":"stop"}]` }
			first, firstOK := semanticAnswerIdentity(semanticIdentityTestResponse(choices(pair.first)))
			second, secondOK := semanticAnswerIdentity(semanticIdentityTestResponse(choices(pair.second)))
			if !firstOK || !secondOK || bytes.Equal(first, second) {
				t.Fatal("answer fields were rejected or merged")
			}
		})
	}
	base := semanticIdentityTestResponse(`[{"index":0,"message":{"role":"assistant","content":"one"},"finish_reason":"stop","logprobs":{"value":9007199254740992}}]`)
	for _, changed := range [][]byte{
		bytes.Replace(base, []byte(`9007199254740992`), []byte(`9007199254740993`), 1),
		bytes.Replace(base, []byte(`"index":0`), []byte(`"index":1`), 1),
		bytes.Replace(base, []byte(`"model":"m"`), []byte(`"model":"m","system_fingerprint":"fp-a"`), 1),
		bytes.Replace(base, []byte(`"model":"m"`), []byte(`"model":"m","service_tier":"premium"`), 1),
	} {
		first, _ := semanticAnswerIdentity(base)
		second, ok := semanticAnswerIdentity(changed)
		if !ok || bytes.Equal(first, second) {
			t.Fatal("choice, model metadata or numeric precision was discarded")
		}
	}
}

func TestSemanticAnswerIdentityFallsBackOnUnsupportedResponses(t *testing.T) {
	base := string(semanticIdentityTestResponse(`[{"index":0,"message":{"role":"assistant","content":"same"},"finish_reason":"stop"}]`))
	for _, raw := range []string{
		`data: {"choices":[]}\n\ndata: [DONE]\n\n`,
		`{"kind":"json","body":{"choices":[]}}`,
		`{"error":{"message":"unavailable"}}`,
		base + `{}`,
		strings.Replace(base, `"id":"a"`, `"id":"a","id":"b"`, 1),
		strings.Replace(base, `"content":"same"`, `"content":"same","content":"different"`, 1),
		strings.Replace(base, `"created":1`, `"created":"1"`, 1),
		strings.Replace(base, `"created":1`, `"created":1,"unknown":true`, 1),
		strings.Replace(base, `"created":1`, `"created":1,"usage":{"future_answer":"different"}`, 1),
		strings.Replace(base, `"content":"same"`, `"content":42`, 1),
		strings.Replace(base, `"content":"same"`, `"content":"same","future_answer":true`, 1),
		strings.Replace(base, `"finish_reason":"stop"`, `"finish_reason":null`, 1),
		strings.Replace(base, `"object":"chat.completion"`, `"object":"chat.completion.chunk"`, 1),
	} {
		if _, ok := semanticAnswerIdentity([]byte(raw)); ok {
			t.Fatal("unsupported response did not retain its original byte identity")
		}
		candidates := []semanticCandidate{{score: .95, entry: semanticEntry{Value: []byte(raw)}}, {score: .94, entry: semanticEntry{Value: []byte(raw + " ")}}}
		if semanticMargin(candidates) >= .08 {
			t.Fatal("fallback changed the original byte comparison")
		}
	}
}

func TestSemanticAnswerIdentityObjectOrderOnly(t *testing.T) {
	first := semanticIdentityTestResponse(`[{"index":0,"message":{"role":"assistant","content":[{"type":"text","value":9007199254740993},{"type":"text","value":"否定条件不变"}]},"finish_reason":"stop"}]`)
	second := semanticIdentityTestResponse(`[{"finish_reason":"stop","message":{"content":[{"value":9007199254740993,"type":"text"},{"value":"否定条件不变","type":"text"}],"role":"assistant"},"index":0}]`)
	left, leftOK := semanticAnswerIdentity(first)
	right, rightOK := semanticAnswerIdentity(second)
	if !leftOK || !rightOK || !bytes.Equal(left, right) {
		t.Fatal("equivalent object member order still creates an answer competitor")
	}
	for _, changed := range [][]byte{
		bytes.Replace(second, []byte("9007199254740993"), []byte("9007199254740992"), 1),
		bytes.Replace(second, []byte("9007199254740993"), []byte("9007199254740993.0"), 1),
		bytes.Replace(second, []byte("否定条件不变"), []byte("否定条件已变"), 1),
		semanticIdentityTestResponse(`[{"index":0,"message":{"role":"assistant","content":[{"type":"text","value":"否定条件不变"},{"type":"text","value":9007199254740993}]},"finish_reason":"stop"}]`),
	} {
		identity, ok := semanticAnswerIdentity(changed)
		if !ok || bytes.Equal(left, identity) {
			t.Fatal("object ordering discarded answer data or array position")
		}
	}
	candidates := []semanticCandidate{{score: .98, entry: semanticEntry{Value: first}}, {score: .97, entry: semanticEntry{Value: second}}, {score: .80, entry: semanticEntry{Value: []byte("different answer")}}}
	if margin := semanticMargin(candidates); margin < .17 || margin > .19 {
		t.Fatalf("different answer competitor disappeared: %v", margin)
	}
}

func TestSemanticAnswerIdentityKeepsPrimitiveTokensAndInvalidKeys(t *testing.T) {
	message := func(content string) []byte {
		return semanticIdentityTestResponse(`[{"index":0,"message":{"role":"assistant","content":` + content + `},"finish_reason":"stop"}]`)
	}
	first, ok := semanticAnswerIdentity(message(`"A"`))
	second, otherOK := semanticAnswerIdentity(message(`"\u0041"`))
	if !ok || !otherOK || bytes.Equal(first, second) {
		t.Fatal("primitive token normalization went beyond member ordering")
	}
	if _, ok := semanticAnswerIdentity(message(`[{"\ud800":1}]`)); ok {
		t.Fatal("lossy object key decoding must retain raw answer identity")
	}
}
