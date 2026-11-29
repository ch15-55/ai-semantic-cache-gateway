package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"maas-smart-gateway/internal/cache"
)

func TestBuildLookupPreservesNormalizedMessagesAndCacheKey(t *testing.T) {
	cfg := testConfig()
	s := testServer(cfg)
	o, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	s.EnableCache(o)
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	r.Header.Set("Authorization", "Bearer sk-test")

	for _, tc := range []struct {
		name, body, normalized, hash, promptHash string
	}{
		{"string",
			`{"model":"m1","messages":[{"role":"system","content":" \u00a0规则 \r\n A  B \t\n C  "},{"z":1,"content":"<&>\/\u2028!","role":"\u0075ser"}],"temperature":0,"stop":["Z","A"],"seed":9007199254740993}`,
			`[{"role":"system","content":"规则\n A  B\n C"},{"role":"\u0075ser","content":"\u003c\u0026\u003e/\u2028!","z":1}]`,
			"821b125ab268e37f57e7b9b69d3af689a99e38e3b3f6bff8bc76f063597fbf5e",
			"dabd4530b851c0ecaacfd67bb5b9b11b9f5d63d95225fac692ccbdcf5757bcd5"},
		{"multimodal",
			`{"model":"m1","messages":[{"content":[{"img":{"z":1, "a":"<a>"}, "text":"  a  ", "type":"text"},null],"role":"user"},{"role":"assistant","content":null},{"role":"tool","content":{"b":1, "a":"&"}}],"temperature":0,"tool_choice":null,"\u0073eed":1,"seed":2,"\ud83d\ude00":1,"😀":2}`,
			`[{"role":"user","content":[{"type":"text","text":"  a  ","img":{"z":1,"a":"\u003ca\u003e"}},{}]},{"role":"assistant","content":""},{"role":"tool","content":{"b":1,"a":"\u0026"}}]`,
			"ce831a191f50641b0dd86402385d6f70802a227510cfc1a7ca54c1b1a602aae7",
			"d9f166876518ae6d6297ccdf0b6f4c18c6530b182a55477ff3ef64fd224165d3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(tc.body)
			t.Cleanup(func() { forgetNormalizedMessages(body) })
			var req chatRequest
			if err := json.Unmarshal(body, &req); err != nil {
				t.Fatal(err)
			}
			got, err := s.buildLookup("m1", &cfg.Models[0], body, req, r)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Input.NormalizedMessages, []byte(tc.normalized)) {
				t.Fatalf("normalized messages = %s, want %s", got.Input.NormalizedMessages, tc.normalized)
			}
			if got.Key.Hash != tc.hash || got.Key.PromptHash != tc.promptHash {
				t.Fatalf("cache key digests = %s / %s, want %s / %s", got.Key.Hash, got.Key.PromptHash, tc.hash, tc.promptHash)
			}
		})
	}
}
