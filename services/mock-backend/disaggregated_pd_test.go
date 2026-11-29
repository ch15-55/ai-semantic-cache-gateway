package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMockDisaggregatedPDTransfersAndChecksPrompt(t *testing.T) {
	p, d := newEngine("prefill"), newEngine("decode")
	for e, role := range map[*Engine]string{p: "prefill", d: "decode"} {
		if err := e.physicalPD.configure(role, 3); err != nil {
			t.Fatal(err)
		}
		e.tokensMin, e.tokensMax = 3, 3
		e.baseLatency, e.tpot = time.Millisecond, time.Microsecond
		e.stageTimingHeader = true
	}
	p.kvEvents = newMockKVEvents()
	p.prefixCacheBlockRunes, p.prefixCapacity = 512, 16
	input := `[{"role":"system","content":"` + strings.Repeat("甲", 1536) + `"},{"role":"user","content":"original"}]`
	send := func(e *Engine, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("X-Request-Id", "same-request")
		rec := httptest.NewRecorder()
		e.handleChat(rec, req)
		return rec
	}
	prefill := send(p, `{"model":"mock","max_tokens":1,"messages":`+input+`,"kv_transfer_params":{"do_remote_decode":true}}`)
	var reply struct {
		Handoff json.RawMessage `json:"kv_transfer_params"`
	}
	if prefill.Code != 200 || json.Unmarshal(prefill.Body.Bytes(), &reply) != nil || len(reply.Handoff) == 0 ||
		p.kvEvents.stats.StoredEvents == 0 || p.pendingDecodeTokens.Load() != 0 {
		t.Fatalf("bad prefill: %d %s, KV %+v", prefill.Code, prefill.Body.String(), p.kvEvents.stats)
	}
	body := `{"model":"mock","max_tokens":3,"messages":` + input + `,"kv_transfer_params":` + string(reply.Handoff) + `}`
	out := send(d, body)
	if out.Code != 200 || !strings.Contains(out.Body.String(), `"completion_tokens":3`) ||
		!strings.Contains(out.Header().Get("X-Mock-Stage-Timing"), "prefill_ms=0.000") {
		t.Fatalf("bad decode: %d %s %v", out.Code, out.Body.String(), out.Header())
	}
	if out := send(d, strings.Replace(body, "original", "changed", 1)); out.Code != 400 {
		t.Fatalf("handoff accepted with incorrect prompt: %d %s", out.Code, out.Body.String())
	}
}
