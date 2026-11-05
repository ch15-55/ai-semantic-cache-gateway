package main

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func observedTokenEvent(content string, tokens ...[]int) []byte {
	entries := []any{}
	for _, b := range tokens {
		entries = append(entries, map[string]any{"token": "generated", "bytes": b})
	}
	b, _ := json.Marshal(map[string]any{"choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": content}, "logprobs": map[string]any{"content": entries}}}})
	return b
}
func usageEvent(n int) []byte {
	b, _ := json.Marshal(map[string]any{"choices": []any{}, "usage": map[string]int{"prompt_tokens": 3, "completion_tokens": n}})
	return b
}
func tokenSample() Sample {
	// finish receives the populated stream measurement, never bare clocks.
	return Sample{StatusCode: 200, ResponseComplete: true, FirstContentObserved: true, FirstContentElapsedNS: 100_000_000, LastContentElapsedNS: 160_000_000, CompletionTokens: 4, TPOTMS: 20}
}

func TestVerifiedUsageTokensMatchGeneratedBytesAndChunkTiming(t *testing.T) {
	o := newTokenObserver(verifiedTokenProfile)
	o.observe(observedTokenEvent("a", []int{97}))
	o.observe(observedTokenEvent("bcd", []int{98}, []int{99}, []int{100}))
	o.observe(usageEvent(4))
	r := o.finish(tokenSample(), true)
	if r.State != "valid" || r.TPOTMS == nil || math.Abs(*r.TPOTMS-20) > 1e-9 || r.ContentEvents != 2 || r.VisibleLogprobTokens != 4 || r.FirstContentEventTokens != 1 || r.TimingBasis != "content_event_receive_estimate" {
		t.Fatalf("unexpected verified receive estimate: %+v", r)
	}
}

func TestVerifiedTokenBytesPermitUTF8AcrossTokenBoundaries(t *testing.T) {
	o := newTokenObserver(verifiedTokenProfile)
	o.observe(observedTokenEvent("!", []int{33}))
	o.observe(observedTokenEvent("中", []int{0xE4}, []int{0xB8, 0xAD}))
	o.observe(usageEvent(3))
	s := tokenSample()
	s.CompletionTokens, s.TPOTMS = 3, 30
	r := o.finish(s, true)
	if r.State != "valid" || r.ContentBytes != 4 || r.TokenBytes != 4 || r.ContentSHA256 != r.TokenBytesSHA256 {
		t.Fatal("valid partial UTF-8 tokenizer bytes rejected")
	}
}

func TestTokenObservationPreservesMeasuredStreamTPOT(t *testing.T) {
	for _, tc := range []struct {
		name   string
		events [][]byte
		reason string
	}{
		{"qualified", [][]byte{observedTokenEvent("a", []int{97}), observedTokenEvent("bcd", []int{98}, []int{99}, []int{100}), usageEvent(4)}, ""},
		{"missing_usage", [][]byte{observedTokenEvent("a", []int{97}), observedTokenEvent("bcd", []int{98}, []int{99}, []int{100})}, "missing_usage"},
		{"single_content", [][]byte{observedTokenEvent("abcd", []int{97}, []int{98}, []int{99}, []int{100}), usageEvent(4)}, "single_content_event"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n"
			for _, event := range tc.events {
				body += "data: " + string(event) + "\n\n"
			}
			body += "data: [DONE]\n\n"
			start := time.Unix(1, 0)
			ticks := []time.Duration{10 * time.Millisecond, 100 * time.Millisecond, 160 * time.Millisecond, 900 * time.Millisecond, time.Second}
			i := 0
			s := Sample{StatusCode: 200, tokenObserver: newTokenObserver(verifiedTokenProfile)}
			measureStreamWithClock(strings.NewReader(body), &s, start, func() time.Time {
				if i >= len(ticks) {
					t.Fatal("unexpected stream clock read")
				}
				at := start.Add(ticks[i])
				i++
				return at
			})
			r := s.tokenObserver.finish(s, true)
			if s.Error != "" || !s.ResponseComplete {
				t.Fatalf("invalid test stream: %+v", s)
			}
			if tc.reason != "" {
				if r.State == "valid" || r.Reason != tc.reason || r.TPOTMS != nil {
					t.Fatalf("unexpected qualification: %+v", r)
				}
				return
			}
			if s.TPOTMS != 20 || r.State != "valid" || r.TPOTMS == nil || *r.TPOTMS != s.TPOTMS {
				t.Fatalf("measured TPOT=%v; observer=%+v", s.TPOTMS, r)
			}
		})
	}
}

func TestTokenObservationRejectsMissingOrMismatchedMeasurement(t *testing.T) {
	o := newTokenObserver(verifiedTokenProfile)
	o.observe(observedTokenEvent("a", []int{97}))
	o.observe(observedTokenEvent("bcd", []int{98}, []int{99}, []int{100}))
	o.observe(usageEvent(4))
	for _, value := range []float64{0, -1, math.NaN(), math.Inf(1)} {
		s := tokenSample()
		s.TPOTMS = value
		if r := o.finish(s, true); r.State == "valid" || r.Reason != "unresolved_content_clock" || r.TPOTMS != nil {
			t.Fatalf("unmeasured TPOT qualified: %+v", r)
		}
	}
	s := tokenSample()
	s.CompletionTokens = 3
	if r := o.finish(s, true); r.State == "valid" || r.Reason != "token_count_mismatch" || r.TPOTMS != nil {
		t.Fatalf("different usage qualified: %+v", r)
	}
}

func TestTokenObservationRejectsUnqualifiedCountsAndContent(t *testing.T) {
	for name, tc := range map[string]struct {
		events [][]byte
		reason string
	}{
		"no_usage":               {[][]byte{observedTokenEvent("a", []int{97}), observedTokenEvent("b", []int{98})}, "missing_usage"},
		"no_logprobs":            {[][]byte{[]byte(`{"choices":[{"delta":{"content":"ab"}}]}`), usageEvent(2)}, "missing_token_bytes"},
		"wrong_bytes":            {[][]byte{observedTokenEvent("a", []int{120}), observedTokenEvent("b", []int{98}), usageEvent(2)}, "token_bytes_mismatch"},
		"count_mismatch":         {[][]byte{observedTokenEvent("a", []int{97}), observedTokenEvent("b", []int{98}), usageEvent(3)}, "token_count_mismatch"},
		"contradiction":          {[][]byte{usageEvent(2), usageEvent(3)}, "contradictory_usage"},
		"single_token":           {[][]byte{observedTokenEvent("a", []int{97}), usageEvent(1)}, "insufficient_tokens"},
		"one_chunk_many_tokens":  {[][]byte{observedTokenEvent("ab", []int{97}, []int{98}), usageEvent(2)}, "single_content_event"},
		"coalesced_first_tokens": {[][]byte{observedTokenEvent("ab", []int{97}, []int{98}), observedTokenEvent("c", []int{99}), usageEvent(3)}, "ambiguous_content_event_tokens"},
		"delayed_token_records":  {[][]byte{observedTokenEvent("", []int{97}), observedTokenEvent("a"), usageEvent(1)}, "unaligned_content_token_events"},
		"invalid_byte":           {[][]byte{observedTokenEvent("a", []int{256})}, "invalid_token_bytes"},
		"empty_bytes":            {[][]byte{observedTokenEvent("a", []int{})}, "missing_token_bytes"},
		"null_byte":              {[][]byte{[]byte(`{"choices":[{"delta":{"content":"a"},"logprobs":{"content":[{"token":"a","bytes":[null]}]}}]}`)}, "invalid_token_bytes"},
		"invalid_unicode":        {[][]byte{[]byte(`{"choices":[{"delta":{"content":"\ud800"}}]}`)}, "invalid_or_oversized_token_event"},
		"reasoning_usage":        {[][]byte{[]byte(`{"usage":{"prompt_tokens":1,"completion_tokens":2,"completion_tokens_details":{"reasoning_tokens":1}}}`)}, "reasoning_tokens_present"},
		"reasoning_content":      {[][]byte{[]byte(`{"choices":[{"delta":{"reasoning_content":"hidden"}}]}`)}, "reasoning_content_present"},
		"tools":                  {[][]byte{[]byte(`{"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"{}"}}]}}]}`)}, "tool_tokens_present"},
		"audio":                  {[][]byte{[]byte(`{"usage":{"prompt_tokens":1,"completion_tokens":2,"completion_tokens_details":{"audio_tokens":1}}}`)}, "audio_tokens_present"},
		"many_choices":           {[][]byte{[]byte(`{"choices":[{"delta":{}},{"delta":{}}]}`)}, "multiple_choices"},
		"nonzero_choice":         {[][]byte{[]byte(`{"choices":[{"index":1,"delta":{}}]}`)}, "multiple_choices"},
		"mock_units":             {[][]byte{[]byte(`{"mock_diagnostic":{"output_work_units":3}}`)}, "mock_work_units"},
	} {
		t.Run(name, func(t *testing.T) {
			o := newTokenObserver(verifiedTokenProfile)
			for _, e := range tc.events {
				o.observe(e)
			}
			r := o.finish(tokenSample(), true)
			if r.State == "valid" || r.TPOTMS != nil || r.Reason != tc.reason {
				t.Fatalf("reason got %+v want %s", r, tc.reason)
			}
		})
	}
}

func TestTokenObservationOffAndIncompleteDoNotEnableTPOT(t *testing.T) {
	if newTokenObserver("off") != nil || newTokenObserver("") != nil {
		t.Fatal("default observer changes frozen workload")
	}
	o := newTokenObserver(verifiedTokenProfile)
	o.observe(observedTokenEvent("a", []int{97}))
	o.observe(observedTokenEvent("b", []int{98}))
	o.observe(usageEvent(2))
	for _, state := range []string{"HIT", "MERGED"} {
		s := tokenSample()
		s.CacheState = state
		if r := o.finish(s, true); r.Reason != "cache_replay" || r.TPOTMS != nil {
			t.Fatal("cache replay counted as model decode")
		}
	}
	s := tokenSample()
	s.ResponseComplete = false
	if r := o.finish(s, true); r.Reason != "incomplete_response" || r.TPOTMS != nil {
		t.Fatal("incomplete stream qualified")
	}
	s = tokenSample()
	s.LastContentElapsedNS = s.FirstContentElapsedNS
	if r := o.finish(s, true); r.Reason != "unresolved_content_clock" || r.TPOTMS != nil {
		t.Fatal("zero unresolved timing claimed valid")
	}
	if r := o.finish(tokenSample(), false); r.Reason != "non_streaming" {
		t.Fatal("nonstream response qualified")
	}
}

func TestTokenProofDoesNotRetainPrivateContent(t *testing.T) {
	o := newTokenObserver(verifiedTokenProfile)
	first := "private-output-marker"
	b := []int{}
	for _, v := range []byte(first) {
		b = append(b, int(v))
	}
	o.observe(observedTokenEvent(first, b))
	o.observe(observedTokenEvent("!", []int{33}))
	o.observe(usageEvent(2))
	s := tokenSample()
	s.CompletionTokens, s.TPOTMS = 2, 60
	r := o.finish(s, true)
	if r.State != "valid" {
		t.Fatalf("private-content proof did not qualify: %+v", r)
	}
	encoded, e := json.Marshal(r)
	if e != nil || strings.Contains(string(encoded), first) || strings.Contains(string(encoded), "generated") {
		t.Fatal("token proof leaked output text or raw token records")
	}
}

func TestTokenProfileAddsLogprobsOnlyWhenExplicitAndNeverResends(t *testing.T) {
	for _, profile := range []string{"off", verifiedTokenProfile} {
		t.Run(profile, func(t *testing.T) {
			var calls atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				var body map[string]any
				if json.NewDecoder(r.Body).Decode(&body) != nil {
					t.Error("invalid request body")
				}
				enabled, _ := body["logprobs"].(bool)
				if enabled != (profile == verifiedTokenProfile) {
					t.Error("logprobs silently enabled/disabled")
				}
				w.WriteHeader(400)
				_, _ = w.Write([]byte(`{"error":{"message":"logprobs unsupported"}}`))
			}))
			defer server.Close()
			cfg := Config{BaseURL: server.URL, Model: "explicit-model", RunID: "token-profile-no-retry", RequestTimeout: time.Second, TokenObservationProfile: profile}
			sample := doRequestWith(context.Background(), server.Client(), cfg, reqSpec{Stream: true, Prompt: "synthetic", MaxTokens: 2, TraceIndex: 1})
			if calls.Load() != 1 || sample.StatusCode != 400 {
				t.Fatal("unsupported profile request was retried or hidden")
			}
			if profile == "off" && sample.TokenObservation != nil {
				t.Fatal("legacy request acquired token observer")
			}
			if profile == verifiedTokenProfile && (sample.TokenObservation == nil || sample.TokenObservation.Reason != "http_error") {
				t.Fatal("profile error did not remain unavailable")
			}
		})
	}
}
