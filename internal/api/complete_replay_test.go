package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/cache"
)

func replayLookup(t *testing.T, s *Server, stream bool) cache.LookupResult {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"model": "m1", "messages": []map[string]string{{"role": "user", "content": closureQuestion}}, "temperature": 0, "max_tokens": 128, "stream": stream})
	var parsed chatRequest
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer sk-test")
	exact, err := s.buildLookup("m1", &s.cfg.Load().Models[0], body, parsed, r)
	if err != nil || !exact.Cacheable || exact.Hit {
		t.Fatalf("fixture lookup: %+v %v", exact, err)
	}
	t.Cleanup(func() { forgetNormalizedMessages(body) })
	return exact
}

func TestCompleteReplayHistoricalOriginFallback(t *testing.T) {
	for _, core := range []string{"legacy", "modular", "staged"} {
		for _, stream := range []bool{false, true} {
			for _, valid := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/stream=%v/valid=%v", core, stream, valid), func(t *testing.T) {
					var origins atomic.Int64
					s, gateway := closureServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						origins.Add(1)
						if stream {
							w.Header().Set("Content-Type", "text/event-stream")
							fmt.Fprint(w, closureContent(closureAnswer)+closureFinish("stop")+closureDone)
						} else {
							w.Header().Set("Content-Type", "application/json")
							fmt.Fprint(w, closureJSON(closureAnswer, "stop"))
						}
					}), false)
					s.cfg.Load().Cache.L3.ExecutionCore = core
					s.cfg.Load().Cache.L3.OverlapUpstream = true
					exact := replayLookup(t, s, stream)
					answer := "面积为 2908 平方厘米。"
					if valid {
						answer = closureAnswer
					}
					// Raw Store emulates an old persistent entry, without admission.
					if err := s.cache.Store(exact.Key, []byte(closureJSON(answer, "stop")), "application/json", false); err != nil {
						t.Fatal(err)
					}
					status, headers, body := closureInvoke(t, gateway, closureQuestion, stream)
					wantOrigins := int64(1)
					if valid {
						wantOrigins = 0
					}
					if status != http.StatusOK || !strings.Contains(body, closureAnswer) || origins.Load() != wantOrigins {
						t.Fatalf("history policy/origin fallback: status=%d origins=%d headers=%v body=%s", status, origins.Load(), headers, body)
					}
					if valid && headers.Get("X-Cache-Status") != "HIT" {
						t.Fatalf("valid old answer lost exact compatibility: %v", headers)
					}
					if !valid && (headers.Get("X-Cache-Status") == "HIT" || headers.Get("X-Cache-Status") == "MERGED") {
						t.Fatalf("rejected history reported as a hit: %v", headers)
					}
					status, headers, body = closureInvoke(t, gateway, closureQuestion, stream)
					if status != http.StatusOK || !strings.Contains(body, closureAnswer) || origins.Load() != wantOrigins || headers.Get("X-Cache-Status") != "HIT" {
						t.Fatalf("compatible new/old answer was not reusable: status=%d origins=%d headers=%v body=%s", status, origins.Load(), headers, body)
					}
				})
			}
		}
	}
}

func TestCompleteReplayOverlapBackfill(t *testing.T) {
	for _, valid := range []bool{false, true} {
		t.Run(fmt.Sprint(valid), func(t *testing.T) {
			s, _ := closureServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("direct Join fixture must not dispatch origin")
			}), false)
			exact := replayLookup(t, s, true)
			answer := "面积为 2908 平方厘米。"
			if valid {
				answer = closureAnswer
			}
			if err := s.cache.Store(exact.Key, []byte(closureJSON(answer, "stop")), "application/json", false); err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			handle, served := s.overlapJoin(context.Background(), exact, map[string]any{}, w, "development-replay", time.Now(), chatRequest{Stream: true})
			if valid {
				if !served || handle != nil || !strings.Contains(w.Body.String(), closureAnswer) {
					t.Fatalf("compatible overlap backfill lost: served=%v handle=%v body=%s", served, handle, w.Body.String())
				}
			} else {
				if served || handle == nil || w.Body.Len() != 0 {
					t.Fatalf("invalid overlap backfill replayed: served=%v handle=%v body=%s", served, handle, w.Body.String())
				}
				handle.Fail(fmt.Errorf("development fallback complete"))
			}
		})
	}
}
