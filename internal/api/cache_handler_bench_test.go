package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maas-smart-gateway/internal/cache"
)

func BenchmarkBuildLookup(b *testing.B) {
	for _, tc := range []struct {
		name, messages string
	}{
		{"Short", `[{"role":"user","content":"查一下本月的订单"}]`},
		{"Long", `[{"role":"user","content":"` + strings.Repeat("Please summarize these orders, including totals and shipment dates. ", 1024) + `"}]`},
		{"Prefix2K", `[{"role":"system","content":"` + strings.Repeat(" policy", 2048) + `"},{"role":"user","content":"Summarize order 42."}]`},
		{"Prefix4K", `[{"role":"system","content":"` + strings.Repeat(" policy", 4096) + `"},{"role":"user","content":"Summarize order 42."}]`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			cfg := testConfig()
			s := testServer(cfg)
			o, err := cache.New(cache.DefaultOptions())
			if err != nil {
				b.Fatal(err)
			}
			s.EnableCache(o)
			body := []byte(`{"model":"m1","messages":` + tc.messages + `,"temperature":0,"max_tokens":128,"seed":42}`)
			var req chatRequest
			if err := json.Unmarshal(body, &req); err != nil {
				b.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			r.Header.Set("Authorization", "Bearer sk-test")
			b.ReportAllocs()
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				result, err := s.buildLookup("m1", &cfg.Models[0], body, req, r)
				forgetNormalizedMessages(body)
				if err != nil || result.Key.Hash == "" {
					b.Fatalf("missing cache key: %v", err)
				}
			}
		})
	}
}
