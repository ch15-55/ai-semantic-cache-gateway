package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/prefix"
	"maas-smart-gateway/internal/routing"
)

const extremeChat = "/v1/chat/completions"

func extremeJSON(t *testing.T, v any) []byte {
	t.Helper()
	body, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func extremeRecord(t *testing.T, data any) {
	t.Helper()
	t.Logf("EXTREME %s", extremeJSON(t, data))
}

func extremeBody(content any) map[string]any {
	return map[string]any{"model": "m1", "temperature": 0, "max_tokens": 8,
		"messages": []map[string]any{{"role": "user", "content": content}}}
}

func extremeServer(t *testing.T, origin http.HandlerFunc, edit func(*config.Config, *cache.Options)) (*Server, *httptest.Server, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	if origin == nil {
		origin = func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, closureJSON(fmt.Sprintf("%x", sha256.Sum256(body)), "stop"))
		}
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		origin(w, r)
	}))
	t.Cleanup(upstream.Close)
	cfg := testConfig()
	cfg.Models[0].MaxContext = 32768
	cfg.Models[0].Endpoints[0].URL = upstream.URL
	cfg.Models = append(cfg.Models, config.ModelConfig{Name: "m2", BackendModel: "backend-m2", MaxContext: 32768,
		Endpoints: []config.EndpointConfig{{ID: "e2", URL: upstream.URL, Weight: 1}}})
	cfg.Auth = config.AuthConfig{APIKeys: []string{"sk-test", "sk-other"}, AdminAPIKeys: []string{"operator"},
		KeyTenants: map[string]string{"sk-test": "tenant-a", "sk-other": "tenant-b"}}
	opts := cache.DefaultOptions()
	opts.L1Admission.Enabled = false
	if edit != nil {
		edit(cfg, &opts)
	}
	server := New(cfg, nil, backend.NewHTTPAdapterWithTimeout(5*time.Second), routing.NewWeightedRoundRobin())
	orch, err := cache.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	server.EnableCache(orch)
	server.EnableMetrics(metrics.New())
	gateway := httptest.NewServer(server.Handler())
	t.Cleanup(gateway.Close)
	t.Logf("EXTREME_PORT %s %s", gateway.Listener.Addr(), upstream.Listener.Addr())
	return server, gateway, &calls
}

func extremeRequest(t *testing.T, ctx context.Context, verb, url string, body io.Reader) *http.Request {
	t.Helper()
	r, err := http.NewRequestWithContext(ctx, verb, url, body)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer sk-test")
	return r
}

type extremeReply struct {
	status  int
	headers http.Header
	body    []byte
}

func extremeRead(t *testing.T, gateway *httptest.Server, r *http.Request) extremeReply {
	t.Helper()
	resp, err := gateway.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return extremeReply{resp.StatusCode, resp.Header, raw}
}

func (r extremeReply) expect(t *testing.T, status int, cacheStatus string) {
	t.Helper()
	if r.status != status || cacheStatus != "" && r.headers.Get("X-Cache-Status") != cacheStatus {
		t.Fatalf("status=%d cache=%q want %d %q body=%.500s", r.status, r.headers.Get("X-Cache-Status"), status, cacheStatus, r.body)
	}
}

func extremePost(t *testing.T, g *httptest.Server, target string, body []byte, edit func(*http.Request)) extremeReply {
	t.Helper()
	r := extremeRequest(t, context.Background(), http.MethodPost, g.URL+target, bytes.NewReader(body))
	if edit != nil {
		edit(r)
	}
	return extremeRead(t, g, r)
}

type extremeAccessLog chan []byte

func (out extremeAccessLog) Write(data []byte) (int, error) {
	select {
	case out <- bytes.Clone(data):
	default:
	}
	return len(data), nil
}

func TestExtreme01LongContext(t *testing.T) {
	s, g, calls := extremeServer(t, nil, nil)
	logs := make(extremeAccessLog, 20)
	s.log = accesslog.New(logs, accesslog.LevelInfo)
	texts := []struct {
		name, pattern string
		count         int
	}{
		{"中文长文", "这一段介绍网关如何按照会话上下文调度模型。", 1300},
		{"长代码", "func work() { return f(x) }\n", 3950},
		{"无标点", "a", 125972},
		{"Emoji", "🌊🧪", 12000},
	}
	est := estimate.New()
	var metrics []map[string]any
	for _, tc := range texts {
		raw := extremeJSON(t, extremeBody(strings.Repeat(tc.pattern, tc.count)))
		tokens := est.EstimateContextTokens("m1", raw)
		if tokens < 24000 || tokens > 31500 {
			t.Fatalf("%s estimated %d tokens", tc.name, tokens)
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		a := extremePost(t, g, extremeChat, raw, nil)
		elapsed := time.Since(start)
		runtime.ReadMemStats(&after)
		a.expect(t, 200, "MISS")
		var parseMS float64
		for {
			select {
			case raw := <-logs:
				var record map[string]any
				if err := json.Unmarshal(raw, &record); err != nil {
					t.Fatal(err)
				}
				if record["request_id"] != a.headers.Get("X-Request-Id") {
					continue
				}
				var ok bool
				parseMS, ok = record["gateway_parse_done_elapsed_ms"].(float64)
				if !ok {
					t.Fatal("missing gateway parse timing")
				}
			case <-time.After(time.Second):
				t.Fatal("missing gateway access record")
			}
			break
		}
		b := extremePost(t, g, extremeChat, raw, nil)
		b.expect(t, 200, "HIT")
		if !bytes.Equal(a.body, b.body) || elapsed > time.Second || after.TotalAlloc-before.TotalAlloc > 32<<20 {
			t.Fatalf("%s elapsed=%v alloc=%d", tc.name, elapsed, after.TotalAlloc-before.TotalAlloc)
		}
		metrics = append(metrics, map[string]any{"fixture": tc.name, "estimated_tokens": tokens, "request_bytes": len(raw),
			"ingress_to_parsed_ms": parseMS, "miss_e2e_ms": float64(elapsed) / float64(time.Millisecond), "process_alloc_bytes": after.TotalAlloc - before.TotalAlloc})
	}

	shared := strings.Repeat("文", 28000)
	left := extremeBody(shared + "甲")
	right := extremeBody(shared + "乙")
	short := extremeJSON(t, extremeBody(shared))
	rawLeft, rawRight := extremeJSON(t, left), extremeJSON(t, right)
	if est.EstimateContextTokens("m1", rawLeft)-est.EstimateContextTokens("m1", short) != 1 ||
		est.EstimateContextTokens("m1", rawLeft) != est.EstimateContextTokens("m1", rawRight) {
		t.Fatal("prefix fixture does not replace one estimated token")
	}
	blocks := func(body map[string]any) []string {
		raw, err := cache.NormalizeMessages(extremeJSON(t, body["messages"]))
		if err != nil {
			t.Fatal(err)
		}
		return prefix.BuildBlockChain(raw, "m1", 256).Keys()
	}
	a, b := blocks(left), blocks(right)
	if len(a) < 100 || len(a) != len(b) || a[len(a)-1] == b[len(b)-1] {
		t.Fatal("prefix tail did not diverge")
	}
	for i := range len(a) - 1 {
		if a[i] != b[i] {
			t.Fatalf("shared block %d diverged", i)
		}
	}
	c := extremePost(t, g, extremeChat, rawLeft, nil)
	d := extremePost(t, g, extremeChat, rawRight, nil)
	c.expect(t, 200, "MISS")
	d.expect(t, 200, "MISS")
	if bytes.Equal(c.body, d.body) || calls.Load() != 6 {
		t.Fatalf("shared prefix cross-hit: backend_calls=%d", calls.Load())
	}
	extremeRecord(t, map[string]any{"fixtures": metrics, "shared_prefix_estimated_tokens": 28000, "shared_blocks": len(a) - 1,
		"different_tail_blocks": 1, "origin_calls": calls.Load(), "wrong_hits": 0})
}

func TestExtreme02BodyLimit(t *testing.T) {
	const limit = 8192
	_, g, calls := extremeServer(t, nil, func(c *config.Config, _ *cache.Options) { c.Server.MaxRequestBodyBytes = limit })
	body := extremeJSON(t, extremeBody("sized request"))
	size := func(n int) []byte { return append(bytes.Clone(body), bytes.Repeat([]byte{' '}, n-len(body))...) }
	var statuses []int
	for _, tc := range []struct {
		size, code int
		chunked    bool
	}{{limit - 1, 200, false}, {limit, 200, false}, {limit + 1, 413, false}, {limit + 1, 413, true}} {
		before := calls.Load()
		var reader io.Reader = bytes.NewReader(size(tc.size))
		if tc.chunked {
			reader = io.LimitReader(reader, int64(tc.size))
		}
		r := extremeRequest(t, t.Context(), http.MethodPost, g.URL+extremeChat, reader)
		if tc.chunked && r.ContentLength != 0 {
			t.Fatal("fixture sent Content-Length")
		}
		resp := extremeRead(t, g, r)
		resp.expect(t, tc.code, "")
		statuses = append(statuses, resp.status)
		if tc.code == 413 && (calls.Load() != before || !bytes.Contains(resp.body, []byte("request_too_large"))) {
			t.Fatalf("oversize dispatched or lacked the error code: %s", resp.body)
		}
	}
	extremeRecord(t, map[string]any{"limit_bytes": limit, "statuses_minus1_equal_plus1_chunked_plus1": statuses, "oversize_origin_calls": 0})
}

func TestExtreme03DepthAndWidth(t *testing.T) {
	_, g, calls := extremeServer(t, nil, func(_ *config.Config, o *cache.Options) { o.Tags = cache.TagOptions{Enabled: true, MaxTags: 100} })
	var turns []map[string]any
	for i := range 150 {
		turns = append(turns, map[string]any{"role": "user", "content": fmt.Sprintf("Question %d", i)},
			map[string]any{"role": "assistant", "content": fmt.Sprintf("Previous answer %d", i)})
	}
	turns = append(turns, map[string]any{"role": "user", "content": "final turn"})
	deep := extremeBody("deep structure")
	deep["messages"] = turns
	deep["metadata"] = json.RawMessage(strings.Repeat(`{"node":`, 120) + "0" + strings.Repeat("}", 120))
	extremePost(t, g, extremeChat, extremeJSON(t, deep), nil).expect(t, 200, "")

	wide := extremeBody("wide schema")
	tools := make([]any, 60)
	for i := range tools {
		tools[i] = map[string]any{"type": "function", "function": map[string]any{"name": fmt.Sprintf("lookup_%d", i), "parameters": map[string]string{"type": "object"}}}
	}
	tags := make([]string, 100)
	for i := range tags {
		tags[i] = fmt.Sprintf("doc:%03d", i)
	}
	wide["tools"], wide[cacheTagsField] = tools, tags
	extremePost(t, g, extremeChat, extremeJSON(t, wide), nil).expect(t, 200, "")
	if calls.Load() != 2 {
		t.Fatalf("calls=%d", calls.Load())
	}
	extremeRecord(t, map[string]any{"completed_turns": 150, "messages": len(turns), "nesting": 120, "tool_schemas": 60, "tags": 100, "http_200": 2})
}

func TestExtreme04EmptyAndNumbers(t *testing.T) {
	origin := func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var fields struct {
			N         int
			MaxTokens int `json:"max_tokens"`
		}
		_ = json.Unmarshal(body, &fields)
		w.Header().Set("Content-Type", "application/json")
		if fields.N == 2 {
			fmt.Fprint(w, `{"id":"double","choices":[{"index":0,"message":{"content":"first"},"finish_reason":"stop"},{"index":1,"message":{"content":"second"},"finish_reason":"stop"}]}`)
			return
		}
		fmt.Fprint(w, closureJSON(fmt.Sprint(fields.MaxTokens), "stop"))
	}
	_, g, calls := extremeServer(t, origin, nil)
	var results []map[string]any
	for _, tc := range []struct {
		name, raw string
		status    int
	}{
		{"0B", "", 400}, {"empty_messages", `{"model":"m1","messages":[]}`, 400},
		{"empty_content", `{"model":"m1","messages":[{"role":"user","content":""}]}`, 200},
		{"white_and_control", `{"model":"m1","messages":[{"role":"user","content":" \t\r\n\u0001"}]}`, 200},
		{"max_zero", `{"model":"m1","messages":[{"role":"user","content":"shape"}],"max_tokens":0}`, 400},
		{"max_negative", `{"model":"m1","messages":[{"role":"user","content":"shape"}],"max_tokens":-1}`, 400},
		{"max_1e9", `{"model":"m1","messages":[{"role":"user","content":"shape"}],"max_tokens":1000000000}`, 200},
		{"n2", `{"model":"m1","messages":[{"role":"user","content":"shape"}],"n":2}`, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := calls.Load()
			rep := extremePost(t, g, extremeChat, []byte(tc.raw), nil)
			rep.expect(t, tc.status, "")
			delta := calls.Load() - before
			if (tc.status == 400 && delta != 0) || (tc.status == 200 && delta != 1) {
				t.Fatalf("backend delta=%d", delta)
			}
			if tc.name == "n2" && !bytes.Contains(rep.body, []byte(`"index":1`)) ||
				tc.name == "max_1e9" && !bytes.Contains(rep.body, []byte(`"1000000000"`)) {
				t.Fatalf("lost valid extreme value: %s", rep.body)
			}
			results = append(results, map[string]any{"fixture": tc.name, "http": rep.status, "origin_calls": delta})
		})
	}
	extremeRecord(t, results)
}

func TestExtreme05Encoding(t *testing.T) {
	_, g, calls := extremeServer(t, func(w http.ResponseWriter, r *http.Request) {
		var q struct{ Messages []struct{ Content string } }
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil || len(q.Messages) != 1 {
			w.WriteHeader(422)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, closureJSON(q.Messages[0].Content, "stop"))
	}, nil)
	valid := []byte(`{"model":"m1","messages":[{"role":"user","content":"a\u0000\uD83E\uDDEA‍​中文ＡA\r\nnext\n末"}]}`)
	success := extremePost(t, g, extremeChat, valid, nil)
	success.expect(t, 200, "")
	var completion struct {
		Choices []struct{ Message struct{ Content string } }
	}
	if err := json.Unmarshal(success.body, &completion); err != nil || len(completion.Choices) != 1 ||
		completion.Choices[0].Message.Content != "a\x00🧪‍​中文ＡA\r\nnext\n末" {
		t.Fatalf("encoding changed: %v %s", err, success.body)
	}
	var statuses []int
	for _, raw := range [][]byte{
		append([]byte{0xef, 0xbb, 0xbf}, valid...),
		bytes.Replace(valid, []byte("next"), []byte{0xff}, 1),
		bytes.Replace(valid, []byte("next"), []byte{0xf0, 0x9f}, 1),
	} {
		rep := extremePost(t, g, extremeChat, raw, nil)
		rep.expect(t, 400, "")
		statuses = append(statuses, rep.status)
	}
	if calls.Load() != 1 {
		t.Fatalf("origin calls=%d", calls.Load())
	}
	extremeRecord(t, map[string]any{"valid_round_trips": 1, "bom_illegal_truncated_utf8": statuses, "invalid_origin_calls": 0})
}

func TestExtreme06ConcurrentProtocols(t *testing.T) {
	_, g, calls := extremeServer(t, nil, func(c *config.Config, _ *cache.Options) {
		c.Server.Protocols = config.ProtocolsConfig{OpenAIResponses: true, AnthropicMessages: true}
	})
	for _, route := range []struct{ path, fmtBody, marker string }{
		{extremeChat, `{"model":"m1","messages":[{"role":"user","content":"chat-%d"}],"max_tokens":8}`, `"object":"chat.completion"`},
		{"/v1/responses", `{"model":"m1","input":"responses-%d","max_output_tokens":8}`, `"object":"response"`},
		{"/v1/messages", `{"model":"m1","messages":[{"role":"user","content":"messages-%d"}],"max_tokens":8}`, `"type":"message"`},
	} {
		for _, tc := range []struct {
			name, suffix, ctype string
			status              int
		}{
			{"truncated", "", "application/json", 400}, {"trailing", "?", "application/json", 400},
			{"duplicate", "", "application/json", 400}, {"missing_media", "", "", 415}, {"wrong_media", "", "text/plain", 415},
			{"wrong_charset", "", "application/json; charset=iso-8859-1", 415},
		} {
			t.Run(route.path+"/"+tc.name, func(t *testing.T) {
				raw := fmt.Sprintf(route.fmtBody, 0)
				switch tc.name {
				case "truncated":
					raw = raw[:len(raw)-1]
				case "trailing":
					raw += tc.suffix
				case "duplicate":
					raw = `{"model":"m1",` + raw[1:]
				}
				before := calls.Load()
				ans := extremePost(t, g, route.path, []byte(raw), func(r *http.Request) {
					r.Header.Del("Content-Type")
					if tc.ctype != "" {
						r.Header.Set("Content-Type", tc.ctype)
					}
				})
				ans.expect(t, tc.status, "")
				if calls.Load() != before || !json.Valid(ans.body) {
					t.Fatalf("malformed request reached origin or had non-JSON error: %s", ans.body)
				}
			})
		}
		t.Cleanup(func() {
			if calls.Load() != 36 {
				t.Errorf("concurrent origin calls=%d", calls.Load())
			}
		})
		for i := range 12 {
			t.Run(route.path+fmt.Sprint("/", i), func(t *testing.T) {
				t.Parallel()
				rep := extremePost(t, g, route.path, []byte(fmt.Sprintf(route.fmtBody, i)), func(r *http.Request) { r.Header.Set("Content-Type", "application/json; charset=utf-8") })
				rep.expect(t, 200, "")
				if !bytes.Contains(rep.body, []byte(route.marker)) {
					t.Fatalf("protocol response=%s", rep.body)
				}
			})
		}
	}
	extremeRecord(t, map[string]any{"parallel_requests": 36, "protocols": 3, "invalid_requests": 18, "invalid_origin_calls": 0})
}

func TestExtreme07CacheKeyIsolation(t *testing.T) {
	_, g, calls := extremeServer(t, nil, func(_ *config.Config, o *cache.Options) {
		o.Policy.AllowNonZeroTemperature = true
		o.Policy.TemperatureThreshold = 1
		o.Policy.DenyTools = false
	})
	base := extremeBody("stable identity fixture")
	a := extremePost(t, g, extremeChat, extremeJSON(t, base), nil)
	a.expect(t, 200, "MISS")
	extremePost(t, g, extremeChat, extremeJSON(t, base), nil).expect(t, 200, "HIT")
	var changes []string
	for _, tc := range []struct {
		key string
		val any
	}{
		{"model", "m2"}, {"temperature", 0.25}, {"seed", 29}, {"response_format", map[string]string{"type": "json_object"}},
		{"stop", []string{"one", "two"}}, {"tools", json.RawMessage(`[{"type":"function","function":{"name":"lookup"}}]`)}, {"tenant", "sk-other"},
	} {
		body := extremeBody("stable identity fixture")
		if tc.key != "tenant" {
			body[tc.key] = tc.val
		}
		headers := func(r *http.Request) {
			if tc.key == "tenant" {
				r.Header.Set("Authorization", "Bearer sk-other")
			}
		}
		raw := extremeJSON(t, body)
		extremePost(t, g, extremeChat, raw, headers).expect(t, 200, "MISS")
		extremePost(t, g, extremeChat, raw, headers).expect(t, 200, "HIT")
		changes = append(changes, tc.key)
	}
	if calls.Load() != 8 {
		t.Fatalf("origin calls=%d", calls.Load())
	}
	extremeRecord(t, map[string]any{"isolated_key_fields": changes, "origin_calls": calls.Load(), "wrong_hits": 0})
}

func TestExtreme08Authentication(t *testing.T) {
	_, g, calls := extremeServer(t, nil, nil)
	raw := extremeJSON(t, extremeBody("tenant-private fixture"))
	for _, tc := range []struct{ header, value string }{
		{}, {"Authorization", "Bearer wrong"}, {"x-api-key", "wrong"}, {"Authorization", "Bearer " + strings.Repeat("x", 16<<10)},
	} {
		extremePost(t, g, extremeChat, raw, func(r *http.Request) {
			r.Header.Del("Authorization")
			if tc.header != "" {
				r.Header.Set(tc.header, tc.value)
			}
		}).expect(t, 401, "")
	}
	extremePost(t, g, extremeChat, raw, func(r *http.Request) { r.Header.Set("X-Trace-Diagnostic", strings.Repeat("x", 16<<10)) }).expect(t, 200, "MISS")
	extremePost(t, g, extremeChat, raw, func(r *http.Request) {
		r.Header.Del("Authorization")
		r.Header.Set("x-api-key", "sk-other")
		r.Header.Set("X-Tenant-Id", "tenant-a")
	}).expect(t, 200, "MISS")
	extremePost(t, g, extremeChat, raw, nil).expect(t, 200, "HIT")
	if calls.Load() != 2 {
		t.Fatalf("origin calls=%d", calls.Load())
	}
	extremeRecord(t, map[string]any{"auth_401": 4, "header_bytes": 16 << 10, "tenant_spoof_cross_hits": 0, "origin_calls": calls.Load()})
}
