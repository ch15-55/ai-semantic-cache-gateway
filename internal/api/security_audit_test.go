package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func TestSecurityGlobalDiagnosticsRequireAdminCredentials(t *testing.T) {
	s := adminTestServer(t, []string{"sk-admin"}, false)
	for _, path := range []string{"/debug/affinity", "/debug/ratelimit"} {
		for _, tc := range []struct {
			key    string
			status int
		}{{"sk-biz", 403}, {"sk-admin", 200}, {"", 401}} {
			r := httptest.NewRequest(http.MethodGet, path, nil)
			if tc.key != "" {
				r.Header.Set("Authorization", "Bearer "+tc.key)
			}
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, r)
			if w.Code != tc.status {
				t.Fatalf("%s key role status=%d want=%d", path, w.Code, tc.status)
			}
		}
	}
}

func TestSecurityAdminFallbackCannotPromoteAnonymousVisitors(t *testing.T) {
	cfg := testConfig()
	cfg.Auth.APIKeys = nil
	cfg.Auth.AllowAnonymous = true
	cfg.Auth.AllowAdminWithAPIKey = true
	s := New(cfg, nil, nil, nil)
	s.reg = registry.New(cfg, registry.Options{})
	body := `{"Name":"attacker-model","Endpoints":[{"ID":"attacker-endpoint","URL":"http://127.0.0.1:9","Weight":1}]}`
	r := httptest.NewRequest(http.MethodPost, "/admin/models", strings.NewReader(body))
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusForbidden || decodeAPIError(t, w).Error.Code != "admin_not_configured" {
		t.Fatalf("anonymous administrative fallback was accepted: %d %s", w.Code, w.Body.String())
	}
	if len(s.cfg.Load().Models) != 1 || len(s.reg.Models()) != 1 {
		t.Fatal("anonymous visitor changed model topology")
	}
	// Anonymous inference/read access remains the explicit business setting.
	r = httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatal("anonymous business access was changed")
	}
}

func TestSecurityRejectedModelNamesCannotAllocateMetricSeries(t *testing.T) {
	cfg := testConfig()
	cfg.Models[0].Endpoints = nil
	s := New(cfg, nil, nil, nil)
	m := metrics.New()
	s.EnableMetrics(m)
	for i := 0; i < 12; i++ {
		w := postChat(s, fmt.Sprintf(`{"model":"unconfigured-%d","messages":[{"role":"user","content":"fixture"}]}`, i))
		if w.Code != http.StatusNotFound {
			t.Fatalf("unconfigured model: status=%d", w.Code)
		}
	}
	// A configured model still enters its normal metric dimension even when
	// it has no available backend.
	postChat(s, `{"model":"m1","messages":[{"role":"user","content":"fixture"}]}`)
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	known := false
	for _, family := range families {
		for _, sample := range family.Metric {
			for _, label := range sample.Label {
				if label.GetName() != "model" {
					continue
				}
				if strings.HasPrefix(label.GetValue(), "unconfigured-") {
					t.Fatalf("unbounded model dimension in %s", family.GetName())
				}
				if label.GetValue() == "m1" {
					known = true
				}
			}
		}
	}
	if !known {
		t.Fatal("configured model observations were lost")
	}
}

func securityAdminServer() *Server {
	cfg := testConfig()
	cfg.Auth.AdminAPIKeys = []string{"sk-admin"}
	s := New(cfg, nil, nil, nil)
	s.reg = registry.New(cfg, registry.Options{})
	return s
}

func securityAdminPost(s *Server, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, "/admin/models", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer sk-admin")
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	return w
}

func TestSecurityAdminModelRejectsOversizedAndTrailingJSONBeforeMutation(t *testing.T) {
	valid := `{"Name":"new-model","Endpoints":[{"ID":"new-endpoint","URL":"http://127.0.0.1:9","Weight":1}]}`
	for _, tc := range []struct {
		name, body, code string
		limit            int
	}{
		{"oversized", valid + strings.Repeat(" ", 256), "request_too_large", 128},
		{"trailing", valid + ` {"Name":"second"}`, "invalid_json", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := securityAdminServer()
			s.cfg.Load().Server.MaxRequestBodyBytes = tc.limit
			w := securityAdminPost(s, tc.body)
			wantStatus := http.StatusBadRequest
			if tc.code == "request_too_large" {
				wantStatus = http.StatusRequestEntityTooLarge
			}
			if w.Code != wantStatus || decodeAPIError(t, w).Error.Code != tc.code {
				t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
			}
			if len(s.cfg.Load().Models) != 1 || len(s.reg.Models()) != 1 {
				t.Fatal("rejected administration mutated the topology")
			}
		})
	}
}

func TestSecurityConcurrentAdminModelUpdatesPreserveCompleteTopology(t *testing.T) {
	s := securityAdminServer()
	const count = 32
	start := make(chan struct{})
	errors := make(chan string, count)
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			body := fmt.Sprintf(`{"Name":"parallel-%d","Endpoints":[{"ID":"parallel-endpoint-%d","URL":"http://127.0.0.1:9","Weight":1}]}`, i, i)
			if w := securityAdminPost(s, body); w.Code != http.StatusOK {
				errors <- fmt.Sprintf("%d: %d", i, w.Code)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errors)
	for err := range errors {
		t.Error(err)
	}
	if len(s.cfg.Load().Models) != count+1 || len(s.reg.Models()) != count+1 {
		t.Fatalf("lost topology updates: config=%d registry=%d", len(s.cfg.Load().Models), len(s.reg.Models()))
	}
	for _, mc := range s.cfg.Load().Models {
		if _, ok := s.reg.ModelConfig(mc.Name); !ok {
			t.Fatalf("configuration/registry disagree on %s", mc.Name)
		}
	}
}

func TestSecurityAdminModelValidationRejectsInvalidTopologyBeforeMutation(t *testing.T) {
	for _, body := range []string{
		`{"Name":"new-model","Endpoints":[{"ID":"new-endpoint","URL":"file:///etc/passwd","Weight":1}]}`,
		`{"Name":"new-model","Endpoints":[{"ID":"new-endpoint","URL":"http://user:password@127.0.0.1:9","Weight":1}]}`,
		`{"Name":"new-model","Endpoints":[{"ID":"e1","URL":"http://127.0.0.1:9","Weight":1}]}`,
		`{"Name":"new-model","MaxContext":-1,"Endpoints":[{"ID":"new-endpoint","URL":"http://127.0.0.1:9","Weight":1}]}`,
	} {
		s := securityAdminServer()
		w := securityAdminPost(s, body)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("invalid topology accepted: status=%d", w.Code)
		}
		if len(s.cfg.Load().Models) != 1 || len(s.reg.Models()) != 1 {
			t.Fatal("invalid model mutated the topology")
		}
		if _, ok := s.reg.ModelConfig("m1"); !ok {
			t.Fatal("existing model lost on invalid update")
		}
	}
}

type securityPanicAdapter struct{}

func (securityPanicAdapter) Do(context.Context, string, string, []byte, bool) (*backend.Response, error) {
	panic("private fixture value must not reach a client")
}

func (securityPanicAdapter) Health(context.Context, string, string) error { return nil }

func TestSecurityPanicBeforeResponseReturnsServerError(t *testing.T) {
	s := New(testConfig(), nil, securityPanicAdapter{}, routing.NewWeightedRoundRobin())
	w := postChat(s, `{"model":"m1","messages":[{"role":"user","content":"fixture"}]}`)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("recovered panic returned status=%d body=%s", w.Code, w.Body.String())
	}
	if got := decodeAPIError(t, w).Error.Code; got != "internal_error" {
		t.Fatalf("unexpected error code %s", got)
	}
	if strings.Contains(w.Body.String(), "private fixture") {
		t.Fatal("panic value disclosed to client")
	}
}

type securityDeadlineRecorder struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (w *securityDeadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	w.deadline = deadline
	return nil
}

func TestSecurityCommitTrackingPreservesFlushingAndDeadlineControl(t *testing.T) {
	w := &securityDeadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	tracked, state := trackResponseCommit(w)
	if state.committed {
		t.Fatal("a new response is already committed")
	}
	flusher, ok := tracked.(http.Flusher)
	if !ok {
		t.Fatal("streaming capability was lost")
	}
	flusher.Flush()
	if !state.committed || !w.Flushed {
		t.Fatal("flush commit was not tracked")
	}
	if tracked.(interface{ Unwrap() http.ResponseWriter }).Unwrap() != w {
		t.Fatal("ResponseController cannot reach the original writer")
	}
	deadline := time.Now().Add(time.Second)
	if err := http.NewResponseController(tracked).SetWriteDeadline(deadline); err != nil || !w.deadline.Equal(deadline) {
		t.Fatal("ResponseController deadline did not reach the original connection")
	}
}

type securityWritePanic struct{ *httptest.ResponseRecorder }

func (w *securityWritePanic) Write(body []byte) (int, error) {
	_, _ = w.ResponseRecorder.Write(body)
	panic("private writer failure")
}

func TestSecurityPanicAfterResponseCommitDoesNotAppendJSONError(t *testing.T) {
	s := New(testConfig(), nil, &scalarStaticAdapter{}, routing.NewWeightedRoundRobin())
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m1","messages":[{"role":"user","content":"fixture"}]}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer sk-test")
	recorder := httptest.NewRecorder()
	s.Handler().ServeHTTP(&securityWritePanic{recorder}, r)
	if recorder.Code != http.StatusOK {
		t.Fatalf("committed response status changed: %d", recorder.Code)
	}
	if got := recorder.Body.String(); got != `{"choices":[{"message":{"content":"real"}}]}` {
		t.Fatalf("committed body was corrupted: %q", got)
	}
}

type securityCacheAdapter struct{ calls int }

func (a *securityCacheAdapter) Do(_ context.Context, id, _ string, _ []byte, _ bool) (*backend.Response, error) {
	a.calls++
	return &backend.Response{StatusCode: http.StatusOK, EndpointID: id, Header: http.Header{"Content-Type": {"application/json"}}, Body: []byte(`{"choices":[{"message":{"content":"origin"}}]}`)}, nil
}

func (*securityCacheAdapter) Health(context.Context, string, string) error { return nil }

func TestSecurityMalformedGenerationParameterCannotHitValidCache(t *testing.T) {
	cfg := testConfig()
	adapter := &securityCacheAdapter{}
	s := New(cfg, nil, adapter, routing.NewWeightedRoundRobin())
	opts := cache.DefaultOptions()
	opts.L1Admission.Enabled = false
	o, err := cache.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	s.EnableCache(o)
	body := `{"model":"m1","messages":[{"role":"user","content":"same prompt"}],"temperature":0}`
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer sk-test")
	var req chatRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatal(err)
	}
	lookup, err := s.buildLookup(req.Model, &cfg.Models[0], []byte(body), req, r)
	if err != nil || !lookup.Cacheable {
		t.Fatalf("fixture is not cacheable: %v", err)
	}
	cached := []byte(`{"choices":[{"message":{"content":"cached"}}]}`)
	if err := o.Store(lookup.Key, cached, "application/json", false); err != nil {
		t.Fatal(err)
	}
	if w := postChat(s, body); w.Header().Get("X-Cache-Status") != cacheStatusHit || adapter.calls != 0 {
		t.Fatalf("fixture did not hit cache: %d %s", w.Code, w.Body.String())
	}
	malformed := strings.Replace(body, `"temperature":0`, `"temperature":"invalid"`, 1)
	w := postChat(s, malformed)
	if adapter.calls != 1 || !strings.Contains(w.Body.String(), "origin") || w.Header().Get("X-Cache-Status") == cacheStatusHit {
		t.Fatalf("malformed parameter reused cached response: calls=%d status=%d body=%s", adapter.calls, w.Code, w.Body.String())
	}
	if w = postChat(s, body); w.Header().Get("X-Cache-Status") != cacheStatusHit || !strings.Contains(w.Body.String(), "cached") || adapter.calls != 1 {
		t.Fatal("malformed request overwrote the valid cache entry")
	}
}
