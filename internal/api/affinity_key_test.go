package api

import (
	"context"
	"crypto/sha256"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/prefix"
	"maas-smart-gateway/internal/routing"
)

func TestAffinityFromKeyMatchesBodyLookup(t *testing.T) {
	const ttl = time.Minute
	dir := prefix.NewDirectory(prefix.Options{TTL: ttl, MaxInstancesPerPrefix: 16})
	p := newAffinityProvider(dir)
	body := []byte(`{"messages":[{"role":"system","content":"你是教学网关的系统提示，这段前缀足够长，用来覆盖短系统提示被放弃的规则。"},{"role":"user","content":"hello"}]}`)
	key := p.PrefixKey(body)
	if key == "" {
		t.Fatal("prefix key empty")
	}
	normMemo.Lock()
	memoized, ok := normMemo.prefixes[sha256.Sum256(body)]
	normMemo.Unlock()
	if !ok || memoized != key {
		t.Fatal("active request did not retain its prefix key")
	}
	dir.Observe(key, "mock-01")
	start := time.Now()
	got, want := p.AffinityFromKey("m", "mock-01", key), p.Affinity("m", "mock-01", body)
	maxDrift := time.Since(start).Seconds() / ttl.Seconds()
	if got <= 0 || want <= 0 || math.Abs(got-want) > maxDrift+1e-12 {
		t.Fatalf("from-key=%v body=%v", got, want)
	}
	if p.AffinityFromKey("m", "missing", key) != 0 {
		t.Fatal("unknown instance must be 0")
	}
	forgetNormalizedMessages(body)
	normMemo.Lock()
	_, retained := normMemo.prefixes[sha256.Sum256(body)]
	normMemo.Unlock()
	if retained || p.PrefixKey(body) != key {
		t.Fatal("release must drop the key while allowing identical recomputation")
	}
	forgetNormalizedMessages(body)
}

func TestPrefixHashStaysParallelForDistinctBodies(t *testing.T) {
	dir := prefix.NewDirectory(prefix.Options{TTL: time.Minute, MaxInstancesPerPrefix: 8})
	p := newAffinityProvider(dir)
	bodies := [][]byte{
		[]byte(`{"messages":[{"role":"system","content":"alpha 系统提示需要足够长才能形成可共享前缀，否则哈希会是空串。"},{"role":"user","content":"q"}]}`),
		[]byte(`{"messages":[{"role":"system","content":"beta 系统提示需要足够长才能形成可共享前缀，否则哈希会是空串。"},{"role":"user","content":"q"}]}`),
		[]byte(`{"messages":[{"role":"system","content":"gamma 系统提示需要足够长才能形成可共享前缀，否则哈希会是空串。"},{"role":"user","content":"q"}]}`),
		[]byte(`{"messages":[{"role":"system","content":"delta 系统提示需要足够长才能形成可共享前缀，否则哈希会是空串。"},{"role":"user","content":"q"}]}`),
	}
	var wg sync.WaitGroup
	want := make([]string, len(bodies))
	for i, body := range bodies {
		want[i] = p.PrefixKey(body)
	}
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := bodies[i%len(bodies)]
			for range 20 {
				if p.PrefixKey(body) != want[i%len(bodies)] || p.Affinity("m", "mock-01", body) != 0 {
					t.Error("distinct bodies corrupted the prefix hash")
				}
				forgetNormalizedMessages(body)
			}
		}(i)
	}
	wg.Wait()
}

func BenchmarkPrefixKeySameRequest(b *testing.B) {
	body := []byte(`{"messages":[{"role":"system","content":"` + strings.Repeat("保持固定的系统前缀", 320) + `"},{"role":"user","content":"question"}]}`)
	p := newAffinityProvider(prefix.NewDirectory(prefix.Options{}))
	b.Cleanup(func() { forgetNormalizedMessages(body) })
	if p.PrefixKey(body) == "" {
		b.Fatal("expected shareable prefix")
	}
	b.Run("recompute", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			normalized, _ := normalizeMessages(body)
			prefix.ExtractPrefix(normalized)
		}
	})
	b.Run("reuse", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			p.PrefixKey(body)
		}
	})
}

type blockingTailStream struct {
	chunks  [][]byte
	release chan struct{}
	pos     int
}

func (s *blockingTailStream) Read(p []byte) (int, error) {
	if s.pos < len(s.chunks) {
		n := copy(p, s.chunks[s.pos])
		s.pos++
		return n, nil
	}
	<-s.release
	return 0, io.EOF
}

func (s *blockingTailStream) Close() error { return nil }

type earlyAffinityAdapter struct {
	stream *blockingTailStream
	status int
}

func (*earlyAffinityAdapter) Health(context.Context, string, string) error { return nil }
func (a *earlyAffinityAdapter) Do(_ context.Context, id, _ string, _ []byte, _ bool) (*backend.Response, error) {
	if a.status != http.StatusOK {
		return &backend.Response{
			StatusCode: a.status,
			EndpointID: id,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       []byte(`{"error":"upstream failed"}`),
		}, nil
	}
	return &backend.Response{
		StatusCode: http.StatusOK,
		EndpointID: id,
		Header:     http.Header{"Content-Type": {"text/event-stream"}},
		Stream:     a.stream,
	}, nil
}

type flushRecorder struct {
	*httptest.ResponseRecorder
	flushed chan struct{}
	once    sync.Once
}

func (f *flushRecorder) Flush() {
	f.ResponseRecorder.Flush()
	if strings.Contains(f.Body.String(), "first-visible") {
		f.once.Do(func() { close(f.flushed) })
	}
}

func TestStreamingObservesPrefixAffinityOnFirstVisibleContent(t *testing.T) {
	cfg := &config.Config{
		Server: config.ServerConfig{Listen: "127.0.0.1:0"},
		Auth:   config.AuthConfig{APIKeys: []string{"sk-test"}},
		Models: []config.ModelConfig{{
			Name: "m1", BackendModel: "m1", MaxContext: 32768,
			Endpoints: []config.EndpointConfig{{ID: "e1", URL: "http://e1", Weight: 1}},
		}},
	}
	body := `{"model":"m1","stream":true,"messages":[{"role":"system","content":"这是一段足够长的共享系统提示，用于在首个可见流式内容到达后尽早建立前缀亲和。"},{"role":"user","content":"q1"}]}`

	stream := &blockingTailStream{
		chunks: [][]byte{
			[]byte("data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n"),
			[]byte("data: {\"choices\":[{\"delta\":{\"content\":\"first-visible\"}}]}\n\n"),
			[]byte("data: [DONE]\n\n"),
		},
		release: make(chan struct{}),
	}
	adapter := &earlyAffinityAdapter{stream: stream, status: http.StatusOK}
	dir := prefix.NewDirectory(prefix.Options{TTL: time.Minute, MaxInstancesPerPrefix: 8})
	s := New(cfg, nil, adapter, routing.NewWeightedRoundRobin())
	s.EnablePrefixAffinity(dir)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer sk-test")
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder(), flushed: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Handler().ServeHTTP(rec, req)
	}()

	select {
	case <-rec.flushed:
	case <-time.After(3 * time.Second):
		close(stream.release)
		t.Fatal("timed out waiting for first visible SSE flush")
	}

	if got := s.affinity.Affinity("m1", "e1", []byte(body)); got <= 0 {
		close(stream.release)
		t.Fatalf("expected prefix affinity to be observed upon first visible SSE content while decode is still active, got %v", got)
	}
	recordsBeforeDone := dir.Stats().Records
	close(stream.release)
	<-done
	if after := dir.Stats().Records; after != recordsBeforeDone {
		t.Fatalf("completion should not duplicate prefix records: before=%d after=%d", recordsBeforeDone, after)
	}

	// Verify HTTP 5xx does NOT record prefix affinity.
	errDir := prefix.NewDirectory(prefix.Options{TTL: time.Minute, MaxInstancesPerPrefix: 8})
	errSrv := New(cfg, nil, &earlyAffinityAdapter{status: http.StatusInternalServerError}, routing.NewWeightedRoundRobin())
	errSrv.EnablePrefixAffinity(errDir)
	errReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	errReq.Header.Set("Content-Type", "application/json")
	errReq.Header.Set("Authorization", "Bearer sk-test")
	errRec := httptest.NewRecorder()
	errSrv.Handler().ServeHTTP(errRec, errReq)
	if errSrv.affinity.Affinity("m1", "e1", []byte(body)) != 0 || errDir.Stats().Records != 0 {
		t.Fatalf("failed upstream request must not record prefix affinity: stats=%+v", errDir.Stats())
	}
}
