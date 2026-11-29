package api

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/prefix"
)

func normalizationMemoHas(body []byte) bool {
	normMemo.Lock()
	defer normMemo.Unlock()
	_, found := normMemo.items[sha256.Sum256(body)]
	return found
}

func TestNormalizedMessagesRemainValidAfterRequestRelease(t *testing.T) {
	body := []byte(`{"messages":[{"role":"user","content":"memo lifetime"}]}`)
	first, err := normalizeMessages(body)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Clone(first)
	forgetNormalizedMessages(body)
	if normalizationMemoHas(body) {
		t.Fatal("completed request retained its normalized messages")
	}
	if !bytes.Equal(first, want) {
		t.Fatal("release invalidated an existing reader")
	}
	second, err := normalizeMessages(body)
	if err != nil || !bytes.Equal(second, want) {
		t.Fatalf("a concurrent reader must safely rebuild the same bytes: %v", err)
	}
	forgetNormalizedMessages(body)
}

func TestNormalizationCapacityPreservesActiveEntries(t *testing.T) {
	bodies := make([][]byte, 0, normMemoCap+1)
	defer func() {
		for _, body := range bodies {
			forgetNormalizedMessages(body)
		}
	}()
	for i := 0; i <= normMemoCap; i++ {
		body := []byte(fmt.Sprintf(`{"messages":[{"role":"user","content":"capacity-active-%d"}]}`, i))
		bodies = append(bodies, body)
		if _, err := normalizeMessages(body); err != nil {
			t.Fatal(err)
		}
	}
	if !normalizationMemoHas(bodies[0]) {
		t.Fatal("full memo evicted an active request")
	}
	if normalizationMemoHas(bodies[len(bodies)-1]) {
		t.Fatal("full memo exceeded its capacity")
	}
	forgetNormalizedMessages(bodies[0])
	if _, err := normalizeMessages(bodies[len(bodies)-1]); err != nil {
		t.Fatal(err)
	}
	if !normalizationMemoHas(bodies[len(bodies)-1]) {
		t.Fatal("released capacity was not reused")
	}
}

func TestNormalizedMessagesConcurrentRelease(t *testing.T) {
	body := []byte(`{"messages":[{"role":"user","content":"shared active prompt"}]}`)
	want := []byte(`[{"role":"user","content":"shared active prompt"}]`)
	var workers sync.WaitGroup
	for range 16 {
		workers.Go(func() {
			for range 100 {
				got, err := normalizeMessages(body)
				forgetNormalizedMessages(body)
				if err != nil || !bytes.Equal(got, want) {
					t.Errorf("concurrent release corrupted normalization: %s %v", got, err)
					return
				}
			}
		})
	}
	workers.Wait()
	forgetNormalizedMessages(body)
	if normalizationMemoHas(body) {
		t.Fatal("completed concurrent requests retained their message memo")
	}
}

func TestHandlerReleasesNormalizationOnEarlyReturn(t *testing.T) {
	s := testServer(testConfig())
	s.EnablePrefixAffinity(prefix.NewDirectory(prefix.Options{TTL: time.Minute, MaxInstancesPerPrefix: 8}))
	// Prefix lookup can populate the memo before the handler rejects the model.
	for i := 0; i < 100; i++ {
		body := []byte(fmt.Sprintf(`{"model":"absent","messages":[{"role":"user","content":"unique-%d"}]}`, i))
		if _, err := normalizeMessages(body); err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer sk-test")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if w.Code != http.StatusNotFound || normalizationMemoHas(body) {
			t.Fatalf("request %d: status=%d retained=%v", i, w.Code, normalizationMemoHas(body))
		}
	}
}

func TestCacheHitReleasesNormalizationMemo(t *testing.T) {
	cfg := testConfig()
	s := testServer(cfg)
	o, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	s.EnableCache(o)
	body := []byte(`{"model":"m1","messages":[{"role":"user","content":"memo cached response"}],"temperature":0}`)
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(body)))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer sk-test")
	lookup, err := s.buildLookup("m1", &cfg.Models[0], body,
		chatRequest{Model: "m1", Messages: []byte(`[{"role":"user","content":"memo cached response"}]`)}, r)
	if err != nil || !lookup.Cacheable {
		t.Fatalf("cacheable request required: %v %+v", err, lookup.Decision)
	}
	value := []byte(`{"choices":[{"message":{"role":"assistant","content":"ok"}}]}`)
	if err := o.Store(lookup.Key, value, "application/json", false); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusOK || w.Header().Get("X-Cache-Status") != "HIT" || !bytes.Equal(w.Body.Bytes(), value) {
		t.Fatalf("cached output changed: status=%d headers=%v body=%s", w.Code, w.Header(), w.Body.Bytes())
	}
	if normalizationMemoHas(body) {
		t.Fatal("cache-hit handler retained the prompt memo")
	}
}
