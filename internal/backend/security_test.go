package backend

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestAdapterDoesNotForwardInferenceOrHealthRedirects(t *testing.T) {
	var leaked atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Add(1)
		fmt.Fprint(w, `{}`)
	}))
	defer destination.Close()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL+"/private?token=sensitive-redirect", http.StatusTemporaryRedirect)
	}))
	defer upstream.Close()
	adapter := NewHTTPAdapter()
	response, err := adapter.Do(context.Background(), "e", upstream.URL, []byte(`{"messages":[{"content":"synthetic private prompt"}]}`), false)
	if !errors.Is(err, ErrUpstreamRedirect) || response != nil || strings.Contains(err.Error(), "sensitive-redirect") {
		t.Fatalf("redirect was not safely rejected: response=%v err=%v", response, err)
	}
	if err := adapter.Health(context.Background(), "e", upstream.URL); !errors.Is(err, ErrUpstreamRedirect) {
		t.Fatalf("health redirect not rejected: %v", err)
	}
	if leaked.Load() != 0 {
		t.Fatal("redirect destination received an inference or health request")
	}
}

func TestAdapterRejectsOversizedResponseWithoutReturningPartialBody(t *testing.T) {
	oversized := strings.Repeat("x", maxNonStreamingResponseBytes+1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, oversized)
	}))
	defer upstream.Close()
	response, err := NewHTTPAdapter().Do(context.Background(), "e", upstream.URL, []byte(`{}`), false)
	if response != nil || !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("oversized upstream body must not produce a usable response: %v %v", response, err)
	}
}

func TestAdapterRedactsMalformedRedirectLocation(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "http://invalid/%zz?credential=synthetic-private-value")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer upstream.Close()
	adapter := NewHTTPAdapter()
	_, err := adapter.Do(context.Background(), "e", upstream.URL, []byte(`{}`), false)
	if err == nil || strings.Contains(err.Error(), "synthetic-private-value") || strings.Contains(err.Error(), "%zz") {
		t.Fatalf("malformed redirect details leaked: %v", err)
	}
	if err := adapter.Health(context.Background(), "e", upstream.URL); err == nil || strings.Contains(err.Error(), "synthetic-private-value") {
		t.Fatalf("health malformed redirect details leaked: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = adapter.Do(ctx, "e", upstream.URL, []byte(`{}`), false)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("transport redaction lost cancellation cause: %v", err)
	}
}
