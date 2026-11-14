package collector

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

func TestCapacityObserverUsesExistingScrapeAndInvalidatesFailures(t *testing.T) {
	var requests atomic.Int64
	var fail atomic.Bool
	var admission *registry.CapacityAdmission
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/metrics" {
			t.Errorf("unexpected extra request: %s", r.URL.Path)
		}
		if fail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		admission.Admit()
		_, _ = fmt.Fprint(w, "vllm:num_requests_running{model_name=\"backend\"} 2\nvllm:num_requests_waiting{model_name=\"backend\"} 0\n")
	}))
	defer server.Close()
	r := registry.New(&config.Config{Models: []config.ModelConfig{{Name: "model", BackendModel: "backend", MaxContext: 32768,
		Endpoints: []config.EndpointConfig{{ID: "node", URL: server.URL, Weight: 1}}}}}, registry.Options{CapacityObserverEnabled: true})
	in := r.Get("node")
	admission = in.Snapshot().PrepareCapacityAdmission()
	c := New(DefaultConfig(), r, registry.BreakerConfig{}, nil)
	c.scrapeOne(context.Background(), in.Snapshot(), in)
	got := in.Snapshot().Capacity.Sample
	if requests.Load() != 1 || !got.Valid || got.Start.Admitted != 0 || got.Receive.Admitted != 1 || got.Publish.DoStarted != 0 || got.Running != 2 || !got.RunningValid || got.Queue != 0 || !got.QueueValid {
		t.Fatalf("scrape not bracketed: %+v", got)
	}
	fail.Store(true)
	c.scrapeOne(context.Background(), in.Snapshot(), in)
	got = in.Snapshot().Capacity.Sample
	if requests.Load() != 2 || got.Valid || got.Unknown != "scrape_failed" || got.Sequence != 2 || in.Snapshot().Signals.QueueDepthVal {
		t.Fatalf("failed scrape accepted: %+v", got)
	}
}

// Preserve the exact unlabelled v06 failure as a rejecting control. A wrong
// model label must be rejected as well; production filtering stays unchanged.
func TestCapacityObserverRejectsMissingOrWrongModelLabels(t *testing.T) {
	for _, fixture := range []struct{ name, body string }{
		{"UnlabelledV06", "vllm:num_requests_running 2\nvllm:num_requests_waiting 0\n"},
		{"WrongModel", "vllm:num_requests_running{model_name=\"other\"} 2\nvllm:num_requests_waiting{model_name=\"other\"} 0\n"},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			var requests atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				requests.Add(1)
				if req.URL.Path != "/metrics" {
					t.Errorf("unexpected request path: %s", req.URL.Path)
				}
				_, _ = fmt.Fprint(w, fixture.body) // same default Content-Type as the positive case
			}))
			defer server.Close()
			r := registry.New(&config.Config{Models: []config.ModelConfig{{Name: "model", BackendModel: "backend", MaxContext: 32768,
				Endpoints: []config.EndpointConfig{{ID: "node", URL: server.URL, Weight: 1}}}}}, registry.Options{CapacityObserverEnabled: true})
			in := r.Get("node")
			c := New(DefaultConfig(), r, registry.BreakerConfig{}, nil)
			c.scrapeOne(context.Background(), in.Snapshot(), in)
			view := in.Snapshot()
			sample := view.Capacity.Sample
			if requests.Load() != 1 || sample.Sequence != 1 || !sample.Receive.Valid || sample.Valid || sample.Unknown != "scrape_failed" || sample.RunningValid || sample.QueueValid || view.Signals.BackendRunningVal || view.Signals.QueueDepthVal {
				t.Fatalf("invalid label became valid zero/capacity: %+v", sample)
			}
			if !strings.Contains(view.Signals.MetricsStaleReason, "model_name") || !strings.Contains(view.Signals.MetricsStaleReason, "backend") {
				t.Fatalf("did not reach the expected model filter error: %s", view.Signals.MetricsStaleReason)
			}
		})
	}
}
