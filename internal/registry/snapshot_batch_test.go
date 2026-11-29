package registry

import (
	"fmt"
	"reflect"
	"testing"

	"maas-smart-gateway/internal/config"
)

func snapshotBenchmarkRegistry() *Registry {
	eps := make([]config.EndpointConfig, 32)
	for i := range eps {
		eps[i] = config.EndpointConfig{ID: fmt.Sprintf("node-%02d", i), URL: "http://backend.invalid", Weight: 1}
	}
	r := New(&config.Config{Models: []config.ModelConfig{{Name: "m1", BackendModel: "m1", MaxContext: 32768, Endpoints: eps}}}, Options{})
	for _, in := range r.byModel["m1"] {
		in.SetRecentTPOTForTest([]float64{1, 2, 3, 4, 5, 6, 7, 8})
	}
	return r
}

func TestBatchSnapshotHistoryIsolation(t *testing.T) {
	r := snapshotBenchmarkRegistry()
	views := r.RoutingInstances("m1")
	for i, view := range views {
		if !reflect.DeepEqual(view.Signals, r.Get(view.ID).Snapshot().Signals) {
			t.Fatalf("instance %d signals changed", i)
		}
		view.Signals.RecentTPOTMS[0] = -1
		view.Signals.RecentTPOTMS = append(view.Signals.RecentTPOTMS, 99)
	}
	for _, view := range r.RoutingInstances("m1") {
		if !reflect.DeepEqual(view.Signals.RecentTPOTMS, []float64{1, 2, 3, 4, 5, 6, 7, 8}) {
			t.Fatalf("snapshot mutation reached live instance %s", view.ID)
		}
	}
	for i, view := range views {
		if view.Signals.RecentTPOTMS[0] != -1 || len(view.Signals.RecentTPOTMS) != 8 {
			t.Fatalf("another snapshot's append overwrote instance %d", i)
		}
		for j := 1; j < 8; j++ {
			if view.Signals.RecentTPOTMS[j] != float64(j+1) {
				t.Fatalf("another snapshot mutated instance %d", i)
			}
		}
	}
}

func TestInstancesSnapshotDuringTopologyReload(t *testing.T) {
	r := testRegistry()
	model, _ := r.ModelConfig("m1")
	model.CacheRevision = "r1"
	r.UpsertModel(model)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 2000; i++ {
			model.CacheRevision = fmt.Sprintf("r%d", i%2+1)
			r.UpsertModel(model)
		}
	}()
	defer func() { <-done }()
	for i := 0; i < 2000; i++ {
		views := r.RoutingInstances("m1")
		if len(views) != 2 || views[0].Revision != views[1].Revision {
			t.Fatalf("snapshot mixed topology revisions: %+v", views)
		}
	}
}

func BenchmarkInstances32(b *testing.B) {
	r := snapshotBenchmarkRegistry()
	b.ReportAllocs()
	for b.Loop() {
		_ = r.Instances("m1")
	}
}
