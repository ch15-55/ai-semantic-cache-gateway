package registry

import (
	"sync"
	"testing"

	"maas-smart-gateway/internal/config"
)

func capacityRegistry(enabled bool) *Registry {
	return New(&config.Config{Models: []config.ModelConfig{{Name: "model", BackendModel: "backend", MaxContext: 32768,
		Endpoints: []config.EndpointConfig{{ID: "node", URL: "http://node", Weight: 1}}}}}, Options{CapacityObserverEnabled: enabled})
}

func capacityMetrics(queue int64) BackendMetrics {
	return BackendMetrics{Running: Some(int64(2)), Waiting: Some(queue)}
}

func TestCapacityObserverDisabled(t *testing.T) {
	r := capacityRegistry(false)
	v := r.Get("node").Snapshot()
	if r.CapacityObserverEnabled() || v.Capacity != nil || v.PrepareCapacityAdmission() != nil || v.BeginCapacityScrape() != nil {
		t.Fatal("default path allocated observer state")
	}
	var a *CapacityAdmission
	a.Admit()
	if a.PrepareDoEntry().StartDo() != nil {
		t.Fatal("disabled Do evidence")
	}
	var s *CapacityScrape
	s.Received()
	s.Fail()
}

func TestCapacityObserverFrozenSampleAndDistinctCounters(t *testing.T) {
	r := capacityRegistry(true)
	in := r.Get("node")
	v := in.Snapshot()
	s := v.BeginCapacityScrape()
	a := v.PrepareCapacityAdmission()
	a.Admit()
	a.Admit()
	s.Received()
	in.UpdateMetricsObserved(capacityMetrics(0), s)
	frozen := in.Snapshot()
	if !frozen.Capacity.Sample.Valid || frozen.Capacity.Sample.Start.Admitted != 0 || frozen.Capacity.Sample.Receive.Admitted != 1 || frozen.Capacity.Sample.Publish.DoStarted != 0 {
		t.Fatalf("bad scrape bracket: %+v", frozen.Capacity)
	}
	if a.Snapshot().Unknown != "no_do" {
		t.Fatal("admission mistaken for actual Do")
	}
	do := a.PrepareDoEntry().StartDo()
	if !do.Valid || do.ActualDo.Admitted != 1 || do.ActualDo.DoStarted != 1 || do.ChoiceDoOrdinal != 1 {
		t.Fatalf("bad Do: %+v", do)
	}
	if frozen.Capacity.Captured.DoStarted != 0 || frozen.Capacity.Sample.Publish.DoStarted != 0 {
		t.Fatal("future state backfilled frozen sample")
	}
	second := a.PrepareDoEntry().StartDo()
	if second.Valid || second.Unknown != "multiple_do_same_choice" || second.ActualDo.DoStarted != 2 {
		t.Fatal("second Do lost or claimed unique join")
	}
	if do.ActualDo.DoStarted != 1 {
		t.Fatal("late call mutated earlier Do")
	}
	frozen.Capacity.Sample.Queue = 123
	if in.Snapshot().Capacity.Sample.Queue != 0 {
		t.Fatal("caller changed live sample")
	}
}

func TestCapacityObserverGenerationChangePreservesLegacyMetrics(t *testing.T) {
	r := capacityRegistry(true)
	in := r.Get("node")
	old := in.Snapshot()
	a := old.PrepareCapacityAdmission()
	a.Admit()
	s := old.BeginCapacityScrape()
	s.Received()
	mc, _ := r.ModelConfig("model")
	mc.Endpoints[0].URL = "http://replacement"
	r.UpsertModel(mc)
	in.UpdateMetricsObserved(capacityMetrics(7), s)
	current := in.Snapshot()
	if current.Capacity.Sample.Valid || current.Capacity.Sample.Unknown != "generation_mismatch" {
		t.Fatal("old scrape attributed to replacement")
	}
	if current.Signals.QueueDepth != 7 || !current.Signals.QueueDepthVal {
		t.Fatal("observer altered original metrics update")
	}
	if do := a.PrepareDoEntry().StartDo(); do.Valid || do.Unknown != "retired_generation" || do.Identity.Generation != old.IdentityGeneration {
		t.Fatalf("old Do retagged: %+v", do)
	}
	if current.Capacity.Identity.Generation == old.Capacity.Identity.Generation || in.Snapshot().Capacity.Captured.DoStarted != 0 {
		t.Fatal("generations shared counters")
	}
	fresh := current.BeginCapacityScrape()
	fresh.Received()
	in.UpdateMetricsObserved(capacityMetrics(0), fresh)
	if !in.Snapshot().Capacity.Sample.Valid {
		t.Fatal("new generation could not recover")
	}
}

func TestCapacityObserverOutOfOrderMissingAndOverflow(t *testing.T) {
	r := capacityRegistry(true)
	in := r.Get("node")
	v := in.Snapshot()
	first, second := v.BeginCapacityScrape(), v.BeginCapacityScrape()
	first.Received()
	second.Received()
	in.UpdateMetricsObserved(capacityMetrics(1), second)
	in.UpdateMetricsObserved(capacityMetrics(2), first)
	if got := in.Snapshot(); got.Capacity.Sample.Valid || got.Capacity.Sample.Unknown != "out_of_order_publication" || got.Capacity.Sample.Sequence != 2 || got.Signals.QueueDepth != 2 {
		t.Fatal("out of order evidence or legacy update lost")
	}
	in.UpdateMetrics(capacityMetrics(3))
	if in.Snapshot().Capacity.Sample.Unknown != "missing_scrape_metadata" {
		t.Fatal("missing metadata accepted")
	}
	missing := v.BeginCapacityScrape()
	in.UpdateMetricsObserved(capacityMetrics(0), missing)
	if in.Snapshot().Capacity.Sample.Unknown != "missing_receive" {
		t.Fatal("missing receive accepted")
	}
	l := in.capacityLedger
	l.mu.Lock()
	l.admitted = ^uint64(0)
	l.mu.Unlock()
	a := in.Snapshot().PrepareCapacityAdmission()
	a.Admit()
	if a.Snapshot().Selected.Unknown != "counter_overflow" || a.Snapshot().Selected.Admitted != ^uint64(0) {
		t.Fatal("overflow wrapped or stayed valid")
	}
}

func TestCapacityObserverRemoveReaddAndConcurrentDo(t *testing.T) {
	r := capacityRegistry(true)
	old := r.Get("node").Snapshot()
	a := old.PrepareCapacityAdmission()
	a.Admit()
	if !r.RemoveEndpoint("node") {
		t.Fatal("missing node")
	}
	mc, _ := r.ModelConfig("model")
	r.UpsertModel(mc)
	fresh := r.Get("node").Snapshot()
	if fresh.Capacity.Identity == old.Capacity.Identity || a.PrepareDoEntry().StartDo().Valid {
		t.Fatal("removed generation reused")
	}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			choice := fresh.PrepareCapacityAdmission()
			choice.Admit()
			choice.PrepareDoEntry().StartDo()
		}()
	}
	wg.Wait()
	got := r.Get("node").Snapshot().Capacity.Captured
	if got.Admitted != 64 || got.DoStarted != 64 {
		t.Fatalf("lost concurrent counters: %+v", got)
	}
}

func TestCapacityObserverEntryNotificationIsIdempotentAcrossRequests(t *testing.T) {
	r := capacityRegistry(true)
	in := r.Get("node")
	first := in.Snapshot().PrepareCapacityAdmission()
	first.Admit()
	entry := first.PrepareDoEntry()
	a, duplicate := entry.StartDo(), entry.StartDo()
	if *a != *duplicate || first.Snapshot().DoCount != 1 || in.Snapshot().Capacity.Captured.DoStarted != 1 {
		t.Fatal("duplicate entry polluted shared denominator")
	}
	scrape := in.Snapshot().BeginCapacityScrape()
	scrape.Received()
	in.UpdateMetricsObserved(capacityMetrics(0), scrape)
	view := in.Snapshot()
	if view.Capacity.Sample.Start.DoStarted != 1 || view.Capacity.Sample.Publish.DoStarted != 1 {
		t.Fatal("next request inherited fake Do increment")
	}
	second := view.PrepareCapacityAdmission()
	second.Admit()
	if got := second.PrepareDoEntry().StartDo(); got.ActualDo.DoStarted != 2 {
		t.Fatal("independent actual entry not counted")
	}
	if entry.StartDo().ActualDo.DoStarted != 1 || in.Snapshot().Capacity.Captured.DoStarted != 2 {
		t.Fatal("late duplicate changed frozen entry or later counters")
	}
}
