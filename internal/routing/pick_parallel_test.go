package routing

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"maas-smart-gateway/internal/registry"
)

func TestSchedulerConcurrentPickReleaseAndMetricsUpdate(t *testing.T) {
	const limit = 6
	reg := buildRegistry(t, 32768, "a", "b", "c", "d")
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = limit
	cfg.PrefillBurstCost = .16
	cfg.AffinityQueueSoftRatio = .85
	s, err := NewScheduler(cfg, reg, fakeEstimator{tokens: 1024})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	ids := []string{"a", "b", "c", "d"}
	owned := make(map[string]*atomic.Int64, len(ids))
	for _, id := range ids {
		owned[id] = &atomic.Int64{}
	}
	start := make(chan struct{})
	stop := make(chan struct{})
	var workers, updates sync.WaitGroup
	updates.Go(func() {
		<-start
		for i := int64(0); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			id := ids[i%int64(len(ids))]
			reg.Get(id).UpdateMetrics(registry.BackendMetrics{
				Running: registry.Some(i % limit), Waiting: registry.Some(int64(0)),
				KVCacheUsage: registry.Some(float64(i%5) / 10),
			})
			weights := cfg.Weights
			weights.PrefixAffinity += float64(i % 2)
			if err := s.SetWeights(weights); err != nil {
				t.Error(err)
				return
			}
			s.SetLogDecisions(i%2 == 0)
		}
	})
	body := []byte(`{"stream":true,"max_tokens":32}`)
	for round := range 12 {
		// A held wave exercises the ceiling with 128 contenders and no slots
		// released until all picks have completed.
		var accepted atomic.Int64
		leases := make(chan *Lease, len(ids)*limit)
		for range 128 {
			workers.Go(func() {
				<-start
				view, _, lease, err := s.Pick("m1", body)
				if errors.Is(err, ErrAllAtCapacity) {
					return
				}
				if err != nil {
					t.Error(err)
					return
				}
				if got := owned[view.ID].Add(1); got > limit {
					t.Errorf("%s issued %d leases with cap %d", view.ID, got, limit)
				}
				if accepted.Add(1) > int64(cap(leases)) {
					lease.Cancel()
					return
				}
				leases <- lease
			})
		}
		if round == 0 {
			close(start)
		}
		workers.Wait()
		close(leases)
		if got := accepted.Load(); got != int64(cap(leases)) {
			t.Errorf("round %d admitted %d, want %d", round, got, cap(leases))
		}
		for lease := range leases {
			workers.Go(func() {
				id := lease.InstanceID()
				if round%3 == 0 {
					owned[id].Add(-1)
					s.Release(id)
					return
				}
				if round%3 == 1 {
					owned[id].Add(-1)
					lease.Cancel()
					lease.Cancel()
					return
				}
				in := reg.Get(id)
				in.OnRequestStart()
				work := in.BeginPrefillWork(lease.RequiredTokens(), 1024)
				lease.Commit()
				defer lease.Cancel()
				work.StartDecode()
				// This instance has no free slot until at least one owner exits.
				previous, _, next, err := s.PickExcluding("m1", body, map[string]bool{id: true})
				if err == nil {
					if previous.ID == id || owned[previous.ID].Add(1) > limit {
						t.Errorf("retry over-admitted or used excluded replica %s", previous.ID)
					}
					owned[previous.ID].Add(-1)
					next.Cancel()
				} else if !errors.Is(err, ErrAllAtCapacity) {
					t.Error(err)
				}
				owned[id].Add(-1)
				in.OnRequestEndCanceled()
				s.FinishWork(work, id, OutputClassShort)
			})
		}
		workers.Wait()
	}
	close(stop)
	updates.Wait()
	if n, tokens := s.TotalReserved(), s.ReservedTokens(); n != 0 || tokens != 0 {
		t.Fatalf("pending reservations after drain: %d requests, %d tokens", n, tokens)
	}
	for _, id := range ids {
		if got := reg.Get(id).LiveWorkSnapshot(); got != (registry.LiveWorkCounters{}) {
			t.Errorf("%s leaked work after drain: %+v", id, got)
		}
	}
}
