package routing

import (
	"maps"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
	"maas-smart-gateway/internal/registry"
)

type reservationShard struct {
	mu           sync.Mutex
	reservations atomic.Pointer[map[string]reservation]
	tokenBuckets map[string]*tokenBucket
}

func (s *Scheduler) reservationShard(id string) *reservationShard {
	return &s.reservations[xxhash.Sum64String(id)%uint64(len(s.reservations))]
}

func (sh *reservationShard) load(id string) reservation {
	if snapshot := sh.reservations.Load(); snapshot != nil {
		return (*snapshot)[id]
	}
	return reservation{}
}

// The same shard protects the check, reservation and handoff for each ID.
// A published copy is safe for concurrent scoring and diagnostic readers.
func (sh *reservationShard) storeLocked(id string, r reservation) {
	previous := sh.reservations.Load()
	if r.count == 0 && previous != nil && len(*previous) == 1 {
		sh.reservations.Store(nil)
		return
	}
	next := make(map[string]reservation, 1)
	if previous != nil {
		maps.Copy(next, *previous)
	}
	if r.count == 0 {
		delete(next, id)
	} else {
		next[id] = r
	}
	sh.reservations.Store(&next)
}

func (s *Scheduler) currentInflight(v registry.InstanceView) (live, reserved int64) {
	sh := s.reservationShard(v.ID)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	reserved = int64(sh.load(v.ID).count)
	live = v.Signals.Concurrency
	if s.reg != nil {
		if in := s.reg.Get(v.ID); in != nil {
			live = in.InFlight()
		}
	}
	return live, reserved
}

type dispatchSnapshot struct {
	counts map[string]float64
	total  float64
}

func (d *dispatchSnapshot) share(id string) (float64, bool) {
	if d == nil || d.total < dispatchMinSamples {
		return 0, false
	}
	return d.counts[id] / d.total, true
}

func (s *Scheduler) recordDispatch(id string) {
	s.dispatchMu.Lock()
	defer s.dispatchMu.Unlock()
	s.dispatch.Store(s.dispatch.Load().recorded(id, dispatchDecay))
}

func (d *dispatchSnapshot) recorded(id string, decay float64) *dispatchSnapshot {
	next := &dispatchSnapshot{counts: make(map[string]float64, 4), total: 1}
	if d != nil {
		for id, n := range d.counts {
			next.counts[id] = n * decay
		}
		next.total = d.total*decay + 1
	}
	next.counts[id]++
	return next
}
