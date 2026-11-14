package cache

import (
	"context"
	"testing"
	"time"
)

func TestSemanticEvictionWaterlineContinuesToL(t *testing.T) {
	s, _ := lifecycleTestCache(t)
	o := s.lifecycle.opts
	o.DeleteRatio = .01
	now := time.Now()
	cleaning := false
	for tick := 0; tick < 30; tick++ {
		cycle, active := planSemanticEvictionWaterline(s.lifecycle.groups, now, o, cleaning)
		cleaning = active
		if !active {
			break
		}
		// Each quantum can delete just one group; every later quantum starts
		// below H=80 while the L=60 stopping condition is still unmet.
		batch := cycle.batch(s.lifecycle.groups, now, o)
		if len(batch) != 1 {
			t.Fatalf("tick %d: expected one quota-bounded deletion, got %d", tick, len(batch))
		}
		delete(s.lifecycle.groups, batch[0].Group)
	}
	if cleaning || len(s.lifecycle.groups) != 60 {
		t.Fatalf("cleanup stopped above L or remained active: groups=%d active=%v", len(s.lifecycle.groups), cleaning)
	}
	// Once L was reached, small growth below H must not immediately restart.
	s.lifecycle.groups["growth"] = &semanticHeat{Group: "growth", Owner: o.Owner, Created: now.Add(-time.Hour), Expires: now.Add(time.Hour)}
	cycle, active := planSemanticEvictionWaterline(s.lifecycle.groups, now, o, cleaning)
	if active || cycle.quota != 0 {
		t.Fatal("cleanup restarted below H")
	}
	// A zero-eligible period keeps the active phase, allowing new/hit grace
	// to finish without requiring occupancy to climb back to H.
	for _, h := range s.lifecycle.groups {
		h.recoveredUntil = now.Add(time.Hour)
	}
	cycle, active = planSemanticEvictionWaterline(s.lifecycle.groups, now, o, true)
	if !active || cycle.eligible != 0 || cycle.quota != 0 {
		t.Fatal("protected groups lost the active cleanup phase")
	}
}

func TestSemanticLifecycleWaterlineAcrossQuanta(t *testing.T) {
	s, store := lifecycleTestCache(t)
	s.store = newSemanticMemoryStore(100)
	s.lifecycle.opts.DeleteRatio = .01
	for tick := 0; tick < 30; tick++ {
		s.evictLifecycle(context.Background(), time.Now().Add(time.Second))
	}
	stats := s.lifecycle.snapshot(nil)
	if stats.Groups != 60 || stats.Cleaning || stats.LowWatermarkStops != 1 || stats.Deleted != 20 || len(store.deleted) != 20 {
		t.Fatalf("maintenance did not finish H-to-L cleanup: %+v calls=%d", stats, len(store.deleted))
	}
	s.reset()
	if stats = s.lifecycle.snapshot(nil); stats.Cleaning || stats.LowWatermarkStops != 0 {
		t.Fatalf("reset retained cleanup state: %+v", stats)
	}
}
