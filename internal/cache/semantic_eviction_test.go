package cache

import (
	"fmt"
	"math"
	"testing"
	"time"
)

func testEvictionOptions() SemanticEvictionOptions {
	return SemanticEvictionOptions{Enabled: true, Owner: "owned", ExclusiveCollection: true, Capacity: 100,
		HighWatermark: .8, LowWatermark: .6, DeleteRatio: .3, WeightAge: .5, WeightFrequency: .25, WeightNever: .25,
		NewGrace: time.Minute, HitGrace: time.Second, AgeScale: time.Hour, FrequencyHalfLife: time.Hour,
		FrequencyScale: 1, Interval: time.Second, BatchSize: 4, WorkBudget: time.Millisecond * 100}
}

func TestSemanticEvictionProtectionAndDecay(t *testing.T) {
	now := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	o := testEvictionOptions()
	h := semanticHeat{Group: "g", Owner: o.Owner, Created: now, Expires: now.Add(24 * time.Hour)}
	if h.score(now.Add(time.Second), o) != 0 {
		t.Fatal("new entry not protected")
	}
	if h.score(now.Add(2*time.Minute), o) <= 0 {
		t.Fatal("idle entry never eligible")
	}
	h.hit(now.Add(2*time.Minute), o)
	if h.score(now.Add(2*time.Minute), o) != 0 {
		t.Fatal("hit did not reset protection")
	}
	if math.Abs(h.decayed(now.Add(62*time.Minute), o)-.5) > 1e-12 {
		t.Fatal("incorrect half-life")
	}
	h.pins = 1
	if h.score(now.Add(2*time.Hour), o) != 0 {
		t.Fatal("active delivery can be evicted")
	}
}

func TestSemanticEvictionCycleFrozenQuotaAndHitRecheck(t *testing.T) {
	now := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	o := testEvictionOptions()
	groups := map[string]*semanticHeat{}
	for i := 0; i < 80; i++ {
		id := fmt.Sprintf("g%03d", i)
		groups[id] = &semanticHeat{Group: id, Owner: o.Owner, Created: now.Add(-time.Hour), Expires: now.Add(time.Hour)}
	}
	cycle := planSemanticEviction(groups, now, o)
	if cycle.eligible != 80 || cycle.quota != 20 {
		t.Fatalf("quota %+v", cycle)
	}
	groups[cycle.candidates[0].group].hit(now, o)
	for {
		batch := cycle.batch(groups, now, o)
		if len(batch) == 0 {
			break
		}
		for _, h := range batch {
			if !h.LastHit.IsZero() {
				t.Fatal("newly hit candidate deleted")
			}
			delete(groups, h.Group)
			cycle.removed++
		}
	}
	if cycle.removed != 20 || len(groups) != 60 {
		t.Fatalf("low watermark or quota failed %d/%d", cycle.removed, len(groups))
	}
	if !groups["g000"].LastHit.Equal(now) {
		t.Fatal("hit victim not retained")
	}
}

func TestSemanticEvictionEligibleDenominatorAndIsolation(t *testing.T) {
	now := time.Date(2026, 11, 13, 0, 0, 0, 0, time.UTC)
	o := testEvictionOptions()
	groups := map[string]*semanticHeat{}
	for i := 0; i < 80; i++ {
		id := fmt.Sprint(i)
		created := now
		if i < 10 {
			created = now.Add(-time.Hour)
		}
		groups[id] = &semanticHeat{Group: id, Owner: o.Owner, Created: created, Expires: now.Add(time.Hour)}
	}
	cycle := planSemanticEviction(groups, now, o)
	if cycle.eligible != 10 || cycle.quota != 3 {
		t.Fatalf("eligible quota got %d/%d", cycle.eligible, cycle.quota)
	}
	groups["0"].Owner = "foreign"
	for _, h := range cycle.batch(groups, now, o) {
		if h.Owner != o.Owner {
			t.Fatal("foreign entry selected")
		}
	}
}

func TestSemanticEvictionWeightCorners(t *testing.T) {
	o := testEvictionOptions()
	now := time.Now()
	h := semanticHeat{Group: "g", Owner: o.Owner, Created: now.Add(-time.Hour), Expires: now.Add(time.Hour)}
	for _, w := range [][3]float64{{1, 0, 0}, {0, 1, 0}, {0, 0, 1}, {.5, .25, .25}} {
		o.WeightAge, o.WeightFrequency, o.WeightNever = w[0], w[1], w[2]
		if err := o.validate(); err != nil {
			t.Fatal(err)
		}
		score := h.score(now, o)
		if score < 0 || score > 1 || math.IsNaN(score) {
			t.Fatalf("invalid score %v", score)
		}
	}
}
