package prefix

import (
	"math"
	"testing"
	"time"
)

func TestKVChurnTracksActiveAndWrittenBlocksWithExponentialRecovery(t *testing.T) {
	halfLife := time.Second
	now := time.Unix(123, 0)
	dir := NewDirectory(Options{BlockRunes: 8})
	if got := dir.KVEvents().ChurnPressure("alias", "i", now); got != 0 {
		t.Fatal(got)
	}
	k := dir.EnableKVEvents(t.Context(), KVEventsOptions{Push: true, ChurnHalfLife: halfLife, Stale: 10 * halfLife})
	defer k.Close()
	target := KVEventTarget{InstanceID: "i", RouteModel: "alias", EngineModel: "engine"}
	k.SetTargets([]KVEventTarget{target})
	check := func(model string, at time.Time, want float64) {
		t.Helper()
		if got := k.ChurnPressure(model, "i", at); math.Abs(want-got) > 1e-9 {
			t.Fatalf("pressure = %.6f, want %.6f", got, want)
		}
	}
	var stamp int64
	apply := func(kind KVEventType, snapshot bool, at time.Time, blocks ...string) {
		t.Helper()
		stamp++
		if err := k.apply(k.instances["i"], KVEvent{InstanceID: "i", Model: "engine", TimestampNS: stamp,
			Type: kind, Snapshot: snapshot, BlockHashes: blocks}, at); err != nil {
			t.Fatal(err)
		}
	}
	apply(BlockStored, true, now, "block:1", "block:2", "block:3", "block:4")
	check("alias", now, 0)
	apply(BlockRemoved, false, now, "block:1")
	check("alias", now, .25)
	check("alias", now.Add(halfLife), .125)
	check("engine", now, 0) // Churn is exposed in the routing model namespace.
	apply(BlockStored, false, now.Add(halfLife), "block:5", "block:6", "block:7", "block:8")
	check("alias", now.Add(halfLife), .125)
	apply(AllBlocksCleared, false, now.Add(2*halfLife))
	check("alias", now.Add(2*halfLife), 1)
	check("alias", now.Add(3*halfLife), .5)
	check("alias", now.Add(4*halfLife), .25)
	target.Revision = "new"
	k.SetTargets([]KVEventTarget{target})
	check("alias", now.Add(4*halfLife), 0)

	var churn kvChurn
	churn.observe(BlockStored, 8, 0, now, halfLife)
	churn.observe(BlockRemoved, 2, 2, now, halfLife)
	if churn.pressure != .25 {
		t.Fatalf("recent writes should dilute sparse evictions: %.4f", churn.pressure)
	}
}
