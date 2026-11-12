package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func testProfile() *Profile {
	p := &Profile{SchemaVersion: schemaVersion, CalibrationStatus: "synthetic-test-only",
		Model: ModelProfile{ID: "test-model", Revision: "test", Quantization: "test", AttentionBackend: "test", Engine: "test", EngineVersion: "test"},
		GPUs:  []GPUProfile{{"g0", 100000}, {"g1", 100000}}, Evidence: []Evidence{{ID: "test"}}}
	for i := 0; i < 4; i++ {
		p.Replicas = append(p.Replicas, ReplicaProfile{ID: fmt.Sprintf("r%d", i), Listen: fmt.Sprintf("127.0.0.1:%d", 25000+i), GPUID: fmt.Sprintf("g%d", i/2),
			WeightBytes: 100, RuntimeBytes: 100, CacheBytes: 10000, MaxSequences: 4, MaxContextUnits: 1024, KVBytesPerToken: 1, RecurrentBytesPerSequence: 10, PrefillChunkUnits: 4, MaxBatchedPrefillUnits: 4})
	}
	for _, gpu := range p.GPUs {
		p.TimingCells = append(p.TimingCells, TimingCell{GPUID: gpu.ID, MaxPrefillUnits: 4, MaxDecodeSequences: 4, MaxContextUnits: 4096, DurationNS: int64(time.Millisecond), EvidenceID: "test"})
	}
	return p
}

func mustCluster(t *testing.T, p *Profile, clock Clock) *Cluster {
	t.Helper()
	c, err := newCluster(p, clock, false, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func mustSubmit(t *testing.T, c *Cluster, replica, id string, input, output int) *Request {
	t.Helper()
	r, err := c.Submit(replica, id, input, output)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// Run one GPU action at a deterministic virtual timestamp. The production
// scheduler uses exactly the same planning/commit operations around Clock.Wait.
type virtualClock struct {
	mu  sync.Mutex
	now time.Time
}

func newVirtualClock() *virtualClock   { return &virtualClock{now: time.Unix(1000, 0)} }
func (v *virtualClock) Now() time.Time { v.mu.Lock(); defer v.mu.Unlock(); return v.now }
func (v *virtualClock) Wait(context.Context, time.Duration) error {
	panic("deterministic tests drive actions explicitly")
}
func (v *virtualClock) advance(d time.Duration) { v.mu.Lock(); v.now = v.now.Add(d); v.mu.Unlock() }

func virtualStep(t *testing.T, c *Cluster, v *virtualClock, gpu string) *action {
	t.Helper()
	c.mu.Lock()
	a, err := c.planGPULocked(c.gpus[gpu])
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if a != nil {
		v.advance(a.duration)
		c.mu.Lock()
		c.commitLocked(a)
		c.mu.Unlock()
	}
	return a
}

func TestProfileGatesUnknownEstimatedSyntheticAndCapacity(t *testing.T) {
	p := testProfile()
	p.CalibrationStatus = "unmeasured"
	plan, err := p.plan(false, false)
	if err != nil {
		t.Fatal(err)
	}
	if plan.ServeReady {
		t.Fatal("unmeasured served")
	}
	p.CalibrationStatus = "synthetic-test-only"
	plan, err = p.plan(true, false)
	if err != nil {
		t.Fatal(err)
	}
	if plan.ServeReady {
		t.Fatal("synthetic CLI served")
	}
	p.CalibrationStatus = "estimated"
	plan, err = p.plan(false, false)
	if err != nil {
		t.Fatal(err)
	}
	if plan.ServeReady {
		t.Fatal("estimated served without opt-in")
	}
	p = testProfile()
	p.GPUs[0].MemoryBytes = 1
	if _, err := p.plan(false, true); err == nil || !strings.Contains(err.Error(), "overcommitted") {
		t.Fatalf("missing memory gate: %v", err)
	}
	p = testProfile()
	p.TimingCells = nil
	if _, err := newCluster(p, nil, false, true); err == nil {
		t.Fatal("served without timing coverage")
	}
}

func TestSameGPUReplicasShareCapacityAndOtherGPUCanOverlap(t *testing.T) {
	v := newVirtualClock()
	c := mustCluster(t, testProfile(), v)
	a := mustSubmit(t, c, "r0", "a", 1, 1)
	b := mustSubmit(t, c, "r1", "b", 1, 1)
	other := mustSubmit(t, c, "r2", "c", 1, 1)
	// Both physical GPUs can have an action in flight simultaneously. GPU0's
	// second replica cannot get a separate independent device/action budget.
	c.mu.Lock()
	g0, err := c.planGPULocked(c.gpus["g0"])
	if err != nil {
		t.Fatal(err)
	}
	g1, err := c.planGPULocked(c.gpus["g1"])
	c.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if g0.replica.profile.ID != "r0" || g1.replica.profile.ID != "r2" {
		t.Fatal("incorrect independent arbitration")
	}
	v.advance(time.Millisecond)
	c.mu.Lock()
	c.commitLocked(g0)
	c.commitLocked(g1)
	c.mu.Unlock()
	// At the next GPU0 tick it is replica1's turn, while GPU1 can decode.
	c.mu.Lock()
	g0, _ = c.planGPULocked(c.gpus["g0"])
	g1, _ = c.planGPULocked(c.gpus["g1"])
	c.mu.Unlock()
	if g0.replica.profile.ID != "r1" || len(g1.decode) != 1 {
		t.Fatal("same-card engine batch was merged or independent GPU stalled")
	}
	v.advance(time.Millisecond)
	c.mu.Lock()
	c.commitLocked(g0)
	c.commitLocked(g1)
	c.mu.Unlock()
	if generated, err := c.Result(other); generated != 1 || err != nil {
		t.Fatal("independent GPU did not finish")
	}
	if a.terminal || b.terminal {
		t.Fatal("colocated replicas received free concurrent device capacity")
	}
	virtualStep(t, c, v, "g0")
	virtualStep(t, c, v, "g0")
	if !a.terminal || !b.terminal {
		t.Fatal("shared replicas failed to finish")
	}
}

func TestContinuousBatchInterleavesDecodeWithBoundedPrefill(t *testing.T) {
	v := newVirtualClock()
	c := mustCluster(t, testProfile(), v)
	short := mustSubmit(t, c, "r0", "short", 1, 2)
	virtualStep(t, c, v, "g0")
	long := mustSubmit(t, c, "r0", "long", 9, 1)
	a := virtualStep(t, c, v, "g0")
	if len(a.decode) != 1 || a.decode[0] != short || len(a.prefill) != 1 || a.prefill[0].request != long || a.prefill[0].units != 4 {
		t.Fatal("decode/prefill were not continuously interleaved within the chunk budget")
	}
	if short.generated != 1 || long.prefillDone != 4 {
		t.Fatal("unexpected scheduler progress")
	}
	virtualStep(t, c, v, "g0")
	if !short.terminal || long.terminal {
		t.Fatal("short decoder was starved behind long prefill")
	}
}

func TestIterationPrefillsOnlyOneSequenceAndAdmitsNextAlongsideDecode(t *testing.T) {
	v := newVirtualClock()
	c := mustCluster(t, testProfile(), v)
	first := mustSubmit(t, c, "r0", "first", 1, 1)
	second := mustSubmit(t, c, "r0", "second", 1, 1)
	initial := virtualStep(t, c, v, "g0")
	if len(initial.prefill) != 1 || initial.prefill[0].request != first || second.prefillDone != 0 {
		t.Fatal("short chunks were merged despite single-prefill-sequence timing profile")
	}
	next := virtualStep(t, c, v, "g0")
	if len(next.prefill) != 1 || next.prefill[0].request != second || len(next.decode) != 1 || next.decode[0] != first {
		t.Fatal("next pending prefill did not join the following decoder iteration")
	}
	virtualStep(t, c, v, "g0")
	if !first.terminal || !second.terminal || first.generated != 1 || second.generated != 1 {
		t.Fatal("single-sequence prefill policy prevented either request from completing")
	}
}

func TestReplicaCacheIsSeparateAndCancelReturnsActualContextState(t *testing.T) {
	p := testProfile()
	for i := range p.Replicas {
		p.Replicas[i].MaxContextUnits = 8
		p.Replicas[i].CacheBytes = 18
	}
	v := newVirtualClock()
	c := mustCluster(t, p, v)
	a := mustSubmit(t, c, "r0", "a", 4, 2)
	b := mustSubmit(t, c, "r0", "b", 4, 2)
	other := mustSubmit(t, c, "r1", "other", 4, 2)
	virtualStep(t, c, v, "g0")
	if c.replicas["r0"].usedCache != 14 || len(c.replicas["r0"].pending) != 1 {
		t.Fatal("bad per-sequence recurrent/context accounting")
	}
	virtualStep(t, c, v, "g0")
	if c.replicas["r1"].usedCache != 14 {
		t.Fatal("replica cache pools incorrectly shared")
	}
	c.Cancel(a)
	if c.replicas["r0"].usedCache != 0 || c.replicas["r1"].usedCache != 14 {
		t.Fatal("cancel leaked cache or released peer cache")
	}
	c.Cancel(a) // idempotent release
	virtualStep(t, c, v, "g0")
	if !b.active {
		t.Fatal("waiting request did not use released cache")
	}
	c.Cancel(b)
	c.Cancel(other)
	for _, r := range c.replicas {
		if r.usedCache != 0 {
			t.Fatal("cache leaked")
		}
	}
}

func TestTimingLookupDoesNotExtrapolate(t *testing.T) {
	p := testProfile()
	if _, err := p.timing("g0", 5, 1, 10); err == nil {
		t.Fatal("extrapolated prefill")
	}
	if _, err := p.timing("g0", 1, 5, 10); err == nil {
		t.Fatal("extrapolated batch")
	}
	if _, err := p.timing("g0", 1, 1, 4097); err == nil {
		t.Fatal("extrapolated context")
	}
}
