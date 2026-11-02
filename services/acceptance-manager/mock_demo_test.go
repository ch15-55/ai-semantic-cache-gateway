package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func demoRequest() TaskRequest {
	return TaskRequest{Mode: "mock", Kind: "custom", Model: "test-model", Inputs: []string{"original input"}, MockDemo: &MockDemoConfig{Scenario: "cache", Path: "gateway", MaxRequests: 4}}
}
func TestMockDemoPreviewBindsOriginalAndExpandedPlan(t *testing.T) {
	m := testManager(t)
	q, p, e := m.normalizeMockDemo(demoRequest())
	if e != nil {
		t.Fatal(e)
	}
	if q.Concurrency != 2 || q.Duration != 30 || p.NewRequests != 2 || p.RepeatRequests != 2 || p.RepeatRatio != .5 || q.Inputs[0] != "original input" {
		t.Fatalf("invalid normalized plan: %+v %+v", q, p)
	}
	if p.Entries[0].Prompt == p.Entries[1].Prompt || p.Entries[2].Prompt != p.Entries[0].Prompt || p.Entries[3].IdentityIndex != 2 || p.Entries[2].AtMS <= 0 {
		t.Fatal("repeat identities or NEW ordering lost")
	}
	other := q
	copy := *other.MockDemo
	copy.Path = "direct"
	other.MockDemo = &copy
	_, p2, e := m.normalizeMockDemo(other)
	if e != nil || p.PlanSHA256 != p2.PlanSHA256 {
		t.Fatal("arm path changed input plan")
	}
	other.Mock.Seed++
	_, p3, e := m.normalizeMockDemo(other)
	if e != nil || p.PlanSHA256 == p3.PlanSHA256 {
		t.Fatal("seed not bound into plan")
	}
}
func TestMockDemoLimitsRejectBeforeAnyArtifacts(t *testing.T) {
	m := testManager(t)
	cases := []func(*TaskRequest){func(q *TaskRequest) { q.Concurrency = 201 }, func(q *TaskRequest) { q.MockDemo.MaxRequests = 5 }, func(q *TaskRequest) { q.Inputs = []string{strings.Repeat("x", 64<<10)} }, func(q *TaskRequest) { q.Inputs = []string{"a", "b", "c"} }, func(q *TaskRequest) { v := 1.; q.MockDemo.RepeatRatio = &v }, func(q *TaskRequest) { q.MockDemo.Path = "http://external" }}
	for i, mutate := range cases {
		q := demoRequest()
		mutate(&q)
		if w := call(t, m, "POST", "/tasks", "demo-invalid-key-"+string(rune('a'+i)), q); w.Code != 400 {
			t.Fatalf("case %d admitted: %d %s", i, w.Code, w.Body.String())
		}
	}
	entries, e := os.ReadDir(filepath.Join(m.c.DataDir, "tasks"))
	if e != nil || len(entries) != 0 || len(m.keys) != 0 {
		t.Fatal("invalid input left task artifacts or idempotency entries")
	}
	if _, e = os.Stat(m.resource.LeasePath + ".json"); !os.IsNotExist(e) {
		t.Fatal("invalid input acquired resource")
	}
}
func TestAllMockEntryPointsCapAt200WithoutReducingRealCapability(t *testing.T) {
	m := testManager(t)
	m.c.MaxConcurrency = 300
	q := taskRequest()
	q.Concurrency = 201
	if e := m.validateCreateBudget(q); e == nil {
		t.Fatal("legacy Mock exceeded 200")
	}
	q.Mode = "real"
	q.Mock = nil
	q.Concurrency = 300
	if e := m.validateCreateBudget(q); e != nil {
		t.Fatalf("real capability reduced: %v", e)
	}
}
func TestComparisonSerializesArmsAndStopPreventsSecondLaunch(t *testing.T) {
	m := testManager(t)
	var launches atomic.Int32
	started := make(chan string, 1)
	m.launch = func(j *job, q TaskRequest) {
		launches.Add(1)
		started <- j.id
		<-j.stop
		m.mu.Lock()
		m.tasks[j.id].State = "finalized"
		j.release(true)
		delete(m.jobs, j.id)
		m.mu.Unlock()
	}
	w := call(t, m, "POST", "/mock-demo/comparisons", "comparison-stop-key", demoRequest())
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body.String())
	}
	var c MockComparison
	_ = json.Unmarshal(w.Body.Bytes(), &c)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first arm did not start")
	}
	if busy := call(t, m, "POST", "/tasks", "comparison-overlap-key", taskRequest()); busy.Code != 409 {
		t.Fatal("comparison resource was not reserved")
	}
	if stop := call(t, m, "POST", "/mock-demo/comparisons/"+c.ID+"/stop", "", nil); stop.Code != 200 {
		t.Fatal(stop.Code)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		m.mu.Lock()
		active := m.comparisonActive != ""
		m.mu.Unlock()
		if !active {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	view := m.comparisonView(c.ID)
	if launches.Load() != 1 || view.GatewayTaskID != nil || view.State != "stopped" || view.Comparable {
		t.Fatalf("stop launched second arm or claimed comparability: %+v", view)
	}
}
func TestComparisonImprovementRetainsNegativeAndUnavailable(t *testing.T) {
	a, b := 100., 150.
	if v := improvement(&a, &b, false); v == nil || *v != -50 {
		t.Fatal("negative latency result lost")
	}
	zero := 0.
	if improvement(&zero, &b, false) != nil || improvement(nil, &b, false) != nil {
		t.Fatal("missing baseline invented")
	}
}
func TestDesktopManifestRejectsTraversalAndWrongHashes(t *testing.T) {
	root := t.TempDir()
	p := filepath.Join(root, "runtime.exe")
	if e := os.WriteFile(p, []byte("binary"), 0600); e != nil {
		t.Fatal(e)
	}
	f := desktopFile{Role: "manager", Path: "runtime.exe", Bytes: 6, SHA256: hashFile(p)}
	if _, e := desktopVerifiedPath(root, f); e != nil {
		t.Fatal(e)
	}
	f.Path = "../runtime.exe"
	if _, e := desktopVerifiedPath(root, f); e == nil {
		t.Fatal("escaped bundle")
	}
	f.Path = "runtime.exe"
	f.SHA256 = strings.Repeat("0", 64)
	if _, e := desktopVerifiedPath(root, f); e == nil {
		t.Fatal("wrong hash admitted")
	}
}
func TestDesktopShutdownNeverClaimsExternalOrBusyRuntime(t *testing.T) {
	m := testManager(t)
	if w := call(t, m, "POST", "/mock-demo/runtime/shutdown", "", nil); w.Code != 409 {
		t.Fatal("unowned runtime was shut down")
	}
	m.desktop = &desktopRuntime{}
	m.shutdown = make(chan struct{})
	m.comparisonActive = newID()
	if w := call(t, m, "POST", "/mock-demo/runtime/shutdown", "", nil); w.Code != 409 {
		t.Fatal("busy comparison shut down")
	}
}
