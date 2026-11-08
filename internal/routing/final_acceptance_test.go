// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 最终冻结配置的有限近同速分配、三节点回退与并发清账验证。
// 接口文档: docs/interfaces/routing.md
// ---
package routing

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

// Consume the frozen delivery parameters without starting services or expanding
// deployment credentials. Config validation and process wiring have separate tests.
func finalAcceptanceScheduler(t testing.TB, ids ...string) (*Scheduler, *registry.Registry) {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "..", "config", "config.final.acceptance.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var snapshot struct {
		Routing struct {
			Weights               map[string]float64 `json:"weights"`
			MaxConcurrency        int64              `json:"max_concurrency_per_instance"`
			TTFT                  float64            `json:"ttft_normalize_ms"`
			TPOT                  float64            `json:"tpot_normalize_ms"`
			QueueNormalize        float64            `json:"queue_normalize"`
			DecodeQueueNormalize  float64            `json:"decode_queue_normalize"`
			DecodeTokensNormalize float64            `json:"decode_tokens_normalize"`
			TieEpsilon            float64            `json:"tie_epsilon"`
			Hysteresis            float64            `json:"hysteresis_bonus"`
			EWMAAlpha             float64            `json:"ewma_alpha"`
			Estimate              struct {
				DecodeCapacity float64 `json:"decode_capacity"`
			} `json:"estimate"`
			Guard struct {
				Enabled bool `json:"enabled"`
			} `json:"decode_guard"`
		} `json:"routing"`
	}
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		t.Fatal(err)
	}
	rc := snapshot.Routing
	if !rc.Guard.Enabled || rc.MaxConcurrency != 1024 {
		t.Fatal("fixture no longer binds the frozen S1+DG22 configuration")
	}
	c := DefaultConfig()
	c.Weights = Weights{GPU: rc.Weights["gpu"], Concurrency: rc.Weights["concurrency"], EWMATTFT: rc.Weights["ewma_ttft"], Queue: rc.Weights["queue"], ContextMismatch: rc.Weights["context_mismatch"], PrefixAffinity: rc.Weights["prefix_affinity"], TPOT: rc.Weights["tpot"], DecodeQueue: rc.Weights["decode_queue"], DecodeTokens: rc.Weights["decode_tokens"], LongRequest: rc.Weights["long_request"]}
	c.MaxConcurrencyPerInstance, c.EWMAAlpha = rc.MaxConcurrency, rc.EWMAAlpha
	c.TTFTNormalizeMS, c.TPOTNormalizeMS = rc.TTFT, rc.TPOT
	c.QueueNormalize, c.DecodeQueueNormalize, c.DecodeTokensNormalize = rc.QueueNormalize, rc.DecodeQueueNormalize, rc.DecodeTokensNormalize
	c.TieEpsilon, c.HysteresisBonus, c.DecodeCapacity = rc.TieEpsilon, rc.Hysteresis, rc.Estimate.DecodeCapacity
	c.DecodeGuard = DefaultDecodeGuardConfig()
	c.DecodeGuard.Enabled = true
	endpoints := make([]config.EndpointConfig, len(ids))
	for i, id := range ids {
		endpoints[i] = config.EndpointConfig{ID: id, URL: "http://backend.invalid", Weight: 1}
	}
	r := registry.New(&config.Config{Models: []config.ModelConfig{{Name: "m1", BackendModel: "m1", MaxContext: 32768, Endpoints: endpoints}}}, registry.Options{EWMAAlpha: c.EWMAAlpha})
	for i, id := range ids {
		r.Get(id).ForceHealthy()
		scaleObservation(r, id, 120+float64(i), 8+float64(i)*.05, 0)
	}
	s, err := NewScheduler(c, r, fakeEstimator{tokens: 100})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	// Enter the documented evaluation path with no accepted model: preserving S1
	// is required, including the explicit >2-candidate guard fallback.
	s.guardStateMu.Lock()
	st := s.dgStateLocked()
	st.AnchorAt = time.Now().Add(-30 * time.Second)
	st.sequence = uint64(c.DecodeGuard.InitializationRequests)
	s.guardStateMu.Unlock()
	return s, r
}

func finalAcceptanceDrained(t *testing.T, s *Scheduler, r *registry.Registry, ids []string) {
	t.Helper()
	if s.TotalReserved() != 0 {
		t.Fatalf("reservation leak: %v", s.ReservedSnapshot())
	}
	for _, id := range ids {
		v := r.Get(id).LiveWorkSnapshot()
		if v.Concurrency != 0 || v.TokensInflight != 0 || v.ActiveDecode != 0 {
			t.Fatalf("real work leak %s: %+v", id, v)
		}
	}
}

func TestFinalAcceptanceNearEqualAndThreeNodeFallback(t *testing.T) {
	for _, ids := range [][]string{{"a", "b"}, {"a", "b", "c"}} {
		t.Run(ids[len(ids)-1], func(t *testing.T) {
			s, r := finalAcceptanceScheduler(t, ids...)
			counts := make(map[string]int)
			const rounds, batch = 16, 48
			for range rounds {
				leases := make([]*Lease, 0, batch)
				for range batch {
					v, d, lease, err := s.Pick("m1", []byte(`{"max_tokens":96}`))
					if err != nil {
						t.Fatal(err)
					}
					leases = append(leases, lease)
					counts[v.ID]++
					g := d.DecodeGuard
					want := "both_node_T_D_and_calibration_not_supported"
					if len(ids) == 3 {
						want = "not_exactly_two_known_eligible_candidates"
					}
					if g == nil || g.Phase != "evaluation" || g.Redirected || g.Original != v.ID || g.Chosen != v.ID || g.Reason != want {
						t.Fatalf("S1 fallback changed: %+v", g)
					}
				}
				for _, lease := range leases {
					inst := r.Get(lease.InstanceID())
					var work *registry.WorkTicket
					if !lease.CommitRegistered(func() { inst.OnRequestStart(); work = inst.BeginWork(lease.RequiredTokens()) }) {
						t.Fatal("registration rejected")
					}
					lease.Cancel()
					inst.OnRequestEnd(.2, 120, false)
					s.FinishWork(work, lease.InstanceID(), OutputClassShort)
				}
				finalAcceptanceDrained(t, s, r, ids)
			}
			// A finite synthetic fairness property; not a perpetual no-starvation SLA.
			for _, id := range ids {
				share := float64(counts[id]) / (rounds * batch)
				if share < .15 || share > .70 {
					t.Fatalf("near-equal finite share outside declared [.15,.70]: %s=%.4f counts=%v", id, share, counts)
				}
			}
			t.Logf("nodes=%d selections=%d counts=%v; finite synthetic allocation only", len(ids), rounds*batch, counts)
		})
	}
}

func TestFinalAcceptanceConcurrentThreeNodeDrain(t *testing.T) {
	ids := []string{"a", "b", "c"}
	s, r := finalAcceptanceScheduler(t, ids...)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for worker := range 24 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for n := range 20 {
				v, d, lease, err := s.Pick("m1", []byte(`{"max_tokens":96}`))
				if err != nil {
					t.Error(err)
					return
				}
				if d.DecodeGuard == nil || d.DecodeGuard.Redirected || d.DecodeGuard.Reason != "not_exactly_two_known_eligible_candidates" {
					t.Errorf("unexpected three-node guard path: %+v", d.DecodeGuard)
				}
				if (worker+n)%2 == 0 {
					lease.Cancel()
					lease.Cancel()
					continue
				}
				inst := r.Get(v.ID)
				var work *registry.WorkTicket
				if !lease.CommitRegistered(func() { inst.OnRequestStart(); work = inst.BeginWork(lease.RequiredTokens()) }) {
					t.Error("registration rejected")
					lease.Cancel()
					return
				}
				if lease.CommitRegistered(func() { t.Error("registration callback repeated") }) {
					t.Error("duplicate registration accepted")
				}
				lease.Cancel()
				inst.OnRequestEndCanceled()
				s.FinishWork(work, v.ID, OutputClassShort)
			}
		}()
	}
	close(start)
	wg.Wait()
	finalAcceptanceDrained(t, s, r, ids)
}

// No HTTP, backend generation or throughput claim. This is one selector plus
// counter handoff/completion and the frozen guard's post-window feedback path.
func BenchmarkFinalAcceptanceDG22PickFinish(b *testing.B) {
	for _, ids := range [][]string{{"a", "b"}, {"a", "b", "c"}} {
		b.Run(ids[len(ids)-1], func(b *testing.B) {
			s, r := finalAcceptanceScheduler(b, ids...)
			body := []byte(`{"max_tokens":96}`)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				v, d, lease, err := s.Pick("m1", body)
				if err != nil {
					b.Fatal(err)
				}
				inst := r.Get(v.ID)
				var work *registry.WorkTicket
				if !lease.CommitRegistered(func() { inst.OnRequestStart(); work = inst.BeginWork(lease.RequiredTokens()) }) {
					b.Fatal("registration rejected")
				}
				inst.OnRequestEnd(.2, 120, false)
				inst.OnRequestDecode(.2, 8, 96)
				s.FinishWork(work, v.ID, OutputClassShort)
				lease.Cancel()
				accepted := s.ObserveDecodeGuard(DecodeGuardObservation{Decision: d.DecodeGuard, InstanceID: v.ID, ObservedAt: time.Now(), PromptTokens: d.PromptTokens, ExpectedOutput: 96, TMS: 120, DMS: 8, Valid: true, Source: "measured_complete", Unit: "ms/mock_output_work_unit"})
				if accepted || d.DecodeGuard == nil || d.DecodeGuard.Phase != "evaluation" {
					b.Fatal("frozen post-window guard path changed")
				}
			}
			b.StopTimer()
			if s.TotalReserved() != 0 {
				b.Fatal("reservation leak")
			}
			for _, id := range ids {
				v := r.Get(id).LiveWorkSnapshot()
				if v.Concurrency != 0 || v.TokensInflight != 0 || v.ActiveDecode != 0 {
					b.Fatalf("work leak %s: %+v", id, v)
				}
			}
		})
	}
}
