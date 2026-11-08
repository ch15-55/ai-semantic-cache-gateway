// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: S1-DG22单位、时间切分、真实预留与登记交接定向测试。
// 接口文档: docs/interfaces/routing.md
// ---
package routing

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

func dgTestScheduler(t *testing.T) (*Scheduler, *registry.Registry) {
	t.Helper()
	r := buildRegistry(t, 32768, "a", "b")
	for _, id := range []string{"a", "b"} {
		r.Get(id).ForceHealthy()
	}
	c := DefaultConfig()
	c.DecodeGuard = DefaultDecodeGuardConfig()
	c.DecodeGuard.Enabled = true
	c.MaxConcurrencyPerInstance = 1024
	c.DefaultOutputTokens = 96
	s, err := NewScheduler(c, r, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, r
}
func dgTestContext(node string, selected, anchor time.Time) *DecodeGuardDecision {
	return &DecodeGuardDecision{Original: node, Chosen: node, SelectedAt: selected, AnchorAt: anchor, PromptTokens: 0, ExpectedOutput: 96, Nodes: []DecodeGuardNode{{InstanceID: "a", ProjectedInflight: 1}, {InstanceID: "b", ProjectedInflight: 1}}}
}
func dgTestTrain(t *testing.T, s *Scheduler, anchor time.Time) {
	t.Helper()
	s.guardStateMu.Lock()
	st := s.dgStateLocked()
	st.AnchorAt = anchor
	st.sequence = 4
	s.guardStateMu.Unlock()
	for _, node := range []string{"a", "b"} {
		tt, dd := 150.0, 10.0
		if node == "b" {
			tt, dd = 100, 20
		}
		for _, sec := range []int{1, 11} {
			for i := range 8 {
				at := anchor.Add(time.Duration(sec)*time.Second + time.Duration(i)*time.Millisecond)
				ctx := dgTestContext(node, at.Add(-time.Millisecond), anchor)
				o := DecodeGuardObservation{Decision: ctx, InstanceID: node, ObservedAt: at, PromptTokens: 0, ExpectedOutput: 96, TMS: tt, DMS: dd, Valid: true, Source: "measured_complete", Unit: "ms/mock_output_work_unit"}
				if !s.ObserveDecodeGuard(o) {
					t.Fatalf("training unexpectedly rejected node%s second%d", node, sec)
				}
			}
		}
	}
}

func TestDecodeGuardSingleRedirectUsesOriginalS1AndOneReservation(t *testing.T) {
	for _, fast := range []string{"a", "b"} {
		t.Run(fast, func(t *testing.T) {
			s, r := dgTestScheduler(t)
			anchor := time.Now().Add(-30 * time.Second)
			dgTestTrain(t, s, anchor)
			original := "b"
			if fast == "b" {
				s.guardStateMu.Lock()
				for key, m := range s.decodeGuard.cells {
					m.sumD = float64(m.fitN) * 20
					if key.node == "b" {
						m.sumD = float64(m.fitN) * 10
					}
				}
				s.guardStateMu.Unlock()
				original = "a"
			}
			s.cfg.Weights = Weights{EWMATTFT: 1}
			for _, id := range []string{"a", "b"} {
				tt := 200.0
				if id == original {
					tt = 100
				}
				scaleObservation(r, id, tt, 8, 0)
			}
			v, d, l, err := s.Pick("m1", nil)
			if err != nil {
				t.Fatal(err)
			}
			if d.DecodeGuard.Original != original || v.ID != fast || !d.DecodeGuard.Redirected {
				t.Fatalf("wrong guard choice: %+v", d.DecodeGuard)
			}
			if s.totalReserved() != 1 {
				t.Fatal("guard double reserved")
			}
			var work *registry.WorkTicket
			calls := 0
			if !l.CommitRegistered(func() { calls++; r.Get(v.ID).OnRequestStart(); work = r.Get(v.ID).BeginWork(l.RequiredTokens()) }) || l.CommitRegistered(func() { calls++ }) || calls != 1 {
				t.Fatal("registration was not exactly once")
			}
			l.Cancel()
			if s.totalReserved() != 0 || r.Get(v.ID).InFlight() != 1 {
				t.Fatal("handoff lost or duplicated real occupancy")
			}
			r.Get(v.ID).OnRequestEnd(.2, 100, false)
			s.FinishWork(work, v.ID, OutputClassShort)
			if r.Get(v.ID).InFlight() != 0 || r.Get(v.ID).TokensInflight() != 0 {
				t.Fatal("real work leaked")
			}
		})
	}
}
func TestDecodeGuardThresholdStrictErrorAndClosedLoss(t *testing.T) {
	a := DecodeGuardNode{DMS: 20, TMS: 100, ErrorDMS: 5}
	b := DecodeGuardNode{DMS: 10, TMS: 150, ErrorDMS: 5}
	var d DecodeGuardDecision
	if dgDecisionTest(a, b, 22.2, &d) || d.Reason != "decode_difference_within_calibrated_error" {
		t.Fatal("within-error change")
	}
	a.ErrorDMS = 2
	b.ErrorDMS = 1
	a.ErrorTMS = 5
	b.ErrorTMS = 5
	b.TMS = 245.4
	if !dgDecisionTest(a, b, 22.2, &d) {
		t.Fatal("closed ratio boundary rejected")
	}
	b.TMS = 245.400001
	if dgDecisionTest(a, b, 22.2, &d) {
		t.Fatal("above ratio accepted")
	}
}
func TestDecodeGuardTimeSplitUnitDedupAndFrozenFuture(t *testing.T) {
	s, _ := dgTestScheduler(t)
	anchor := time.Now().Add(-30 * time.Second)
	dgTestTrain(t, s, anchor)
	before := s.DecodeGuardSnapshot()
	if before.FitObservations != 16 || before.CalibrationObservations != 16 {
		t.Fatalf("bad fit/cal counts: %+v", before)
	}
	for _, tt := range []struct {
		selected, observed int
		unit               string
	}{{9, 11, "ms/mock_output_work_unit"}, {19, 21, "ms/mock_output_work_unit"}, {25, 26, "ms/mock_output_work_unit"}, {1, 2, "ms/model_token"}} {
		ctx := dgTestContext("a", anchor.Add(time.Duration(tt.selected)*time.Second), anchor)
		if s.ObserveDecodeGuard(DecodeGuardObservation{Decision: ctx, InstanceID: "a", ObservedAt: anchor.Add(time.Duration(tt.observed) * time.Second), ExpectedOutput: 96, TMS: 100, DMS: 10, Valid: true, Source: "done", Unit: tt.unit}) {
			t.Fatal("cross-cut/future/mixed-unit sample trained")
		}
	}
	ctx := dgTestContext("a", anchor.Add(time.Second), anchor)
	o := DecodeGuardObservation{Decision: ctx, InstanceID: "a", ObservedAt: anchor.Add(2 * time.Second), ExpectedOutput: 96, TMS: 150, DMS: 10, Valid: true, Source: "done", Unit: "ms/mock_output_work_unit"}
	if !s.ObserveDecodeGuard(o) || s.ObserveDecodeGuard(o) {
		t.Fatal("observation not exactly once")
	}
	after := s.DecodeGuardSnapshot()
	if after.FitObservations != 17 || after.CalibrationObservations != 16 {
		t.Fatalf("post-cut outcomes changed fixed model: %+v", after)
	}
}
func TestDecodeGuardCellUsesProjectedTotalAndOwnError(t *testing.T) {
	c := DefaultDecodeGuardConfig()
	if dgKey("a", 4, 0, 96, c).occupancy != 0 || dgKey("a", 5, 0, 96, c).occupancy != 1 {
		t.Fatal("projected total bands wrong")
	}
	s, _ := dgTestScheduler(t)
	anchor := time.Now().Add(-30 * time.Second)
	dgTestTrain(t, s, anchor)
	s.guardStateMu.Lock()
	st := s.decodeGuard
	m := st.cells[dgKey("b", 1, 0, 96, c)]
	m.calD = []float64{1, 2, 3, 4, 5, 6, 7, 8}
	b := dgPrediction(DecodeGuardNode{InstanceID: "b", ProjectedInflight: 1}, 0, 96, time.Now(), st, c)
	a := dgPrediction(DecodeGuardNode{InstanceID: "a", ProjectedInflight: 1}, 0, 96, time.Now(), st, c)
	missing := dgPrediction(DecodeGuardNode{InstanceID: "a", ProjectedInflight: 5}, 0, 96, time.Now(), st, c)
	s.guardStateMu.Unlock()
	if b.ErrorDMS != 8 || a.ErrorDMS != 0 || missing.Supported {
		t.Fatal("borrowed error, wrong P95 or fallback load")
	}
}
func TestDecodeGuardConcurrentReserveAnd1024RealLifecycles(t *testing.T) {
	s, r := dgTestScheduler(t)
	var wg sync.WaitGroup
	var failed atomic.Int64
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 32 {
				v, d, l, err := s.Pick("m1", nil)
				if err != nil {
					failed.Add(1)
					continue
				}
				if d.DecodeGuard == nil {
					failed.Add(1)
				}
				if i%2 == 0 {
					l.Cancel()
					l.Cancel()
					if l.CommitRegistered(func() { failed.Add(1) }) {
						failed.Add(1)
					}
				} else {
					inst := r.Get(v.ID)
					var work *registry.WorkTicket
					if !l.CommitRegistered(func() { inst.OnRequestStart(); work = inst.BeginWork(l.RequiredTokens()) }) {
						failed.Add(1)
					}
					l.Cancel()
					inst.OnRequestEnd(.2, 100, false)
					s.FinishWork(work, v.ID, OutputClassShort)
				}
			}
		}()
	}
	wg.Wait()
	if failed.Load() != 0 || s.totalReserved() != 0 {
		t.Fatalf("failed/leaked lifecycle: %d", failed.Load())
	}
	for _, id := range []string{"a", "b"} {
		if r.Get(id).InFlight() != 0 || r.Get(id).TokensInflight() != 0 {
			t.Fatal("real counters not drained")
		}
	}
}
func TestDecodeGuardSnapshotCannotSeeHalfCommit(t *testing.T) {
	s, r := dgTestScheduler(t)
	_, _, lease, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	done := make(chan struct{})
	go func() {
		lease.CommitRegistered(func() { r.Get(lease.InstanceID()).OnRequestStart(); close(started); <-release })
		close(done)
	}()
	<-started
	picked := make(chan *DecodeGuardDecision, 1)
	go func() {
		_, d, l, e := s.Pick("m1", nil)
		if e == nil {
			l.Cancel()
			picked <- d.DecodeGuard
		} else {
			picked <- nil
		}
	}()
	select {
	case <-picked:
		t.Fatal("guard snapshot observed half real/reservation handoff")
	case <-time.After(5 * time.Millisecond):
	}
	close(release)
	<-done
	d := <-picked
	if d == nil {
		t.Fatal("next pick failed")
	}
	for _, n := range d.Nodes {
		if n.InstanceID == lease.InstanceID() && n.RawInflight+n.Reserved != 1 {
			t.Fatalf("handoff double counted: %+v", n)
		}
	}
	r.Get(lease.InstanceID()).OnRequestEnd(.2, 100, false)
}
func TestDecodeGuardPanickingRegistrationLeavesReservationCancellable(t *testing.T) {
	s, _ := dgTestScheduler(t)
	_, _, l, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected registration panic")
			}
		}()
		l.CommitRegistered(func() { panic("fixture") })
	}()
	if l.Committed() {
		t.Fatal("panicking callback committed")
	}
	l.Cancel()
	if s.totalReserved() != 0 {
		t.Fatal("panic stranded reservation")
	}
}
