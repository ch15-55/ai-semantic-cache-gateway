// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 独立S1-DG22条件解码改选、观测及预留交接。
// 接口文档: docs/interfaces/routing.md
// ---
package routing

import (
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"time"

	"maas-smart-gateway/internal/registry"
)

type DecodeGuardConfig struct {
	Enabled                                                          bool
	FitWindowMS, CalibrationEndMS, OccupancyBandWidth                int
	MinimumFitSamples, MinimumCalibrationSamples, MaximumSampleAgeMS int
	PromptBounds, OutputBounds                                       []int
	ErrorQuantile, TradeoffMSPerDMS                                  float64
	InitializationRequests                                           int
}

func DefaultDecodeGuardConfig() DecodeGuardConfig {
	return DecodeGuardConfig{FitWindowMS: 10000, CalibrationEndMS: 20000, OccupancyBandWidth: 4,
		MinimumFitSamples: 8, MinimumCalibrationSamples: 8, MaximumSampleAgeMS: 60000,
		PromptBounds: []int{128, 512, 2048, 8192}, OutputBounds: []int{128, 256, 1024},
		ErrorQuantile: .95, TradeoffMSPerDMS: 22.2, InitializationRequests: 4}
}
func normalizeDecodeGuardConfig(c DecodeGuardConfig) DecodeGuardConfig {
	d := DefaultDecodeGuardConfig()
	for _, pair := range [][2]*int{{&c.FitWindowMS, &d.FitWindowMS}, {&c.CalibrationEndMS, &d.CalibrationEndMS}, {&c.OccupancyBandWidth, &d.OccupancyBandWidth}, {&c.MinimumFitSamples, &d.MinimumFitSamples}, {&c.MinimumCalibrationSamples, &d.MinimumCalibrationSamples}, {&c.MaximumSampleAgeMS, &d.MaximumSampleAgeMS}, {&c.InitializationRequests, &d.InitializationRequests}} {
		if *pair[0] == 0 {
			*pair[0] = *pair[1]
		}
	}
	if len(c.PromptBounds) == 0 {
		c.PromptBounds = d.PromptBounds
	}
	if len(c.OutputBounds) == 0 {
		c.OutputBounds = d.OutputBounds
	}
	c.PromptBounds = append([]int(nil), c.PromptBounds...)
	c.OutputBounds = append([]int(nil), c.OutputBounds...)
	if c.ErrorQuantile == 0 {
		c.ErrorQuantile = d.ErrorQuantile
	}
	if c.TradeoffMSPerDMS == 0 {
		c.TradeoffMSPerDMS = d.TradeoffMSPerDMS
	}
	return c
}
func validateDecodeGuardConfig(c DecodeGuardConfig, strategy string) error {
	if !c.Enabled {
		return nil
	}
	if strategy != StrategyWeightedCost || c.FitWindowMS < 1 || c.CalibrationEndMS <= c.FitWindowMS || c.OccupancyBandWidth < 1 || c.MinimumFitSamples < 2 || c.MinimumCalibrationSamples < 2 || c.MaximumSampleAgeMS < c.CalibrationEndMS || c.InitializationRequests < 0 || math.IsNaN(c.ErrorQuantile) || math.IsInf(c.ErrorQuantile, 0) || c.ErrorQuantile <= 0 || c.ErrorQuantile >= 1 || math.IsNaN(c.TradeoffMSPerDMS) || math.IsInf(c.TradeoffMSPerDMS, 0) || c.TradeoffMSPerDMS <= 0 {
		return fmt.Errorf("invalid decode guard configuration")
	}
	for _, a := range [][]int{c.PromptBounds, c.OutputBounds} {
		last := 0
		for _, v := range a {
			if v <= last {
				return fmt.Errorf("decode guard bounds must increase")
			}
			last = v
		}
	}
	return nil
}

type DecodeGuardNode struct {
	InstanceID                                                         string `json:"instance_id"`
	RawInflight                                                        int64  `json:"raw_inflight"`
	Reserved                                                           int64  `json:"reserved"`
	ProjectedInflight                                                  int64  `json:"projected_inflight"`
	OccupancyBand                                                      int64  `json:"occupancy_band"`
	FitSamples, CalibrationSamples                                     int
	TMS, DMS, ErrorTMS, ErrorDMS                                       float64
	FitOldestAt, FitLatestAt, CalibrationOldestAt, CalibrationLatestAt time.Time
	Supported                                                          bool   `json:"supported"`
	Reason                                                             string `json:"reason"`
}
type DecodeGuardDecision struct {
	observationTaken                                                             bool   // guarded by Scheduler.guardStateMu; not an exported metric
	Sequence                                                                     uint64 `json:"sequence"`
	Warmup                                                                       bool   `json:"warmup"`
	AnchorAt, SelectedAt, SnapshotStartedAt, SnapshotCompletedAt                 time.Time
	PromptTokens, ExpectedOutput                                                 int
	Phase                                                                        string `json:"phase"`
	Original, Chosen                                                             string
	Nodes                                                                        []DecodeGuardNode `json:"nodes"`
	Redirected                                                                   bool              `json:"redirected"`
	Reason                                                                       string            `json:"reason"`
	DGap, DErrorSum, LowerDecodeSaving, UpperFirstBodyLoss, AllowedFirstBodyLoss float64
}
type DecodeGuardObservation struct {
	Decision                     *DecodeGuardDecision
	InstanceID                   string
	ObservedAt                   time.Time
	PromptTokens, ExpectedOutput int
	TMS, DMS                     float64
	Valid                        bool
	Source, Unit                 string
}
type DecodeGuardSnapshot struct {
	WarmupPicks, NativePicks                                       uint64
	FitObservations, CalibrationObservations, RejectedObservations uint64
	AnchorAt                                                       time.Time
	Phase                                                          string
}
type decodeGuardKey struct {
	node           string
	prompt, output int
	occupancy      int64
}
type decodeGuardCell struct {
	fitN                                       int
	sumT, sumD                                 float64
	fitOldest, fitLatest, calOldest, calLatest time.Time
	calT, calD                                 []float64
}
type decodeGuardState struct {
	DecodeGuardSnapshot
	sequence uint64
	cells    map[decodeGuardKey]*decodeGuardCell
}

func dgBand(v int, a []int) int { return sort.Search(len(a), func(i int) bool { return a[i] > v }) }
func dgKey(node string, load int64, prompt, output int, c DecodeGuardConfig) decodeGuardKey {
	return decodeGuardKey{node, dgBand(prompt, c.PromptBounds), dgBand(output, c.OutputBounds), (load - 1) / int64(c.OccupancyBandWidth)}
}
func dgPhase(anchor, at time.Time, c DecodeGuardConfig) string {
	if anchor.IsZero() || at.Before(anchor.Add(time.Duration(c.FitWindowMS)*time.Millisecond)) {
		return "fit"
	}
	if at.Before(anchor.Add(time.Duration(c.CalibrationEndMS) * time.Millisecond)) {
		return "calibration"
	}
	return "evaluation"
}
func (s *Scheduler) dgStateLocked() *decodeGuardState {
	if s.decodeGuard == nil {
		s.decodeGuard = &decodeGuardState{cells: make(map[decodeGuardKey]*decodeGuardCell)}
	}
	return s.decodeGuard
}
func dgP95(a []float64, q float64) float64 {
	copyA := append([]float64(nil), a...)
	sort.Float64s(copyA)
	return copyA[int(math.Ceil(float64(len(a))*q))-1]
}
func dgPrediction(n DecodeGuardNode, prompt, output int, at time.Time, st *decodeGuardState, c DecodeGuardConfig) DecodeGuardNode {
	n.OccupancyBand = (n.ProjectedInflight - 1) / int64(c.OccupancyBandWidth)
	m := st.cells[dgKey(n.InstanceID, n.ProjectedInflight, prompt, output, c)]
	if m == nil {
		n.Reason = "missing_node_total_occupancy_length_fit_cell"
		return n
	}
	n.FitSamples = m.fitN
	n.CalibrationSamples = len(m.calT)
	n.FitOldestAt = m.fitOldest
	n.FitLatestAt = m.fitLatest
	n.CalibrationOldestAt = m.calOldest
	n.CalibrationLatestAt = m.calLatest
	if m.fitN > 0 {
		n.TMS = m.sumT / float64(m.fitN)
		n.DMS = m.sumD / float64(m.fitN)
	}
	if m.fitN < c.MinimumFitSamples {
		n.Reason = "fit_samples_below_registered_minimum"
		return n
	}
	if len(m.calT) < c.MinimumCalibrationSamples {
		n.Reason = "same_node_same_cell_calibration_below_registered_minimum"
		return n
	}
	maxAge := time.Duration(c.MaximumSampleAgeMS) * time.Millisecond
	if at.Sub(m.fitOldest) > maxAge || at.Sub(m.calOldest) > maxAge {
		n.Reason = "registered_maximum_sample_age_exceeded"
		return n
	}
	if !m.fitLatest.Before(at) || !m.calLatest.Before(at) {
		n.Reason = "future_or_simultaneous_observation_not_visible"
		return n
	}
	n.ErrorTMS = dgP95(m.calT, c.ErrorQuantile)
	n.ErrorDMS = dgP95(m.calD, c.ErrorQuantile)
	n.Supported = true
	n.Reason = "supported_local_total_occupancy_cell"
	return n
}

func dgRat(v float64) *big.Rat {
	r, ok := new(big.Rat).SetString(strconv.FormatFloat(v, 'g', -1, 64))
	if !ok {
		panic("nonfinite decode guard statistic")
	}
	return r
}
func dgDecisionTest(original, alternative DecodeGuardNode, ratio float64, d *DecodeGuardDecision) bool {
	gap := new(big.Rat).Sub(dgRat(original.DMS), dgRat(alternative.DMS))
	err := new(big.Rat).Add(dgRat(original.ErrorDMS), dgRat(alternative.ErrorDMS))
	saving := new(big.Rat).Sub(gap, err)
	loss := new(big.Rat).Sub(dgRat(alternative.TMS), dgRat(original.TMS))
	loss.Add(loss, dgRat(original.ErrorTMS))
	loss.Add(loss, dgRat(alternative.ErrorTMS))
	if loss.Sign() < 0 {
		loss.SetInt64(0)
	}
	allowed := new(big.Rat).Mul(dgRat(ratio), saving)
	d.DGap, _ = gap.Float64()
	d.DErrorSum, _ = err.Float64()
	d.LowerDecodeSaving, _ = saving.Float64()
	d.UpperFirstBodyLoss, _ = loss.Float64()
	d.AllowedFirstBodyLoss, _ = allowed.Float64()
	if gap.Sign() <= 0 {
		d.Reason = "original_not_predicted_decode_slower"
		return false
	}
	if gap.Cmp(err) <= 0 {
		d.Reason = "decode_difference_within_calibrated_error"
		return false
	}
	if loss.Cmp(allowed) > 0 {
		d.Reason = "conservative_first_body_loss_exceeds_frozen_tradeoff"
		return false
	}
	d.Reason = "one_supported_error_exceeding_redirect"
	return true
}

// Caller owns guardPickMu through the subsequent original atomic reservation.
func (s *Scheduler) applyDecodeGuard(preferred ScoreBreakdown, views []registry.InstanceView, d *Decision, c DecodeGuardConfig) ScoreBreakdown {
	ctx := &DecodeGuardDecision{Original: preferred.InstanceID, Chosen: preferred.InstanceID, PromptTokens: d.PromptTokens, ExpectedOutput: d.ExpectedOutputTokens, SnapshotStartedAt: time.Now()}
	s.mu.Lock()
	for _, v := range views {
		live := v.Signals.Concurrency
		if s.reg != nil {
			if inst := s.reg.Get(v.ID); inst != nil {
				live = inst.LiveWorkSnapshot().Concurrency
			}
		}
		var reserved int64
		if r := s.reserved[v.ID]; r != nil {
			reserved = int64(r.count)
		}
		ctx.Nodes = append(ctx.Nodes, DecodeGuardNode{InstanceID: v.ID, RawInflight: live, Reserved: reserved, ProjectedInflight: live + reserved + 1})
	}
	s.mu.Unlock()
	ctx.SnapshotCompletedAt = time.Now()
	s.guardStateMu.Lock()
	defer s.guardStateMu.Unlock()
	st := s.dgStateLocked()
	st.sequence++
	ctx.Sequence = st.sequence
	ctx.AnchorAt = st.AnchorAt
	ctx.Warmup = st.sequence <= uint64(c.InitializationRequests)
	if ctx.Warmup {
		st.WarmupPicks++
		ctx.Phase = "initialization"
		ctx.Reason = "initialization_excluded"
		d.DecodeGuard = ctx
		return preferred
	}
	st.NativePicks++
	ctx.Phase = dgPhase(st.AnchorAt, ctx.SnapshotCompletedAt, c)
	d.DecodeGuard = ctx
	if ctx.Phase != "evaluation" {
		ctx.Reason = "fit_or_calibration_preserve_S1"
		return preferred
	}
	if len(ctx.Nodes) != 2 {
		ctx.Reason = "not_exactly_two_known_eligible_candidates"
		return preferred
	}
	original, alternative := -1, -1
	for i, n := range ctx.Nodes {
		ctx.Nodes[i] = dgPrediction(n, d.PromptTokens, d.ExpectedOutputTokens, ctx.SnapshotCompletedAt, st, c)
		if n.InstanceID == preferred.InstanceID {
			original = i
		} else {
			alternative = i
		}
	}
	if original < 0 || alternative < 0 || !ctx.Nodes[original].Supported || !ctx.Nodes[alternative].Supported {
		ctx.Reason = "both_node_T_D_and_calibration_not_supported"
		return preferred
	}
	if !dgDecisionTest(ctx.Nodes[original], ctx.Nodes[alternative], c.TradeoffMSPerDMS, ctx) {
		return preferred
	}
	for _, b := range d.Candidates {
		if b.InstanceID == ctx.Nodes[alternative].InstanceID {
			ctx.Redirected = true
			ctx.Chosen = b.InstanceID
			return b
		}
	}
	ctx.Reason = "guard_alternative_not_in_original_scored_candidates"
	return preferred
}
func (s *Scheduler) finishDecodeGuardDecision(d *Decision, chosen string, at time.Time) {
	if d.DecodeGuard == nil {
		return
	}
	ctx := d.DecodeGuard
	s.guardStateMu.Lock()
	defer s.guardStateMu.Unlock()
	st := s.dgStateLocked()
	if !ctx.Warmup && st.AnchorAt.IsZero() {
		st.AnchorAt = at
	}
	ctx.AnchorAt = st.AnchorAt
	ctx.SelectedAt = at
	ctx.Chosen = chosen
	if ctx.Redirected && chosen == ctx.Original {
		ctx.Reason = "atomic_reservation_fallback"
	}
}

func (s *Scheduler) ObserveDecodeGuard(o DecodeGuardObservation) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	c := s.cfg.DecodeGuard
	s.mu.Unlock()
	if !c.Enabled {
		return false
	}
	s.guardStateMu.Lock()
	defer s.guardStateMu.Unlock()
	st := s.dgStateLocked()
	reject := func() bool { st.RejectedObservations++; return false }
	d := o.Decision
	if d != nil {
		if d.observationTaken {
			return reject()
		}
		d.observationTaken = true
	}
	if d == nil || d.Warmup || !o.Valid || o.Source == "" || o.Unit != "ms/mock_output_work_unit" || o.InstanceID != d.Chosen || o.PromptTokens != d.PromptTokens || o.ExpectedOutput != d.ExpectedOutput || o.ObservedAt.IsZero() || d.SelectedAt.IsZero() || !d.SelectedAt.Before(o.ObservedAt) || math.IsNaN(o.TMS) || math.IsInf(o.TMS, 0) || o.TMS <= 0 || math.IsNaN(o.DMS) || math.IsInf(o.DMS, 0) || o.DMS <= 0 || st.AnchorAt.IsZero() {
		return reject()
	}
	var node *DecodeGuardNode
	for i := range d.Nodes {
		if d.Nodes[i].InstanceID == o.InstanceID {
			node = &d.Nodes[i]
			break
		}
	}
	if node == nil || node.ProjectedInflight < 1 {
		return reject()
	}
	k := dgKey(o.InstanceID, node.ProjectedInflight, o.PromptTokens, o.ExpectedOutput, c)
	fitEnd := st.AnchorAt.Add(time.Duration(c.FitWindowMS) * time.Millisecond)
	calEnd := st.AnchorAt.Add(time.Duration(c.CalibrationEndMS) * time.Millisecond)
	if o.ObservedAt.Before(fitEnd) {
		m := st.cells[k]
		if m == nil {
			m = &decodeGuardCell{}
			st.cells[k] = m
		}
		m.fitN++
		m.sumT += o.TMS
		m.sumD += o.DMS
		if m.fitOldest.IsZero() || o.ObservedAt.Before(m.fitOldest) {
			m.fitOldest = o.ObservedAt
		}
		if o.ObservedAt.After(m.fitLatest) {
			m.fitLatest = o.ObservedAt
		}
		st.FitObservations++
		return true
	}
	if !d.SelectedAt.Before(fitEnd) && d.SelectedAt.Before(calEnd) && o.ObservedAt.Before(calEnd) {
		m := st.cells[k]
		if m == nil || m.fitN < c.MinimumFitSamples || d.SelectedAt.Sub(m.fitOldest) > time.Duration(c.MaximumSampleAgeMS)*time.Millisecond {
			return reject()
		}
		m.calT = append(m.calT, math.Abs(o.TMS-m.sumT/float64(m.fitN)))
		m.calD = append(m.calD, math.Abs(o.DMS-m.sumD/float64(m.fitN)))
		if m.calOldest.IsZero() || o.ObservedAt.Before(m.calOldest) {
			m.calOldest = o.ObservedAt
		}
		if o.ObservedAt.After(m.calLatest) {
			m.calLatest = o.ObservedAt
		}
		st.CalibrationObservations++
		return true
	}
	return reject()
}
func (s *Scheduler) DecodeGuardSnapshot() DecodeGuardSnapshot {
	if s == nil {
		return DecodeGuardSnapshot{}
	}
	s.mu.Lock()
	c := s.cfg.DecodeGuard
	s.mu.Unlock()
	s.guardStateMu.Lock()
	defer s.guardStateMu.Unlock()
	if s.decodeGuard == nil {
		return DecodeGuardSnapshot{}
	}
	out := s.decodeGuard.DecodeGuardSnapshot
	out.Phase = dgPhase(out.AnchorAt, time.Now(), c)
	return out
}

// CommitRegistered executes real registration at most once, protected from a
// guard load snapshot until the original reservation has been transferred.
// False means callback was not executed. No completion prediction is used.
func (l *Lease) CommitRegistered(register func()) bool {
	if l == nil || l.s == nil || register == nil {
		return false
	}
	s := l.s
	s.guardPickMu.Lock()
	defer s.guardPickMu.Unlock()
	l.mu.Lock()
	if l.done {
		l.mu.Unlock()
		return false
	}
	// Keep the lease unset until registration succeeds. If register panics,
	// unlock and let the caller's existing deferred Cancel settle the reserve.
	func() { defer l.mu.Unlock(); register(); l.done = true; l.committed = true }()
	longInput, poolHeld := l.longInput, l.poolHeld
	if longInput {
		s.releaseLongInput(l.instanceID)
	}
	if poolHeld {
		s.releasePoolHold(l.instanceID)
	}
	s.releaseReservation(l.instanceID, l.requiredTokens, l.lane)
	return true
}
