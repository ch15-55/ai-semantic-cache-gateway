// 模块边界声明
// 职责 SLO 优先级、派发截止和不可达判定。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"context"
	"errors"
	"math"
	"time"

	"maas-smart-gateway/internal/registry"
)

var ErrQueueSLOShed = errors.New("queue TTFT SLO expired")

type QueueSLOConfig struct {
	Default         QueueSLOTarget
	ShedExpired     bool
	AgingBoost      time.Duration
	TopPriority     int
	WorkConserving  bool
	PrefillFloor    time.Duration
	GoldBurstWindow time.Duration
}

type QueueSLOTarget struct {
	Tier             string
	Priority         int
	TTFT             time.Duration
	TPOT             time.Duration
	Deadline         time.Time
	EstimatedPrefill time.Duration
	DispatchDeadline time.Time
	// PrefillDispatched lets already-admitted work finish within the ordinary
	// queue window after its soft first-token SLO expires.
	PrefillDispatched bool
	schedulingPool    PDPool
}

func (t QueueSLOTarget) WithEstimatedPrefill(estimate time.Duration) QueueSLOTarget {
	t.EstimatedPrefill = max(0, estimate)
	t.DispatchDeadline = t.Deadline.Add(-min(t.EstimatedPrefill, t.TTFT))
	return t
}

func (t QueueSLOTarget) dispatchCutoff() time.Time {
	if t.DispatchDeadline.IsZero() {
		return t.Deadline
	}
	return t.DispatchDeadline
}

// hardCutoff follows the first instant at which the remaining budget is
// strictly smaller than the configured lower bound. Equality can dispatch.
func (t QueueSLOTarget) hardCutoff(floor time.Duration) time.Time {
	if t.Deadline.IsZero() {
		return time.Time{}
	}
	return t.Deadline.Add(-max(0, floor)).Add(time.Nanosecond)
}

// EstimatePrefill uses observed service time, excluding gateway queue time.
func (s *Scheduler) EstimatePrefill(model string, body []byte, pool PDPool, reserve, budget time.Duration) time.Duration {
	views := s.reg.RoutingInstances(model)
	tokens := s.EstimatePromptTokens(model, body)
	now := time.Now()
	samples := make([]float64, 0, len(views))
	for _, v := range views {
		if !v.Healthy || v.Breaker == registry.BreakerOpen || !pool.Matches(v.Role) {
			continue
		}
		sig := v.Signals
		var ms float64
		if sig.EWMASamples > 0 && now.Sub(sig.LastSampleAt) <= stalenessFull {
			ms = sig.EWMATTFTMS
		}
		if pool != PDDecode && tokens > 0 && sig.PrefillSamples > 0 && now.Sub(sig.LastPrefillSampleAt) <= stalenessFull {
			ms = max(0, ms-sig.EWMAPrefillMS) + float64(tokens)*sig.EWMAPrefillMSPerToken
		}
		if ms > 0 && !math.IsInf(ms, 0) {
			samples = append(samples, ms)
		}
	}
	if len(samples) == 0 {
		return reserve
	}
	bound := float64(max(reserve, budget)) / float64(time.Millisecond)
	ms := min(bound, medianInPlace(samples))
	return max(reserve, time.Duration(ms*float64(time.Millisecond)))
}

type queueSLOContextKey struct{}

func WithQueueSLO(ctx context.Context, target QueueSLOTarget) context.Context {
	return context.WithValue(ctx, queueSLOContextKey{}, target)
}

func (q *Queue) sloConfig() *QueueSLOConfig {
	if q.hot != nil {
		if hot := q.hot.Load(); hot != nil {
			return hot.slo
		}
	}
	return q.cfg.SLO
}

func (q *Queue) SLOEnabled() bool { return q.Enabled() && q.sloConfig() != nil }

func (q *Queue) setWaiterSLO(ctx context.Context, w *queueWaiter) {
	w.sloPolicy = q.sloConfig()
	if w.sloPolicy == nil {
		return
	}
	target, ok := ctx.Value(queueSLOContextKey{}).(QueueSLOTarget)
	if !ok {
		target = w.sloPolicy.Default
		target.Deadline = w.enqueuedAt.Add(target.TTFT)
	}
	w.slo = target
}

func (q *Queue) sloShedDeadline(w *queueWaiter) time.Time {
	slo := q.waiterSLO(w)
	if slo == nil || !slo.ShedExpired || w.slo.PrefillDispatched {
		return time.Time{}
	}
	deadline := w.slo.dispatchCutoff()
	if slo.WorkConserving {
		deadline = w.slo.hardCutoff(slo.PrefillFloor)
	}
	if deadline.After(w.deadline) {
		return time.Time{}
	}
	return deadline
}

func (q *Queue) sloExpired(w *queueWaiter, now time.Time) bool {
	deadline := q.sloShedDeadline(w)
	return !deadline.IsZero() && !now.Before(deadline)
}

func (q *Queue) countSLOShedLocked(w *queueWaiter) {
	if w.sloShed {
		return
	}
	w.sloShed = true
	if q.sloShed == nil {
		q.sloShed = make(map[string]int64, 3)
	}
	q.sloShed[w.slo.Tier]++
}

func (q *Queue) notifySLOShedLocked(w *queueWaiter) {
	q.countSLOShedLocked(w)
	w.state = waiterDone
	w.ch <- ErrQueueSLOShed
}

func (q *Queue) sweepSLOLocked(now time.Time) {
	for _, lane := range []*[]*queueWaiter{&q.short, &q.long} {
		keep := (*lane)[:0]
		for _, w := range *lane {
			if q.sloExpired(w, now) {
				q.notifySLOShedLocked(w)
			} else {
				keep = append(keep, w)
			}
		}
		clear((*lane)[len(keep):])
		*lane = keep
	}
}

func (q *Queue) waitSLO(ctx context.Context, w *queueWaiter, deadline, start time.Time) EnqueueOutcome {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case err := <-w.ch:
		if err != nil || time.Now().Before(deadline) {
			return q.finishOutcome(w, err, start)
		}
	case <-timer.C:
	case <-ctx.Done():
		if time.Now().Before(deadline) {
			return q.abandonedOutcome(w, ctx, q.abandon(w), start)
		}
	}
	// A concurrent Pick may have acquired a lease. Abandon returns it outside
	// the queue lock or leaves that responsibility to the dispatch goroutine.
	q.abandon(w)
	q.mu.Lock()
	q.countSLOShedLocked(w)
	q.mu.Unlock()
	return q.finishOutcome(w, ErrQueueSLOShed, start)
}

func (q *Queue) popSLOLocked(blindGate bool, now time.Time) *queueWaiter {
	q.sweepSLOLocked(now)
	var lane *[]*queueWaiter
	best := 0
	readyBefore := now.Add(-time.Duration(q.cfg.RetryIntervalMS) * time.Millisecond)
	for _, candidates := range []*[]*queueWaiter{&q.short, &q.long} {
		for i, w := range *candidates {
			if blindGate && w.enqueuedAt.After(readyBefore) {
				continue
			}
			if lane == nil || q.sloBefore(w, (*lane)[best], now) {
				lane, best = candidates, i
			}
		}
	}
	if lane == nil {
		return nil
	}
	w := takeWaiter(lane, best)
	q.granted++
	q.lastGranted = w.lane
	if w.lane == LaneLong {
		q.longGranted++
	} else {
		q.shortGranted++
	}
	w.state = waiterDispatching
	if slo := q.waiterSLO(w); slo != nil && slo.WorkConserving {
		q.sloDispatching = w
	}
	return w
}

func (q *Queue) finishSLODispatch(w *queueWaiter) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.sloDispatching == w {
		q.sloDispatching = nil
	}
}

func (q *Queue) sloGoldWaiting(model string, pool PDPool, now time.Time, slo *QueueSLOConfig) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	eligible := func(w *queueWaiter) bool {
		return w != nil && (w.state == waiterPending || w.state == waiterDispatching) &&
			w.model == model && w.slo.Priority >= slo.TopPriority &&
			(pool == PDAny || w.slo.schedulingPool == PDAny || w.slo.schedulingPool == pool) &&
			now.Before(w.deadline) && now.Before(w.slo.hardCutoff(slo.PrefillFloor))
	}
	if eligible(q.sloDispatching) {
		return true
	}
	for _, lane := range [][]*queueWaiter{q.short, q.long} {
		for _, w := range lane {
			if eligible(w) {
				return true
			}
		}
	}
	return false
}

func (q *Queue) sloStillEligible(w *queueWaiter, now time.Time) bool {
	if slo := q.waiterSLO(w); slo != nil && slo.WorkConserving {
		return now.Before(w.slo.hardCutoff(slo.PrefillFloor))
	}
	return now.Before(w.slo.dispatchCutoff())
}

func (q *Queue) sloBefore(a, b *queueWaiter, now time.Time) bool {
	deadlineA, deadlineB := a.slo.dispatchCutoff(), b.slo.dispatchCutoff()
	liveA, liveB := q.sloStillEligible(a, now), q.sloStillEligible(b, now)
	if liveA != liveB {
		return liveA
	}
	pa, pb := q.sloPriority(a, now, liveA), q.sloPriority(b, now, liveB)
	if pa != pb {
		return pa > pb
	}
	softA := q.sloSoftOverdue(a, now, liveA)
	softB := q.sloSoftOverdue(b, now, liveB)
	if softA != softB {
		return !softA
	}
	if softA && !a.slo.Deadline.Equal(b.slo.Deadline) {
		// Both estimates missed. Prefer more remaining slack in this tier.
		return a.slo.Deadline.After(b.slo.Deadline)
	}
	if !deadlineA.Equal(deadlineB) {
		return deadlineA.Before(deadlineB)
	}
	return a.enqueuedAt.Before(b.enqueuedAt)
}

func (q *Queue) sloSoftOverdue(w *queueWaiter, now time.Time, live bool) bool {
	slo := q.waiterSLO(w)
	return slo != nil && slo.WorkConserving && live && !now.Before(w.slo.dispatchCutoff())
}

func (q *Queue) sloPriority(w *queueWaiter, now time.Time, live bool) int {
	slo := q.waiterSLO(w)
	if slo != nil && live && w.slo.Priority < slo.TopPriority && slo.AgingBoost > 0 && now.Sub(w.enqueuedAt) >= slo.AgingBoost {
		return slo.TopPriority + 1
	}
	return w.slo.Priority
}

func (q *Queue) waiterSLO(w *queueWaiter) *QueueSLOConfig {
	if w.sloPolicy == nil && w.slo.Tier != "" {
		return q.cfg.SLO
	}
	return w.sloPolicy
}

type QueueSLOTierStats struct {
	Waiting int   `json:"waiting"`
	Shed    int64 `json:"slo_shed"`
	*QueueSLOEstimate
}

type QueueSLOEstimate struct {
	EstimatedPrefillMS float64 `json:"slo_estimated_prefill_ms"`
	DispatchDeadlineMS float64 `json:"slo_dispatch_deadline_ms"`
}

func (t QueueSLOTarget) Estimate() QueueSLOEstimate {
	return QueueSLOEstimate{
		EstimatedPrefillMS: t.EstimatedPrefill.Seconds() * 1000,
		DispatchDeadlineMS: t.DispatchDeadline.Sub(t.Deadline.Add(-t.TTFT)).Seconds() * 1000,
	}
}

func (q *Queue) observeSLOEstimateLocked(t QueueSLOTarget) {
	if t.DispatchDeadline.IsZero() {
		return
	}
	if q.sloEstimates == nil {
		q.sloEstimates = make(map[string]QueueSLOEstimate, 3)
	}
	q.sloEstimates[t.Tier] = t.Estimate()
}

func (q *Queue) SLOStats() map[string]QueueSLOTierStats {
	if !q.SLOEnabled() {
		return nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	stats := make(map[string]QueueSLOTierStats, 3)
	for tier, shed := range q.sloShed {
		stats[tier] = QueueSLOTierStats{Shed: shed}
	}
	for tier, estimate := range q.sloEstimates {
		row := stats[tier]
		row.QueueSLOEstimate = &estimate
		stats[tier] = row
	}
	for _, lane := range [][]*queueWaiter{q.short, q.long} {
		for _, w := range lane {
			row := stats[w.slo.Tier]
			row.Waiting++
			stats[w.slo.Tier] = row
		}
	}
	return stats
}
