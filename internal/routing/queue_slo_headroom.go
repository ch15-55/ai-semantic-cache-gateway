package routing

import (
	"context"
	"sync"
	"time"

	"maas-smart-gateway/internal/registry"
)

type sloHeadroom struct {
	mu         sync.Mutex
	goldUntil  time.Time
	goldActive int
	burst      goldBurst
}

func (s *sloHeadroom) observeGold(until time.Time) {
	if until.After(s.goldUntil) {
		s.goldUntil = until
	}
}

type goldBurst struct {
	last  time.Time
	until time.Time
}

func (b *goldBurst) observe(arrival time.Time, window time.Duration) {
	if window <= 0 || !arrival.After(b.last) {
		return
	}
	if arrival.Sub(b.last) <= window {
		b.until = arrival.Add(window)
	}
	b.last = arrival
}

type sloHeadroomKey struct {
	model string
	pool  PDPool
}

// sloDispatch is carried through scoring to the local reservation. Prefix
// preparation and distributed lease operations run outside the headroom lock.
type sloDispatch struct {
	state   *sloHeadroom
	cfg     *Config
	queue   *Queue
	pool    PDPool
	exclude map[string]bool
	target  QueueSLOTarget
	gold    bool
}

// Record Gold arrival before request preparation so its strict reservation
// is visible even while that request is waiting on a tokenizer RPC.
func (g *sloDispatch) observeGold(now time.Time) {
	state, slo := g.state, g.cfg.Queue.SLO
	state.mu.Lock()
	defer state.mu.Unlock()
	if !slo.WorkConserving {
		state.observeGold(g.target.Deadline)
		return
	}
	if state.goldActive == 0 && !now.Before(state.burst.until) && !now.Before(state.goldUntil) {
		state.burst.until = time.Time{}
	}
	state.burst.observe(g.target.Deadline.Add(-g.target.TTFT), slo.GoldBurstWindow)
}

func (g *sloDispatch) holdLastSlot(s *Scheduler, model string, now time.Time) bool {
	slo := g.cfg.Queue.SLO
	arrived := g.target.Deadline.Add(-g.target.TTFT)
	aged := slo.AgingBoost > 0 && now.Sub(arrived) >= slo.AgingBoost
	return !g.gold && !aged && sloHasGoldDemand(slo, g.state, g.queue, model, g.pool, now) &&
		s.isLastSLOSlot(*g.cfg, model, g.pool, g.exclude)
}

func (g *sloDispatch) precheck(s *Scheduler, model string) bool {
	g.state.mu.Lock()
	defer g.state.mu.Unlock()
	return g.holdLastSlot(s, model, time.Now())
}

func (g *sloDispatch) reserve(s *Scheduler, req reserveRequest, model string, tokens int64, probe **registry.InferenceProbe) reserveOutcome {
	g.state.mu.Lock()
	if g.holdLastSlot(s, model, time.Now()) {
		g.state.mu.Unlock()
		return reserveOutcome{sloHeld: true}
	}
	failure := s.tryReserveLocked(req, tokens, probe)
	if failure == nil && g.gold {
		g.state.goldActive++
	}
	g.state.mu.Unlock()
	return failure.outcome()
}

// PickWithQueueSLO preserves the last local slot for Gold during active demand.
func (s *Scheduler) PickWithQueueSLO(ctx context.Context, model string, body []byte, pool PDPool, exclude map[string]bool) (registry.InstanceView, *Decision, *Lease, error) {
	if s.topologyGate != nil {
		s.topologyGate.RLock()
		defer s.topologyGate.RUnlock()
	}
	cfg := s.routeConfig()
	slo := cfg.Queue.SLO
	target, _ := ctx.Value(queueSLOContextKey{}).(QueueSLOTarget)
	queue := s.Queue()
	if target.Deadline.IsZero() || !queue.Enabled() || slo == nil {
		return s.pickInPDPool(cfg, model, body, pool, exclude, nil)
	}
	if !slo.WorkConserving && (target.DispatchDeadline.IsZero() || !slo.ShedExpired) {
		return s.pickInPDPool(cfg, model, body, pool, exclude, nil)
	}
	if slo.WorkConserving && slo.ShedExpired && !target.PrefillDispatched &&
		!time.Now().Before(target.hardCutoff(slo.PrefillFloor)) {
		return registry.InstanceView{}, nil, nil, ErrQueueSLOShed
	}
	if cfg.MaxConcurrencyPerInstance <= 0 {
		return s.pickInPDPool(cfg, model, body, pool, exclude, nil)
	}
	key := sloHeadroomKey{model: model, pool: pool}
	if !slo.WorkConserving {
		key.pool = PDAny
	}
	value, ok := s.sloHeadroom.Load(key)
	if !ok {
		value, _ = s.sloHeadroom.LoadOrStore(key, &sloHeadroom{})
	}
	state := value.(*sloHeadroom)
	gold := target.Priority >= slo.TopPriority
	dispatch := &sloDispatch{state: state, cfg: &cfg, queue: queue, pool: pool, exclude: exclude, target: target, gold: gold}
	if gold {
		dispatch.observeGold(time.Now())
	}
	view, decision, lease, err := s.pickInPDPool(cfg, model, body, pool, exclude, dispatch)
	if lease != nil && gold {
		lease.sloHeadroom = state
		lease.sloGoldBudget = target.TTFT
		lease.sloGoldWorkConserving = slo.WorkConserving
		if slo.WorkConserving {
			lease.sloGoldBudget = slo.GoldBurstWindow
		}
	}
	return view, decision, lease, err
}

func sloHasGoldDemand(slo *QueueSLOConfig, state *sloHeadroom, queue *Queue, model string, pool PDPool, now time.Time) bool {
	if slo.WorkConserving {
		return now.Before(state.burst.until) ||
			!state.burst.until.IsZero() && (state.goldActive > 0 || now.Before(state.goldUntil)) ||
			queue.sloGoldWaiting(model, pool, now, slo)
	}
	return state.goldActive > 0 || now.Before(state.goldUntil)
}

func (s *Scheduler) isLastSLOSlot(cfg Config, model string, pool PDPool, exclude map[string]bool) bool {
	var free, total int64
	for _, view := range s.reg.RoutingInstances(model) {
		if !view.Healthy || view.Breaker != registry.BreakerClosed || !pool.Matches(view.Role) || exclude[view.ID] {
			continue
		}
		limit := cfg.MaxConcurrencyPerInstance
		if cfg.Admission.Enabled {
			if cap := cfg.Admission.BudgetFor(view.ID).MaxInflightRequests; cap > 0 {
				limit = min(limit, cap)
			}
		}
		total += limit
		free += max(0, limit-s.effectiveInflight(view))
		if free > 1 {
			return false
		}
	}
	return total > 1 && free == 1
}

func (l *Lease) releaseSLOHeadroom(registered bool) {
	state := l.sloHeadroom
	if state == nil {
		return
	}
	l.sloReleased.Do(func() {
		state.mu.Lock()
		defer state.mu.Unlock()
		if registered && (!l.sloGoldWorkConserving || !state.burst.until.IsZero()) {
			// Keep headroom through the interval between Gold dispatches.
			state.observeGold(time.Now().Add(l.sloGoldBudget))
		}
		state.goldActive--
	})
}
