package registry

import "sync"

// BreakerTransition is captured when the breaker or active health state changes.
type BreakerTransition struct {
	InstanceID, Model, Reason, Detail string
	Previous, Next                    BreakerState
	Healthy                           bool
	LiveInstances, ServingInstances   int
	OutlierWindow                     *OutlierWindow
}

type servingState struct {
	healthy   bool
	breaker   BreakerState
	probeOnly bool
}

func (s servingState) serving() bool {
	return s.healthy && (s.breaker == BreakerClosed || s.breaker == BreakerHalfOpen && !s.probeOnly)
}

// Model membership and transitions use one lock. The tracker never acquires
// an instance or registry lock, so it can enforce keep_one at the transition.
type breakerStateTracker struct {
	mu      sync.Mutex
	models  map[string]map[*Instance]servingState
	observe func(BreakerTransition)
}

func (t *breakerStateTracker) attach(in *Instance) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.models[in.Model] == nil {
		t.models[in.Model] = make(map[*Instance]servingState)
	}
	t.models[in.Model][in] = servingState{healthy: in.healthy, breaker: in.breaker, probeOnly: in.probeOnly}
}

func (t *breakerStateTracker) detach(in *Instance) {
	t.mu.Lock()
	defer t.mu.Unlock()
	nodes := t.models[in.Model]
	delete(nodes, in)
	if len(nodes) == 0 {
		delete(t.models, in.Model)
	}
}

// setServingStateLocked requires in.mu. A rejected passive transition leaves
// both the instance and its model's serving set untouched.
func (in *Instance) setServingStateLocked(next servingState, reason string, keepOne bool) bool {
	return in.setServingStateWithWindowLocked(next, reason, keepOne, nil)
}

func (in *Instance) setServingStateWithWindowLocked(next servingState, reason string, keepOne bool, window *OutlierWindow) bool {
	before := servingState{in.healthy, in.breaker, in.probeOnly}
	if next == before {
		return true
	}
	t := in.breakerTracker
	if t == nil {
		in.applyServingStateLocked(before, next)
		return true
	}

	t.mu.Lock()
	var live, serving int
	nodes := t.models[in.Model]
	_, attached := nodes[in]
	if attached {
		for node, state := range nodes {
			if node == in {
				continue
			}
			if state.healthy {
				live++
			}
			if state.serving() {
				serving++
			}
		}
		if keepOne && before.serving() && !next.serving() && serving == 0 {
			t.mu.Unlock()
			return false
		}
		nodes[in] = next
		if next.healthy {
			live++
		}
		if next.serving() {
			serving++
		}
	}
	in.applyServingStateLocked(before, next)
	t.mu.Unlock()

	if attached && t.observe != nil && (next.breaker != before.breaker || next.healthy != before.healthy) {
		t.observe(BreakerTransition{
			InstanceID: in.ID, Model: in.Model, Reason: reason, Detail: in.lastProbeErr,
			Previous: before.breaker, Next: next.breaker, Healthy: next.healthy,
			LiveInstances: live, ServingInstances: serving,
			OutlierWindow: window,
		})
	}
	return true
}

func (in *Instance) applyServingStateLocked(before, next servingState) {
	if before.serving() && !next.serving() {
		in.healthyEjections++
	}
	in.healthy, in.breaker, in.probeOnly = next.healthy, next.breaker, next.probeOnly
	in.publishRoutingLocked()
}
