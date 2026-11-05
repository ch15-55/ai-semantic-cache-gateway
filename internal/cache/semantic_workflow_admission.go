package cache

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"sync"
	"time"
)

// Bound unfinished unique retrieval chains separately from external workers.
// Identical fenced inputs share only admission bookkeeping, never decisions.
type semanticWorkflowAdmission struct {
	mu     sync.Mutex
	owners map[[sha256.Size]byte]int
}

func (a *semanticWorkflowAdmission) acquire(ctx context.Context, q semanticEntry, capacity int) (func(), bool) {
	return a.acquireObserved(ctx, q, capacity, nil)
}

func (a *semanticWorkflowAdmission) acquireObserved(ctx context.Context, q semanticEntry, capacity int, observation *SemanticAdmissionObservation, facts ...*SemanticWorkflowObservation) (func(), bool) {
	var started time.Time
	if observation != nil {
		started = time.Now()
	}
	if ctx.Err() != nil {
		semanticObserveAdmission(observation, ctx, "workflow", semanticObservedContext(ctx), started)
		return nil, false
	}
	if capacity <= 0 {
		semanticObserveAdmission(observation, ctx, "workflow", "unlimited", started)
		return func() {}, true
	}
	input, _ := json.Marshal([]string{q.TenantScope, q.ModelScope, q.RevisionScope, q.KnowledgeScope, q.ConstraintScope, q.ExtraScope, q.PromptScope, q.Question, q.Evidence, q.Session})
	key := sha256.Sum256(input)
	a.mu.Lock()
	if len(facts) > 0 && facts[0] != nil && capacity >= 0 && capacity <= 65535 && len(a.owners) <= 65535 {
		facts[0].Limit, facts[0].ActiveKeys, facts[0].Observed = uint16(capacity), uint16(len(a.owners)), true
	}
	if a.owners[key] == 0 && len(a.owners) >= capacity {
		a.mu.Unlock()
		semanticObserveAdmission(observation, ctx, "workflow", "capacity", started)
		return nil, false
	}
	if a.owners == nil {
		a.owners = make(map[[sha256.Size]byte]int)
	}
	a.owners[key]++
	a.mu.Unlock()
	var once sync.Once
	release := func() {
		once.Do(func() {
			a.mu.Lock()
			defer a.mu.Unlock()
			if a.owners[key] <= 1 {
				delete(a.owners, key)
			} else {
				a.owners[key]--
			}
		})
	}
	if ctx.Err() != nil {
		release()
		semanticObserveAdmission(observation, ctx, "workflow", semanticObservedContext(ctx), started)
		return nil, false
	}
	semanticObserveAdmission(observation, ctx, "workflow", "acquired", started)
	return release, true
}
