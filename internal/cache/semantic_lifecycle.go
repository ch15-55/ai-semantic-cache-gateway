package cache

import (
	"context"
	"errors"
	"sync"
	"time"
)

type semanticLifecycleStore interface {
	loadLifecycle(context.Context, string, int) ([]semanticHeat, error)
	flushLifecycle(context.Context, string, []semanticHeat) error
	deleteLifecycle(context.Context, string, []string) error
}

// SemanticLifecycleStats contains bounded scalar observations, never identities.
type SemanticLifecycleStats struct {
	Cleaning          bool  `json:"cleaning"`
	LowWatermarkStops int64 `json:"low_watermark_stops"`
	ReadWaits         int64 `json:"read_waits"`
	ReadWaitRejected  int64 `json:"read_wait_rejected"`
	ReadWaitCanceled  int64 `json:"read_wait_canceled"`
	ReadWaitNS        int64 `json:"read_wait_ns"`
	ReadWaiters       int   `json:"read_waiters"`
	ReadyAtMS         int64 `json:"ready_at_ms"`
	RecoveryUntilMS   int64 `json:"recovery_protected_until_ms"`
	FirstEligibleMS   int64 `json:"first_eligible_at_ms"`
	FirstDeleteMS     int64 `json:"first_delete_at_ms"`
	EligibleCycles    int64 `json:"eligible_cycles"`
	Ready             bool  `json:"ready"`
	Groups            int   `json:"groups"`
	Points            int   `json:"points"`
	ActiveDeliveries  int   `json:"active_deliveries"`
	Cycles            int64 `json:"cycles"`
	Eligible          int   `json:"last_eligible"`
	Quota             int   `json:"last_quota"`
	Deleted           int64 `json:"deleted_groups"`
	Expired           int64 `json:"expired_groups"`
	ConfirmedHits     int64 `json:"confirmed_hits"`
	WriteRejected     int64 `json:"write_rejected"`
	MaintenanceBusy   int64 `json:"maintenance_busy"`
	Flushes           int64 `json:"flushes"`
	Errors            int64 `json:"errors"`
	MemoHits          int64 `json:"memo_hits"`
	MemoMisses        int64 `json:"memo_misses"`
	MemoInvalidations int64 `json:"memo_invalidations"`
	MemoPositiveHits  int64 `json:"memo_positive_hits"`
	MemoNegativeHits  int64 `json:"memo_negative_hits"`
	MemoEntries       int   `json:"memo_entries"`
	MemoValueBytes    int64 `json:"memo_value_bytes"`
}

type semanticLifecycle struct {
	// Readers hold gate through lookup, scoring and delivery reservation. A
	// mutation excludes publication of a decision based on the old candidate set.
	gate        sync.RWMutex
	gateChanged chan struct{}
	readWaiters chan struct{}
	mu          sync.Mutex
	opts        SemanticEvictionOptions
	store       semanticLifecycleStore
	groups      map[string]*semanticHeat
	points      map[string]string
	generation  uint64
	stats       SemanticLifecycleStats
	maxPoints   int
}

type semanticDelivery struct {
	once       sync.Once
	owner      *semanticLifecycle
	group      string
	generation uint64
	stop       func() bool
}

// CompleteSemanticDelivery confirms a full server-side replay write exactly
// once. It is safe on exact-cache entries, which have no semantic receipt.
func (e *Entry) CompleteSemanticDelivery(delivered bool) {
	if e != nil && e.semanticDelivery != nil {
		e.semanticDelivery.finish(delivered)
	}
}

func (d *semanticDelivery) finish(delivered bool) {
	d.once.Do(func() {
		l := d.owner
		l.mu.Lock()
		defer l.mu.Unlock()
		if d.stop != nil {
			d.stop()
		}
		if h := l.groups[d.group]; h != nil && d.generation == l.generation {
			h.pins--
			l.stats.ActiveDeliveries--
			if delivered {
				h.hit(time.Now(), l.opts)
				l.stats.ConfirmedHits++
			}
			if h.pins == 0 && len(h.PointIDs) == 0 {
				delete(l.groups, h.Group)
			}
		}
	})
}

func newSemanticLifecycle(opts SemanticOptions, store semanticStore) (*semanticLifecycle, error) {
	if opts.Eviction.PublicationWait && !opts.Eviction.Enabled && !opts.QueryMemo.Enabled {
		return nil, errors.New("publication wait requires eviction or query memo")
	}
	if opts.Eviction.Enabled && (opts.QueryBudget < 0 || opts.Eviction.WorkBudget > time.Duration(1<<63-1)-opts.QueryBudget) {
		return nil, errors.New("semantic lifecycle work and query budgets overflow duration")
	}
	if err := opts.Eviction.validate(); err != nil {
		return nil, err
	}
	if err := opts.QueryMemo.validate(); err != nil {
		return nil, err
	}
	if !opts.Eviction.Enabled && !opts.QueryMemo.Enabled {
		return nil, nil
	}
	if opts.Mode != "enforce" || !opts.Eviction.ExclusiveCollection || opts.Eviction.Owner == "" {
		return nil, errors.New("semantic lifecycle requires explicit exclusive ownership in enforce mode")
	}
	l := &semanticLifecycle{opts: opts.Eviction, maxPoints: opts.MaxEntries, groups: make(map[string]*semanticHeat), points: make(map[string]string)}
	l.stats.Ready = !opts.Eviction.Enabled
	if opts.Eviction.Enabled {
		var ok bool
		l.store, ok = store.(semanticLifecycleStore)
		if !ok {
			return nil, errors.New("semantic store does not support owned lifecycle metadata")
		}
	}
	return l, nil
}

func (l *semanticLifecycle) initialize(ctx context.Context, maxPoints int) error {
	if l == nil || !l.opts.Enabled {
		return nil
	}
	l.mu.Lock()
	generation := l.generation
	l.mu.Unlock()
	heat, err := l.store.loadLifecycle(ctx, l.opts.Owner, maxPoints)
	if err != nil {
		l.mu.Lock()
		l.stats.Errors++
		l.mu.Unlock()
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if semanticVectorWarmStopped(ctx) {
		return context.Canceled
	}
	if generation != l.generation {
		return errors.New("lifecycle snapshot generation changed")
	}
	groups := make(map[string]*semanticHeat)
	points := make(map[string]string)
	recoveryUntil := time.Now().Add(l.opts.NewGrace)
	for _, h := range heat {
		if h.Owner != l.opts.Owner || h.Group == "" || h.Created.IsZero() || h.Expires.IsZero() {
			return errors.New("invalid owned semantic lifecycle snapshot")
		}
		if _, exists := groups[h.Group]; exists {
			return errors.New("duplicate lifecycle group")
		}
		h.recoveredUntil = recoveryUntil
		for _, id := range h.PointIDs {
			if id == "" || points[id] != "" {
				return errors.New("invalid or duplicate lifecycle point")
			}
			points[id] = h.Group
		}
		copy := h
		groups[h.Group] = &copy
	}
	if len(points) > maxPoints {
		return errors.New("semantic lifecycle snapshot exceeds metadata capacity")
	}
	l.groups, l.points = groups, points
	l.stats.Ready = true
	l.stats.ReadyAtMS = time.Now().UnixMilli()
	if len(groups) > 0 {
		l.stats.RecoveryUntilMS = recoveryUntil.UnixMilli()
	}
	return nil
}

func (l *semanticLifecycle) allowProfile(group string, ids []string) bool {
	if l == nil || !l.opts.Enabled {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	allowed := l.stats.Ready && (l.groups[group] != nil || len(l.groups) < l.opts.Capacity)
	additional := 0
	for _, id := range ids {
		if l.points[id] == "" {
			additional++
		}
	}
	allowed = allowed && len(l.points)+additional <= l.maxPoints
	if !allowed {
		l.stats.WriteRejected++
	}
	return allowed
}

func (l *semanticLifecycle) published(e semanticEntry) {
	if l == nil || !l.opts.Enabled {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if old := l.points[e.ID]; old != "" && old != e.LifecycleGroup {
		h := l.groups[old]
		ids := h.PointIDs[:0]
		for _, id := range h.PointIDs {
			if id != e.ID {
				ids = append(ids, id)
			}
		}
		h.PointIDs = ids
		if len(ids) == 0 && h.pins == 0 {
			delete(l.groups, old)
		}
	}
	h := l.groups[e.LifecycleGroup]
	if h == nil {
		h = &semanticHeat{Group: e.LifecycleGroup, Owner: l.opts.Owner, Created: e.StoredAt, Expires: e.ExpiresAt}
		l.groups[h.Group] = h
	}
	if l.points[e.ID] != h.Group {
		h.PointIDs = append(h.PointIDs, e.ID)
	}
	l.points[e.ID] = h.Group
	if e.ExpiresAt.After(h.Expires) {
		h.Expires = e.ExpiresAt
	}
	h.revision++
	h.dirty = true
	h.recoveredUntil = e.StoredAt.Add(l.opts.NewGrace)
}

func (l *semanticLifecycle) bindDelivery(ctx context.Context, point string, entry *Entry) bool {
	if l == nil || !l.opts.Enabled {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	h := l.groups[l.points[point]]
	if h == nil {
		return true
	} // Unmanaged entries are outside eviction's authority.
	if ctx == nil || ctx.Done() == nil || ctx.Err() != nil {
		return false
	}
	d := &semanticDelivery{owner: l, group: h.Group, generation: l.generation}
	h.pins++
	l.stats.ActiveDeliveries++
	d.stop = context.AfterFunc(ctx, func() { d.finish(false) })
	entry.semanticDelivery = d
	return true
}

func (l *semanticLifecycle) snapshot(memo *semanticQueryMemo) *SemanticLifecycleStats {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	stats := l.stats
	stats.Groups, stats.Points = len(l.groups), len(l.points)
	stats.ReadWaiters = len(l.readWaiters)
	l.mu.Unlock()
	if memo != nil {
		memo.mu.Lock()
		stats.MemoHits, stats.MemoMisses, stats.MemoInvalidations = memo.hits, memo.misses, memo.invalidations
		stats.MemoPositiveHits, stats.MemoNegativeHits = memo.positiveHits, memo.negativeHits
		stats.MemoEntries, stats.MemoValueBytes = len(memo.entries), memo.bytes
		memo.mu.Unlock()
	}
	return &stats
}

func (s *semanticCache) clearQueryMemo() {
	if s.queryMemo != nil {
		s.queryMemo.clear()
	}
}

func (s *semanticCache) recoverLifecycle(parent context.Context) {
	l := s.lifecycle
	if l == nil || !l.opts.Enabled {
		return
	}
	l.mu.Lock()
	ready := l.stats.Ready
	l.mu.Unlock()
	if ready {
		return
	}
	if !l.gate.TryLock() {
		return
	}
	defer l.unlockGate()
	budget := max(s.opts.QueryBudget, s.opts.Stage1.IndexRefresh)
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	ctx = context.WithValue(ctx, semanticVectorWarmStopKey{}, s.semanticQuiesceSignal())
	s.clearQueryMemo()
	_ = l.initialize(ctx, s.opts.MaxEntries)
}

func (s *semanticCache) lookupLifecycleDecision(ctx context.Context, in SemanticInput) SemanticLookupResult {
	ctx = s.rpcContext(ctx, false)
	if s.opts.CompleteLookup {
		admittedCtx, release, err := s.acquireCompleteWorkflow(ctx)
		if err != nil {
			s.lookups.Add(1)
			result := s.lookupFailure(ctx, err, "complete_workflow")
			if in.Observer != nil {
				result.Observation = &SemanticObservation{Version: 1}
				gate := "capacity"
				if err != errSemanticDependencyBusy {
					gate = "canceled"
				}
				semanticObserveAdmission(&result.Observation.Admission, ctx, "complete_workflow", gate, time.Now())
			}
			return result
		}
		defer release()
		ctx = admittedCtx
	}
	l := s.lifecycle
	if l == nil {
		return s.lookup(ctx, in)
	}
	// Publication waiting is part of the same synchronous lookup budget. The
	// inner lookup inherits this deadline instead of restarting it after the gate.
	ctx, cancelSyncBudget := bindSyncBudget(ctx, s.opts.lookupSyncBudget())
	defer cancelSyncBudget()
	if budget := s.opts.lookupQueryBudget(); budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	if ctx.Err() != nil {
		return SemanticLookupResult{Reason: "lifecycle_cancelled"}
	}
	capacity := s.opts.Tuning.MaxConcurrentQueries
	if s.opts.CompleteLookup {
		capacity = s.opts.completeWorkflowLimit()
	}
	if !l.lockReadGate(ctx, capacity) {
		return SemanticLookupResult{Reason: "lifecycle_mutation"}
	}
	defer l.gate.RUnlock()
	l.mu.Lock()
	ready := l.stats.Ready
	l.mu.Unlock()
	if l.opts.Enabled && !ready {
		return SemanticLookupResult{Reason: "lifecycle_not_ready"}
	}
	fingerprint, valid := semanticWritebackFingerprint(in)
	// Full diagnostic traces must continue to observe actual dependency work.
	useMemo := s.queryMemo != nil && valid && in.Diagnostic == nil && in.Observer == nil
	var result SemanticLookupResult
	var cached bool
	var generation uint64
	if useMemo {
		generation = s.queryMemo.epoch()
		result, cached = s.queryMemo.get(ctx, fingerprint, time.Now())
	}
	if !cached {
		result = s.lookup(ctx, in)
		if useMemo {
			s.queryMemo.put(ctx, fingerprint, generation, time.Now(), result, s.opts.QueryMemo)
		}
	} else {
		s.lookups.Add(1)
		if result.Hit {
			s.hits.Add(1)
			s.rememberReplay(semanticEntryFrom(in, s.opts.KnowledgeRevision, s.opts.ContextWindowTokens), result.Entry.Value)
		}
	}
	if ctx.Err() != nil || (in.reuseFinalFence != nil && !in.reuseFinalFence()) {
		return SemanticLookupResult{Reason: "lifecycle_final_fence"}
	}
	if result.Hit && !result.Promoted && !l.bindDelivery(in.DeliveryContext, result.sourceID, result.Entry) {
		return SemanticLookupResult{Reason: "delivery_context_unavailable"}
	}
	return result
}

func (s *semanticCache) maintainLifecycle(parent context.Context) {
	l := s.lifecycle
	if l == nil || !l.opts.Enabled {
		return
	}
	admitUntil := time.Now().Add(l.opts.WorkBudget)
	// Do not abort an admitted mutation merely because its scheduling window
	// ended: the server may have committed it despite a client timeout.
	ctx, cancel := context.WithTimeout(parent, l.opts.WorkBudget+s.opts.QueryBudget)
	defer cancel()
	ctx = context.WithValue(ctx, semanticVectorWarmStopKey{}, s.semanticQuiesceSignal())
	l.mu.Lock()
	ready := l.stats.Ready
	l.mu.Unlock()
	if !ready {
		return
	}
	// Heat persistence does not change the candidate set. Keep its I/O outside
	// the query-publication gate, and do not let a failed heat write starve GC.
	s.evictLifecycle(ctx, admitUntil)
	if ctx.Err() == nil && time.Now().Before(admitUntil) && !semanticVectorWarmStopped(ctx) {
		if err := s.flushLifecycleHeat(ctx); err != nil {
			l.mu.Lock()
			l.stats.Errors++
			l.mu.Unlock()
		}
	}
}

func (s *semanticCache) evictLifecycle(ctx context.Context, admitUntil time.Time) {
	l := s.lifecycle
	if !l.gate.TryLock() {
		l.mu.Lock()
		l.stats.MaintenanceBusy++
		l.mu.Unlock()
		return
	}
	defer l.unlockGate()
	if ctx.Err() != nil {
		return
	}
	now := time.Now()
	l.mu.Lock()
	wasCleaning := l.stats.Cleaning
	cycle, cleaning := planSemanticEvictionWaterline(l.groups, now, l.opts, wasCleaning)
	l.stats.Cleaning = cleaning
	if wasCleaning && !cleaning {
		l.stats.LowWatermarkStops++
	}
	l.stats.Cycles++
	l.stats.Eligible, l.stats.Quota = cycle.eligible, cycle.quota
	if cycle.eligible > 0 {
		l.stats.EligibleCycles++
		if l.stats.FirstEligibleMS == 0 {
			l.stats.FirstEligibleMS = now.UnixMilli()
		}
	}
	l.mu.Unlock()
	for ctx.Err() == nil && time.Now().Before(admitUntil) && !semanticVectorWarmStopped(ctx) {
		l.mu.Lock()
		var batch []*semanticHeat
		expired := false
		for _, h := range l.groups {
			if len(batch) >= l.opts.BatchSize {
				break
			}
			if !h.Expires.After(time.Now()) && h.pins == 0 {
				batch = append(batch, h)
				expired = true
			}
		}
		if !expired {
			batch = cycle.batch(l.groups, time.Now(), l.opts)
		}
		var ids []string
		for _, h := range batch {
			ids = append(ids, h.PointIDs...)
		}
		l.mu.Unlock()
		if len(batch) == 0 {
			return
		}
		if !time.Now().Before(admitUntil) || semanticVectorWarmStopped(ctx) {
			return
		}
		// Even an ambiguous failed DELETE invalidates completed decisions.
		s.clearQueryMemo()
		s.reuseGeneration.Add(2)
		err := l.store.deleteLifecycle(ctx, l.opts.Owner, ids)
		s.searchFlights.clear()
		s.clearRepeatMiss()
		if err != nil {
			l.mu.Lock()
			l.stats.Errors++
			l.mu.Unlock()
			return
		}
		s.index.forget(ids)
		s.cacheVectors.forget(ids)
		l.mu.Lock()
		for _, h := range batch {
			for _, id := range h.PointIDs {
				delete(l.points, id)
			}
			delete(l.groups, h.Group)
			if expired {
				l.stats.Expired++
			} else {
				l.stats.Deleted++
				if l.stats.FirstDeleteMS == 0 {
					l.stats.FirstDeleteMS = time.Now().UnixMilli()
				}
				cycle.removed++
			}
		}
		l.mu.Unlock()
	}
}

func (s *semanticCache) flushLifecycleHeat(ctx context.Context) error {
	l := s.lifecycle
	l.mu.Lock()
	generation := l.generation
	var heat []semanticHeat
	for _, h := range l.groups {
		if h.dirty && len(heat) < l.opts.BatchSize {
			copy := *h
			copy.PointIDs = append([]string(nil), h.PointIDs...)
			heat = append(heat, copy)
		}
	}
	l.mu.Unlock()
	if len(heat) == 0 {
		return nil
	}
	if err := l.store.flushLifecycle(ctx, l.opts.Owner, heat); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if generation != l.generation {
		return nil
	}
	l.stats.Flushes++
	for _, saved := range heat {
		if h := l.groups[saved.Group]; h != nil && h.revision == saved.revision {
			h.dirty = false
		}
	}
	return nil
}
