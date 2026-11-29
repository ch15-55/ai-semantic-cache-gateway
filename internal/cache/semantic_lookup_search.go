// 模块边界声明
// 职责 候选检索与 Stage-2 并发、预算和短路缓存。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"errors"
	"time"
)

// search 只在第一阶段给出的候选集内检索（若向量库支持），否则退回全量检索。
//
// 两条路径**都必须**计数：否则「收窄有没有生效」无法验证，而一个静默失效的
// 收窄会让人误以为两阶段已经省下了开销。
func (s *semanticCache) search(ctx context.Context, q semanticEntry, vector []float64, limit int, ids []string) (semanticSearchOutcome, error) {
	return s.searchObserved(ctx, q, vector, limit, ids, nil)
}

func (s *semanticCache) searchObserved(ctx context.Context, q semanticEntry, vector []float64, limit int, ids []string, observation *SemanticDependencyObservation) (found semanticSearchOutcome, resultErr error) {
	started := time.Now()
	defer func() {
		elapsed := time.Since(started)
		s.observeStage("vector", elapsed)
		if observation != nil {
			observation.Caller = SemanticObservedDuration{NS: elapsed.Nanoseconds(), Observed: true}
			semanticObserveStatus(observation, resultErr)
		}
	}()
	if store, ok := s.store.(*qdrantSemanticStore); ok {
		if len(ids) > 0 {
			s.stage.narrowed.Add(1)
		}
		started := time.Now()
		retrying := false
		reset := s.searchFlights.resetEpoch()
		for {
			if s.searchFlights.resetEpoch() != reset {
				return semanticSearchOutcome{}, context.Canceled
			}
			found, err := s.searchFlights.runObserved(ctx, s.opts, store, q, vector, limit, ids, observation, s.vectorSearchAdmission())
			if retrying && observation != nil {
				// Caller wall covers all attempts; worker facts below are unknown
				// for the combined refresh/retry chain rather than the final RPC.
				observation.Mode = "refresh_retry"
				observation.GateWait, observation.SharedWait, observation.Work = SemanticObservedDuration{}, SemanticObservedDuration{}, SemanticObservedDuration{}
				observation.RPCObserved = false
			}
			if !errors.Is(err, errSemanticSearchRefresh) {
				return found, err
			}
			if budget := s.opts.lookupQueryBudgetFor(ctx); !retrying && budget > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, started.Add(budget))
				defer cancel()
				retrying = true
			}
			if err := ctx.Err(); err != nil {
				return semanticSearchOutcome{}, err
			}
			// Metadata changed: fetch again with a current candidate plan rather
			// than publishing the old snapshot or extending the query budget.
			if s.index != nil && s.opts.Stage1.stage1Enabled() && !s.opts.Stage1.FenceOnly {
				plan := s.index.plan(q)
				if plan.Verdict == stage1DefiniteMiss {
					return semanticSearchOutcome{}, nil
				}
				ids = plan.CandidateIDs
			}
		}
	}
	if store, ok := s.store.(*redisSemanticStore); ok {
		if observation != nil {
			observation.Mode = "direct"
		}
		ctx, worker := semanticObserveWork(ctx, observation != nil)
		defer semanticCopyWork(observation, worker, nil)
		release, err := acquireSemanticDependency(ctx, []semanticDependencyAdmission{s.vectorSearchAdmission()})
		if err != nil {
			return semanticSearchOutcome{}, err
		}
		defer release()
		if worker != nil {
			started := time.Now()
			defer func() { worker.phase.Work = semanticObservedSince(started) }()
		}
		if len(ids) > 0 {
			s.stage.narrowed.Add(1)
		}
		return store.SearchWithin(ctx, q, vector, limit, ids)
	}
	if len(ids) > 0 {
		if narrower, ok := s.store.(semanticNarrower); ok {
			s.stage.narrowed.Add(1)
			return narrower.SearchWithin(ctx, q, vector, limit, ids)
		}
		s.stage.unnarrowed.Add(1)
	}
	return s.store.Search(ctx, q, vector, limit)
}

// admitStage2 是第二阶段的准入。返回 ok=false 表示本次不发起 L3 查询。
//
// 三条拒绝路径都**不是**「判定为非命中」，而是「没有执行」——它们各自有独立
// 计数器，且都是潜在的漏召回来源，必须能被单独看见。
func (s *semanticCache) admitStage2(parent context.Context) (func(), bool) {
	return s.admitStage2Observed(parent, nil)
}

func (s *semanticCache) admitStage2Observed(parent context.Context, observation *SemanticAdmissionObservation) (func(), bool) {
	if !s.stage2AllowedObserved(parent, observation) {
		return nil, false
	}
	return s.acquireStage2SlotObserved(parent, true, s.sem, s.opts.Tuning.AcquireTimeout, observation, s.opts.CompleteLookup)
}

func (s *semanticCache) stage2AllowedObserved(parent context.Context, observation *SemanticAdmissionObservation) bool {
	now := time.Now()
	if !s.breaker.allow(now, s.opts.Tuning.Breaker) {
		s.skips.breakerOpen.Add(1)
		semanticObserveAdmission(observation, parent, "entry", "breaker_open", now)
		return false
	}
	if s.opts.Tuning.MinStage2Budget > 0 {
		if dl, ok := parent.Deadline(); ok && time.Until(dl) < s.opts.Tuning.MinStage2Budget {
			s.skips.budget.Add(1)
			semanticObserveAdmission(observation, parent, "entry", "min_budget", now)
			return false
		}
	}
	return true
}

func (s *semanticCache) acquireStage2(parent context.Context, countBusy bool) (func(), bool) {
	return s.acquireStage2Slot(parent, countBusy, s.sem, s.opts.Tuning.AcquireTimeout)
}

func (s *semanticCache) acquireStage2Slot(parent context.Context, countBusy bool, slots chan struct{}, wait time.Duration) (func(), bool) {
	return s.acquireStage2SlotObserved(parent, countBusy, slots, wait, nil)
}

func (s *semanticCache) acquireStage2SlotObserved(parent context.Context, countBusy bool, slots chan struct{}, wait time.Duration, observation *SemanticAdmissionObservation, untilCancel ...bool) (func(), bool) {
	var observedStart time.Time
	if observation != nil {
		observedStart = time.Now()
	}
	if parent.Err() != nil {
		s.skips.budget.Add(1)
		semanticObserveAdmission(observation, parent, "query_pool", semanticObservedContext(parent), observedStart)
		return nil, false
	}
	release := func() {
		s.recordStage2Activity()
		<-slots
	}
	select {
	case slots <- struct{}{}:
		s.recordStage2Activity()
		release = semanticObservedContextSlotRelease(parent, release)
		semanticObserveAdmission(observation, parent, "query_pool", "acquired", observedStart)
		return release, true
	default:
	}
	// An already admitted complete lookup may wait for its bounded vector
	// worker without a new performance deadline. Its parent still cancels it.
	var expired <-chan time.Time
	var shutdown <-chan struct{}
	if len(untilCancel) == 0 || !untilCancel[0] {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		expired = timer.C
	} else {
		shutdown = s.semanticQuiesceSignal()
	}
	select {
	case slots <- struct{}{}:
		s.recordStage2Activity()
		release = semanticObservedContextSlotRelease(parent, release)
		semanticObserveAdmission(observation, parent, "query_pool", "acquired", observedStart)
		return release, true
	case <-expired:
		if countBusy {
			s.skips.busy.Add(1)
		}
		semanticObserveAdmission(observation, parent, "query_pool", "acquire_timeout", observedStart)
		return nil, false
	case <-parent.Done():
		s.skips.budget.Add(1)
		semanticObserveAdmission(observation, parent, "query_pool", semanticObservedContext(parent), observedStart)
		return nil, false
	case <-shutdown:
		semanticObserveAdmission(observation, parent, "query_pool", "shutdown", observedStart)
		return nil, false
	}
}

// repeatMissHit 是「同一围栏 + 同一问题刚判过不命中」的负缓存。默认关闭
// （Stage1Options.RepeatMissTTL = 0）。任何一次成功写入都会整体清空它——
// 那正是它可能漏掉新命中的时刻，清空是正确性上的保守选择。
func (s *semanticCache) repeatMissHit(q semanticEntry) bool {
	if s == nil || s.opts.Stage1.RepeatMissTTL <= 0 {
		return false
	}
	key := semanticQuestionKey(q)
	s.repeatMu.Lock()
	defer s.repeatMu.Unlock()
	entry, ok := s.repeatUntil[key]
	if !ok {
		return false
	}
	if time.Now().After(entry.until) {
		delete(s.repeatUntil, key)
		return false
	}
	return true
}

func (s *semanticCache) rememberRepeatMiss(q semanticEntry) {
	if s == nil || s.opts.Stage1.RepeatMissTTL <= 0 {
		return
	}
	key := semanticQuestionKey(q)
	s.repeatMu.Lock()
	defer s.repeatMu.Unlock()
	if s.repeatUntil == nil || len(s.repeatUntil) >= s.opts.Stage1.RepeatMissCapacity {
		s.repeatUntil = make(map[string]semanticRepeatMiss, s.opts.Stage1.RepeatMissCapacity)
	}
	s.repeatUntil[key] = semanticRepeatMiss{until: time.Now().Add(s.opts.Stage1.RepeatMissTTL), tags: q.tagRefs, fence: q.ExtraScope}
}

func (s *semanticCache) rememberReplay(q semanticEntry, value []byte) {
	if s == nil || s.drift == nil {
		return
	}
	s.drift.observe(semanticQuestionKey(q), answerDigest(value), true)
}

// clearRepeatMiss 在**任何**新条目写进向量库后调用。
func (s *semanticCache) clearRepeatMiss() {
	if s == nil || s.opts.Stage1.RepeatMissTTL <= 0 {
		return
	}
	s.repeatMu.Lock()
	clear(s.repeatUntil)
	s.repeatMu.Unlock()
}
