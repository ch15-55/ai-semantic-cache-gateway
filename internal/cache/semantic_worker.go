// 模块边界声明
// 职责 画像队列、预热、探活、排空及状态重置。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"
)

func (s *semanticCache) semanticQuiesceSignal() <-chan struct{} {
	s.quiesceMu.Lock()
	defer s.quiesceMu.Unlock()
	if s.quiesceCh == nil {
		s.quiesceCh = make(chan struct{})
	}
	return s.quiesceCh
}

func (s *semanticCache) requestShutdownSignal(drain bool) SemanticQuiesceSnapshot {
	s.cancelCompleteWorkflows(true)
	if s.reuseShadow != nil {
		s.reuseShadow.close()
	}
	s.quiesceMu.Lock()
	defer s.quiesceMu.Unlock()
	if s.quiesceCh == nil {
		s.quiesceCh = make(chan struct{})
	}
	if !s.quiescing && !s.draining {
		close(s.quiesceCh)
	}
	if drain {
		s.draining = true
	} else {
		s.quiescing = true
	}
	queued := len(s.queue)
	if drain {
		queued = s.pendingProfiles
	}
	return SemanticQuiesceSnapshot{QueuedTasks: queued, ActiveWork: s.activeWork, ProfileFailures: s.profileFailures.Load()}
}

func (s *semanticCache) requestSemanticQuiesce() SemanticQuiesceSnapshot {
	return s.requestShutdownSignal(false)
}

func (s *semanticCache) requestSemanticDrain() SemanticQuiesceSnapshot {
	return s.requestShutdownSignal(true)
}

func (s *semanticCache) isDraining() bool {
	s.quiesceMu.Lock()
	defer s.quiesceMu.Unlock()
	return s.draining && !s.quiescing
}

func (s *semanticCache) trackPoppedPending(delta int) {
	s.quiesceMu.Lock()
	s.poppedPending += delta
	s.quiesceMu.Unlock()
}

func (s *semanticCache) beginSemanticProfileWork(forDrain bool) bool {
	return s.beginSemanticProfileBatchWork(forDrain, 1)
}

func (s *semanticCache) beginSemanticProfileBatchWork(forDrain bool, count int) bool {
	s.quiesceMu.Lock()
	defer s.quiesceMu.Unlock()
	if s.quiescing {
		return false
	}
	if s.draining && !forDrain {
		return false
	}
	s.poppedPending = max(0, s.poppedPending-count)
	s.pendingProfiles = max(0, s.pendingProfiles-count)
	s.activeWork++
	return true
}

func (s *semanticCache) beginSemanticWork() bool {
	s.quiesceMu.Lock()
	defer s.quiesceMu.Unlock()
	if s.quiescing || s.draining {
		return false
	}
	s.activeWork++
	return true
}

func (s *semanticCache) endSemanticWork() {
	s.quiesceMu.Lock()
	s.activeWork--
	s.quiesceMu.Unlock()
}

func (s *semanticCache) doSemanticWork(work func()) bool {
	if !s.beginSemanticWork() {
		return false
	}
	defer s.endSemanticWork()
	work()
	return true
}

func (s *semanticCache) drainQueuedProfiles(ctx context.Context) {
	for {
		if ctx.Err() != nil || !s.isDraining() {
			return
		}
		select {
		case task := <-s.queue:
			if s.profileLookupIdle != nil {
				s.runProfileBatch(ctx, task, true)
				continue
			}
			s.forgetPendingProfile(task)
			s.trackPoppedPending(1)
			release, ok := s.acquireProfileWorkForDrain(ctx, task.in.Observer != nil)
			if !ok {
				return
			}
			func() {
				defer release()
				s.profile(ctx, task)
			}()
		default:
			return
		}
	}
}

func (s *semanticCache) runWorker(ctx context.Context) {
	if s == nil {
		return
	}
	ctx = s.rpcContext(ctx, true)
	defer s.searchFlights.clear()
	if s.lifecycle != nil && s.opts.Eviction.Enabled {
		budget := max(s.opts.Stage1.IndexRefresh, s.opts.QueryBudget)
		loadCtx, cancel := context.WithTimeout(ctx, budget)
		loadCtx = context.WithValue(loadCtx, semanticVectorWarmStopKey{}, s.semanticQuiesceSignal())
		_ = s.doSemanticWork(func() { _ = s.lifecycle.initialize(loadCtx, s.opts.MaxEntries) })
		cancel()
	}
	quiesce := s.semanticQuiesceSignal()
	// 启动期把已有条目的元数据载入第一阶段索引。它是一次性的网络调用（Qdrant
	// scroll / 内存遍历），**不是每请求**；失败不致命：索引保持未就绪，第一阶段
	// 会持续升级到第二阶段，行为与改造前一致。
	if !s.doSemanticWork(func() { s.refreshIndexes(ctx) }) {
		if s.isDraining() {
			s.drainQueuedProfiles(ctx)
		}
		return
	}
	refreshEvery := s.opts.Stage1.IndexRefresh / 2
	if refreshEvery <= 0 {
		refreshEvery = s.opts.Stage1.IndexRefresh
	}
	refresh := time.NewTicker(refreshEvery)
	defer refresh.Stop()
	var maintenance <-chan time.Time
	if s.opts.Eviction.Enabled {
		ticker := time.NewTicker(s.opts.Eviction.Interval)
		defer ticker.Stop()
		maintenance = ticker.C
	}
	var pendingSince time.Time
	for {
		select {
		case <-quiesce:
			if s.isDraining() {
				s.drainQueuedProfiles(ctx)
			}
			return
		default:
		}
		select {
		case <-ctx.Done():
			return
		case <-quiesce:
			if s.isDraining() {
				s.drainQueuedProfiles(ctx)
			}
			return
		case <-maintenance:
			if !s.doSemanticWork(func() { s.maintainLifecycle(ctx) }) {
				if s.isDraining() {
					s.drainQueuedProfiles(ctx)
				}
				return
			}
		case task := <-s.queue:
			if s.profileLookupIdle != nil {
				s.runProfileBatch(ctx, task, false)
				continue
			}
			s.forgetPendingProfile(task)
			s.trackPoppedPending(1)
			if pendingSince.IsZero() {
				pendingSince = time.Now()
			}
			release, ok := s.acquireProfileWorkObservedSince(ctx, task.in.Observer != nil, pendingSince, refresh.C)
			if !ok {
				return
			}
			func() {
				defer release()
				s.profile(ctx, task)
			}()
			if len(s.queue) == 0 {
				pendingSince = time.Time{}
			}
		case <-refresh.C:
			// 刷新与 profile 共用同一个 worker：不额外派生 goroutine（与
			// RunJanitor 的既有风格一致）。代价是刷新期间 profile 会被推迟，
			// 队列满时按既有语义丢弃——`dropped` 计数会如实反映这一点。
			if !s.doSemanticWork(func() { s.recoverLifecycle(ctx); s.refreshIndexes(ctx) }) {
				if s.isDraining() {
					s.drainQueuedProfiles(ctx)
				}
				return
			}
		}
	}
}

// warmIndex 重建第一阶段索引。失败时**不**把索引标成就绪。
func (s *semanticCache) warmIndex(parent context.Context) {
	if s == nil || s.index == nil || !s.opts.Stage1.stage1Enabled() || s.opts.Stage1.FenceOnly {
		return
	}
	loader, ok := s.store.(semanticLoader)
	if !ok {
		return
	}
	// A complete background snapshot has the index freshness window as its
	// budget. The per-request query budget cannot load a growing collection.
	budget := s.opts.Stage1.IndexRefresh
	if budget <= 0 {
		budget = s.opts.QueryBudget
	}
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	generation := s.index.epoch()
	entries, err := loader.Load(ctx, s.opts.Stage1.IndexMaxEntries)
	if err != nil {
		s.failures.Add(1)
		return
	}
	// The loader's deadline bounds metadata I/O. Preserve the original CPU
	// build's owned lifetime; shutdown/quiesce/Reset still stop publication.
	if !s.index.loadContextGeneration(parent, entries, s.semanticQuiesceSignal(), generation) {
		return
	}
	s.searchFlights.refreshIndex(s.opts.GracefulIndexSearchRefresh)
	select {
	case <-s.semanticQuiesceSignal():
		return
	default:
	}
	if !s.cacheVectors.covers(parent, entries, s.semanticQuiesceSignal()) {
		s.warmCacheVectors(parent)
	}
}

// probe verifies the exact dependency contracts required by L3 before the
// gateway starts accepting traffic.  Runtime dependency failures still fail
// open, but an unreachable or incompatible deployment must not be declared
// healthy merely because failure-open hides it.
func (s *semanticCache) probe(parent context.Context) error {
	if s == nil {
		return nil
	}
	embedding, reranker := s.opts.Embedding, s.opts.Reranker
	budget := embedding.Timeout + reranker.Timeout + s.opts.QueryBudget
	if s.opts.StartupProbe > 0 {
		budget = s.opts.StartupProbe
		embedding.Timeout = budget
		reranker.Timeout = budget
	}
	ctx, cancel := context.WithTimeout(parent, budget)
	defer cancel()
	vector, err := embed(ctx, embedding, "routecache readiness probe")
	if err != nil || len(vector) == 0 {
		return errors.New("L3 embedding readiness probe failed")
	}
	if limit := embedding.MaxProbeLatency; limit > 0 {
		started := time.Now()
		_, err := embed(ctx, embedding, "routecache timed embedding probe")
		if err := checkSemanticProbeLatency("embedding", time.Since(started), limit, err); err != nil {
			return err
		}
	}
	if err := s.store.Probe(ctx, vector); err != nil {
		return errors.New("L3 vector store readiness probe failed")
	}
	candidates := []semanticCandidate{{entry: semanticEntry{Question: "routecache readiness probe", Evidence: "gateway semantic cache readiness"}}}
	if reranker.MaxConcurrentDocuments > 0 || reranker.MaxProbeLatency > 0 {
		// Exercise the production batch shape before the server becomes ready.
		for i := 1; i < s.opts.RerankCandidates; i++ {
			candidates = append(candidates, semanticCandidate{entry: semanticEntry{
				Question: "routecache readiness probe", Evidence: "synthetic candidate " + strconv.Itoa(i),
			}})
		}
	}
	if err := rerank(ctx, reranker, "routecache readiness probe", candidates); err != nil {
		return errors.New("L3 reranker readiness probe failed")
	}
	if limit := reranker.MaxProbeLatency; limit > 0 {
		name := fmt.Sprintf("reranker (%d candidates)", len(candidates))
		started := time.Now()
		err := rerank(ctx, reranker, "routecache timed reranker probe", candidates)
		if err := checkSemanticProbeLatency(name, time.Since(started), limit, err); err != nil {
			return err
		}
		if n := min(reranker.MaxConcurrentDocuments, 8); n > 4 {
			// Each concurrent call owns its writable score slice.
			if limit <= time.Duration(math.MaxInt64)/2 {
				limit *= 2
			}
			limit = max(limit, 120*time.Millisecond)
			errs := make(chan error, n)
			name := fmt.Sprintf("reranker (%d concurrent requests, %d candidates each)", n, len(candidates))
			for i := range n {
				go func() {
					batch := append([]semanticCandidate(nil), candidates...)
					query := fmt.Sprintf("routecache concurrent reranker probe %d", i)
					started := time.Now()
					err := rerank(ctx, reranker, query, batch)
					errs <- checkSemanticProbeLatency(name, time.Since(started), limit, err)
				}()
			}
			var failure error
			for range n {
				if err := <-errs; err != nil && failure == nil {
					failure = err
				}
			}
			return failure
		}
	}
	return nil
}

func checkSemanticProbeLatency(name string, elapsed, limit time.Duration, err error) error {
	if err != nil {
		return fmt.Errorf("L3 %s latency probe failed after %.2f ms (limit %.2f ms): %w",
			name, float64(elapsed)/float64(time.Millisecond), float64(limit)/float64(time.Millisecond), err)
	}
	if elapsed > limit {
		return fmt.Errorf("L3 %s latency probe took %.2f ms (limit %.2f ms); verify GPU/PPU placement, possible CPU fallback",
			name, float64(elapsed)/float64(time.Millisecond), float64(limit)/float64(time.Millisecond))
	}
	return nil
}

func (s *semanticCache) observeLatency(d time.Duration) {
	if s == nil {
		return
	}
	s.latencyMu.Lock()
	defer s.latencyMu.Unlock()
	observeRing(&s.latencyMS, &s.latencyNext, d.Milliseconds())
}

func (s *semanticCache) reset() {
	if s == nil {
		return
	}
	resume := s.cancelCompleteWorkflows(false)
	defer resume()
	s.profileGate.Lock()
	defer s.profileGate.Unlock()
	if s.lifecycle != nil {
		s.lifecycle.gate.Lock()
		defer s.lifecycle.unlockGate()
		s.profileGeneration.Add(1)
		s.lifecycle.mu.Lock()
		s.lifecycle.generation++
		s.lifecycle.groups = make(map[string]*semanticHeat)
		s.lifecycle.points = make(map[string]string)
		s.lifecycle.stats = SemanticLifecycleStats{Ready: true}
		s.lifecycle.mu.Unlock()
	} else {
		s.profileGeneration.Add(1)
	}
	s.clearQueryMemo()
	s.reuseGeneration.Add(1)
	defer s.reuseGeneration.Add(1)
	s.searchFlights.clear()
	s.slotObservations.current.Store(nil)
	s.store.Reset()
	s.lookups.Store(0)
	s.hits.Store(0)
	s.shadows.Store(0)
	s.wouldHits.Store(0)
	s.stores.Store(0)
	s.dropped.Store(0)
	s.coalescedProfiles.Store(0)
	s.failures.Store(0)
	s.timeouts.Store(0)
	for i := range s.rejections {
		s.rejections[i].Store(0)
	}
	s.latencyMu.Lock()
	s.latencyMS = nil
	s.latencyNext = 0
	s.latencyMu.Unlock()
	s.embedMu.Lock()
	s.profileMemoStats.resetInvalidations.Add(int64(len(s.embedMemo)))
	s.embedMemo = make(map[string][]float64)
	s.embedOrder = nil
	s.embedMu.Unlock()

	// 两阶段改造新增的状态必须一起清空，否则「重置后重跑」的实验里
	// 第一轮的索引/负缓存/熔断状态会污染第二轮，而实验的全部意义就是
	// 每轮从同一状态开始（见 Orchestrator.Reset 的理由）。
	s.rerankMemo.clear()
	s.embeddingFlights.clear()
	s.cacheVectors.clear()
	s.stage2LastActivity.Store(0)
	s.index.reset()
	s.breaker.reset()
	s.rerankBreaker.reset()
	s.drift.reset()
	s.skips.budget.Store(0)
	s.skips.busy.Store(0)
	s.skips.breakerOpen.Store(0)
	s.skips.rerankBreakerOpen.Store(0)
	s.skips.rerankPreRPCBudget.Store(0)
	s.skips.shadowUnsampled.Store(0)
	s.skips.repeatMiss.Store(0)
	s.stage.definiteMiss.Store(0)
	s.stage.indexCold.Store(0)
	s.stage.tooBroad.Store(0)
	s.stage.localBudget.Store(0)
	s.stage.stage2Runs.Store(0)
	s.stage.narrowed.Store(0)
	s.stage.unnarrowed.Store(0)
	s.stage.speculationStarted.Store(0)
	s.stage.speculationReused.Store(0)
	s.stage.speculationDiscarded.Store(0)
	s.stage.mu.Lock()
	s.stage.stage1US = nil
	s.stage.embedMS = nil
	s.stage.vectorMS = nil
	s.stage.rerankMS = nil
	s.stage.stage1Next, s.stage.embedNext, s.stage.vectorNext, s.stage.rerankNext = 0, 0, 0, 0
	s.stage.mu.Unlock()
	s.falsePositives.Store(0)
	s.answerDrift.Store(0)
	s.fpMu.Lock()
	s.fpSamples = s.fpSamples[:0]
	s.fpMu.Unlock()
	s.clearRepeatMiss()
}

func (s *semanticCache) latencyP95MS() int64 {
	if s == nil {
		return 0
	}
	s.latencyMu.Lock()
	defer s.latencyMu.Unlock()
	if len(s.latencyMS) == 0 {
		return 0
	}
	values := append([]int64(nil), s.latencyMS...)
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	return values[(len(values)*95+99)/100-1]
}
