// 模块边界声明
// 职责 画像审批、异步写回、去重与漂移检测。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

// Immutable, request-local proof issued only by the final public lookup path.
// It is not a cache-key blacklist and is independent of optional diagnostics.
type semanticAmbiguousWriteback struct {
	owner  *semanticCache
	input  [sha256.Size]byte
	reason string
}

func semanticWritebackFingerprint(in SemanticInput) ([sha256.Size]byte, bool) {
	raw, err := json.Marshal(struct {
		TenantID, Model, ModelRevision string
		NormalizedMessages             []byte
		Parameters                     GenerationParams
		Extra                          map[string]string
	}{in.TenantID, in.Model, in.ModelRevision, in.NormalizedMessages, in.Parameters, in.Extra})
	if err != nil {
		return [sha256.Size]byte{}, false
	}
	return sha256.Sum256(raw), true
}

func semanticAmbiguousMiss(result SemanticLookupResult) bool {
	if result.Hit || result.Shadow || result.Promoted {
		return false
	}
	switch result.Reason {
	case "timeout":
		return result.TimedOut
	case "dependency_error":
		return result.Failed
	case "reranker_breaker_open", "stage2_admission_rejected":
		return true
	default:
		return !result.Failed && !result.TimedOut && (result.Reason == "low_margin" || result.closeNeighborMiss)
	}
}

func (s *semanticCache) bindAmbiguousWriteback(in SemanticInput, result SemanticLookupResult) SemanticLookupResult {
	if !s.opts.SuppressAmbiguousWriteback || s.opts.Mode != "enforce" || !semanticAmbiguousMiss(result) {
		return result
	}
	if fingerprint, ok := semanticWritebackFingerprint(in); ok {
		result.ambiguousWriteback = &semanticAmbiguousWriteback{owner: s, input: fingerprint, reason: result.Reason}
	}
	return result
}

func (s *semanticCache) suppressAmbiguousWriteback(in SemanticInput, decisions []SemanticLookupResult) bool {
	if !s.opts.SuppressAmbiguousWriteback || s.opts.Mode != "enforce" || len(decisions) != 1 {
		return false
	}
	result := decisions[0]
	bound := result.ambiguousWriteback
	if bound == nil || bound.owner != s || bound.reason != result.Reason || !semanticAmbiguousMiss(result) {
		return false
	}
	fingerprint, ok := semanticWritebackFingerprint(in)
	return ok && fingerprint == bound.input
}

func (s *semanticCache) enqueue(in SemanticInput, value []byte, contentType string, decisions ...SemanticLookupResult) {
	s.enqueueAnswer(in, Entry{Value: value, ContentType: contentType}, decisions...)
}

func (s *semanticCache) enqueueAnswer(in SemanticInput, answer Entry, decisions ...SemanticLookupResult) {
	value, contentType := answer.Value, answer.ContentType
	if s == nil || len(value) == 0 || s.semanticRequestRejection(in) != "" || s.opts.strictCompletion && !completeStopAnswer(value) {
		return
	}
	if s.opts.AnswerGuard.Enabled {
		q := s.entryFrom(in, s.opts.AnswerGuard.Enabled)
		e := q
		e.Value, e.ContentType = value, contentType
		if !s.guardAnswer(q, e, true).Allowed {
			return
		}
	}
	// Delivery reservations belong to HTTP replay, never to queued learning.
	in.DeliveryContext = nil
	if in.Observer == nil && len(decisions) == 1 && decisions[0].Observation != nil {
		// Retain only the opt-in witness, never the returned snapshot itself.
		in.Observer = &SemanticObserver{}
	}
	evidence := s.profileEnqueueEvidence(in, value)
	// 回源答案与「先前回放给同一问题的答案」比对。**必须放在非阻塞入队之前**：
	// 队列满时会把这次 profile 丢掉（见下），若比对放在 profile 里，丢包就等于
	// 丢掉一次 self-check，而队列满恰恰是流量高峰——最需要这个信号的时候没有它。
	s.checkAnswerDrift(in, value)
	suppress := s.suppressAmbiguousWriteback(in, decisions)
	generation := s.profileGeneration.Load()
	var pendingKey [sha256.Size]byte
	var pendingKeyOK bool
	if s.opts.CoalesceProfiles && !suppress {
		pendingKey, pendingKeyOK = semanticPendingProfileKey(in, value, contentType, generation)
	}
	accepted := false
	suppressed := false
	coalesced := false
	s.quiesceMu.Lock()
	if !s.quiescing && !s.draining {
		if suppress {
			suppressed = true
		} else {
			task := semanticTask{in: in, contentType: contentType, origin: answer.Origin, generation: s.profileGeneration.Load()}
			if pendingKeyOK && generation == task.generation {
				if latest := s.latestPendingProfile; latest != nil && latest.key == pendingKey && s.pendingProfileKeys[pendingKey] == latest {
					coalesced = true
					s.coalescedProfiles.Add(1)
				} else {
					task.pending = &semanticPendingProfile{key: pendingKey}
				}
			}
			if !coalesced {
				task.value = append([]byte(nil), value...)
				select {
				case s.queue <- task:
					s.pendingProfiles++
					accepted = true
					s.latestPendingProfile = task.pending
					if task.pending != nil {
						if s.pendingProfileKeys == nil {
							s.pendingProfileKeys = make(map[[sha256.Size]byte]*semanticPendingProfile)
						}
						s.pendingProfileKeys[pendingKey] = task.pending
					}
				default:
				}
			}
		}
	}
	s.quiesceMu.Unlock()
	if !accepted && !suppressed && !coalesced {
		s.dropped.Add(1)
	}
	if suppressed && evidence != nil {
		evidence["suppressed"] = true
		evidence["reason"] = "ambiguous_writeback_suppressed"
	}
	if coalesced && evidence != nil {
		evidence["coalesced"] = true
		evidence["reason"] = "identical_profile_pending"
	}
	recordSemanticProfileEnqueue(in.Diagnostic, evidence, accepted)
}

// checkAnswerDrift 在回源答案上做一次自证一致性比对。开销是一次 SHA-256（只截前
// 16 位十六进制）与一次 map 操作，且只发生在**未命中之后的回源路径**上。
func (s *semanticCache) checkAnswerDrift(in SemanticInput, value []byte) {
	if s == nil || s.drift == nil {
		return
	}
	q, _, _ := s.entryBaseFrom(in, s.opts.AnswerGuard.Enabled)
	if q.Question == "" {
		return
	}
	digest := answerDigest(value)
	if drifted, replayDigest := s.drift.observe(semanticQuestionKey(q), digest, false); drifted {
		s.falsePositives.Add(1)
		s.answerDrift.Add(1)
		s.recordFalsePositive(q, replayDigest, digest, 0, 0)
	}
}

// recordFalsePositive 落一条**脱敏**样本（只有哈希与分数）。容量满时丢弃最旧的
// 一条：留档的目的是让复核有据可查，不是无限留痕。
func (s *semanticCache) recordFalsePositive(q semanticEntry, replayDigest, originDigest string, score, margin float64) {
	if s == nil {
		return
	}
	sample := SemanticSample{
		FenceScope:    ShortHash(semanticFenceKey(q), 16),
		QuestionScope: ShortHash(q.Question, 16),
		ReplayDigest:  replayDigest,
		OriginDigest:  originDigest,
		Score:         score,
		Margin:        margin,
		AtUnixMS:      time.Now().UnixMilli(),
	}
	s.fpMu.Lock()
	defer s.fpMu.Unlock()
	if len(s.fpSamples) >= s.opts.Tuning.FPSampleCapacity && len(s.fpSamples) > 0 {
		s.fpSamples = s.fpSamples[1:]
	}
	s.fpSamples = append(s.fpSamples, sample)
}

// semanticQuestionKey 是「同一围栏 + 同一问题」的比对键。
func semanticQuestionKey(q semanticEntry) string {
	return semanticFenceKey(q) + "\x00" + q.Question
}

type semanticPreparedProfile struct {
	task                                                       semanticTask
	base                                                       semanticEntry
	entries                                                    []semanticEntry
	vectorGeneration, embeddingGeneration, lifecycleGeneration uint64
}

func (s *semanticCache) prepareProfile(parent context.Context, task semanticTask) (semanticPreparedProfile, bool) {
	if task.generation != s.profileGeneration.Load() {
		s.dropped.Add(1)
		return semanticPreparedProfile{}, false
	}
	if parent.Err() != nil {
		return semanticPreparedProfile{}, false
	}
	vectorGeneration := s.cacheVectors.epoch()
	embeddingGeneration := s.embeddingFlights.epoch()
	base := s.entryFrom(task.in, s.opts.AnswerGuard.Enabled)
	var entries []semanticEntry
	var lifecycleGeneration uint64
	if s.lifecycle != nil {
		s.lifecycle.mu.Lock()
		lifecycleGeneration = s.lifecycle.generation
		s.lifecycle.mu.Unlock()
	}
	if s.lifecycle != nil && s.opts.Eviction.Enabled {
		fingerprint, ok := semanticWritebackFingerprint(task.in)
		if !ok {
			s.dropped.Add(1)
			return semanticPreparedProfile{}, false
		}
		base.LifecycleOwner = s.opts.Eviction.Owner
		base.LifecycleGroup = hex.EncodeToString(fingerprint[:])
		entries = semanticProfileEntries(base, s.opts.ChunkTokens, s.opts.ChunkOverlapTokens)
		if !s.profileLifecycleAllows(base, entries) {
			s.dropped.Add(1)
			return semanticPreparedProfile{}, false
		}
	}
	if base.Question == "" {
		s.dropped.Add(1)
		return semanticPreparedProfile{}, false
	}
	return semanticPreparedProfile{task: task, base: base, entries: entries, vectorGeneration: vectorGeneration,
		embeddingGeneration: embeddingGeneration, lifecycleGeneration: lifecycleGeneration}, true
}

func (s *semanticCache) profileLifecycleAllows(base semanticEntry, entries []semanticEntry) bool {
	ids := make([]string, len(entries))
	for i, entry := range entries {
		ids[i] = semanticID(entry)
	}
	return s.lifecycle.allowProfile(base.LifecycleGroup, ids)
}

func (s *semanticCache) profile(parent context.Context, task semanticTask) {
	prepared, ok := s.prepareProfile(parent, task)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(parent, s.profileEmbeddingService().Timeout)
	defer cancel()
	vector, err := s.embedQuestion(ctx, prepared.base)
	s.finishProfile(parent, prepared, vector, err)
}

func (s *semanticCache) finishProfile(parent context.Context, prepared semanticPreparedProfile, v []float64, err error) {
	if errors.Is(err, errSemanticProfileEmbeddingDeferred) {
		s.dropped.Add(1)
		return
	}
	if err != nil || len(v) == 0 {
		s.failures.Add(1)
		s.profileFailures.Add(1)
		return
	}
	task, base, entries := prepared.task, prepared.base, prepared.entries
	s.embeddingFlights.remember(parent, s.opts, base, v, prepared.embeddingGeneration)
	if entries == nil {
		entries = semanticProfileEntries(base, s.opts.ChunkTokens, s.opts.ChunkOverlapTokens)
	}
	for _, e := range entries {
		if parent.Err() != nil {
			return
		}
		e.Vector = append([]float64(nil), v...)
		e.Value, e.ContentType, e.Origin = task.value, task.contentType, task.origin
		e.StoredAt = time.Now()
		e.ExpiresAt = e.StoredAt.Add(s.opts.TTL)
		e.ID = semanticID(e)
		writeCtx, writeCancel := context.WithTimeout(parent, s.opts.QueryBudget)
		s.profileGate.Lock()
		if task.generation != s.profileGeneration.Load() {
			s.profileGate.Unlock()
			writeCancel()
			s.dropped.Add(1)
			return
		}
		if s.lifecycle != nil {
			s.lifecycle.gate.Lock()
			{
				s.lifecycle.mu.Lock()
				current := prepared.lifecycleGeneration == s.lifecycle.generation
				s.lifecycle.mu.Unlock()
				if !current || task.generation != s.profileGeneration.Load() {
					s.lifecycle.unlockGate()
					s.profileGate.Unlock()
					writeCancel()
					s.dropped.Add(1)
					return
				}
			}
		}
		s.clearProfileQueryMemo(task.in.tags)
		if s.lifecycle != nil {
			s.reuseGeneration.Add(2)
		}
		err := s.putProfile(writeCtx, e, task.in.tags)
		writeCancel()
		if err == nil && s.lifecycle != nil {
			s.lifecycle.published(e)
		}
		if err != nil && s.lifecycle != nil && s.opts.Eviction.Enabled {
			s.lifecycle.mu.Lock()
			s.lifecycle.stats.Ready = false
			s.lifecycle.stats.Errors++
			s.lifecycle.mu.Unlock()
		}
		s.clearProfileQueryMemo(task.in.tags)
		if s.lifecycle != nil {
			s.lifecycle.unlockGate()
		}
		if err == nil && task.in.tags != nil {
			s.publishProfileIndex(e, prepared.vectorGeneration)
			s.clearProfileRepeatMiss(e)
		}
		s.profileGate.Unlock()
		if err != nil {
			if errors.Is(err, errTagStale) {
				s.dropped.Add(1)
				continue
			}
			s.failures.Add(1)
			s.profileFailures.Add(1)
			continue
		}
		s.stores.Add(1)
		// 写进向量库的条目必须同时进本地索引：本进程写的一定在索引里，
		// 第一阶段才敢对「没有候选」下结论。
		if task.in.tags == nil {
			s.publishProfileIndex(e, prepared.vectorGeneration)
			s.clearRepeatMiss()
		}
		s.searchFlights.refreshProfileEntry(s.opts.GracefulProfileSearchRefresh, e)
		// The profile worker already owns a dependency slot. Prime exact model
		// scores for a recognized, context-free summary while it is off the
		// request path; lookup must still fetch the real entry and pass all gates.
		if _, summary := semanticSummaryRequest(base.Question); s.rerankSlots == nil && summary && base.Evidence == "" && base.Session == "" {
			rankCtx, rankCancel := context.WithTimeout(parent, min(s.opts.QueryBudget, s.opts.Reranker.Timeout))
			var admission semanticDependencyAdmission
			if s.rerankSem != nil {
				admission = s.speculativeDependencyAdmission()
			}
			_ = s.rerankMemo.prime(s.withRerankBreaker(rankCtx), s.opts, semanticRerankQuery(base.Question), []semanticCandidate{{entry: e}}, admission)
			rankCancel()
		}
	}
}

func (s *semanticCache) publishProfileIndex(entry semanticEntry, vectorGeneration uint64) {
	if s.opts.Stage1.stage1Enabled() {
		if !s.opts.Stage1.FenceOnly {
			s.index.add(entry)
		}
		s.cacheVectors.add(entry, s.opts, vectorGeneration)
	}
}

// semanticProfileEntries splits long evidence into overlapping profiles.  The
// input token settings are converted with the same conservative four-rune
// approximation used by clipSemanticText; they bound storage and worker cost
// but never change the original request sent to an upstream model.
func semanticProfileEntries(base semanticEntry, chunkTokens, overlapTokens int) []semanticEntry {
	chunks := semanticEvidenceChunks(base.Evidence, chunkTokens, overlapTokens)
	if len(chunks) == 0 {
		chunks = []string{base.Evidence}
	}
	out := make([]semanticEntry, 0, len(chunks))
	for _, evidence := range chunks {
		e := base
		e.Evidence = evidence
		e.Slots = extractSlots(semanticSafetyQuestion(e.Question) + "\n" + evidence)
		setSemanticQuestionFactSlot(e.Slots, e.Question)
		applySemanticTaskQuantifier(e, e.Slots)
		e.Slots = semanticEntryQuestionFactSlots(e)
		out = append(out, e)
	}
	return out
}
