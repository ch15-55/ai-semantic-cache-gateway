// 模块边界声明
// 职责 精确缓存、语义缓存和写回入口。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// LookupResult 是一次缓存查询的结果。
type LookupResult struct {
	// Hit 表示命中。
	Hit bool
	// Entry 是命中的条目。
	Entry *Entry
	// Layer 是命中所在层，未命中时为空。
	Layer string
	// Key 是本次使用的缓存键。
	Key Key
	// Cacheable 表示策略允许缓存复用；ReadOnly 仍可进一步阻止写回。
	Cacheable bool
	// SemanticOnly permits L3 lookup and learning while skipping L1/L2 and exact merging.
	SemanticOnly bool
	// Decision 是门控判定详情，写入日志用。
	Decision Decision
	// Input is retained for the optional L3 lookup/profile path. It is not
	// serialized or logged and keeps callers from re-parsing request messages.
	Input KeyInput
}

// Lookup 查询缓存。
//
// 无论命中与否都会返回 Key、Cacheable 与 Decision，
// 让调用方在未命中路径上能直接复用这些信息去写缓存与记日志，
// 避免重复计算键与重复做门控判定。
func (o *Orchestrator) Lookup(in KeyInput, check CheckInput) (LookupResult, error) {
	if o == nil || !o.policy.Enabled {
		return LookupResult{Cacheable: false, Decision: Decision{Reason: "缓存未启用"}, Input: in}, nil
	}
	return o.LookupWithPolicy(in, check, o.policy)
}

// LookupWithPolicy applies the request's tool policy without changing any cache
// storage or in-flight singleflight state.
func (o *Orchestrator) LookupWithPolicy(in KeyInput, check CheckInput, policy Policy) (LookupResult, error) {
	check = policy.toolPolicyInput(check, in.Parameters, in.NormalizedMessages)
	decision := policy.Check(check)
	in.Extra = toolPolicyScope(in.Extra, decision)
	key, err := BuildKey(in)
	if err != nil {
		return LookupResult{}, err
	}

	if o.readOnly && decision.Allowed {
		decision.BypassOnly = true
	}

	o.lookups.Add(1)
	if !o.isCurrentVersion(key) {
		const reason = "缓存版本已失效"
		o.recordBypass(reason)
		return LookupResult{
			Key:       key,
			Cacheable: false,
			Decision:  Decision{Reason: reason, ToolOutcome: decision.ToolOutcome}, Input: in,
		}, nil
	}

	if !decision.Allowed {
		if o.semantic != nil && o.semantic.opts.MaxTemperature != nil && !check.ForceBypass &&
			o.semantic.semanticRequestRejection(SemanticInputFromKeyInput(in)) == "" {
			policy.AllowNonZeroTemperature = true
			policy.TemperatureThreshold = *o.semantic.opts.MaxTemperature
			if semantic := policy.Check(check); semantic.Allowed {
				semantic.BypassOnly = semantic.BypassOnly || o.readOnly
				o.misses.Add(1)
				return LookupResult{Key: key, SemanticOnly: true, Decision: semantic, Input: in}, nil
			}
		}
		o.recordBypass(decision.Reason)
		return LookupResult{
			Hit:       false,
			Key:       key,
			Cacheable: false,
			Decision:  decision, Input: in,
		}, nil
	}

	// 逐层查找，记录命中层。
	storeKey := key.String()
	if o.admission != nil {
		o.admission.Increment(storeKey)
	}
	for i, layer := range []Store{o.l1, o.l2} {
		if e, ok := getExactLayer(layer, key); ok {
			replay := SemanticInputFromKeyInput(in)
			if !o.completeReplayAllowed(key, &replay, e) {
				continue
			}
			if i > 0 {
				// L2 命中不会无条件回填。一次性扫描流量也会命中 L2，
				// 若立刻把它挤进 L1，会淘汰真正的本机热点。准入器要求
				// 候选已达到最低频率，且不低于当前 LRU 尾部候选。
				_ = o.admitL1(key, e)
			}
			if !o.isCurrentVersion(key) {
				continue
			}
			o.hits.Add(1)
			o.layerHits[i].Add(1)
			return LookupResult{
				Hit:       true,
				Entry:     e,
				Layer:     layer.Name(),
				Key:       key,
				Cacheable: true,
				Decision:  decision, Input: in,
			}, nil
		}
	}

	o.misses.Add(1)
	return LookupResult{
		Hit:       false,
		Key:       key,
		Cacheable: true,
		Decision:  decision, Input: in,
	}, nil
}

func (o *Orchestrator) recordBypass(reason string) {
	count, ok := o.bypassReasons.Load(reason)
	if !ok {
		count, _ = o.bypassReasons.LoadOrStore(reason, new(atomic.Int64))
	}
	count.(*atomic.Int64).Add(1)
	o.bypassed.Add(1)
}

// LookupSemantic checks L3 after an exact miss. Dependency errors and budget
// exhaustion are represented in the result and must be treated as a miss.
//
// 与改造前的区别（需求 1）：调用方必须把**精确层的结果**传进来，M8 自己再复检
// 一次 L1/L2，然后才允许进入 L3。理由不是不信任调用方，而是那段顺序在契约里
// 只是**约定**，代码里没有任何东西保证它：
//
//   - `Lookup` 返回未命中之后、`LookupSemantic` 执行之前，同键的 SingleFlight
//     leader 可能已经写好缓存（orchestrator.go 的 Complete → Store）；
//   - 另一个网关副本也可能刚好把同一个键回填进共享 L2。
//
// 两种情况下 L3 都会**回放一个本可精确命中的答案**——绕过精确键的全部语义，
// 而且这条路径在改造前没有任何计数器。现在它有自己的名字：exact_backfill。
// 签名采用**可变参数**是刻意的：`exact` 只是省掉一次键重建，不改变语义
// ——不传时 M8 会由 `in` 精确重建同一个键（见 buildKeyFromSemantic）。
// 这样「L1/L2 先查」这个保证**不依赖任何调用方的配合**，既有调用方与既有
// 单元测试一行都不用改；愿意传的调用方可以省掉那次 SHA-256。
func (o *Orchestrator) LookupSemantic(ctx context.Context, in SemanticInput, exact ...LookupResult) SemanticLookupResult {
	if o == nil || o.semantic == nil {
		in.Diagnostic.Add("entry", map[string]any{"l3_executed": false, "reason": "l3_disabled_or_unavailable"})
		in.Diagnostic.Add("final", map[string]any{"outcome": "MISS", "reason": "l3_disabled_or_unavailable"})
		return SemanticLookupResult{}
	}
	if !o.policy.Enabled {
		o.exactCheckSkipped.Add(1)
		in.Diagnostic.Add("entry", map[string]any{"l3_executed": false, "reason": "cache_policy_disabled"})
		in.Diagnostic.Add("final", map[string]any{"outcome": "MISS", "reason": "cache_policy_disabled"})
		return SemanticLookupResult{Reason: "cache_policy_disabled"}
	}
	var prior LookupResult
	if len(exact) > 0 {
		prior = exact[0]
	}
	if prior.SemanticOnly && !o.isCurrentVersion(prior.Key) {
		return SemanticLookupResult{Stage1: "version_fence"}
	}
	if reason := o.semantic.semanticRequestRejection(in); reason != "" {
		if reason == "guard_question_too_long" {
			o.semantic.skips.guardQuestionTooLong.Add(1)
		}
		in.Diagnostic.Add("entry", map[string]any{"l3_executed": false, "reason": reason})
		return SemanticLookupResult{Stage1: reason, Reason: reason}
	}
	if promoted, ok := o.exactGate(in, prior); ok {
		if promoted.Hit {
			in.Diagnostic.Add("entry", map[string]any{"l3_executed": false, "reason": "exact_backfill", "exact_layer": promoted.Layer})
			in.Diagnostic.Add("final", map[string]any{"outcome": "HIT", "reason": "exact_backfill"})
		} else {
			in.Diagnostic.Add("entry", map[string]any{"l3_executed": false, "reason": promoted.Stage1})
			in.Diagnostic.Add("final", map[string]any{"outcome": "MISS", "reason": promoted.Stage1})
		}
		return promoted
	}
	if o.semantic.lifecycle != nil || (o.semantic.reuseShadow != nil && o.semantic.reuseShadow.opts.Mode == "enforce") {
		key, err := buildKeyFromSemantic(in)
		in.reuseFinalFence = func() bool { return err == nil && ctx.Err() == nil && o.isCurrentVersion(key) }
	}
	result := o.semantic.lookupWithLifecycle(ctx, in)
	if result.Hit && in.tags != nil && !o.tags.current(ctx, in.tags) {
		return SemanticLookupResult{Reason: "tag_generation_changed"}
	}
	return o.semantic.bindAmbiguousWriteback(in, result)
}

// exactGate 复检精确层。返回 ok=true 表示本次调用已经在精确层得到结论，
// **不得**再进入 L3。
func (o *Orchestrator) exactGate(in SemanticInput, exact LookupResult) (SemanticLookupResult, bool) {
	if exact.SemanticOnly {
		return SemanticLookupResult{}, false
	}
	key := exact.Key
	if key.Hash == "" {
		// 调用方没带键（例如离线验收直接构造 SemanticInput）：由 in 重建。
		// 重建失败时**不**阻断 L3——L3 仍受 7 重围栏约束，不会因此变不安全；
		// 但这条路径必须留下计数，否则「前置校验有没有生效」无法验证。
		rebuilt, err := buildKeyFromSemantic(in)
		if err != nil {
			o.exactCheckSkipped.Add(1)
			return SemanticLookupResult{}, false
		}
		key = rebuilt
	}
	if !o.isCurrentVersion(key) {
		return SemanticLookupResult{Promoted: false, Stage1: "version_fence"}, true
	}
	if exact.Hit {
		if !o.completeReplayAllowed(key, &in, exact.Entry) {
			return SemanticLookupResult{}, false
		}
		return SemanticLookupResult{Hit: true, Entry: exact.Entry, Layer: exact.Layer, Promoted: true}, true
	}
	for i, layer := range []Store{o.l1, o.l2} {
		if e, ok := getExactLayer(layer, key); ok {
			if !o.completeReplayAllowed(key, &in, e) {
				continue
			}
			if i > 0 {
				_ = o.admitL1(key, e)
			}
			if !o.isCurrentVersion(key) {
				return SemanticLookupResult{Stage1: "version_fence"}, true
			}
			o.exactBackfillHits.Add(1)
			o.layerHits[i].Add(1)
			o.hits.Add(1)
			return SemanticLookupResult{Hit: true, Entry: e, Layer: layer.Name(), Promoted: true}, true
		}
	}
	return SemanticLookupResult{}, false
}

// buildKeyFromSemantic 由 L3 的输入重建精确缓存键。
//
// 它存在的唯一理由是让前置校验在调用方没传键时仍然成立。SemanticInput 与
// KeyInput 的维度是逐一对应的（见 docs/interfaces/cache.md 的「不能因为 L3
// 不构造精确键就漏掉 Extra」），因此这次重建是精确的，不是近似。
func buildKeyFromSemantic(in SemanticInput) (Key, error) {
	return BuildKey(KeyInput{
		TenantID:           in.TenantID,
		Model:              in.Model,
		ModelRevision:      in.ModelRevision,
		NormalizedMessages: in.NormalizedMessages,
		Parameters:         in.Parameters,
		Extra:              in.Extra,
		tags:               in.tags,
	})
}

// StoreSemantic queues Context Profile construction after a successful origin
// response. Queue saturation is intentionally non-blocking: L3 must never add
// backpressure to a model response.
// Pass this request's final LookupSemantic result unchanged to opt into the
// configured ambiguous-writeback policy. Missing or unbound results retain
// legacy behavior; the exact L1/L2 Store path is independent.
func (o *Orchestrator) StoreSemantic(in SemanticInput, value []byte, contentType string, lookup ...SemanticLookupResult) {
	o.StoreSemanticAnswer(in, Entry{Value: value, ContentType: contentType}, lookup...)
}

func (o *Orchestrator) StoreSemanticAnswer(in SemanticInput, answer Entry, lookup ...SemanticLookupResult) {
	if o == nil || o.semantic == nil || o.readOnly {
		return
	}
	if _, hasReasoning := StripCompletionReasoning(answer.Value); hasReasoning {
		return
	}
	o.semantic.enqueueAnswer(in, answer, lookup...)
}

// Store 把一次推理的结果写入缓存。
//
// bypassOnly 为 true 时只跳过写入（用于时效性内容：可以读旧缓存，
// 但不把新结果固化下来）。
func (o *Orchestrator) Store(key Key, value []byte, contentType string, bypassOnly bool, origin ...AnswerOrigin) error {
	if o == nil || !o.policy.Enabled || o.readOnly || bypassOnly || len(value) == 0 {
		return nil
	}
	if !o.isCurrentVersion(key) {
		o.staleStores.Add(1)
		return nil
	}
	if !o.exactCompletionAllowed(key, value) {
		return errors.New("cache write requires a complete eligible response")
	}
	if key.tags != nil {
		o.tags.gate.Lock()
		defer o.tags.gate.Unlock()
		if !o.currentTags(key.tags) {
			o.staleStores.Add(1)
			return errTagStale
		}
	}

	now := time.Now()
	entry := &Entry{
		Value:       value,
		ContentType: contentType,
		Origin:      answerOrigin(origin),
		StoredAt:    now,
		tags:        key.tags,
	}

	// L2 是共享结果层，任何首次推理成功的结果都先写这里。L1 只接收
	// 通过 TinyLFU 准入的热点；这样首次或一次性请求不会污染本机热缓存。
	l2Entry := *entry
	if err := o.l2.Set(key.String(), &l2Entry); err != nil {
		if errors.Is(err, errTagStale) {
			o.staleStores.Add(1)
			return err
		}
		o.storeErrors.Add(1)
		return err
	}
	if err := o.admitL1Current(key, entry); err != nil && !errors.Is(err, errTagCapacity) {
		o.storeErrors.Add(1)
		return err
	}
	o.stores.Add(1)
	return nil
}

// admitL1 conditionally copies an entry into the local hot cache. The caller
// already owns the response bytes; this method only makes an admission choice
// and deliberately returns no cache hit/miss information.
func (o *Orchestrator) admitL1(key Key, entry *Entry) error {
	if key.tags != nil {
		o.tags.gate.Lock()
		defer o.tags.gate.Unlock()
		if !o.currentTags(key.tags) {
			return nil
		}
	}
	return o.admitL1Current(key, entry)
}

func (o *Orchestrator) currentTags(tags *tagBinding) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()
	return o.tags.current(ctx, tags)
}

func getExactLayer(layer Store, key Key) (*Entry, bool) {
	if r, ok := layer.(*redisStore); ok && key.tags != nil {
		return r.getExact(key.String(), key.tags)
	}
	return layer.Get(key.String())
}

func (o *Orchestrator) admitL1Current(key Key, entry *Entry) error {
	if o == nil || o.readOnly || entry == nil {
		return nil
	}
	storeKey := key.String()
	if o.admission == nil {
		// Disabled is the explicit ablation baseline: retain the former
		// write-through behaviour for an apples-to-apples experiment.
		cp := *entry
		cp.ExpiresAt = time.Time{}
		cp.modelScope = key.ModelScope
		cp.versionScope = key.VersionScope
		cp.tags = key.tags
		return o.l1.Set(storeKey, &cp)
	}

	candidateFreq := o.admission.Estimate(storeKey)
	if candidateFreq < o.admissionOpts.MinFrequency {
		o.l1Rejected.Add(1)
		return nil
	}
	if lru, ok := o.l1.(*lruStore); ok {
		if victimKey, full := lru.admissionVictim(); full && candidateFreq < o.admission.Estimate(victimKey) {
			o.l1Rejected.Add(1)
			return nil
		}
	}

	// L1 must use its own short TTL. Never carry the L2 expiry into this copy.
	cp := *entry
	cp.ExpiresAt = time.Time{}
	cp.modelScope = key.ModelScope
	cp.versionScope = key.VersionScope
	cp.tags = key.tags
	if err := o.l1.Set(storeKey, &cp); err != nil {
		return err
	}
	o.l1Admissions.Add(1)
	return nil
}

// isCurrentVersion 判断 key 是否仍属于该模型当前激活的版本。未激活模型
// 保持兼容语义：缓存可独立用于单元测试或离线预热；网关启动时会显式激活。
func (o *Orchestrator) isCurrentVersion(key Key) bool {
	if o == nil || key.ModelScope == "" || key.VersionScope == "" {
		return true
	}
	active, ok := o.activeVersions.Load(key.ModelScope)
	return !ok || active == key.VersionScope
}
