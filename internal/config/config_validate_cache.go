// 模块边界声明
// 职责 L1、L2、L3 与请求合并配置校验。
// 接口文档 docs/interfaces/config.md

package config

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"maas-smart-gateway/internal/cache/guardpolicy"
)

func (c *Config) validateCache(errs []error) []error {
	tool := c.Cache.ToolResult
	if tool.TTLSeconds < 0 || int64(tool.TTLSeconds) > int64(math.MaxInt64/time.Second) || tool.MaxEntries < 0 {
		errs = append(errs, errors.New("cache.tool_result requires non-negative TTL and capacity within their supported ranges"))
	}
	if tool.Enabled && !c.Cache.Enabled {
		errs = append(errs, errors.New("cache.tool_result.enabled requires cache.enabled"))
	}
	if err := c.Cache.validateDistributedSingleflight(); err != nil {
		errs = append(errs, err)
	}
	if err := c.Cache.Tags.validate(); err != nil {
		errs = append(errs, err)
	}
	if c.Cache.Tags.Enabled && c.Cache.L3 != nil && c.Cache.L3.Enabled && c.Cache.L3.VectorStore.Driver == "qdrant" {
		errs = append(errs, errors.New("cache.tags requires Redis Stack or memory for L3"))
	}
	switch c.Cache.L2.Driver {
	case "", "memory", "redis":
	default:
		errs = append(errs, fmt.Errorf("cache.l2.driver 取值非法: %q（可选 memory / redis）", c.Cache.L2.Driver))
	}
	l1 := c.Cache.L1
	if l1.Shards < 0 || l1.Shards > 256 || l1.Shards&(l1.Shards-1) != 0 {
		errs = append(errs, errors.New("cache.l1.shards must be 0 or a power of two from 1 to 256"))
	} else if l1.Shards > 0 && (l1.MaxBytes <= 0 || l1.MaxEntryBytes <= 0 ||
		l1.MaxEntryBytes > l1.MaxBytes/int64(l1.Shards) || (l1.MaxEntries > 0 && l1.MaxEntries < l1.Shards)) {
		errs = append(errs, errors.New("sharded cache.l1 requires a byte budget and entry size that fit each shard"))
	} else if l1.Shards == 0 && (l1.MaxBytes != 0 || l1.MaxEntryBytes != 0) {
		errs = append(errs, errors.New("cache.l1 byte limits require cache.l1.shards"))
	}
	if l1.Compression != "" && (l1.Compression != "zstd" || l1.Shards == 0) {
		errs = append(errs, errors.New("cache.l1.compression supports zstd with sharding enabled"))
	}
	if s := c.Cache.Singleflight; true {
		if s.Shards < 0 || s.Shards > 256 || s.Shards&(s.Shards-1) != 0 {
			errs = append(errs, errors.New("cache.singleflight.shards must be 0 or a power of two from 1 to 256"))
		}
		if s.DeliveryMode != "" && s.DeliveryMode != "complete_replay" && s.DeliveryMode != "live_fanout" {
			errs = append(errs, fmt.Errorf("cache.singleflight.delivery_mode 取值非法: %q（可选 complete_replay / live_fanout）", s.DeliveryMode))
		}
		for _, item := range []struct {
			name  string
			value int
		}{
			{"cache.singleflight.max_journal_bytes", s.MaxJournalBytes},
			{"cache.singleflight.max_subscribers", s.MaxSubscribers},
			{"cache.singleflight.max_subscriber_queue_bytes", s.MaxSubscriberQueueBytes},
			{"cache.singleflight.max_total_queue_bytes", s.MaxTotalQueueBytes},
			{"cache.singleflight.max_active_flights", s.MaxActiveFlights},
			{"cache.singleflight.subscriber_write_timeout_ms", s.SubscriberWriteTimeoutMS},
		} {
			if item.value < 0 {
				errs = append(errs, fmt.Errorf("%s 不能为负数", item.name))
			}
		}
	}
	if c.Cache.L2.Driver == "redis" && strings.TrimSpace(c.Cache.L2.RedisAddr) == "" {
		errs = append(errs, errors.New("cache.l2.driver=redis 时必须配置 cache.l2.redis_addr"))
	}
	if l2 := c.Cache.L2; l2.Compression != "" && (l2.Compression != "zstd" || l2.Driver != "redis" || c.Cache.Epoch == 0) {
		errs = append(errs, errors.New("cache.l2.compression requires zstd, Redis, and a nonzero cache.epoch"))
	}
	if c.Cache.L2.SlidingTTL && (c.Cache.L2.Driver != "redis" || c.Cache.ReadOnly) {
		errs = append(errs, errors.New("cache.l2.sliding_ttl requires a writable Redis cache"))
	}
	if wb := c.Cache.Writeback; wb != (CacheWritebackConf{}) &&
		(wb.Capacity < 1 || wb.Capacity > 65536 || wb.MaxBytes < 1 || wb.Workers < 1 || wb.Workers > 32 || wb.Workers > wb.Capacity) {
		errs = append(errs, errors.New("cache.writeback requires capacity, max_bytes and up to 32 workers"))
	}
	// L2 的 Redis 连接池与超时：0 = 未配置（由 M8 的兜底默认值接管），
	// 负数是非法值——允许负数只会把「配错了」变成「静默按默认值跑」。
	for _, item := range []struct {
		name  string
		value int
	}{
		{"cache.l2.redis_pool_size", c.Cache.L2.RedisPoolSize},
		{"cache.l2.redis_min_idle_conns", c.Cache.L2.RedisMinIdleConns},
		{"cache.l2.redis_dial_timeout_ms", c.Cache.L2.RedisDialTimeoutMS},
		{"cache.l2.redis_read_timeout_ms", c.Cache.L2.RedisReadTimeoutMS},
	} {
		if item.value < 0 {
			errs = append(errs, fmt.Errorf("%s 不能为负数", item.name))
		}
	}
	if a := c.Cache.L1.Admission; a != nil {
		if a.MinFrequency < 0 {
			errs = append(errs, errors.New("cache.l1.admission.min_frequency 不能为负数"))
		}
		if a.Counters < 0 {
			errs = append(errs, errors.New("cache.l1.admission.counters 不能为负数"))
		}
		if a.ResetAfter < 0 {
			errs = append(errs, errors.New("cache.l1.admission.reset_after 不能为负数"))
		}
	}
	if l3 := c.Cache.L3; l3 != nil {
		switch l3.Embedding.LanguageMode {
		case "", "monolingual", "multilingual":
		default:
			errs = append(errs, errors.New("cache.l3.embedding.language_mode must be monolingual or multilingual"))
		}
		if l3.BilingualLexiconFile != "" && l3.CompiledBilingualLexicon() == nil {
			errs = append(errs, errors.New("cache.l3.bilingual_lexicon_file requires bilingual_bridge"))
		}
		if !l3.GuardMode.Valid() {
			errs = append(errs, errors.New("cache.l3.guard_mode must be full, generic_only or model_only"))
		}
		if l3.Enabled && l3.GuardMode.Effective() != guardpolicy.Full && !l3.Reranker.Equivalence {
			errs = append(errs, errors.New("cache.l3.guard_mode requires reranker.equivalence"))
		}
		if l3.DomainPolicyFile != "" && l3.GuardMode.Effective() != guardpolicy.Full {
			errs = append(errs, errors.New("cache.l3.domain_policy_file requires guard_mode full"))
		}
		const maxBudgetMS = math.MaxInt64 / int64(time.Millisecond)
		if ms := l3.StartupProbeMS; ms < 0 || ms > 30000 {
			errs = append(errs, errors.New("cache.l3.startup_probe_ms must be in [0,30000]"))
		}
		if ms := l3.Reranker.MinRPCBudgetMS; ms < 0 || ms > 0 && (ms > l3.Reranker.TimeoutMS || ms >= l3.QueryBudgetMS) {
			errs = append(errs, errors.New("cache.l3.reranker.min_rpc_budget_ms must be zero or <= timeout_ms and < query_budget_ms"))
		}
		if ms := l3.Reranker.MaxQueueWaitMS; ms < 0 || int64(ms) > maxBudgetMS ||
			ms > 0 && l3.QueryBudgetMS > 0 && (ms >= l3.QueryBudgetMS ||
				l3.Reranker.MinRPCBudgetMS > 0 && ms > l3.QueryBudgetMS-l3.Reranker.MinRPCBudgetMS) {
			errs = append(errs, errors.New("cache.l3.reranker.max_queue_wait_ms must be nonnegative, < query_budget_ms and <= query_budget_ms - min_rpc_budget_ms when those budgets are configured"))
		}
		if l3.Reranker.Equivalence && l3.FastAcceptCosine != 0 {
			errs = append(errs, errors.New("cache.l3.reranker.equivalence requires fast_accept_cosine: 0"))
		}
		if l3.MaxPromptTokens < 0 {
			errs = append(errs, errors.New("cache.l3.max_prompt_tokens must be nonnegative"))
		}
		if l3.MaxQuestionBytes < 0 || l3.MaxQuestionBytes > 3000 {
			errs = append(errs, errors.New("cache.l3.max_question_bytes must be in [0,3000]"))
		}
		if n, ms := l3.LongPromptTokens, l3.LongPromptQueryBudgetMS; n < 0 || ms < 0 ||
			(n == 0) != (ms == 0) || ms > 0 && (ms > l3.QueryBudgetMS || int64(ms) > maxBudgetMS) {
			errs = append(errs, errors.New("cache.l3.long_prompt_tokens and long_prompt_query_budget_ms must both be zero or positive, with the long prompt budget <= query_budget_ms"))
		}
		if long, minimum := l3.LongPromptQueryBudgetMS, l3.Reranker.MinRPCBudgetMS; long > 0 && minimum > 0 &&
			(long <= minimum || long-minimum <= l3.Reranker.MaxQueueWaitMS) {
			errs = append(errs, errors.New("cache.l3.long_prompt_query_budget_ms must exceed reranker.min_rpc_budget_ms plus reranker.max_queue_wait_ms"))
		}
		for _, service := range []struct {
			name  string
			maxMS int
		}{
			{"embedding", l3.Embedding.MaxProbeLatencyMS},
			{"reranker", l3.Reranker.MaxProbeLatencyMS},
		} {
			if ms := service.maxMS; ms < 0 || int64(ms) > maxBudgetMS ||
				l3.StartupProbeMS > 0 && ms > l3.StartupProbeMS {
				errs = append(errs, fmt.Errorf("cache.l3.%s.max_probe_latency_ms must be nonnegative and <= startup_probe_ms when configured", service.name))
			}
		}
		if n := l3.Reranker.MaxConcurrentDocuments; n < 0 || n > 32767 || n > 0 && n < l3.RerankCandidates {
			errs = append(errs, errors.New("cache.l3.reranker.max_concurrent_documents must be zero or between rerank_candidates and 32767"))
		}
		if n := l3.ProfileEmbeddingBatchSize; n < 0 || n > 4 ||
			n > 1 && (l3.VectorStore.Driver != "redis_stack" || !l3.Stage1.FenceOnly) {
			errs = append(errs, errors.New("cache.l3.profile_embedding_batch_size must be in [0,4]; batching requires Redis Stack fence_only"))
		}
		if ms := l3.ProfileEmbeddingTimeoutMS; ms < 0 || ms > 5000 {
			errs = append(errs, errors.New("cache.l3.profile_embedding_timeout_ms must be in [0,5000]"))
		}
		if t := l3.MaxTemperature; t != nil && !(*t >= 0 && *t <= 1) {
			errs = append(errs, errors.New("cache.l3.max_temperature must be in [0,1]"))
		}
		if !(l3.MinCosine >= 0 && l3.MinCosine <= 1) ||
			(l3.MinLengthRatio != 0 || l3.MaxLengthRatio != 0) &&
				!(l3.MinLengthRatio > 0 && l3.MinLengthRatio <= 1 && l3.MaxLengthRatio >= 1 && !math.IsInf(l3.MaxLengthRatio, 0)) {
			errs = append(errs, errors.New("cache.l3 cosine and length ratio gates are invalid"))
		}
		if f := l3.FastAcceptCosine; f != 0 {
			if !(l3.MinCosine > 0 && f >= 0.95 && f <= 1 && f >= l3.MinCosine) {
				errs = append(errs, errors.New("cache.l3.fast_accept_cosine requires positive min_cosine and must be in [0.95,1] and at least min_cosine"))
			}
			if l3.VectorStore.Driver != "redis_stack" || !c.Cache.StrictCompletion ||
				!l3.SingleTurnOnly || !l3.SkipTemporal || l3.MaxTemperature == nil || *l3.MaxTemperature > 0.30 ||
				l3.MinLengthRatio <= 0 || l3.MaxLengthRatio < 1 {
				errs = append(errs, errors.New("cache.l3.fast_accept_cosine requires redis_stack, strict single-turn non-temporal queries, temperature <= 0.30 and configured length bounds"))
			}
		}
		if l3.ReuseShadow.Mode == "enforce" && (l3.MinCosine > 0 || l3.MinLengthRatio > 0 || c.Cache.StrictCompletion) {
			errs = append(errs, errors.New("cache.l3 reuse verifier enforce must use the existing completion and similarity rules"))
		}
		if l3.AnswerGuard.Enabled && !c.Cache.Enabled {
			errs = append(errs, errors.New("cache.l3.answer_guard requires cache.enabled=true"))
		}
		if err := l3.validateAnswerGuard(); err != nil {
			errs = append(errs, err)
		}
		if l3.AnswerGuard.Enabled && c.Cache.SingleflightSettings().DeliveryMode != "complete_replay" {
			errs = append(errs, errors.New("cache.l3.answer_guard requires complete_replay singleflight"))
		}
		if err := l3.validateLifecycle(); err != nil {
			errs = append(errs, err)
		}
		if c.Cache.ReadOnly && l3.Eviction.Enabled {
			errs = append(errs, errors.New("cache.l3.eviction cannot maintain a read-only cache"))
		}
		if err := l3.validateReuseShadow(); err != nil {
			errs = append(errs, err)
		}
		if l3.MaxResponseBytes < 0 || l3.MaxResponseBytes == math.MaxInt64 {
			errs = append(errs, errors.New("cache.l3.max_response_bytes 必须非负且小于 MaxInt64（0 使用默认上限）"))
		}
		switch l3.ExecutionCore {
		case "", "legacy", "modular", "staged":
		default:
			errs = append(errs, fmt.Errorf("cache.l3.execution_core 取值非法: %q（可选 legacy / modular / staged）", l3.ExecutionCore))
		}
		switch l3.Mode {
		case "", "shadow", "enforce":
		default:
			errs = append(errs, fmt.Errorf("cache.l3.mode 取值非法: %q（可选 shadow / enforce）", l3.Mode))
		}
		if l3.Enabled && !c.Cache.Enabled {
			errs = append(errs, errors.New("cache.l3.enabled=true 时必须同时启用 cache.enabled"))
		}
		for _, item := range []struct {
			name string
			val  int
		}{
			{"cache.l3.context_window_tokens", l3.ContextWindowTokens},
			{"cache.l3.chunk_tokens", l3.ChunkTokens},
			{"cache.l3.chunk_overlap_tokens", l3.ChunkOverlapTokens},
			{"cache.l3.dense_candidates", l3.DenseCandidates},
			{"cache.l3.sparse_candidates", l3.SparseCandidates},
			{"cache.l3.fused_candidates", l3.FusedCandidates},
			{"cache.l3.rerank_candidates", l3.RerankCandidates},
			{"cache.l3.query_budget_ms", l3.QueryBudgetMS},
			{"cache.l3.sync_budget_ms", l3.SyncBudgetMS},
			{"cache.l3.overload_query_budget_ms", l3.OverloadQueryBudgetMS},
			{"cache.l3.overload_sync_budget_ms", l3.OverloadSyncBudgetMS},
			{"cache.l3.profile_queue_capacity", l3.ProfileQueueCapacity},
			{"cache.l3.max_entries", l3.MaxEntries},
			{"cache.l3.ttl_seconds", l3.TTLSeconds},
			{"cache.l3.embedding.timeout_ms", l3.Embedding.TimeoutMS},
			{"cache.l3.reranker.timeout_ms", l3.Reranker.TimeoutMS},
			{"cache.l3.stage1.local_budget_us", l3.Stage1.LocalBudgetUS},
			{"cache.l3.stage1.index_refresh_ms", l3.Stage1.IndexRefreshMS},
			{"cache.l3.stage1.index_max_entries", l3.Stage1.IndexMaxEntries},
			{"cache.l3.stage1.posting_fanout", l3.Stage1.PostingFanout},
			{"cache.l3.stage1.repeat_miss_ttl_ms", l3.Stage1.RepeatMissTTLMS},
			{"cache.l3.stage1.repeat_miss_capacity", l3.Stage1.RepeatMissCapacity},
			{"cache.l3.max_concurrent_queries", l3.MaxConcurrentQueries},
			{"cache.l3.complete_lookup_max_workflows", int(l3.CompleteLookupMaxWorkflows)},
			{"cache.l3.vector_store.search_concurrency", l3.VectorStore.SearchConcurrency},
			{"cache.l3.vector_store.hnsw_ef", l3.VectorStore.HNSWEF},
			{"cache.l3.vector_store.timeout_ms", l3.VectorStore.TimeoutMS},
			{"cache.l3.vector_store.scroll_page_size", l3.VectorStore.ScrollPageSize},
			{"cache.l3.acquire_timeout_ms", l3.AcquireTimeoutMS},
			{"cache.l3.fp_sample_capacity", l3.FPSampleCapacity},
			{"cache.l3.breaker.failure_threshold", l3.Breaker.FailureThreshold},
			{"cache.l3.breaker.open_ms", l3.Breaker.OpenMS},
		} {
			if item.val < 0 {
				errs = append(errs, fmt.Errorf("%s 不能为负数", item.name))
			}
		}
		if ms := l3.OverloadQueryBudgetMS; ms > 0 && (ms < l3.QueryBudgetMS || int64(ms) > maxBudgetMS) {
			errs = append(errs, errors.New("cache.l3.overload_query_budget_ms must be zero or at least query_budget_ms and fit in time.Duration"))
		}
		if ms := l3.OverloadSyncBudgetMS; ms > 0 && (ms < max(l3.SyncBudgetMS, l3.OverloadQueryBudgetMS) || int64(ms) > maxBudgetMS) {
			errs = append(errs, errors.New("cache.l3.overload_sync_budget_ms must be zero or at least sync_budget_ms and overload_query_budget_ms and fit in time.Duration"))
		}
		if l3.Stage1.FenceOnly && (l3.VectorStore.Driver != "redis_stack" ||
			(l3.Stage1.Enabled != nil && !*l3.Stage1.Enabled)) {
			errs = append(errs, errors.New("cache.l3.stage1.fence_only requires enabled stage1 and redis_stack"))
		}
		if l3.VectorStore.SearchConcurrency > 0 && l3.VectorStore.Driver != "qdrant" && l3.VectorStore.Driver != "redis_stack" {
			errs = append(errs, errors.New("cache.l3.vector_store.search_concurrency requires a remote vector store"))
		}
		if l3.VectorStore.HNSWEF > 0 && l3.VectorStore.Driver != "qdrant" && l3.VectorStore.Driver != "redis_stack" {
			errs = append(errs, errors.New("cache.l3.vector_store.hnsw_ef requires a remote vector store"))
		}
		if l3.VectorStore.TimeoutMS > 0 && (l3.VectorStore.Driver != "redis_stack" ||
			l3.QueryBudgetMS > 0 && l3.VectorStore.TimeoutMS >= l3.QueryBudgetMS) {
			errs = append(errs, errors.New("cache.l3.vector_store.timeout_ms requires Redis Stack and must be shorter than query_budget_ms"))
		}
		if l3.VectorStore.ScrollPageSize > 0 && l3.VectorStore.Driver != "qdrant" {
			errs = append(errs, errors.New("cache.l3.vector_store.scroll_page_size only supports qdrant"))
		}
		// 新增准入键之间的**跨字段**校验。三条都只在「显式配置了该键」时生效
		// （0 = 未配置，由 M8 的 Default*() 接管），因此不会让既有配置失效。
		//
		// 为什么必须在这里拦住：这三条配错之后 L3 不是"变慢"，而是
		// **一次都不会执行**——而"没有执行 L3"与"判定为不命中"在统计上
		// 无法区分，会被误读成"缓存没有收益"。这类静默失效必须在启动时失败。
		// `min_stage2_budget_ms` 单独校验：它是本段唯一用指针表达的准入键，
		// 且 **0 是合法取值**（= 关闭预算门），因此它**不进**上面那张非负表
		// 的"0 = 未配置"语义，只拒负数。
		if l3.MinStage2BudgetMS != nil && *l3.MinStage2BudgetMS < 0 {
			errs = append(errs, fmt.Errorf(
				"cache.l3.min_stage2_budget_ms 不能为负数，实际 %d（0 是合法取值：显式关闭预算门）",
				*l3.MinStage2BudgetMS))
		}
		if l3.QueryBudgetMS > 0 {
			// 只在**显式配置且为正**时比较：`&0` 表示关闭这道门，
			// 与"门槛 >= 预算"不是同一件事，不该被这条跨字段约束拦下。
			if v := l3.MinStage2BudgetMS; v != nil && *v > 0 && *v >= l3.QueryBudgetMS {
				errs = append(errs, fmt.Errorf("cache.l3.min_stage2_budget_ms (%d) 必须小于 cache.l3.query_budget_ms (%d)，否则第二阶段永远不会执行",
					*v, l3.QueryBudgetMS))
			}
			if l3.AcquireTimeoutMS > 0 && l3.AcquireTimeoutMS >= l3.QueryBudgetMS {
				errs = append(errs, fmt.Errorf("cache.l3.acquire_timeout_ms (%d) 必须小于 cache.l3.query_budget_ms (%d)，等待并发槽位的时间不能超过整个查询预算",
					l3.AcquireTimeoutMS, l3.QueryBudgetMS))
			}
		}
		// 索引刷新窗口必须短于条目保留时长：否则条目已过期而索引仍以它为依据
		// 判「确定无候选」，把过期条目的缺席当成"语料里没有"。
		if l3.Stage1.IndexRefreshMS > 0 && l3.TTLSeconds > 0 {
			if int64(l3.Stage1.IndexRefreshMS) >= int64(l3.TTLSeconds)*1000 {
				errs = append(errs, fmt.Errorf("cache.l3.stage1.index_refresh_ms (%d) 必须小于 cache.l3.ttl_seconds 折算出的毫秒数 (%d)",
					l3.Stage1.IndexRefreshMS, int64(l3.TTLSeconds)*1000))
			}
		}
		if l3.ShadowSampleRatio < 0 || l3.ShadowSampleRatio > 1 || math.IsNaN(l3.ShadowSampleRatio) || math.IsInf(l3.ShadowSampleRatio, 0) {
			errs = append(errs, fmt.Errorf("cache.l3.shadow_sample_ratio 必须在 [0,1] 之间，实际 %v", l3.ShadowSampleRatio))
		}
		for _, item := range []struct {
			name string
			val  float64
		}{
			{"cache.l3.score.question", l3.Score.Question},
			{"cache.l3.score.evidence", l3.Score.Evidence},
			{"cache.l3.score.session", l3.Score.Session},
			{"cache.l3.score.slots", l3.Score.Slots},
			{"cache.l3.score.threshold", l3.Score.Threshold},
			{"cache.l3.score.margin", l3.Score.Margin},
		} {
			if item.val < 0 || math.IsNaN(item.val) || math.IsInf(item.val, 0) {
				errs = append(errs, fmt.Errorf("%s 必须为非负有限数，实际 %v", item.name, item.val))
			}
		}
		if l3.Enabled {
			if strings.TrimSpace(l3.KnowledgeRevision) == "" {
				errs = append(errs, errors.New("cache.l3.enabled=true 时必须配置 cache.l3.knowledge_revision"))
			}
			if l3.Mode != "shadow" && l3.Mode != "enforce" {
				errs = append(errs, errors.New("cache.l3.enabled=true 时必须显式配置 cache.l3.mode"))
			}
			if l3.ContextWindowTokens <= 0 || l3.ChunkTokens <= 0 || l3.ChunkOverlapTokens >= l3.ChunkTokens ||
				l3.DenseCandidates <= 0 || l3.SparseCandidates < 0 || l3.FusedCandidates <= 0 || l3.RerankCandidates <= 0 ||
				l3.QueryBudgetMS <= 0 || l3.ProfileQueueCapacity <= 0 || l3.MaxEntries <= 0 || l3.TTLSeconds <= 0 ||
				l3.Embedding.TimeoutMS <= 0 || l3.Reranker.TimeoutMS <= 0 {
				errs = append(errs, errors.New("cache.l3.enabled=true 时容量、预算、超时及 dense/fused/rerank 候选数必须为正数，sparse 候选数须非负，且 chunk_overlap_tokens 必须小于 chunk_tokens"))
			}
			if l3.FusedCandidates > l3.DenseCandidates+l3.SparseCandidates || l3.RerankCandidates > l3.FusedCandidates {
				errs = append(errs, errors.New("cache.l3 候选数必须满足 fused_candidates <= dense_candidates + sparse_candidates 且 rerank_candidates <= fused_candidates"))
			}
			if l3.Score.Threshold <= 0 || l3.Score.Threshold > 1 || l3.Score.Margin <= 0 || l3.Score.Margin > 1 {
				errs = append(errs, errors.New("cache.l3.score.threshold 与 margin 必须在 (0,1] 之间"))
			}
			weights := l3.Score.Question + l3.Score.Evidence + l3.Score.Session + l3.Score.Slots
			if math.Abs(weights-1) > 1e-9 {
				errs = append(errs, fmt.Errorf("cache.l3.score 四项权重之和必须为 1，实际 %v", weights))
			}
			embedding := l3.Embedding
			if err := validateSemanticEndpoints("cache.l3.embedding", embedding.Endpoint, embedding.Model, embedding.Endpoints, embedding.Strategy); err != nil {
				errs = append(errs, err)
			}
			reranker := l3.Reranker
			if err := validateSemanticEndpoints("cache.l3.reranker", reranker.Endpoint, reranker.Model, reranker.Endpoints, reranker.Strategy); err != nil {
				errs = append(errs, err)
			}
			switch l3.VectorStore.Driver {
			case "memory":
				if l3.Mode == "enforce" {
					errs = append(errs, errors.New("cache.l3.mode=enforce 不允许使用 memory vector_store"))
				}
			case "qdrant":
				if strings.TrimSpace(l3.VectorStore.Address) == "" || strings.TrimSpace(l3.VectorStore.Collection) == "" {
					errs = append(errs, errors.New("cache.l3.vector_store.driver=qdrant 时必须配置 address 和 collection"))
				}
			case "redis_stack":
				store := l3.VectorStore
				if strings.TrimSpace(store.Address) == "" || !validCacheCollection(store.Collection) || c.Cache.Epoch == 0 {
					errs = append(errs, errors.New("cache.l3 redis_stack requires address, collection and a nonzero cache.epoch"))
				}
				if l3.Eviction.Enabled {
					errs = append(errs, errors.New("cache.l3 eviction policy is Qdrant-only; Redis Stack uses native TTL and a collection limit"))
				}
			default:
				errs = append(errs, fmt.Errorf("cache.l3.vector_store.driver 取值非法: %q（可选 memory / qdrant / redis_stack）", l3.VectorStore.Driver))
			}
		}
	}
	return errs
}

func validCacheCollection(value string) bool {
	if len(value) == 0 || len(value) > 64 {
		return false
	}
	for _, ch := range value {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '_' || ch == '-') {
			return false
		}
	}
	return true
}
