// 模块边界声明
// 职责 L1、L2、L3、写回及合并配置契约。
// 接口文档 docs/interfaces/config.md

package config

import (
	"maas-smart-gateway/internal/cache/bilingual"
	"maas-smart-gateway/internal/cache/guardpolicy"
)

// CacheConfig 是多级缓存配置。
type CacheConfig struct {
	Enabled                bool             `yaml:"enabled"`
	ReadOnly               bool             `yaml:"read_only"`
	Epoch                  uint64           `yaml:"epoch"`
	Tags                   CacheTagConfig   `yaml:"tags"`
	ReasoningStripOnReplay bool             `yaml:"reasoning_strip_on_replay"`
	ToolResult             ToolResultConfig `yaml:"tool_result"`
	// StrictCompletion validates the OpenAI completion envelope independently of L3 answer verification.
	StrictCompletion        bool               `yaml:"strict_completion"`
	AllowLengthFinishReason bool               `yaml:"allow_length_finish_reason"`
	Writeback               CacheWritebackConf `yaml:"writeback"`
	Singleflight            SingleflightConfig `yaml:"singleflight"`
	L1                      L1Config           `yaml:"l1"`
	L2                      L2Config           `yaml:"l2"`
	// L3 是 ECHO-32 长上下文语义缓存的配置。nil 表示本轮不装配 L3；
	// 即使填了完整块，Enabled=false 也只冻结参数，不允许产生影子记录或命中。
	L3 *SemanticCacheConfig `yaml:"l3"`
	// Policy 是可缓存性门控覆盖项。留空则使用代码中的保守默认值
	// （temperature>0 与带工具调用的请求不缓存）。
	Policy *CachePolicyConfig `yaml:"policy"`
	// MissConversion 从独立历史语料预热可安全缓存的重复意图。缺省关闭。
	MissConversion *MissConversionConfig `yaml:"miss_conversion"`
}

type CacheWritebackConf struct {
	Capacity int   `yaml:"capacity"`
	MaxBytes int64 `yaml:"max_bytes"`
	Workers  int   `yaml:"workers"`
}

// SingleflightConfig freezes delivery mode and bounded live-fanout resources.
type SingleflightConfig struct {
	Distributed              DistributedSingleflightConfig `yaml:"distributed"`
	Shards                   int                           `yaml:"shards"`
	DeliveryMode             string                        `yaml:"delivery_mode"`
	MaxJournalBytes          int                           `yaml:"max_journal_bytes"`
	MaxSubscribers           int                           `yaml:"max_subscribers"`
	MaxSubscriberQueueBytes  int                           `yaml:"max_subscriber_queue_bytes"`
	MaxTotalQueueBytes       int                           `yaml:"max_total_queue_bytes"`
	MaxActiveFlights         int                           `yaml:"max_active_flights"`
	SubscriberWriteTimeoutMS int                           `yaml:"subscriber_write_timeout_ms"`
}

// SingleflightSettings returns explicit defaults for the optional live fanout.
func (c *CacheConfig) SingleflightSettings() SingleflightConfig {
	if c == nil {
		return SingleflightConfig{DeliveryMode: "complete_replay"}
	}
	s := c.Singleflight
	if s.DeliveryMode == "" {
		s.DeliveryMode = "complete_replay"
	}
	if s.MaxJournalBytes == 0 {
		s.MaxJournalBytes = 1 << 20
	}
	if s.MaxSubscribers == 0 {
		s.MaxSubscribers = 64
	}
	if s.MaxSubscriberQueueBytes == 0 {
		s.MaxSubscriberQueueBytes = 64 << 10
	}
	if s.MaxTotalQueueBytes == 0 {
		s.MaxTotalQueueBytes = 64 << 20
	}
	if s.MaxActiveFlights == 0 {
		s.MaxActiveFlights = 64
	}
	if s.SubscriberWriteTimeoutMS == 0 {
		s.SubscriberWriteTimeoutMS = 5000
	}
	return s
}

// CachePolicyConfig 是可缓存性门控的可调项。
type CachePolicyConfig struct {
	RequireExplicitTemperature bool `yaml:"require_explicit_temperature"`
	// AllowNonZeroTemperature 允许缓存 temperature>0 的请求。
	// 默认 false：temperature>0 意味着调用方期望随机性，
	// 返回缓存结果是语义错误，不只是性能取舍。
	AllowNonZeroTemperature bool `yaml:"allow_non_zero_temperature"`
	// TemperatureThreshold 是允许缓存的最大 temperature（含）。
	TemperatureThreshold float64 `yaml:"temperature_threshold"`
	// DenyTools 禁止缓存带工具调用的请求。
	DenyTools                     bool     `yaml:"deny_tools"`
	ReadOnlyTools                 []string `yaml:"read_only_tools"`
	AutoDetectReadonlyAnnotations bool     `yaml:"auto_detect_readonly_annotations"`
	// DenyStream 禁止缓存流式请求。
	DenyStream bool `yaml:"deny_stream"`
	// SensitiveBypassOnly 让命中敏感规则的请求"只读不写"，
	// 而不是完全拒绝缓存。
	SensitiveBypassOnly bool `yaml:"sensitive_bypass_only"`
	// MaxCacheableTokens 是允许缓存的上下文长度上限，0 表示不限制。
	MaxCacheableTokens int `yaml:"max_cacheable_tokens"`
}

// L1Config 是进程内热缓存配置。
type L1Config struct {
	Compression   string             `yaml:"compression"`
	Shards        int                `yaml:"shards"`
	MaxBytes      int64              `yaml:"max_bytes"`
	MaxEntryBytes int64              `yaml:"max_entry_bytes"`
	MaxEntries    int                `yaml:"max_entries"`
	TTLSeconds    int                `yaml:"ttl_seconds"`
	Admission     *L1AdmissionConfig `yaml:"admission"`
}

// L1AdmissionConfig controls conditional L2 → L1 promotion. A nil block
// leaves the cache module's conservative defaults intact. Enabled is a pointer
// so a missing value and an explicit false (baseline write-through mode) are
// distinguishable.
type L1AdmissionConfig struct {
	Enabled      *bool `yaml:"enabled"`
	MinFrequency int   `yaml:"min_frequency"`
	Counters     int   `yaml:"counters"`
	ResetAfter   int   `yaml:"reset_after"`
}

// L2Config 是分布式缓存配置。
type L2Config struct {
	Driver      string `yaml:"driver"`
	TTLSeconds  int    `yaml:"ttl_seconds"`
	RedisAddr   string `yaml:"redis_addr"`
	SlidingTTL  bool   `yaml:"sliding_ttl"`
	Compression string `yaml:"compression"`
	// RedisPassword 是 Redis 认证密码。生产实例通常开启 requirepass，
	// 因此必须有这个字段；建议通过环境变量注入而不是写在文件里。
	RedisPassword string `yaml:"redis_password"`
	// RedisDB 是 Redis 逻辑库编号，默认 0。
	//
	// 用它做隔离不如用 key_prefix 稳妥：SELECT 是连接级的，
	// 连接池复用连接时容易混淆。保留该字段主要是为了兼容既有部署。
	RedisDB int `yaml:"redis_db"`
	// RedisPoolSize 是 Redis 连接池的最大连接数。
	//
	// 0 = 未配置，由 M8 的兜底默认值 64 接管（与网关自身并发量匹配即可，
	// 开太大只是浪费 Redis 的 fd）。负数是非法值，加载即失败。
	RedisPoolSize int `yaml:"redis_pool_size"`
	// RedisMinIdleConns 是连接池保有的最小空闲连接数。
	//
	// 0 = 未配置，由 M8 的兜底默认值 2 接管。负数是非法值，加载即失败。
	RedisMinIdleConns int `yaml:"redis_min_idle_conns"`
	// RedisDialTimeoutMS 是建立 Redis 连接的超时（毫秒）。
	//
	// 0 = 未配置，由 M8 的兜底默认值 2000 接管。负数是非法值，加载即失败。
	RedisDialTimeoutMS int `yaml:"redis_dial_timeout_ms"`
	// RedisReadTimeoutMS 是单次 Redis 读的超时（毫秒）；写超时与之同值。
	//
	// 0 = 未配置，由 M8 的兜底默认值 500 接管。负数是非法值，加载即失败。
	RedisReadTimeoutMS int `yaml:"redis_read_timeout_ms"`
	// LockTTLSeconds 是跨副本领导者锁的租约时长（秒），默认 60。
	//
	// 含义：持有者崩溃后，该键最多被阻塞这么久就能被其他副本接手。
	// 太小会让慢推理被误判为崩溃（两个副本同时算，白费算力）；
	// 太大则崩溃后的恢复变慢。
	LockTTLSeconds int `yaml:"lock_ttl_seconds"`
}

// SemanticCacheConfig 是 ECHO-32 语义缓存的跨模块配置契约。
//
// 它只描述参数，不选择或初始化任何外部服务。M8 消费它实现检索与缓存，
// M12 负责装配；M0 不进行网络访问。enabled 缺省为 false，避免未完成的
// 语义检索在升级配置后意外进入请求路径。
type SemanticCacheConfig struct {
	TaskASTEnabled            *bool                 `yaml:"task_ast_enabled"`
	GuardMode                 guardpolicy.GuardMode `yaml:"guard_mode"`
	DomainPolicyFile          string                `yaml:"domain_policy_file"`
	BilingualBridge           *bool                 `yaml:"bilingual_bridge"`
	BilingualLexiconFile      string                `yaml:"bilingual_lexicon_file"`
	bilingualLexicon          *bilingual.Lexicon
	domainPolicy              *guardpolicy.CompiledPack
	ProfileEmbeddingBatchSize int                       `yaml:"profile_embedding_batch_size"`
	ProfileEmbeddingTimeoutMS int                       `yaml:"profile_embedding_timeout_ms"`
	StartupProbeMS            int                       `yaml:"startup_probe_ms"`
	Enabled                   bool                      `yaml:"enabled"`
	Eviction                  SemanticEvictionConfig    `yaml:"eviction"`
	QueryMemo                 SemanticQueryMemoConfig   `yaml:"query_memo"`
	AnswerGuard               SemanticAnswerGuardConfig `yaml:"answer_guard"`
	// SingleTurnOnly restricts both semantic lookup and learning to one user message.
	SingleTurnOnly   bool     `yaml:"single_turn_only"`
	SkipTemporal     bool     `yaml:"skip_temporal"`
	MinCosine        float64  `yaml:"min_cosine"`
	FastAcceptCosine float64  `yaml:"fast_accept_cosine"`
	MinLengthRatio   float64  `yaml:"min_length_ratio"`
	MaxLengthRatio   float64  `yaml:"max_length_ratio"`
	MaxTemperature   *float64 `yaml:"max_temperature"`
	// ReuseShadow defaults to observation; explicit enforce selects reviewed reuse.
	ReuseShadow SemanticReuseShadowConfig `yaml:"reuse_shadow"`
	// MaxResponseBytes bounds one HTTP response from embedding, reranking or vectors.
	// Zero uses the M8 default; it never permits an unbounded dependency response.
	MaxResponseBytes int64 `yaml:"max_response_bytes"`
	// Mode 只能是 shadow 或 enforce。shadow 只记录候选与评估，不返回语义缓存答案。
	Mode string `yaml:"mode"`
	// KnowledgeRevision 是检索语料、系统提示词或知识快照的版本边界；启用时必填。
	KnowledgeRevision string `yaml:"knowledge_revision"`

	// SuppressAmbiguousWriteback skips learning after an unproved near neighbor or low-margin decision.
	SuppressAmbiguousWriteback bool `yaml:"suppress_ambiguous_writeback"`
	// CoalesceProfiles only merges identical queued profile work; default false.
	CoalesceProfiles bool `yaml:"coalesce_profiles"`
	// CanonicalRerankOrder canonicalizes actual reranker inputs before memoization; default false.
	CanonicalRerankOrder bool `yaml:"canonical_rerank_order"`

	// OverlapUpstream 允许 M11 将完整回放 leader 的流式语义判断与唯一上游请求并行；缺省 false。
	OverlapUpstream bool `yaml:"overlap_upstream"`
	// ExecutionCore selects M11 request orchestration. Empty/legacy preserves
	// existing overlap_upstream behavior; modular owns its parallel execution;
	// staged waits for full lookup only when Stage1 finds compatible candidates.
	ExecutionCore string `yaml:"execution_core"`

	// GracefulProfileSearchRefresh 让正常 Profile 写回刷新等待旧查询结束后再重试；缺省 false 保持原取消行为。
	GracefulProfileSearchRefresh bool `yaml:"graceful_profile_search_refresh"`

	// GracefulIndexSearchRefresh 让成功的索引快照刷新等待旧查询结束；缺省 false 保持原取消行为。
	GracefulIndexSearchRefresh bool `yaml:"graceful_index_search_refresh"`

	// DisableVectorSnapshotWarm 仅跳过可选整库向量预测快照预热；默认 false。
	// 不影响元数据刷新、实际向量查询、TTL 或缓存质量门。
	DisableVectorSnapshotWarm bool `yaml:"disable_vector_snapshot_warm"`

	ContextWindowTokens int `yaml:"context_window_tokens"`
	ChunkTokens         int `yaml:"chunk_tokens"`
	ChunkOverlapTokens  int `yaml:"chunk_overlap_tokens"`
	DenseCandidates     int `yaml:"dense_candidates"`
	SparseCandidates    int `yaml:"sparse_candidates"`
	FusedCandidates     int `yaml:"fused_candidates"`
	RerankCandidates    int `yaml:"rerank_candidates"`
	QueryBudgetMS       int `yaml:"query_budget_ms"`
	// MaxPromptTokens bypasses L3 lookup and learning. Zero leaves input length unbounded.
	MaxPromptTokens int `yaml:"max_prompt_tokens"`
	// MaxQuestionBytes bounds the final user question. Zero uses 2800 UTF-8 bytes.
	MaxQuestionBytes        int `yaml:"max_question_bytes"`
	LongPromptTokens        int `yaml:"long_prompt_tokens"`
	LongPromptQueryBudgetMS int `yaml:"long_prompt_query_budget_ms"`
	// CompleteLookup waits for the complete semantic decision before origin.
	// It disables foreground query/sync performance deadlines, not caller
	// cancellation, bounded admission, dependency timeouts or background budgets.
	CompleteLookup bool `yaml:"complete_lookup"`
	// CompleteLookupMaxWorkflows bounds all admitted complete lookups, including
	// shared waiters. Zero uses M8's documented default of 64; model slots do not change.
	CompleteLookupMaxWorkflows CompleteWorkflowLimit `yaml:"complete_lookup_max_workflows"`
	// SyncBudgetMS 是整条同步查询的可选总预算（毫秒），覆盖等槽、stage1、embedding、
	// 向量检索和 rerank。0 = 不启用，继续只使用 query_budget_ms。它是实验候选，不是最优值。
	SyncBudgetMS int `yaml:"sync_budget_ms"`
	// The optional ceilings apply when this model has requests waiting to route.
	OverloadQueryBudgetMS int                       `yaml:"overload_query_budget_ms"`
	OverloadSyncBudgetMS  int                       `yaml:"overload_sync_budget_ms"`
	ProfileQueueCapacity  int                       `yaml:"profile_queue_capacity"`
	MaxEntries            int                       `yaml:"max_entries"`
	TTLSeconds            int                       `yaml:"ttl_seconds"`
	ShadowSampleRatio     float64                   `yaml:"shadow_sample_ratio"`
	Score                 SemanticScoreConfig       `yaml:"score"`
	Embedding             SemanticEmbeddingConfig   `yaml:"embedding"`
	VectorStore           SemanticVectorStoreConfig `yaml:"vector_store"`
	Reranker              SemanticRerankerConfig    `yaml:"reranker"`
	// Stage1 是 L3 第一阶段（纯本地候选规划，零网络）的参数。整段缺失时
	// M8 的 Stage1Options 默认值接管；本段任何一个键都不改变判定口径，
	// 只改变「先付网络还是先做本地判定」。
	Stage1 SemanticStage1Config `yaml:"stage1"`
	// MaxConcurrentQueries 是 L3 查询（第二阶段）的并发上限。0 表示未配置，
	// 由 M8 的 DefaultSemanticTuning() 接管（16）。
	//
	// 为什么必须有它：L3 的 embedding / 重排是**外部服务**。没有并发上限时，
	// 一次压测会把重排服务打爆，反过来把每一条未命中请求（包括不做 L3 的那些）
	// 一起拖长——缓存查询从"省时间"变成"加时间"。
	MaxConcurrentQueries int `yaml:"max_concurrent_queries"`
	// AcquireTimeoutMS 是「等一个 L3 查询并发槽位」的上限（毫秒）。
	// 0 表示未配置，由 M8 默认值接管（2ms）。拿不到槽位立即回源，**不排队**。
	AcquireTimeoutMS int `yaml:"acquire_timeout_ms"`
	// MinStage2BudgetMS 是进入第二阶段前要求的**客户端剩余 deadline**（毫秒）。
	//
	// ⚠️ **它是本段唯一用指针表达的准入键，而 0 在这里是合法且有明确语义的
	// 运行取值**：M8 的 `normalizeSemanticTuning` **特意用 `< 0` 而不是
	// `<= 0`** 收敛它（其余准入键一律 `<= 0`），`admitStage2` 也正用
	// `> 0` 判断 ⇒ **0 = 不做预算门（闸门关闭）**是设计意图。
	//
	// 用普通 int 会把这个合法运行点变成**无法从 YAML 表达**：
	//
	//	不写           → 0 → M12 补 M8 默认值 → 生效 20ms（有门）
	//	显式写 0       → 0 → 同一个值          → 生效 20ms（有门）← 想关关不掉
	//
	// 因此这里必须有"是否配置"这一位。**不要**把它改回 int，也不要因此把
	// 其余 12 个准入键也改成指针：那 12 个的 0 在各自语义里就是"未配置"，
	// 改动它们会改掉既有语义（见 docs/interfaces/config.md 的 13 键表）。
	//
	//	nil  = 未配置 → M12 写 M8 的默认值（`DefaultSemanticTuning()`，20ms）
	//	&0   = 显式关闭预算门
	//	&n>0 = 显式门槛
	MinStage2BudgetMS *int `yaml:"min_stage2_budget_ms"`
	// FPSampleCapacity 是 false positive 脱敏样本环的容量（只存哈希与分数）。
	// 0 表示未配置，由 M8 默认值接管（64）。
	FPSampleCapacity int `yaml:"fp_sample_capacity"`
	// Breaker 是 L3 三个外部依赖（embedding / 向量库 / 重排）的熔断参数。
	// 它守的是 M8 自己的依赖，**不是** M4 的实例熔断。
	Breaker SemanticBreakerConfig `yaml:"breaker"`
}

// SemanticStage1Config 是 L3 第一阶段（本地候选规划）的配置契约。
//
// 第一阶段只做本地判定：围栏分桶 → 槽位取交集 → 关键词倒排 → 既有的槽位硬门。
// 它与第二阶段的区别不是"更宽松"，而是**更便宜**：判定的规则一字未改，只是把
// 「已经注定被拒的候选」在联网之前丢掉。
//
// 零值语义统一为「未配置」：本段任何数值键为 0 时由 M8 的 DefaultStage1Options()
// 接管；负数是非法值，加载即失败（允许负数只会把"配错了"变成"静默按默认跑"）。
type SemanticStage1Config struct {
	// Enabled 是指针语义（与 cache.l1_admission.enabled 同一约定）：
	// 缺失（nil）= 采用 M8 的默认策略（开启）；显式 false = 关闭第一阶段，
	// 退化成改造前的单阶段行为，用于 A/B 消融对照。
	//
	// 用普通 bool 会让"配置里没写"与"显式关闭消融基线"都变成 false，
	// 第一阶段静默失效——而这两者的正确行为恰好相反。
	Enabled   *bool `yaml:"enabled"`
	FenceOnly bool  `yaml:"fence_only"`
	// LocalBudgetUS 是本地计算预算（微秒）。0 → M8 默认 2000（2ms）。
	// 超预算即升级到第二阶段，**绝不让本地阶段变成新的瓶颈**。
	LocalBudgetUS int `yaml:"local_budget_us"`
	// IndexRefreshMS 是本地索引的新鲜度窗口（毫秒），同时是多副本写入可见性的
	// 上界。0 → M8 默认 30000。超过它未刷新即不再允许"确定无候选"的判定。
	// 显式配置时必须小于 ttl_seconds 折算出的毫秒数。
	IndexRefreshMS int `yaml:"index_refresh_ms"`
	// IndexMaxEntries 是本地索引的条目上限。0 → 沿用 max_entries。
	IndexMaxEntries int `yaml:"index_max_entries"`
	// PostingFanout 是关键词候选集的上限。0 → M8 默认 64。
	// 超过它说明索引粒度不足（本地剪枝会退化成另一份近似检索），升级到第二阶段。
	PostingFanout int `yaml:"posting_fanout"`
	// RepeatMissTTLMS 是"同一围栏 + 同一问题刚判过不命中"的负缓存时长（毫秒）。
	//
	// **0 是有意义的取值：默认关闭。** 它天然是漏召回的来源（期间新写入的条目
	// 本可命中），只有在 A/B 逐条蕴含验收通过后才允许打开。
	RepeatMissTTLMS int `yaml:"repeat_miss_ttl_ms"`
	// RepeatMissCapacity 是负缓存容量。0 → M8 默认 4096。
	// 只在 repeat_miss_ttl_ms > 0 时才会被用到。
	RepeatMissCapacity int `yaml:"repeat_miss_capacity"`
}

// SemanticBreakerConfig 是 L3 依赖（embedding / 向量库 / 重排）的熔断参数。
//
// 为什么 L3 需要自己的熔断：L3 是 failure-open 的，依赖挂掉**不影响正确性**，
// 但每一条未命中请求都会去付满一次 timeout。「不影响正确性」不等于
// 「不影响性能」——故障期必须能快速止损，并留下可见的跳过计数。
type SemanticBreakerConfig struct {
	// FailureThreshold 是连续失败多少次打开熔断。0 → M8 默认 5。
	FailureThreshold int `yaml:"failure_threshold"`
	// OpenMS 是熔断打开时长（毫秒）。0 → M8 默认 3000。到期后放一条探测（半开）。
	OpenMS int `yaml:"open_ms"`
}

// SemanticScoreConfig 是证据约束判定的四项分数与安全阈值。
// 四个权重在启用 L3 时必须全部非负且和为 1。
type SemanticScoreConfig struct {
	Question  float64 `yaml:"question"`
	Evidence  float64 `yaml:"evidence"`
	Session   float64 `yaml:"session"`
	Slots     float64 `yaml:"slots"`
	Threshold float64 `yaml:"threshold"`
	Margin    float64 `yaml:"margin"`
}

// SemanticEmbeddingConfig 描述查询和异步 Context Profile 使用的向量服务。
// API key 必须由环境变量展开，不能直接写入仓库配置。
type SemanticEmbeddingConfig struct {
	LanguageMode      string   `yaml:"language_mode"`
	Endpoints         []string `yaml:"endpoints"`
	Strategy          string   `yaml:"strategy"`
	Endpoint          string   `yaml:"endpoint"`
	Model             string   `yaml:"model"`
	APIKey            string   `yaml:"api_key"`
	TimeoutMS         int      `yaml:"timeout_ms"`
	MaxProbeLatencyMS int      `yaml:"max_probe_latency_ms"`
}

// SemanticVectorStoreConfig 描述语义索引。driver=memory 仅允许 shadow 开发与单元测试；
// enforce 必须使用 qdrant，以保证重启后索引与版本边界可追溯。
type SemanticVectorStoreConfig struct {
	ScrollPageSize int    `yaml:"scroll_page_size"`
	Driver         string `yaml:"driver"`
	Address        string `yaml:"address"`
	Collection     string `yaml:"collection"`
	APIKey         string `yaml:"api_key"`
	// Zero preserves the shared dependency gate; positive isolates dense reads.
	SearchConcurrency int `yaml:"search_concurrency"`
	// HNSWEF 为远端向量索引的搜索宽度；0 保留驱动默认值。
	HNSWEF    int `yaml:"hnsw_ef"`
	TimeoutMS int `yaml:"timeout_ms"` // Redis Stack FT.SEARCH only.
}

// SemanticRerankerConfig 描述 Top-N 候选的交叉重排服务。
type SemanticRerankerConfig struct {
	Endpoints                    []string `yaml:"endpoints"`
	Strategy                     string   `yaml:"strategy"`
	Equivalence                  bool     `yaml:"equivalence"`
	Endpoint                     string   `yaml:"endpoint"`
	Model                        string   `yaml:"model"`
	APIKey                       string   `yaml:"api_key"`
	TimeoutMS                    int      `yaml:"timeout_ms"`
	MaxConcurrentDocuments       int      `yaml:"max_concurrent_documents"`
	MinRPCBudgetMS               int      `yaml:"min_rpc_budget_ms"`
	MaxQueueWaitMS               int      `yaml:"max_queue_wait_ms"`
	MaxProbeLatencyMS            int      `yaml:"max_probe_latency_ms"`
	DeduplicateEquivalentAnswers bool     `yaml:"deduplicate_equivalent_answers"`
}

// CompiledDomainPolicy is loaded with the startup configuration.
func (c SemanticCacheConfig) CompiledDomainPolicy() *guardpolicy.CompiledPack {
	return c.domainPolicy
}

// MultilingualEmbedding selects dense-first retrieval across scripts.
// TaskASTActive defaults to the existing symbolic guard for older profiles.
func (c SemanticCacheConfig) TaskASTActive() bool {
	return c.TaskASTEnabled == nil || *c.TaskASTEnabled
}

func (c SemanticCacheConfig) MultilingualEmbedding() bool {
	return c.Embedding.LanguageMode == "multilingual"
}

func (c SemanticCacheConfig) CompiledBilingualLexicon() *bilingual.Lexicon {
	enabled := !c.MultilingualEmbedding()
	if c.BilingualBridge != nil {
		enabled = *c.BilingualBridge
	}
	if !enabled {
		return nil
	}
	if c.bilingualLexicon != nil {
		return c.bilingualLexicon
	}
	return bilingual.Default()
}
