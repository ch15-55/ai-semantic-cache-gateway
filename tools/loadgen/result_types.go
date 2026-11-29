// 模块边界声明
// 职责 逐请求记录和聚合摘要字段。
// 接口文档 docs/interfaces/tooling.md

package main

import (
	"time"
)

// Sample 是一次请求的测量结果。
type Sample struct {
	TokenObservation       *tokenObservationReport `json:"-"`
	tokenObserver          *tokenObserver
	presentation           *presentationSink
	httpTerminalTime       time.Time
	evidenceSequence       uint64
	evidenceWriteNS        int64
	evidenceError          string
	DispatchGranted        bool
	DispatchGrantedAt      time.Time
	DispatchGrantedNS      int64
	HTTPStartedAt          time.Time
	TerminalAt             time.Time
	TerminalNS             int64
	TerminalClass          string
	TransportError         string
	TransportErrorClass    string
	ControlCause           string
	TargetURL              string
	RunID                  string
	ScheduledAt            time.Time
	ClientAttempts         int
	RequestState           string
	FirstFrameObserved     bool
	FirstContentObserved   bool
	UsageObserved          bool
	OutputUnitsValid       bool
	ResponseComplete       bool
	FirstFrameElapsedNS    int64
	FirstContentElapsedNS  int64
	LastContentElapsedNS   int64
	TotalElapsedNS         int64
	DispatchLagNS          int64
	ConnectionWaitObserved bool
	ConnectionWaitNS       int64
	// ConnectionEstablishedUnixNS 是 TCP 建连完成的墙钟时刻（UnixNano）。
	//
	// 缺测时为 0 且 ConnectionEstablishedObserved 为 false——「没测到」
	// 与「测到的 0」必须能区分。
	ConnectionEstablishedObserved bool
	ConnectionEstablishedUnixNS   int64
	ClientTPOTState               string
	GenerationState               string
	Index                         int
	RequestID                     string
	Kind                          string // "repeat" 或 "new"
	// WorkerIndex is the 1-based shard worker in closed-loop sharded replay;
	// zero means the shared FIFO scheduler was used.
	WorkerIndex               int
	BackendID                 string
	CacheState                string
	CacheOutcome              string
	CacheJoinEnterUnixNS      int64
	CacheJoinWakeUnixNS       int64
	CacheLeaderCompleteUnixNS int64
	StatusCode                int
	// TTFTMS 是首 Token 延迟（毫秒）。非流式请求为总耗时。
	TTFTMS float64
	// FirstVisibleTTFTMS is time to the first nonempty assistant content delta.
	// It is zero when the stream contains no visible content or is non-streaming.
	FirstVisibleTTFTMS float64
	// FirstVisibleTTFTUpperBound marks events sharing the start clock tick;
	// TotalMS is retained as a conservative upper bound instead of recording zero.
	FirstVisibleTTFTUpperBound bool
	// TPOTMS 是每输出 Token 耗时（毫秒）。无法测得时为 0。
	TPOTMS float64
	// MockDecodeTPOTMS is the Mock's measured decode wall time divided by its
	// completed output work units. It is deliberately separate from TPOTMS,
	// which remains the client frame-interval estimate for historical CSVs.
	MockDecodeTPOTMS     float64
	MockDecodeDiagnostic bool
	// TotalMS 是请求总耗时。
	TotalMS float64
	// PromptTokens / CompletionTokens 来自 usage。
	PromptTokens     int
	CompletionTokens int
	// Error 非空表示该请求失败。
	Error string
	// InFlight 表示该请求在压测窗口结束时仍在进行，被主动取消。
	//
	// 必须与"真正的失败"区分开：测量窗口是硬边界，边界上必然有
	// 若干请求正在飞行。把它们计入失败率会让报告出现假的错误率，
	// 而且这个比例随并发升高而增大，会误导"高并发下网关不稳定"的结论。
	InFlight  bool
	StartedAt time.Time
	// PrepNS 是 StartedAt 到即将调用 client.Do 的耗时，含 JSON 编码。
	PrepNS int64
	// WroteRequestNS / FirstResponseHeaderNS 从 StartedAt 起算。
	// 它们把“请求还没进网关”和“网关已经回了响应头”分开。
	WroteRequestNS                   int64
	FirstResponseHeaderNS            int64
	WroteRequestObserved             bool
	FirstResponseHeaderObserved      bool
	WroteRequestEvents               int
	FirstResponseHeaderEvents        int
	ResponseHeadersAvailableNS       int64
	ResponseHeadersAvailableObserved bool
	clientTrace                      *clientTraceState

	// diag 是该请求的实时诊断上下文（默认关闭时恒为 nil）。
	//
	// 它只承载旁路诊断状态（看门狗登记、传输错误登记），
	// 不影响任何计量字段，因此不进 CSV、不进 manifest。
	diag *diagRequest

	// TraceIndex 是这条样本对应的轨迹序号（非轨迹模式恒为 0）。
	// 它是两面配对的键：只有把"基线的第 i 条"和"网关的第 i 条"
	// 放在一起比，延迟差异才排除了输入差异。
	TraceIndex int
	// Warmup 表示该样本来自预热段：写入 CSV 以保持原始数据完整，
	// 但不参与统计。
	Warmup bool
	// DispatchLagMS 是"实际派发时刻 − 计划派发时刻"（毫秒）。
	//
	// 它回答一个容易被忽略的问题：这一面到底撑住了额定供给速率吗？
	// 持续为正且量级接近请求耗时，说明这个面已经饱和、开始积压——
	// 此时"请求数相同"仍然成立（轨迹保证），但"负载相同"已经不成立，
	// 因为积压本身就是排队延迟的来源。
	DispatchLagMS float64

	// --- 逐请求正确性标记（2026-09-25 追加，CSV 里追加在既有 18 列之后）---
	//
	// 为什么需要它们：`kind`（repeat / new）**不能**当正确性黄金标准。
	// 实测证据：旧版的 new 请求只有一句话模板，1182 条里 30 个字符有 21 个
	// 是公共前缀，语义模型看它们几乎一样，于是在 L3 消融里出现「new 请求
	// 命中」——那是误命中，但只看 kind 分不出来。
	//
	// CacheLayer 来自响应头 `X-Cache-Layer`（L1/L2/L3；直连后端或未命中时为
	// 空）。它把"命中了哪一层"变成逐请求可读的量，是语义正确性四象限的
	// 判定依据之一。
	CacheLayer string
	// IntentID 是这条请求的意图标识：同一意图的改写共享同一个 id。
	IntentID string
	// ExpectedL3Hit 表示这条请求**应当**被缓存命中并返回 ExpectedAnswerID
	// 对应的答案。false 的行一旦命中 L3，就是一次误命中。
	ExpectedL3Hit bool
	// ExpectedAnswerID 是这条请求应当得到的答案标识。
	ExpectedAnswerID string
	// RewriteKind 是这条请求相对锚点的形态：
	// anchor / rewrite_light / rewrite_medium / rewrite_heavy / negative / distinct。
	RewriteKind string
	// Mutation 是相对锚点改动的维度（wording_* / slot_count / slot_target /
	// slot_polarity / topic）。
	Mutation string
	// ChangedSlots 是改动的槽位清单，分号分隔（便于按改写幅度分组统计）。
	ChangedSlots string
	// AnswerFingerprint 是**响应字节**的散列（前 16 位十六进制），不是内容本身。
	//
	// 用途：核对"命中的是不是同一份答案"。同一意图的首次响应与它之后被缓存
	// 回放的响应，指纹必须相同；而一次误命中返回的是**别的意图**的答案，
	// 指纹必然不同。这就是「命中后答案不一致」这一类能被实测出来的原因。
	// 空值表示没有读到响应体（失败或未收到数据）。
	AnswerFingerprint string

	// --- 输出长度档位（2026-09-26 追加，CSV 里追加在既有 26 列之后）---
	//
	// LengthTier 是这条请求所属的长度档位（short / medium / long / xlong…）。
	// 未启用 -length-mix 时为空串——那时全部请求是同一个长度，没有档位可言。
	LengthTier string
	// MaxTokens 是这条请求**实际发出**的 max_tokens（档位上限，或未启用档位时的
	// cfg.MaxTokens）。它是"这条请求被允许输出多长"的原始记录，与
	// CompletionTokens（后端实际输出多长）配对，才看得出上限有没有生效。
	MaxTokens int
}

// Result 是一次压测的汇总。
type Result struct {
	Control     *runControl
	Protocol    map[string]any
	Label       string
	BaseURL     string
	Concurrency int
	// TargetRPS 是所有 worker 共同分摊的总目标速率（0 表示闭环模式）。
	TargetRPS float64
	// Mode 是负载模式：open（开环，固定速率）或 closed（闭环，固定并发）。
	Mode     string
	Duration time.Duration

	Samples []Sample

	// 成功与失败
	Total                           int
	Success                         int
	Failed                          int
	InFlight                        int
	OutsideSendWindow               int
	MissingVisibleContent           int
	FirstVisibleTTFTUpperBoundCount int
	ExpectedMockDecode              int
	ObservedMockDecode              int
	CacheOutcomeCounts              map[string]int

	// 延迟分位数（毫秒）
	TTFTMean             float64
	TTFTP50              float64
	TTFTP95              float64
	TTFTP99              float64
	FirstVisibleTTFTMean float64
	FirstVisibleTTFTP50  float64
	FirstVisibleTTFTP95  float64
	FirstVisibleTTFTP99  float64
	TPOTMean             float64
	TPOTCount            int
	TPOTP50              float64
	TPOTP99              float64
	MockDecodeTPOTMean   float64
	MockDecodeTPOTCount  int
	MockDecodeTPOTP99    float64
	TotalP99             float64

	// 吞吐
	QPS          float64
	TokensPerSec float64
	// BackendGenerations / BackendOutputTokens exclude stored hits and merge waiters.
	BackendGenerations  int
	BackendOutputTokens int

	// 缓存
	CacheHits   int
	CacheMerged int
	CacheMiss   int
	CacheBypass int

	// 按请求类型拆分（报告需要切片对比，防止缓存命中掩盖网关开销）
	RepeatTTFTP99 float64
	NewTTFTP99    float64
	RepeatCount   int
	NewCount      int

	// OfferedRate 是本窗口"实际派发出去"的速率（req/s）。
	//
	// 开环模式的立论前提是"两个面在相同时间窗内接受相同数量的请求"。
	// 但只要 worker 数不够，这个前提就会静默失效：
	// 每个 worker 必须等上一个请求返回才能取下一个节拍，
	// 于是实际速率被压到 workers/平均耗时，与设定的 TargetRPS 无关。
	//
	// 实测踩过这个坑：8 个 worker、请求耗时约 0.75s 时，
	// 目标 23 req/s 实际只发出 10.7 req/s；而两个面的耗时不同，
	// 发出的请求数也就不同——对照实验的公平前提被破坏，
	// 表面上却只看到"网关吞吐更高"这种像是优点的结论。
	OfferedRate float64
	// RateDeficitPct 是相对 TargetRPS 的缺口百分比。
	// 显著大于 0 说明本次运行**不是**有效的开环实验。
	RateDeficitPct float64
	// RateOK 表示实际派发速率是否达到目标的 95%。
	RateOK bool

	// WarmupSamples 是被排除在统计之外的预热样本数。
	WarmupSamples int

	// ByCache 按缓存状态拆分延迟。
	//
	// 为什么必须有这个拆分：网关面约一半请求命中缓存（一次性回放整段回答），
	// 这些请求的 TTFT 只有几毫秒，会把"整体 TTFT"整体拉低；
	// 而它们**没有逐 Token 时间序列**，所以也不进 TPOT。
	// 于是"网关 TPOT"实际只是"未命中那部分请求的 TPOT"，
	// 与基线的全体请求 TPOT 不是同一批样本。
	// 把整体与未命中分开报，是这两个指标能被正确解读的前提。
	ByCache map[string]CacheStat

	// 派发迟到量的分布（轨迹模式）。
	LagP50 float64
	LagP95 float64
	LagP99 float64
	LagMax float64

	// TracePath / TraceMode / PlannedSpan 说明本次是否轨迹回放。
	TracePath   string
	TraceMode   bool
	PlannedSpan time.Duration

	// RepeatMode 记录本次重复面的形态（exact / semantic），
	// 使汇总 JSON 自带"这批数据是什么口径"的说明。
	RepeatMode string
	// NegativeRatio 记录重复面里硬负样本的占比（仅 semantic 模式有意义）。
	NegativeRatio float64
	// NegativeShare 记录**独立安全集**占总请求的比例（<0 表示未启用该口径）。
	//
	// 汇总 JSON 必须同时带上它与 RepeatRatio：只看 RepeatRatio 会把
	// "重复面里混了 20% 硬负样本"误读成"50% 的请求都是真正的语义改写"——
	// 上一轮实测标称 repeat 50.6%、真正语义改写只有 40.6%，就是这个歧义。
	NegativeShare float64

	// Semantic 是逐请求正确性分类（四象限口径见 docs/interfaces/tooling.md）。
	//
	// 它回答的是 kind 回答不了的问题：`kind=new` 的请求命中 L3 时，
	// 到底是"合理命中"还是"误命中"。判据是逐请求的 expected_l3_hit
	// 与实测的 X-Cache-Layer，再加上响应指纹的一致性核对。
	Semantic SemanticStat

	// LengthMixSpec 是本次运行的长度档位构成（-length-mix 原文，空 = 未启用）。
	LengthMixSpec string
	// LengthTierOrder 是档位在参数里的书写顺序（汇总 JSON 与打印都按它排，
	// 避免 map 顺序随机导致同一份数据两次生成的文件不同）。
	LengthTierOrder []string
	// ByLengthTier 是按长度档位拆分的统计。
	//
	// 为什么必须单独拆：分池实验的全部结论都要按档看——短档关心 TTFT 与队列，
	// 长档关心 TPOT 与剩余 Token。只看整体分位数会把两者混在一起，
	// 掩掉"长请求把短请求的 TTFT 顶上去了"这类正是要测的干扰。
	ByLengthTier map[string]LengthStat
	// LengthTiersDistinct 表示各档**实测**输出长度两两不重叠。
	// false 说明有档位在数据上分不开，按档统计的解释不成立（见 LengthTierOverlap）。
	LengthTiersDistinct bool
	// LengthTierOverlap 是实测区间重叠的档位对（如 "medium↔long"）。
	LengthTierOverlap []string
}

// LengthStat 是某一输出长度档位的统计。
//
// Completion* 来自后端返回的 usage.completion_tokens：它是**实测输出长度**，
// 与 MaxTokens 上限配对就能判断该档的上限有没有真正生效（Pinned）。
type LengthStat struct {
	Tier string
	// Share 是计划占比，Ceiling 是该档发出的 max_tokens。
	Share   float64
	Ceiling int
	// Count 是参与统计的条数（不含预热、失败与窗口边界未完成）。
	Count int
	// CompletionMin/P50/P95/Max/Mean 是实测输出长度分布。
	CompletionMin  int
	CompletionP50  int
	CompletionP95  int
	CompletionMax  int
	CompletionMean float64
	// Pinned 表示实测输出长度**恒等于**上限（该档长度完全受控）。
	Pinned bool
	// TTFTP50/TTFTP99 与 TPOTMean 是这一档的延迟（按档看才是分池实验的分母）。
	TTFTP50  float64
	TTFTP99  float64
	TPOTMean float64
	// TPOTCount 是有自身后端解码工作的样本数；回放与合并等待者不计入。
	TPOTCount int
}

// SemanticStat 是语义缓存的逐请求正确性统计。
//
// 四象限（口径与文档一致）：
//
//	1 语义重复正确命中：改写行命中 L3，且响应指纹属于该意图生成过的答案
//	2 新请求误命中    ：expected_l3_hit=false 的行命中了 L3（返回了别人的答案）
//	3 命中后答案不一致：命中 L3 但响应指纹不在该意图的生成集合里
//	4 未命中正确回源  ：expected_l3_hit=false 的行没有命中任何缓存层
type SemanticStat struct {
	// 按改写形态分组（rewrite_light / rewrite_medium / rewrite_heavy /
	// negative / distinct / anchor）。
	ByRewriteKind map[string]KindStat

	// RewriteRows / L3Hits：应当命中的改写行数与其中真正命中 L3 的行数。
	RewriteRows int
	RewriteL3   int
	// ExpectedTrueRows / ExpectedTrueNoCache：期望命中却没有命中任何缓存层的行数（FN）。
	ExpectedTrueRows    int
	ExpectedTrueNoCache int
	// UnexpectedL3：期望不命中却命中了 L3 的行数。
	//
	// ⚠️ 必须再拆一层，否则会**过度声称**伤害：
	//   - 跨意图命中（CrossIntent）：返回的答案属于**别的意图** —— 用户拿到的是
	//     别人的答案，这才是真正的误命中；
	//   - 同意图复用（SameIntent）：返回的答案属于**同一个 intent_id**。这只可能
	//     出现在硬负样本族里（同一变异轴的多个礼貌语变体共享 intent_id）；
	//     答案语义上仍然是这道题的答案，**不计入误命中**，单独报告。
	UnexpectedL3             int
	UnexpectedL3CrossIntent  int
	UnexpectedL3SameIntent   int
	UnexpectedL3Unattributed int
	// UnexpectedL3OnAnchorAnswer 是 UnexpectedL3 里**最严重**的一个子类：
	// 命中返回的答案可归属于**锚点族**（intent_id 形如 `anchor-<题号>`）。
	//
	// 与 CrossIntent 的关系：它一定是 CrossIntent 的子集（负样本的 intent_id
	// 不可能是 anchor-\*），但它把"拿到了**正常用户的**答案"从"拿到了**另一条
	// 同样不该命中的负样本**的答案"里分出来——后者是压测语料自污染，
	// 前者才是真正会把用户答案张冠李戴的失败。两者混在一个数字里
	// 既会高估危害（把语料问题算成产品问题），也会低估危害（把真错答稀释掉）。
	UnexpectedL3OnAnchorAnswer int
	// UnexpectedL3Distinct / UnexpectedL3Negative：上一条按来源拆分。
	UnexpectedL3Distinct int
	UnexpectedL3Negative int

	// L3HitRows 是全部命中了 L3 的行数（含预期内与预期外）。
	L3HitRows int
	// L3HitConsistent：命中 L3 且响应指纹属于该意图生成过的答案。
	L3HitConsistent int
	// L3HitInconsistent：命中 L3 但指纹不属于该意图的任何一次真实响应
	// ——这些就是「命中后答案不一致」的实证。
	L3HitInconsistent int
	// L3HitUnverifiable：该意图没有任何"真实生成"的行可供比对
	// （只记无法核对，不当作不一致）。
	L3HitUnverifiable int
	// FingerprintRows 是带指纹的样本数（无响应体时为 0，说明这一列不可用）。
	FingerprintRows int
}

// KindStat 是某一改写形态下的命中分布。
type KindStat struct {
	Rows       int
	L1Hits     int
	L2Hits     int
	L3Hits     int
	OtherHits  int
	NoCacheHit int
}

// CacheStat 是某一缓存状态下的延迟统计。
type CacheStat struct {
	Count int
	// TPOTCount 与 Count 不同：缓存回放和合并等待没有自己的解码阶段。
	TPOTCount int
	TTFTP50   float64
	TTFTP95   float64
	TTFTP99   float64
	TTFTMean  float64
	TPOTMean  float64
	TPOTP99   float64
}

// cacheAcc 是 summarize 内部按缓存状态分桶的累加器。
type cacheAcc struct {
	ttft []float64
	tpot []float64
}
