// --- 模块边界声明 ---
// 模块: M13 仿真后端 (services/mock-backend/)
// 职责 Mock 服务装配、随机源和生命周期。
// 允许修改: 本文件、services/mock-backend/ 下的文件。
// 禁止修改: 容量参数（-queue-threshold / -max-inflight）是三处启动路径共享的契约，
//           改动必须同步 README.md、deploy/start.ps1、deploy/start.sh、docker-compose.yml。
// 接口文档: docs/interfaces/mock-backend.md
// 改接口时必须同步: docs/interfaces/mock-backend.md
// ---

// Command mock-backend 模拟一个 vLLM 风格的后端推理实例。
//
// 赛题初赛评分表明确要求"基于 Mock 服务的仿真测试报告"，因为参赛者拿不到
// 大规模真机。这个 Mock 的作用不是"假装有模型"，而是精确复现真机会出现的
// 四类问题，让网关的调度与保护逻辑可被验证：
//
//  1. 节点快慢不一        -> --base-latency / --tpot 逐节点配置
//  2. 负载升高后排队恶化  -> 内置排队模型，并发超过阈值后延迟上升
//  3. 节点随机报错/过载   -> --error-rate 返回 5xx 或 429
//  4. 节点宕机与恢复      -> --down 开关，或运行时用 --admin-addr 动态切换
//
// 它同时暴露 /health 与 /metrics，指标名与 vLLM 保持一致，因此网关的
// 健康探测、负载采集与熔断逻辑无需为 Mock 写特例代码——换成真 vLLM 时
// 走的是同一条代码路径，这是"仿真报告可迁移到真机"的前提。
package main

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var version = "0.3.0"

// Engine 是 Mock 推理引擎的状态与配置。
type Engine struct {
	configMu                 sync.RWMutex
	maxRequestBodyBytes      int64
	requestReadTimeout       time.Duration
	seed                     int64
	nodeID                   string
	diagnosticTimings        bool
	reasoningTokens          int
	pd                       pdInterference
	physicalPD               mockPD
	stageTimingHeader        bool
	deterministicRequestSeed bool
	answerFixture            *answerFixture
	answerFixtureMiss        string
	unavailableRate          float64

	// modelName 是 vllm:* 指标上 model_name 标签的取值。
	//
	// 为什么必须可配置（实测缺陷）：网关 M5 采集的默认口径是按
	// model_name = endpoints[].backend_model 精确过滤样本；两者对不上时
	// **每一条样本都会被筛掉**。表现是访问日志里 metrics_scrape_failed
	// 每轮刷屏（实测 87 次/轮）而成功记录为 0，/metrics 上四个实例 gauge
	// （gpu / kv / decode_queue / decoding_tokens）一个都不出现，
	// 调度器只能把 gpu 与队列两项按"不确定"（0.5）处理。
	//
	// 默认值 "mock" 与历史行为**逐字节一致**；只有显式传 -model-name
	// 才会改变标签，因此不影响任何既有实验的可比性。
	modelName string

	// kvPoolTokens / kvTokensPerRequest 是 KV Cache 使用率的建模参数。
	//
	// 与 gpu_cache_usage_perc（并发/32 的水位代理）不同，KV 使用率按
	// **token 容量**计算，回答"还能装多少上下文"。这两个参数只影响
	// /metrics 上 vllm:kv_cache_usage_perc 的读数，**不参与任何延迟计算**：
	// 改动它们不会改变 Mock 的速率—延迟特性。
	kvPoolTokens       int64
	kvTokensPerRequest int64

	// 基础时延配置
	baseLatency time.Duration // 首 Token 之前的固定开销（模拟 prefill + 调度）
	tpot        time.Duration // 每个输出 Token 的耗时
	tokensMin   int
	tokensMax   int

	// 故障注入
	errorRate float64 // 返回 5xx 的概率
	// errorStatus 是故障注入时返回的状态码，默认 500。
	//
	// 为什么要能改：500（请求被处理但出错）与 503（后端此刻不可用）
	// 在网关侧触发的行为完全不同——前者不重试，后者会换节点重试。
	// 只有能分别注入，才能把"重试救回了多少"测出来。
	errorStatus int
	overloadErr float64 // 返回 429 的概率
	down        atomic.Bool

	// 排队模型
	queueThreshold int           // 超过此并发数开始出现排队延迟
	queueSlope     time.Duration // 每超出一个并发所增加的等待时间
	// maxQueueDelay 是排队延迟的上限。
	maxQueueDelay time.Duration
	// maxInflight 是并发硬上限，超过即返回 503。
	maxInflight int

	// prefixCache 模拟 vLLM 的 enable_prefix_caching。
	//
	// 真实引擎把已算过的前缀 KV 留在显存里，同前缀的下一个请求只需
	// prefill 新增部分，首 Token 延迟大幅下降。这是"网关把同前缀请求
	// 送回同一实例"这一优化能产生收益的物理基础。
	//
	// 为什么必须建模：不建模时，实例的 prefill 延迟与"是否见过该前缀"
	// 完全无关，于是**前缀亲和无论做得多好都不可能有任何收益**——
	// 实测表现就是"开启亲和 P99 479ms、关闭亲和 451.7ms，没有差别"。
	// 那不是亲和没用，而是 mock 里根本没有可被复用的 KV。
	prefixMu    sync.Mutex
	prefixLRU   map[string]struct{}
	prefixOrder []string // FIFO 顺序（近似 LRU，足够表达"容量有限会被换出"）
	// prefixCapacity is the number of whole prefixes, or 16 times as many
	// blocks when prefixCacheBlockRunes is set. Zero disables caching.
	prefixCapacity        int
	prefixCacheBlockRunes int
	prefixBlockEntries    map[string]*list.Element
	prefixBlockLRU        list.List
	kvEvents              *mockKVEvents
	prefixAssistantTurn   bool
	unencryptedHTTP2      bool
	http2MaxStreams       int
	// prefixHitFactor 是命中前缀缓存后 prefill 延迟的保留比例。
	// 0.25 表示只需算新增部分的 KV，prefill 降到四分之一。
	prefixHitFactor float64

	// Mock-only sensitivity parameters. The inflight input spans the full request
	// lifecycle; these values do not claim to represent real decode batch size.
	tpotBatchThreshold int     // 在途超过该值后 TPOT 开始变长
	tpotBatchSlope     float64 // 每超出一个在途，TPOT 相对增加的比例
	tpotMaxMultiple    float64 // TPOT 最大放大倍数（上限）
	tpotBatchProfile   string  // 显式选择的敏感性 profile；不是后端校准结论

	// 运行状态
	inflight     atomic.Int64 // 当前并发
	peakInflight atomic.Int64
	completed    atomic.Int64 // 累计完成请求数
	failed       atomic.Int64 // 累计失败请求数
	rejected     atomic.Int64 // 累计因过载被拒数
	cacheHits    atomic.Int64 // Prefix hits, counted in blocks in block mode.
	// queued 是"此刻正处在排队等待阶段"的请求数：并发超过 queueThreshold 的
	// 那些请求，在它们被加上的排队延迟期间计入一次。
	//
	// 它是 vllm:num_requests_waiting 的**唯一来源**。该 gauge 以前被硬编码
	// 为 0，后果不是"少一个数字"：网关的 QueueDepth 与 DecodeQueue 两路信号
	// 都会拿到一个**已知的 0**，于是最拥堵的节点在调度器眼里队列最短
	// ——比"未知"更危险，因为未知至少会被按 0.5 处理。
	queued atomic.Int64
	// pendingDecodeTokens 是当前在途请求**尚未产出**的输出 Token 总数，
	// 即 vllm:num_decoding_tokens 的来源：它代表 decode 批次上还压着的
	// 工作量（不是累计值，也不是每秒值）。同样只进指标，不参与延迟计算。
	pendingDecodeTokens atomic.Int64
	// prefixQueries counts whole-prefix lookups or queried blocks in block mode.
	prefixQueries atomic.Int64

	started time.Time
	mu      sync.Mutex
	rnd     *rand.Rand
	rngSeed int64 // Actual effective seed; immutable after engine construction.
}

func newEngine(nodeID string) *Engine {
	e, _ := newEngineWithRNGSeed(nodeID, 0)
	return e
}

func newEngineWithRNGSeed(nodeID string, seed int64) (*Engine, error) {
	if seed < 0 {
		return nil, fmt.Errorf("rng-seed must be nonnegative")
	}
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	return &Engine{
		maxRequestBodyBytes: defaultMaxRequestBodyBytes,
		requestReadTimeout:  defaultRequestReadTimeout,
		errorStatus:         http.StatusInternalServerError,
		seed:                seed,
		nodeID:              nodeID,
		started:             time.Now(),
		rnd:                 rand.New(rand.NewSource(seed)),
		rngSeed:             seed,
		tokensMin:           20,
		tokensMax:           80,
		tpotBatchProfile:    "legacy",
		tpotBatchThreshold:  6,
		tpotBatchSlope:      0.08,
		tpotMaxMultiple:     4.0,
	}, nil
}

type batchSensitivity struct {
	Name        string
	Threshold   int
	Slope       float64
	MaxMultiple float64
}

// batchSensitivityProfiles are controlled model variations, not calibrated
// claims about vLLM or any target inference engine. The legacy profile retains
// the historical default exactly; other profiles exist for sensitivity runs.
var batchSensitivityProfiles = map[string]batchSensitivity{
	"none":             {Name: "none", Threshold: 0, Slope: 0, MaxMultiple: 0},
	"weak":             {Name: "weak", Threshold: 6, Slope: 0.02, MaxMultiple: 2.0},
	"legacy":           {Name: "legacy", Threshold: 6, Slope: 0.08, MaxMultiple: 4.0},
	"alternative-knee": {Name: "alternative-knee", Threshold: 12, Slope: 0.04, MaxMultiple: 2.5},
}

func selectBatchSensitivity(name string, threshold int, thresholdSet bool, slope float64, slopeSet bool, maxMultiple float64, maxMultipleSet bool) (batchSensitivity, error) {
	profile, ok := batchSensitivityProfiles[name]
	if !ok {
		return batchSensitivity{}, fmt.Errorf("未知 tpot-batch-profile %q（可选：none、weak、legacy、alternative-knee）", name)
	}
	if thresholdSet {
		profile.Threshold = threshold
	}
	if slopeSet {
		profile.Slope = slope
	}
	if maxMultipleSet {
		profile.MaxMultiple = maxMultiple
	}
	for _, candidate := range batchSensitivityProfiles {
		if profile.Threshold == candidate.Threshold && profile.Slope == candidate.Slope && profile.MaxMultiple == candidate.MaxMultiple {
			profile.Name = candidate.Name
			return profile, nil
		}
	}
	profile.Name = "custom"
	return profile, nil
}

// randInt 在 [min,max] 内取随机整数（并发安全）。
func (e *Engine) randInt(min, max int) int {
	if max <= min {
		return min
	}
	e.mu.Lock()
	n := e.rnd.Intn(max-min+1) + min
	e.mu.Unlock()
	return n
}

// randFloat 返回 [0,1) 的随机数（并发安全）。
func (e *Engine) randFloat() float64 {
	e.mu.Lock()
	f := e.rnd.Float64()
	e.mu.Unlock()
	return f
}

// Each purpose has its own request-keyed draw: a cache hit or skipped queue
// cannot shift the output work selected for another prompt. The default path
// retains the historical shared RNG and its exact draw order.
func (e *Engine) requestRNG(messages []chatMessage, purpose string) *rand.Rand {
	encoded, _ := json.Marshal(messages)
	identity := strconv.FormatInt(e.seed, 10) + "\x00" + purpose + "\x00" + string(encoded)
	digest := sha256.Sum256([]byte(identity))
	return rand.New(rand.NewSource(int64(binary.LittleEndian.Uint64(digest[:8]))))
}

func (e *Engine) requestInt(messages []chatMessage, purpose string, min, max int) int {
	if !e.deterministicRequestSeed {
		return e.randInt(min, max)
	}
	if max <= min {
		return min
	}
	return e.requestRNG(messages, purpose).Intn(max-min+1) + min
}

func (e *Engine) requestFloat(messages []chatMessage, purpose string) float64 {
	if !e.deterministicRequestSeed {
		return e.randFloat()
	}
	return e.requestRNG(messages, purpose).Float64()
}

func (e *Engine) requestRandomProfile() string {
	if e.deterministicRequestSeed {
		return "seed-messages-sha256-v1"
	}
	return "legacy-rng"
}

// stageLogCh 把阶段日志移出请求收尾。分块传输的结束标记要等处理函数
// 返回之后才写出去；如果在返回前同步 log.Print，网关会在读到 [DONE]
// 之后一直等这个结束标记。满了就丢，避免日志再次堵住生成。
var stageLogCh = make(chan requestStageLog, 4096)

func init() {
	go func() {
		for st := range stageLogCh {
			b, err := json.Marshal(st)
			if err == nil {
				log.Print(string(b))
			}
		}
	}()
}

func main() {
	var (
		seed                     = flag.Int64("seed", 0, "explicit reproducible random seed; omitted retains the historical time-seeded behavior")
		deterministicRequestSeed = flag.Bool("deterministic-request-seed", false, "task-only request-keyed Mock work and injected errors; omitted retains historical shared RNG")
		showVersion              = flag.Bool("version", false, "print program version and exit")
		addr                     = flag.String("addr", "127.0.0.1:9001", "监听地址")
		maxRequestBodyBytes      = flag.Int64("max-request-body-bytes", defaultMaxRequestBodyBytes, "maximum chat request body bytes; must be positive")
		answerFixturePath        = flag.String("answer-fixture", "", "optional exact-request answer fixture; disabled by default")
		answerFixtureMaxBytes    = flag.Int64("answer-fixture-max-bytes", defaultAnswerFixtureMaxBytes, "maximum answer fixture file bytes")
		answerFixtureMiss        = flag.String("answer-fixture-miss", "reject", "unregistered fixture requests: reject or explicit legacy fallback")
		requestReadTimeout       = flag.Duration("request-read-timeout", defaultRequestReadTimeout, "maximum request body read time; must be positive and does not limit generation")
		nodeID                   = flag.String("node-id", "mock-1", "节点标识，会写入日志与指标标签")
		// model-name 决定 vllm:* 指标上 model_name 标签的值。
		//
		// 默认 "mock" 与历史标签值一致（不加参数就是原行为）。它的用途是
		// 让本地 Mock 的标签能对上网关配置里的 endpoints[].backend_model：
		// 默认采集口径是按 model_name 精确过滤，对不上就会**一条样本都采不到**
		// （症状：日志里 metrics_scrape_failed 刷屏、/metrics 上一个实例
		// gauge 都没有）。有了这个参数，本地联调可以两个方向任选——
		// 要么让 Mock 报配置里的模型名，要么用
		// collector.metrics_label_filters 覆盖采集侧的过滤口径。
		modelName       = flag.String("model-name", "mock", "写入 vllm:* 指标 model_name 标签的模型名（需与配置里的 backend_model 对齐才能被默认口径采到）")
		baseLatencyMs   = flag.Int("base-latency-ms", 120, "首 Token 前的固定时延（毫秒），模拟 prefill 开销")
		tpotMs          = flag.Int("tpot-ms", 8, "每个输出 Token 的耗时（毫秒）")
		tpotDuration    = flag.Duration("tpot-duration", 0, "可选的亚毫秒精度 decode 等待时间；正值覆盖 tpot-ms，0 保留原设置")
		tokensMin       = flag.Int("tokens-min", 20, "每次生成的最小 Token 数")
		tokensMax       = flag.Int("tokens-max", 80, "每次生成的最大 Token 数")
		rngSeed         = flag.Int64("rng-seed", 0, "PRNG seed; 0 uses startup time, positive values replay the same draw sequence")
		errorRate       = flag.Float64("error-rate", 0, "返回 500 的概率（0~1）")
		overloadRate    = flag.Float64("overload-rate", 0, "返回 429 的概率（0~1）")
		unavailableRate = flag.Float64("unavailable-rate", 0, "task-only injected HTTP 503 probability; 0 preserves historical random draws")
		queueThreshold  = flag.Int("queue-threshold", 16, "并发超过该值后开始出现排队延迟")
		queueSlopeMs    = flag.Int("queue-slope-ms", 40, "每超出一个并发增加的排队延迟（毫秒）")
		maxQueueDelayMs = flag.Int("max-queue-delay-ms", 1500, "排队延迟上限（毫秒）。真实引擎不会无界排队")
		maxInflight     = flag.Int("max-inflight", 200, "并发硬上限，超过返回 503（模拟 KV 缓存耗尽后的拒绝）")
		// Named curves are controlled sensitivity assumptions, not backend calibration.
		tpotBatchProfile = flag.String("tpot-batch-profile", "legacy", "Mock sensitivity profile: none, weak, legacy, or alternative-knee")
		// Numeric values override the named profile only when explicitly passed.
		tpotBatchThreshold = flag.Int("tpot-batch-threshold", 6, "在途超过该值后 TPOT 开始随批大小上升（0 表示关闭该效应）")
		tpotBatchSlope     = flag.Float64("tpot-batch-slope", 0.08, "每超出一个在途，TPOT 相对增加的比例")
		tpotMaxMultiple    = flag.Float64("tpot-max-multiple", 4.0, "TPOT 最大放大倍数（上限）")
		pdSlope            = flag.Float64("pd-interference-slope", 0, "additional decode multiplier per 4096 in-flight prefill work units; 0 disables")
		pdMaxMultiple      = flag.Float64("pd-interference-max-multiple", 0, "prefill interference multiplier cap; 0 uses 3 when enabled")
		pdRole             = flag.String("pd-role", "", "physical PD role: prefill, decode, or both")
		kvHandoffMS        = flag.Int("kv-handoff-ms", 3, "simulated KV transfer delay on the decode node")
		// 前缀缓存（KV 复用）。默认开启：这是真实 vLLM 的既有能力
		// （enable_prefix_caching），也是网关侧"前缀亲和"优化的作用对象。
		prefixCapacity        = flag.Int("prefix-cache-capacity", 64, "单实例可记住的前缀数量（块模式下每个前缀配额为 16 块，0 关闭）")
		prefixCacheBlockRunes = flag.Int("prefix-cache-block-runes", 0, "每个前缀缓存块的字符数（0 使用整段模式）")
		prefixAssistantTurn   = flag.Bool("prefix-store-assistant-turn", false, "完成 stop 后模拟保留 Assistant KV 块（块模式）")
		kvEvents              = flag.Bool("kv-events", false, "通过 SSE 发布实际 KV 块变更，默认使用 512 runes 块")
		prefixHitFactor       = flag.Float64("prefix-cache-hit-factor", 0.25, "命中前缀缓存后 prefill 延迟的保留比例")
		// KV Cache 使用率的建模参数。**只影响 /metrics 读数，不影响延迟**：
		// 默认值让标准实验负载（并发 8~64）落在 0.06~0.5 的可见区间。
		kvPoolTokens       = flag.Int64("kv-pool-tokens", 65536, "KV 池容量（token），用于 vllm:kv_cache_usage_perc 的分母")
		kvTokensPerRequest = flag.Int64("kv-tokens-per-req", 512, "每个在途请求占用的上下文 token 估算值，用于 vllm:kv_cache_usage_perc 的分子")
		errorStatus        = flag.Int("error-status", 500, "error-rate 注入时返回的状态码（503 可验证跨节点重试）")
		down               = flag.Bool("down", false, "启动时即处于下线状态（用于故障演练）")
		diagnosticTimings  = flag.Bool("diagnostic-timings", false, "仅在请求完成后附带 Mock 专用实测 decode 诊断字段（默认关闭）")
		unencryptedHTTP2   = flag.Bool("http2", false, "accept unencrypted HTTP/2 alongside HTTP/1")
		http2MaxStreams    = flag.Int("http2-max-streams", 0, "maximum concurrent streams per HTTP/2 connection; 0 uses the Go default")
		stageTimingHeader  = flag.Bool("stage-timing-header", false, "在响应头提供 queue/prefill 实测阶段耗时，用于后续路由校准（默认关闭）")
		reasoningTokens    = flag.Int("reasoning-tokens", 0, "number of reasoning chunks before the answer (default 0)")
	)
	flag.Parse()
	if *showVersion {
		fmt.Println(version)
		return
	}
	explicitBatchArgs := map[string]bool{}
	flag.Visit(func(f *flag.Flag) { explicitBatchArgs[f.Name] = true })
	batchProfile, err := selectBatchSensitivity(
		*tpotBatchProfile,
		*tpotBatchThreshold, explicitBatchArgs["tpot-batch-threshold"],
		*tpotBatchSlope, explicitBatchArgs["tpot-batch-slope"],
		*tpotMaxMultiple, explicitBatchArgs["tpot-max-multiple"],
	)
	if err != nil {
		log.Fatal(err)
	}

	e, err := newEngineWithRNGSeed(*nodeID, *rngSeed)
	if err != nil {
		log.Fatal(err)
	}
	e.modelName = *modelName
	e.prefixAssistantTurn = *prefixAssistantTurn
	if *maxRequestBodyBytes <= 0 || *requestReadTimeout <= 0 {
		log.Fatal("max-request-body-bytes and request-read-timeout must be positive")
	}
	e.maxRequestBodyBytes, e.requestReadTimeout = *maxRequestBodyBytes, *requestReadTimeout
	e.deterministicRequestSeed = *deterministicRequestSeed
	if *answerFixtureMiss != "reject" && *answerFixtureMiss != "legacy" {
		log.Fatal("answer-fixture-miss must be reject or legacy")
	}
	if *answerFixturePath != "" {
		e.answerFixture, err = loadAnswerFixture(*answerFixturePath, *answerFixtureMaxBytes)
		if err != nil {
			log.Fatal(err)
		}
		e.answerFixtureMiss = *answerFixtureMiss
		log.Printf("answer fixture enabled: entries=%d sha256=%s unmatched=%s", len(e.answerFixture.answers), e.answerFixture.sha256, e.answerFixtureMiss)
	}
	if explicitBatchArgs["seed"] {
		e.seed = *seed
		e.rngSeed = *seed
		e.rnd = rand.New(rand.NewSource(*seed))
	}
	e.diagnosticTimings = *diagnosticTimings
	if err := e.pd.configure(*pdSlope, *pdMaxMultiple); err != nil {
		log.Fatal(err)
	}
	if err := e.physicalPD.configure(*pdRole, *kvHandoffMS); err != nil {
		log.Fatal(err)
	}
	e.stageTimingHeader = *stageTimingHeader
	if *reasoningTokens < 0 || *reasoningTokens > 100000 {
		log.Fatal("reasoning-tokens must be between 0 and 100000")
	}
	e.reasoningTokens = *reasoningTokens
	e.kvPoolTokens = *kvPoolTokens
	e.kvTokensPerRequest = *kvTokensPerRequest
	if e.baseLatency, err = durationMilliseconds(strconv.Itoa(*baseLatencyMs)); err != nil {
		log.Fatal("invalid base-latency-ms: ", err)
	}
	if e.tpot, err = durationMilliseconds(strconv.Itoa(*tpotMs)); err != nil {
		log.Fatal("invalid tpot-ms: ", err)
	}
	if *tpotDuration < 0 {
		log.Fatal("tpot-duration must be nonnegative")
	}
	if *tpotDuration > 0 {
		e.tpot = *tpotDuration
	}
	e.tokensMin = *tokensMin
	e.tokensMax = *tokensMax
	e.errorRate = *errorRate
	e.errorStatus = *errorStatus
	e.overloadErr = *overloadRate
	if !(*unavailableRate >= 0 && *unavailableRate <= 1) || (*unavailableRate > 0 && *errorRate+*overloadRate+*unavailableRate > 1) {
		log.Fatal("unavailable-rate must be in [0,1] and configured failure rates must sum to at most 1")
	}
	e.unavailableRate = *unavailableRate
	e.queueThreshold = *queueThreshold
	if err := e.validateRuntimeConfig(e.runtimeConfig()); err != nil {
		log.Fatal(err)
	}
	e.queueSlope = time.Duration(*queueSlopeMs) * time.Millisecond
	e.maxQueueDelay = time.Duration(*maxQueueDelayMs) * time.Millisecond
	e.maxInflight = *maxInflight
	e.tpotBatchProfile = batchProfile.Name
	e.tpotBatchThreshold = batchProfile.Threshold
	e.tpotBatchSlope = batchProfile.Slope
	e.tpotMaxMultiple = batchProfile.MaxMultiple
	e.prefixCapacity = *prefixCapacity
	if *prefixCacheBlockRunes < 0 {
		log.Fatal("prefix-cache-block-runes must not be negative")
	}
	e.prefixCacheBlockRunes = *prefixCacheBlockRunes
	if *kvEvents {
		if !explicitBatchArgs["prefix-cache-block-runes"] {
			e.prefixCacheBlockRunes = 512
		}
		if e.prefixCacheBlockRunes == 0 {
			log.Fatal("kv-events requires positive prefix-cache-block-runes")
		}
		e.kvEvents = newMockKVEvents()
	}
	e.unencryptedHTTP2 = *unencryptedHTTP2
	if *http2MaxStreams < 0 {
		log.Fatal("http2-max-streams must not be negative")
	}
	e.http2MaxStreams = *http2MaxStreams
	e.prefixHitFactor = *prefixHitFactor
	e.down.Store(*down)

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/chat/completions", e.handleChat)
	mux.HandleFunc("/health", e.handleHealth)
	mux.HandleFunc("/metrics", e.handleMetrics)
	mux.HandleFunc("/admin/", e.handleAdmin)
	if e.kvEvents != nil {
		mux.HandleFunc("/admin/kv-events", e.handleKVEvents)
	}

	srv := &http.Server{
		Addr:    *addr,
		Handler: mux,
		// 不设 WriteTimeout：流式响应需要长时间保持连接。
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       e.requestReadTimeout,
	}
	if *unencryptedHTTP2 {
		srv.Protocols = new(http.Protocols)
		srv.Protocols.SetHTTP1(true)
		srv.Protocols.SetHTTP2(true)
		srv.Protocols.SetUnencryptedHTTP2(true)
	}
	if *http2MaxStreams > 0 {
		srv.HTTP2 = &http.HTTP2Config{MaxConcurrentStreams: *http2MaxStreams}
	}

	log.Printf("mock backend 启动 node=%s addr=%s model_name=%s base_latency=%dms tpot=%s queue_threshold=%d error_rate=%.2f tpot_batch_profile=%s threshold=%d slope=%.4f max_multiple=%.2f rng_seed=%d",
		*nodeID, *addr, e.metricsModelName(), *baseLatencyMs, e.tpot, *queueThreshold, *errorRate, e.tpotBatchProfile, e.tpotBatchThreshold, e.tpotBatchSlope, e.tpotMaxMultiple, e.rngSeed)
	log.Printf("mock prefix cache node=%s capacity=%d block_runes=%d block_slots=%d max_inflight=%d",
		e.nodeID, e.prefixCapacity, e.prefixCacheBlockRunes, e.prefixBlockCapacity(), e.maxInflight)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("mock backend 异常退出: %v", err)
		}
	}()

	<-ctx.Done()
	e.closeKVEvents()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Printf("mock backend 已停止 node=%s", *nodeID)
}
