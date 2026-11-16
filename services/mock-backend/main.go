// --- 模块边界声明 ---
// 模块: M13 仿真后端 (services/mock-backend/)
// 职责: 可参数化的 vLLM 风格模拟服务，复现真机四类问题，供压测与容量实验使用。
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
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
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
	// prefixCapacity 是单个实例能记住的前缀数量，0 表示关闭该效应。
	prefixCapacity   int
	unencryptedHTTP2 bool
	http2MaxStreams  int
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
	inflight  atomic.Int64 // 当前并发
	completed atomic.Int64 // 累计完成请求数
	failed    atomic.Int64 // 累计失败请求数
	rejected  atomic.Int64 // 累计因过载被拒数
	cacheHits atomic.Int64 // 累计 prefix cache 命中数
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
	// prefixQueries 是前缀查询总数（每次请求算一次），
	// 与 cacheHits 一起给出前缀缓存命中率。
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

// ---- OpenAI 兼容的数据结构 ----

type chatMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

// streamDelta omits empty role/content fields on SSE delta chunks so OpenAI SSE
// validators (such as gateway cacheStreamEnvelope) do not reject `"role":""`.
type streamDelta struct {
	Role    string `json:"role,omitempty"`
	Content any    `json:"content,omitempty"`
}

type chatRequest struct {
	fixtureAnswer *string
	Model       string        `json:"model"`
	Messages    []chatMessage `json:"messages"`
	Stream      bool          `json:"stream"`
	Temperature *float64      `json:"temperature,omitempty"`
	MaxTokens   *int          `json:"max_tokens,omitempty"`
}

type usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type choice struct {
	Index        int          `json:"index"`
	Message      *chatMessage `json:"message,omitempty"`
	Delta        *streamDelta `json:"delta,omitempty"`
	FinishReason *string      `json:"finish_reason"`
}

type chatResponse struct {
	ID             string                `json:"id"`
	Object         string                `json:"object"`
	Created        int64                 `json:"created"`
	Model          string                `json:"model"`
	Choices        []choice              `json:"choices"`
	Usage          *usage                `json:"usage,omitempty"`
	MockDiagnostic *mockDecodeDiagnostic `json:"mock_diagnostic,omitempty"`
}

// mockDecodeDiagnostic is an opt-in Mock-only measurement. Its unit is
// intentionally named so it cannot be mistaken for tokenizer output.
type mockDecodeDiagnostic struct {
	Contract           string  `json:"contract"`
	GenerationComplete bool    `json:"generation_complete"`
	DecodeWallMS       float64 `json:"decode_wall_ms"`
	OutputWorkUnits    int     `json:"output_work_units"`
	OutputWorkUnit     string  `json:"output_work_unit"`
}

// requestStageLog uses durations relative to Mock receipt so its values share
// one process-local monotonic clock. It intentionally contains no request body.
type requestStageLog struct {
	AnswerFixtureMatched *bool  `json:"answer_fixture_matched,omitempty"`
	AnswerFixtureSHA256 string  `json:"answer_fixture_sha256,omitempty"`
	AnswerFixtureRequestSHA256 string `json:"answer_fixture_request_sha256,omitempty"`
	Event                   string  `json:"event"`
	RequestID               string  `json:"request_id,omitempty"`
	BackendID               string  `json:"backend_id"`
	Stream                  bool    `json:"stream"`
	Status                  string  `json:"status"`
	QueueRuleMS             float64 `json:"queue_rule_ms"`
	QueueWallMS             float64 `json:"queue_wall_ms"`
	PrefillRuleMS           float64 `json:"prefill_rule_ms"`
	PrefillWallMS           float64 `json:"prefill_wall_ms"`
	QueueStartElapsedMS     float64 `json:"queue_start_elapsed_ms"`
	QueueEndElapsedMS       float64 `json:"queue_end_elapsed_ms"`
	PrefillStartElapsedMS   float64 `json:"prefill_start_elapsed_ms"`
	PrefillEndElapsedMS     float64 `json:"prefill_end_elapsed_ms"`
	FirstContentElapsedMS   float64 `json:"first_content_elapsed_ms"`
	DecodeStartElapsedMS    float64 `json:"decode_start_elapsed_ms"`
	GenerationDoneElapsedMS float64 `json:"generation_done_elapsed_ms"`
	DecodeWallMS            float64 `json:"decode_wall_ms"`
	DecodeSleepSumMS        float64 `json:"decode_sleep_sum_ms"`
	OutputWorkUnits         int     `json:"output_work_units"`
	OutputUnit              string  `json:"output_unit"`
	QueueThreshold          int     `json:"queue_threshold"`
	QueueSlopeMS            float64 `json:"queue_slope_ms"`
	MaxQueueDelayMS         float64 `json:"max_queue_delay_ms"`
	BatchProfile            string  `json:"batch_profile"`
	BatchThreshold          int     `json:"batch_threshold"`
	BatchSlope              float64 `json:"batch_slope"`
	BatchMaxMultiple        float64 `json:"batch_max_multiple"`
}

func elapsedMS(since time.Time) float64 { return float64(time.Since(since).Microseconds()) / 1000 }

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

func logRequestStages(st requestStageLog) {
	st.Event = "mock_request_stages"
	st.OutputUnit = "mock_output_work_unit"
	select {
	case stageLogCh <- st:
	default:
	}
}

func (e *Engine) newID() string {
	return "chatcmpl-mock-" + e.nodeID + "-" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

// prefixOf 提取请求的"可复用前缀"，并判断它是否已在本实例的 KV 缓存里。
//
// 返回 (前缀标识, 是否命中)。前缀定义为**除最后一条用户消息之外**的全部内容
// ——与网关侧 prefix.ExtractPrefix 的口径一致。真实引擎复用的正是这段：
// 多轮对话里前面几轮的内容不变，只有最新的提问是新的。
//
// 实现上用 FIFO 近似 LRU：真实引擎的换出策略受显存压力影响，
// 但对"容量有限、会被换出"这一行为而言，FIFO 已经足够表达，
// 而且行为比 LRU 更可预测，便于复现实验。
func (e *Engine) prefixOf(msgs []chatMessage) (string, bool) {
	if e.prefixCapacity <= 0 {
		return "", false
	}

	// 只取最后一条消息之前的内容作为前缀。
	var b strings.Builder
	limit := len(msgs) - 1
	if limit < 0 {
		limit = 0
	}
	for i := 0; i < limit; i++ {
		if s, ok := msgs[i].Content.(string); ok {
			b.WriteString(s)
		}
		b.WriteByte('\n')
	}
	key := b.String()
	if key == "" {
		return "", false
	}
	// 前缀可能很长（实测 system prompt 有 30 段重复），做一次哈希压缩，
	// 避免在 map 里存放大字符串。
	sum := sha256.Sum256([]byte(key))
	h := hex.EncodeToString(sum[:16])

	e.prefixQueries.Add(1)

	e.prefixMu.Lock()
	defer e.prefixMu.Unlock()
	if e.prefixLRU == nil {
		e.prefixLRU = make(map[string]struct{}, e.prefixCapacity)
	}
	if _, ok := e.prefixLRU[h]; ok {
		e.cacheHits.Add(1)
		return h, true
	}
	// 未命中：登记该前缀；容量满时按 FIFO 淘汰最旧的。
	if len(e.prefixOrder) >= e.prefixCapacity {
		old := e.prefixOrder[0]
		e.prefixOrder = e.prefixOrder[1:]
		delete(e.prefixLRU, old)
	}
	e.prefixLRU[h] = struct{}{}
	e.prefixOrder = append(e.prefixOrder, h)
	return h, false
}

// tpotForCurrentLoad 返回当前应使用的每 Token 耗时。
//
// This applies the selected Mock sensitivity curve to whole-request inflight.
// The count includes queue, prefill, and decode; it is not a decode-only batch
// size measurement. The curve is an experimental assumption, not a calibrated
// model of a real inference engine.
//
//	inflight ≤ threshold → TPOT = base TPOT
//	inflight > threshold → TPOT grows linearly, up to the configured multiplier
func (e *Engine) tpotForCurrentLoad() time.Duration {
	cfg := e.runtimeConfig()
	if cfg.tpot <= 0 {
		return 0
	}
	if e.tpotBatchThreshold <= 0 || e.tpotBatchSlope <= 0 {
		// 未配置批处理效应：退化为恒定 TPOT（与旧版本行为一致）。
		return cfg.tpot
	}

	inflight := e.inflight.Load()
	if inflight <= int64(e.tpotBatchThreshold) {
		return cfg.tpot
	}

	extra := float64(inflight - int64(e.tpotBatchThreshold))
	multiple := 1.0 + extra*e.tpotBatchSlope
	if e.tpotMaxMultiple > 0 && multiple > e.tpotMaxMultiple {
		multiple = e.tpotMaxMultiple
	}
	return time.Duration(float64(cfg.tpot) * multiple)
}

// estimatePromptTokens 用近似方式估算输入 Token 数。
//
// 刻意不做真实分词：Mock 的目的是复现时延与并发行为，不是复现 tokenizer。
// 估算规则为 中文按 1 字 ≈ 1 token、英文按 4 字符 ≈ 1 token，量级足够用于
// 上下文长度分桶与日志。
func estimatePromptTokens(msgs []chatMessage) int {
	total := 0
	for _, m := range msgs {
		s := ""
		switch c := m.Content.(type) {
		case string:
			s = c
		case []any:
			// 多模态内容：只统计文本片段，图片按固定 256 token 计。
			for _, part := range c {
				if pm, ok := part.(map[string]any); ok {
					if t, ok := pm["text"].(string); ok {
						s += t
					}
					if pm["type"] == "image_url" {
						total += 256
					}
				}
			}
		}
		for _, r := range s {
			if r > 0x2E80 { // CJK 及全角区
				total++
			} else {
				total += 1
			}
		}
		total += 4 // 每条消息的固定包装开销
	}
	// 英文按字符数折半近似（真实 tokenizer 约 4 字符/token，此处取保守值）。
	return total/2 + 1
}

// ---- 请求处理 ----

func (e *Engine) handleChat(w http.ResponseWriter, r *http.Request) {
	requestStarted := time.Now()
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "仅支持 POST")
		return
	}

	// 宕机模拟：用于验证网关的熔断与摘除逻辑。
	if e.down.Load() {
		e.failed.Add(1)
		writeJSONError(w, http.StatusServiceUnavailable, "mock 节点已下线（故障注入）")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, e.maxRequestBodyBytes)
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(time.Now().Add(e.requestReadTimeout))
	var req chatRequest
	var fixtureRequest json.RawMessage
	decoder := json.NewDecoder(r.Body)
	var err error
	if e.answerFixture != nil {
		err = decoder.Decode(&fixtureRequest)
		if err == nil {
			err = json.Unmarshal(fixtureRequest, &req)
		}
	} else {
		err = decoder.Decode(&req)
	}
	if err == nil {
		var extra any
		if tailErr := decoder.Decode(&extra); tailErr != io.EOF {
			if tailErr == nil {
				err = fmt.Errorf("expected a single JSON value")
			} else {
				err = tailErr
			}
		}
	}
	if err != nil {
		writeRequestDecodeError(w, err)
		return
	}
	_ = controller.SetReadDeadline(time.Time{})
	cfg := e.runtimeConfig()
	if req.Model == "" {
		writeJSONError(w, http.StatusBadRequest, "缺少 model 字段")
		return
	}
	if len(req.Messages) == 0 {
		writeJSONError(w, http.StatusBadRequest, "缺少 messages 字段")
		return
	}
	requestID := r.Header.Get("X-Request-Id")
	if e.deterministicRequestSeed {
		if requestID == "" {
			var identity [16]byte
			if _, err := cryptorand.Read(identity[:]); err != nil {
				writeJSONError(w, http.StatusInternalServerError, "mock request identity unavailable")
				return
			}
			requestID = hex.EncodeToString(identity[:])
		}
		w.Header().Set("X-Request-Id", requestID)
	}

	stage := requestStageLog{
		RequestID: requestID, BackendID: e.nodeID,
		Stream: req.Stream, Status: "in_progress", FirstContentElapsedMS: -1,
		QueueThreshold: cfg.queueThreshold, QueueSlopeMS: float64(e.queueSlope.Microseconds()) / 1000,
		MaxQueueDelayMS: float64(e.maxQueueDelay.Microseconds()) / 1000,
		BatchProfile:    e.tpotBatchProfile, BatchThreshold: e.tpotBatchThreshold,
		BatchSlope: e.tpotBatchSlope, BatchMaxMultiple: e.tpotMaxMultiple,
	}
	defer func() {
		if stage.Status == "in_progress" {
			stage.Status = "cancelled_or_incomplete"
		}
		logRequestStages(stage)
	}()
	if e.answerFixture != nil {
		key, err := fixtureRequestKey(fixtureRequest)
		if err != nil {
			stage.Status = "answer_fixture_invalid_request"
			writeJSONError(w, http.StatusBadRequest, "invalid fixture request identity")
			return
		}
		answer, matched := e.answerFixture.answers[key]
		stage.AnswerFixtureMatched, stage.AnswerFixtureSHA256, stage.AnswerFixtureRequestSHA256 = &matched, e.answerFixture.sha256, key
		if matched {
			req.fixtureAnswer = &answer
		} else if e.answerFixtureMiss != "legacy" {
			stage.Status = "answer_fixture_unmatched"
			writeJSONError(w, http.StatusUnprocessableEntity, "request not registered in answer fixture")
			return
		}
	}

	// 概率性故障注入。
	//
	// 注入的状态码可配（默认 500）。这个区分很重要：
	// 500 表示"请求被处理了但出错了"，而 502/503/504 表示"后端此刻不可用"。
	// 网关的跨节点重试**只对后者生效**（前者重放可能产生副作用），
	// 因此验证重试必须能注入 503，验证熔断/错误率才用 500。
	if cfg.errorRate > 0 && e.requestFloat(req.Messages, "error") < cfg.errorRate {
		stage.Status = "injected_error"
		e.failed.Add(1)
		writeJSONError(w, cfg.errorStatus, "mock 随机故障（error-rate 注入）")
		return
	}
	if e.overloadErr > 0 && e.requestFloat(req.Messages, "overload") < e.overloadErr {
		stage.Status = "injected_overload"
		e.failed.Add(1)
		writeJSONError(w, http.StatusTooManyRequests, "mock 过载（overload 注入）")
		return
	}
	if e.unavailableRate > 0 && e.requestFloat(req.Messages, "unavailable") < e.unavailableRate {
		stage.Status = "injected_503"
		e.failed.Add(1)
		writeJSONError(w, http.StatusServiceUnavailable, "mock unavailable (unavailable-rate injection)")
		return
	}

	// 排队模型：并发超过阈值后，每个超出量按 queueSlope 线性增加等待时间。
	// 这是复现"高并发下 TTFT 抖动"的关键——没有它，压测时的延迟曲线是平的，
	// 就无法证明网关的调度和缓存真的起作用。
	//
	// 两个必须有的边界（否则 Mock 会在高并发下产生不现实的行为）：
	//
	//  1. **延迟必须有上限**。纯线性增长意味着并发 100 时延迟会到几秒甚至
	//     几十秒，请求全都堆在队列里。真实推理引擎有连续批处理与调度上限，
	//     不会这样无界恶化。
	//
	//  2. **超过承载能力要明确拒绝（503）**，而不是无限排队。
	//     真实引擎在 KV 缓存耗尽时会拒绝新请求。若 Mock 永远接受，
	//     压测就会看到"延迟无限增长但永不失败"这种现实中不存在的形态，
	//     并让上游的熔断逻辑失去触发条件。
	inflight := e.inflight.Add(1)
	defer e.inflight.Add(-1)

	if e.maxInflight > 0 && inflight > int64(e.maxInflight) {
		stage.Status = "capacity_rejected"
		e.rejected.Add(1)
		e.failed.Add(1)
		w.Header().Set("Retry-After", "1")
		writeJSONError(w, http.StatusServiceUnavailable,
			fmt.Sprintf("mock 实例过载：并发 %d 超过上限 %d", inflight, e.maxInflight))
		return
	}

	queueDelay := time.Duration(0)
	if cfg.queueThreshold > 0 && inflight > int64(cfg.queueThreshold) {
		extra := inflight - int64(cfg.queueThreshold)
		queueDelay = time.Duration(extra) * e.queueSlope
		// 加一点抖动，避免所有请求的延迟完全同步。
		queueDelay += time.Duration(e.requestInt(req.Messages, "queue", 0, int(e.queueSlope)))
		if queueDelay > e.maxQueueDelay {
			queueDelay = e.maxQueueDelay
		}
	}
	stage.QueueRuleMS = float64(queueDelay.Microseconds()) / 1000

	promptTokens := estimatePromptTokens(req.Messages)
	// 输入越长，prefill 越久：按每 100 token 增加一次基础时延的比例估算。
	prefillDelay := cfg.baseLatency + time.Duration(promptTokens/100)*cfg.baseLatency/4

	// 前缀缓存（KV 复用）：若本实例已经算过这段前缀，只需 prefill 新增部分。
	//
	// 这是"网关把同前缀请求送回同一实例"能产生收益的物理机制。
	// 补上它之后，前缀亲和的效果才有可观测的载体；不补的话，
	// 亲和做得好与不好在数据上完全一样（实测过：48% 的差异都测不出来）。
	if _, hit := e.prefixOf(req.Messages); hit {
		prefillDelay = time.Duration(float64(prefillDelay) * e.prefixHitFactor)
	}

	completionTokens := e.requestInt(req.Messages, "tokens", e.tokensMin, e.tokensMax)
	if req.MaxTokens != nil && *req.MaxTokens > 0 && *req.MaxTokens < completionTokens {
		completionTokens = *req.MaxTokens
	}

	stage.QueueStartElapsedMS = elapsedMS(requestStarted)

	// 首 Token 之前的等待：排队 + prefill。
	//
	// 拆成两段 Sleep 而不是一次 Sleep(prefillDelay+queueDelay)：总时长
	// **完全不变**（同两个 Duration 之和，只是分两次睡），唯一目的是在
	// "排队等待"这段时间里把请求计入 num_requests_waiting，
	// 让该 gauge 反映真实排队数。延迟特性不受影响。
	if queueDelay > 0 {
		e.queued.Add(1)
		waitStarted := time.Now()
		time.Sleep(queueDelay)
		stage.QueueWallMS = float64(time.Since(waitStarted).Microseconds()) / 1000
		e.queued.Add(-1)
	}
	stage.QueueEndElapsedMS = elapsedMS(requestStarted)
	stage.PrefillStartElapsedMS = stage.QueueEndElapsedMS
	if prefillDelay > 0 {
		waitStarted := time.Now()
		time.Sleep(prefillDelay)
		stage.PrefillWallMS = float64(time.Since(waitStarted).Microseconds()) / 1000
	}
	stage.PrefillRuleMS = float64(prefillDelay.Microseconds()) / 1000
	stage.PrefillEndElapsedMS = elapsedMS(requestStarted)

	// 进入 decode 阶段：本请求尚未产出的输出 Token 计入 decode 批次工作量，
	// 请求返回时释放（defer 保证异常路径也会释放，不会把计数漏成永久占用）。
	// 与延迟无关，只影响 /metrics 的 vllm:num_decoding_tokens。
	e.pendingDecodeTokens.Add(int64(completionTokens))
	defer e.pendingDecodeTokens.Add(-int64(completionTokens))

	if req.Stream {
		e.streamResponse(w, r, &req, promptTokens, completionTokens, requestStarted, &stage)
		return
	}
	e.fullResponse(w, &req, promptTokens, completionTokens, &stage)
	stage.Status = "completed"
	stage.DecodeStartElapsedMS = stage.PrefillEndElapsedMS
	stage.DecodeWallMS = float64((time.Duration(completionTokens) * e.runtimeConfig().tpot).Microseconds()) / 1000
	stage.DecodeSleepSumMS = stage.DecodeWallMS
	stage.GenerationDoneElapsedMS = elapsedMS(requestStarted)
}

// fullResponse 返回非流式响应。
func (e *Engine) fullResponse(w http.ResponseWriter, req *chatRequest, promptTokens, completionTokens int, stage *requestStageLog) {
	// 生成阶段耗时。
	cfg := e.runtimeConfig()
	decodeStarted := time.Now()
	time.Sleep(time.Duration(completionTokens) * cfg.tpot)
	decodeWallMS := float64(time.Since(decodeStarted).Microseconds()) / 1000

	finish := "stop"
	resp := chatResponse{
		ID:      e.newID(),
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   req.Model,
		Choices: []choice{{
			Index:        0,
			Message:      &chatMessage{Role: "assistant", Content: strings.Join(e.makeOutputTokens(req, completionTokens), "")},
			FinishReason: &finish,
		}},
		Usage: &usage{
			PromptTokens:     promptTokens,
			CompletionTokens: completionTokens,
			TotalTokens:      promptTokens + completionTokens,
		},
	}
	if e.diagnosticTimings {
		resp.MockDiagnostic = &mockDecodeDiagnostic{Contract: "mock_decode_v1", GenerationComplete: true,
			DecodeWallMS: decodeWallMS, OutputWorkUnits: completionTokens, OutputWorkUnit: "mock_output_work_unit"}
	}
	stage.Status = "completed"
	stage.DecodeStartElapsedMS = stage.PrefillEndElapsedMS
	stage.DecodeWallMS = decodeWallMS
	stage.DecodeSleepSumMS = decodeWallMS
	stage.OutputWorkUnits = completionTokens
	e.completed.Add(1)

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Mock-Node", e.nodeID)
	e.setStageTimingHeader(w, promptTokens, stage)
	_ = json.NewEncoder(w).Encode(resp)
}

func (e *Engine) setStageTimingHeader(w http.ResponseWriter, promptTokens int, stage *requestStageLog) {
	if !e.stageTimingHeader || stage == nil || promptTokens <= 0 {
		return
	}
	w.Header().Set("X-Mock-Stage-Timing", fmt.Sprintf("contract=mock_stage_v1;queue_ms=%s;prefill_ms=%s",
		strconv.FormatFloat(stage.QueueWallMS, 'f', 3, 64),
		strconv.FormatFloat(stage.PrefillWallMS, 'f', 3, 64)))
}

// streamResponse 返回 SSE 流式响应。
//
// 关键点：每个 chunk 写完后必须 Flush，否则网关测到的 TTFT 会是整个
// 生成过程的时长，压测数据会完全失真。
func (e *Engine) streamResponse(w http.ResponseWriter, r *http.Request, req *chatRequest, promptTokens, completionTokens int, requestStarted time.Time, stage *requestStageLog) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, "服务器不支持流式")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Mock-Node", e.nodeID)
	w.Header().Set("X-Accel-Buffering", "no")
	e.setStageTimingHeader(w, promptTokens, stage)
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	id := e.newID()
	sent := 0
	send := func(c choice) bool {
		payload, _ := json.Marshal(chatResponse{
			ID:      id,
			Object:  "chat.completion.chunk",
			Created: time.Now().Unix(),
			Model:   req.Model,
			Choices: []choice{c},
		})
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return false
		}
		flusher.Flush()
		sent++
		return true
	}

	// 首个 chunk：只带 role，与 OpenAI 行为一致。
	if !send(choice{Index: 0, Delta: &streamDelta{Role: "assistant"}}) {
		return
	}

	// completionTokens is the Mock's declared modeled-token count. One modeled
	// token invokes one decode step; SSE events may aggregate several tokens.
	tokens := e.makeOutputTokens(req, completionTokens)
	const sseTokensPerChunk = 8
	generated := streamMockTokens(tokens, sseTokensPerChunk, func() bool {
		select {
		case <-r.Context().Done():
			// Stop generation promptly when the client disconnects.
			return false
		default:
		}
		stage.OutputWorkUnits++
		if stage.DecodeStartElapsedMS == 0 {
			stage.DecodeStartElapsedMS = elapsedMS(requestStarted)
		}
		if d := e.tpotForCurrentLoad(); d > 0 {
			stepStarted := time.Now()
			time.Sleep(d)
			stage.DecodeSleepSumMS += float64(time.Since(stepStarted).Microseconds()) / 1000
		}
		return true
	}, func(content string) bool {
		if stage.FirstContentElapsedMS < 0 {
			stage.FirstContentElapsedMS = elapsedMS(requestStarted)
		}
		return send(choice{Index: 0, Delta: &streamDelta{Content: content}})
	})
	stage.DecodeWallMS = elapsedMS(requestStarted) - stage.DecodeStartElapsedMS
	if !generated {
		// A canceled or failed generation is not a completed response. In
		// particular, do not append usage/[DONE] that could make the gateway
		// treat a partial generation as a training sample.
		stage.Status = "cancelled_or_incomplete"
		stage.GenerationDoneElapsedMS = elapsedMS(requestStarted)
		return
	}

	finish := "stop"
	_ = send(choice{Index: 0, Delta: &streamDelta{}, FinishReason: &finish})

	// usage 与结束标记。
	finalResponse := chatResponse{
		ID: id, Object: "chat.completion.chunk",
		Created: time.Now().Unix(), Model: req.Model,
		Choices: []choice{},
		Usage: &usage{
			PromptTokens:     promptTokens,
			CompletionTokens: completionTokens,
			TotalTokens:      promptTokens + completionTokens,
		},
	}
	if generated && e.diagnosticTimings {
		// This is emitted only after the modeled decode loop completed. It is a
		// Mock-owned field with an explicit work-unit name, never llama.cpp's
		// `timings` object and never a copy of the configured TPOT.
		finalResponse.MockDiagnostic = &mockDecodeDiagnostic{
			Contract: "mock_decode_v1", GenerationComplete: true,
			DecodeWallMS: stage.DecodeWallMS, OutputWorkUnits: stage.OutputWorkUnits,
			OutputWorkUnit: "mock_output_work_unit",
		}
	}
	final, _ := json.Marshal(finalResponse)
	_, _ = fmt.Fprintf(w, "data: %s\n\n", final)
	flusher.Flush()
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()

	if generated {
		e.completed.Add(1)
		stage.Status = "completed"
	} else {
		stage.Status = "cancelled_or_incomplete"
	}
	stage.GenerationDoneElapsedMS = elapsedMS(requestStarted)
}

// makeOutputTokens returns exactly completionTokens deterministic Mock token
// units. These units are not tokenizer output and must not be presented as
// real model tokens. They define this Mock's usage and decode-step semantics.
func (e *Engine) makeOutputTokens(req *chatRequest, completionTokens int) []string {
	if req.fixtureAnswer != nil {
		return answerFixtureTokens(*req.fixtureAnswer, completionTokens)
	}
	if completionTokens <= 0 {
		return nil
	}
	last := ""
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if s, ok := req.Messages[i].Content.(string); ok {
			last = s
			break
		}
	}
	if len([]rune(last)) > 40 {
		last = string([]rune(last)[:40])
	}
	tokens := make([]string, completionTokens)
	tokens[0] = fmt.Sprintf("[mock:%s] 针对「%s」的回答：", e.nodeID, last)
	// A stable vocabulary keeps output deterministic while separating modeled
	// token units from the number and boundaries of SSE events.
	vocabulary := [...]string{"这是", "用于", "压测", "的", "模拟", "输出", "内容。"}
	for i := 1; i < completionTokens; i++ {
		tokens[i] = vocabulary[(i-1)%len(vocabulary)]
	}
	return tokens
}

// streamMockTokens calls beforeStep once per modeled output token, then emits
// chunks containing up to unitsPerSSEEvent units. SSE chunking is transport
// framing; it does not define token or decode-step counts.
func streamMockTokens(tokens []string, unitsPerSSEEvent int, beforeStep func() bool, emit func(string) bool) bool {
	if unitsPerSSEEvent < 1 {
		unitsPerSSEEvent = 1
	}
	var chunk strings.Builder
	chunkUnits := 0
	for i, token := range tokens {
		if beforeStep != nil && !beforeStep() {
			return false
		}
		chunk.WriteString(token)
		chunkUnits++
		if chunkUnits == unitsPerSSEEvent || i+1 == len(tokens) {
			if emit != nil && !emit(chunk.String()) {
				return false
			}
			chunk.Reset()
			chunkUnits = 0
		}
	}
	return true
}

// ---- 健康与指标 ----

func (e *Engine) handleHealth(w http.ResponseWriter, r *http.Request) {
	if e.down.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("down"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":   "ok",
		"node_id":  e.nodeID,
		"uptime_s": int(time.Since(e.started).Seconds()),
	})
}

// handleMetrics 以 Prometheus 文本格式暴露指标。
//
// 指标名刻意与 vLLM 保持同名（vllm:num_requests_running 等），
// 这样网关的负载采集代码在 Mock 与真机之间不需要任何分支。
//
// 三个必须"如实反映"的量（历史缺陷）：
//
//  1. model_name 标签值必须能被网关的过滤口径命中。网关默认按
//     model_name = backend_model 过滤；对不上就一条样本都采不到，
//     而且是**静默**的——只看 /metrics 有内容，看不出网关侧一无所获。
//  2. num_requests_waiting 必须反映真实排队数，不能恒为 0。
//  3. KV 使用率必须随负载变化，否则"KV 还有多少上下文余量"这一路
//     信号在 Mock 上永远无法被验证。
func (e *Engine) handleMetrics(w http.ResponseWriter, r *http.Request) {
	inflight := e.inflight.Load()
	waiting := e.queued.Load()
	decodingTokens := e.pendingDecodeTokens.Load()
	down := 0.0
	if e.down.Load() {
		down = 1
	}
	// 用当前并发推导一个假的显存水位：并发越高占用越高，上限 0.95。
	// 真机这里来自 DCGM/exporter，Mock 里用并发线性映射。
	usagePerc := float64(inflight) / 32.0
	if usagePerc > 0.95 {
		usagePerc = 0.95
	}
	kvUsage := e.kvCacheUsage()
	model := e.metricsModelName()

	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "# HELP vllm:num_requests_running Number of requests currently running.\n")
	fmt.Fprintf(w, "# TYPE vllm:num_requests_running gauge\n")
	fmt.Fprintf(w, "vllm:num_requests_running{model_name=\"%s\",node=\"%s\"} %d\n", model, e.nodeID, inflight)
	// 排队数：并发超过 queueThreshold 的请求在排队期间计入。
	// 语义注意：排队中的请求**同时也计入 running**（running 是"在途总数"），
	// 两者不是互斥集合，网关侧不要把二者相加当成总负载。
	fmt.Fprintf(w, "# HELP vllm:num_requests_waiting Number of requests waiting to be scheduled.\n")
	fmt.Fprintf(w, "# TYPE vllm:num_requests_waiting gauge\n")
	fmt.Fprintf(w, "vllm:num_requests_waiting{model_name=\"%s\",node=\"%s\"} %d\n", model, e.nodeID, waiting)
	fmt.Fprintf(w, "# TYPE vllm:gpu_cache_usage_perc gauge\n")
	fmt.Fprintf(w, "vllm:gpu_cache_usage_perc{model_name=\"%s\",node=\"%s\"} %.4f\n", model, e.nodeID, usagePerc)
	// KV Cache 使用率：按 token 容量计算，随在途请求数上升。
	// 与 gpu_cache_usage_perc 量纲相同（0~1）但语义不同：它回答
	// "KV 还能装多少上下文"，是 prefill 是否会被抢占的前置信号。
	fmt.Fprintf(w, "# HELP vllm:kv_cache_usage_perc Fraction of the KV cache in use.\n")
	fmt.Fprintf(w, "# TYPE vllm:kv_cache_usage_perc gauge\n")
	fmt.Fprintf(w, "vllm:kv_cache_usage_perc{model_name=\"%s\",node=\"%s\"} %.4f\n", model, e.nodeID, kvUsage)
	// 当前 decode 批次的待产出 Token 总数。
	//
	// 命名说明（不得含糊）：这不是官方 vLLM 的既有指标，真实 vLLM 实测
	// 不暴露"当前正在生成的 Token 总数"（见 docs/interfaces/collector.md
	// 的 decode 字段表）。Mock 暴露它是为了让 M5 → M4 → M7 的
	// decode_tokens 管道**在本地可被端到端验证**；真实后端上该字段
	// 仍然是无效位，调度按"不确定"处理，不会被 0 冒充。
	fmt.Fprintf(w, "# HELP vllm:num_decoding_tokens Output tokens still to be generated by in-flight requests.\n")
	fmt.Fprintf(w, "# TYPE vllm:num_decoding_tokens gauge\n")
	fmt.Fprintf(w, "vllm:num_decoding_tokens{model_name=\"%s\",node=\"%s\"} %d\n", model, e.nodeID, decodingTokens)
	fmt.Fprintf(w, "# TYPE mock:requests_completed_total counter\n")
	fmt.Fprintf(w, "mock:requests_completed_total{node=\"%s\"} %d\n", e.nodeID, e.completed.Load())
	fmt.Fprintf(w, "# TYPE mock:requests_failed_total counter\n")
	fmt.Fprintf(w, "mock:requests_failed_total{node=\"%s\"} %d\n", e.nodeID, e.failed.Load())
	fmt.Fprintf(w, "# TYPE mock:requests_rejected_total counter\n")
	fmt.Fprintf(w, "mock:requests_rejected_total{node=\"%s\"} %d\n", e.nodeID, e.rejected.Load())
	fmt.Fprintf(w, "# TYPE mock:node_down gauge\n")
	fmt.Fprintf(w, "mock:node_down{node=\"%s\"} %.1f\n", e.nodeID, down)

	// 前缀缓存命中情况。指标名沿用 vLLM 的命名，便于与真机对照。
	//
	// 为什么必须暴露命中率而不只是延迟：延迟是"结果"，
	// 命中率是"机制"。做前缀亲和的消融实验时，
	// 如果只看到延迟有差异，无法判断差异是不是真的来自 KV 复用；
	// 有了命中率就能直接指出"亲和把该实例的前缀命中率从 x% 提到 y%"，
	// 这条因果链才是可验证的。
	hits := e.cacheHits.Load()
	queries := e.prefixQueries.Load()
	hitRate := 0.0
	if queries > 0 {
		hitRate = float64(hits) / float64(queries)
	}
	fmt.Fprintf(w, "# TYPE vllm:prefix_cache_hits_total counter\n")
	fmt.Fprintf(w, "vllm:prefix_cache_hits_total{model_name=\"%s\",node=\"%s\"} %d\n", model, e.nodeID, hits)
	fmt.Fprintf(w, "# TYPE vllm:prefix_cache_queries_total counter\n")
	fmt.Fprintf(w, "vllm:prefix_cache_queries_total{model_name=\"%s\",node=\"%s\"} %d\n", model, e.nodeID, queries)
	fmt.Fprintf(w, "# TYPE vllm:gpu_prefix_cache_hit_rate gauge\n")
	fmt.Fprintf(w, "vllm:gpu_prefix_cache_hit_rate{model_name=\"%s\",node=\"%s\"} %.4f\n", model, e.nodeID, hitRate)
}

// metricsModelName 返回指标标签里使用的模型名。
//
// 未配置时回落到 "mock"：这是历史标签值，保证默认行为与改动前逐字节一致。
func (e *Engine) metricsModelName() string {
	if name := strings.TrimSpace(e.modelName); name != "" {
		return name
	}
	return "mock"
}

// kvCacheUsage 估算 KV Cache 使用率（0~1）。
//
// 模型：KV 显存被"在途请求的上下文"占用，池子容量固定。
//
//	usage = 在途请求数 × 每请求上下文 Token 估算 / KV 池容量（Token）
//
// 上限取 0.99：真实引擎在耗尽前会抢占/拒绝，不会报出 100% 以上。
// 与 gpu_cache_usage_perc 的区别是刻意的——后者是"算力水位"的粗代理，
// 前者是"KV 容量水位"，两者数值不同才有独立信息量。
//
// **它只影响指标读数，不参与任何延迟计算。**
func (e *Engine) kvCacheUsage() float64 {
	if e.kvPoolTokens <= 0 || e.kvTokensPerRequest <= 0 {
		// 参数非法时返回 0 而不是 panic：Mock 是压测工具，
		// 不应该因为一个指标参数把实验打断。
		return 0
	}
	usage := float64(e.inflight.Load()*e.kvTokensPerRequest) / float64(e.kvPoolTokens)
	if usage > 0.99 {
		return 0.99
	}
	if usage < 0 {
		return 0
	}
	return usage
}

// handleAdmin 支持运行时切换故障注入状态，供故障演练脚本调用。
//
//	GET  /admin/status          查看当前状态
//	POST /admin/down?node=1     下线
//	POST /admin/up              上线
//	POST /admin/config?errorRate=0.1&baseLatencyMs=50&tpotMs=2
func (e *Engine) handleAdmin(w http.ResponseWriter, r *http.Request) {
	action := strings.TrimPrefix(r.URL.Path, "/admin/")
	q := r.URL.Query()
	cfg := e.runtimeConfig()

	switch action {
	case "status":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"node_id":                       e.nodeID,
			"version":                       version,
			"seed":                          e.seed,
			"model_name":                    e.metricsModelName(),
			"rng_seed":                      e.rngSeed,
			"deterministic_request_seed":    e.deterministicRequestSeed,
			"deterministic_request_profile": e.requestRandomProfile(),
			"down":                          e.down.Load(),
			"inflight":                      e.inflight.Load(),
			// 排队数与 decode 批次待产出 Token：与 /metrics 上的
			// vllm:num_requests_waiting / vllm:num_decoding_tokens 同源，
			// 便于把"网关采到的值"与"后端真实状态"直接对照。
			"waiting":                 e.queued.Load(),
			"decoding_tokens":         e.pendingDecodeTokens.Load(),
			"kv_cache_usage":          e.kvCacheUsage(),
			"completed":               e.completed.Load(),
			"failed":                  e.failed.Load(),
			"rejected":                e.rejected.Load(),
			"base_latency_ms":         cfg.baseLatency.Milliseconds(),
			"tpot_ms":                 cfg.tpot.Milliseconds(),
			"tpot_duration_ns":        cfg.tpot.Nanoseconds(),
			"error_rate":              cfg.errorRate,
			"overload_rate":           e.overloadErr,
			"unavailable_rate":        e.unavailableRate,
			"queue_threshold":         cfg.queueThreshold,
			"max_request_body_bytes":  e.maxRequestBodyBytes,
			"request_read_timeout_ms": e.requestReadTimeout.Milliseconds(),
			"queue_slope_ms":          e.queueSlope.Milliseconds(),
			"max_queue_delay_ms":      e.maxQueueDelay.Milliseconds(),
			"max_inflight":            e.maxInflight,
			"kv_pool_tokens":          e.kvPoolTokens,
			"kv_tokens_per_req":       e.kvTokensPerRequest,
			"tokens_range":            []int{e.tokensMin, e.tokensMax},
			// 当前曲线参数和计算出的 TPOT 用于复现实验假设。
			"tpot_batch_threshold": e.tpotBatchThreshold,
			"tpot_batch_slope":     e.tpotBatchSlope,
			"tpot_max_multiple":    e.tpotMaxMultiple,
			"tpot_batch_profile":   e.tpotBatchProfile,
			"tpot_effective_ms":    e.tpotForCurrentLoad().Milliseconds(),
		})
	case "down":
		e.down.Store(true)
		_, _ = w.Write([]byte("node " + e.nodeID + " is down\n"))
	case "up":
		e.down.Store(false)
		_, _ = w.Write([]byte("node " + e.nodeID + " is up\n"))
	case "reset":
		// 复位统计与并发计数，让下一轮压测从同一状态开始。
		//
		// 为什么必需：对照实验里 Baseline 先跑会把两个实例压到饱和、
		// 累积大量计数与排队状态；紧接着 Gateway 才开始，
		// 于是两者的初始状态不同，测出的差异里混进了"初始状态差"
		// 而不是网关能力差。实测中这一点足以让结论在下述两者之间翻转：
		//
		//	单独跑 Gateway（后端干净）：P99 724ms（优于 Baseline）
		//	紧跟 Baseline 之后跑：      P99 1270ms（劣于 Baseline）
		//
		// 安全约束：只允许在无在途请求时复位。若有请求正在处理，
		// 强行把 inflight 清零会让 OnRequestEnd 的递减把计数变成负数，
		// 而负数会让排队延迟计算出错（表现为"越忙越快"）。
		if cur := e.inflight.Load(); cur != 0 {
			writeJSONError(w, http.StatusConflict,
				fmt.Sprintf("有 %d 个请求在途，拒绝复位（会破坏并发计数）", cur))
			return
		}
		e.completed.Store(0)
		e.failed.Store(0)
		e.rejected.Store(0)
		e.cacheHits.Store(0)
		e.prefixQueries.Store(0)
		// 同时清空前缀缓存本身，而不只是统计。
		//
		// 为什么必须清：消融实验要在"亲和开 / 亲和关"两个面之间比较命中率。
		// 若不清 KV，第二个面开局就白捡了第一个面预热过的前缀，
		// 命中率虚高，两个面不再是独立样本——正是这类残留状态
		// 在过去几轮里多次伪造出"某个机制有效/无效"的结论。
		e.prefixMu.Lock()
		e.prefixLRU = nil
		e.prefixOrder = nil
		e.prefixMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":      true,
			"node_id": e.nodeID,
			"note":    "统计与并发计数已复位",
		})
	case "config":
		var err error
		cfg, err = e.updateRuntimeConfig(q)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		// 返回**全部与曲线形状相关的参数**，而不只是可在线修改的那几个。
		//
		// 为什么必须全暴露：负载扫描的每一点都必须来自同一套后端参数，
		// 否则"速率—延迟"曲线上的各个点根本不可比。而这些参数里
		// queue_threshold / max_inflight / queue_slope 决定拐点位置，
		// 恰恰是启动参数而不是在线可改项——一旦某个实例是被
		// 「不带参数直接启动」的（用代码默认值），曲线就会静默地
		// 变成两套配置拼接出来的假曲线。
		//
		// 实测就踩了这个坑：默认 max_inflight=24、queue_threshold=4，
		// 而文档里记录的是 200 与 16。于是同一张图上，一部分点来自
		// 「40 req/s 就开始 503」的窄容量实例，另一部分来自宽容量实例，
		// 画出的曲线自相矛盾（30 req/s 有失败、70 req/s 反而没有）。
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":                            true,
			"node_id":                       e.nodeID,
			"deterministic_request_seed":    e.deterministicRequestSeed,
			"deterministic_request_profile": e.requestRandomProfile(),
			"model_name":                    e.metricsModelName(),
			"base_latency_ms":               cfg.baseLatency.Milliseconds(),
			"tpot_ms":                       cfg.tpot.Milliseconds(),
			"tpot_duration_ns":              cfg.tpot.Nanoseconds(),
			"error_rate":                    cfg.errorRate,
			"overload_rate":                 e.overloadErr,
			"unavailable_rate":              e.unavailableRate,
			"error_status":                  cfg.errorStatus,
			"queue_threshold":               cfg.queueThreshold,
			"max_request_body_bytes":        e.maxRequestBodyBytes,
			"request_read_timeout_ms":       e.requestReadTimeout.Milliseconds(),
			"queue_slope_ms":                e.queueSlope.Milliseconds(),
			"max_queue_delay_ms":            e.maxQueueDelay.Milliseconds(),
			"max_inflight":                  e.maxInflight,
			"kv_pool_tokens":                e.kvPoolTokens,
			"kv_tokens_per_req":             e.kvTokensPerRequest,
			"tpot_batch_threshold":          e.tpotBatchThreshold,
			"tpot_batch_slope":              e.tpotBatchSlope,
			"tpot_max_multiple":             e.tpotMaxMultiple,
			"tpot_batch_profile":            e.tpotBatchProfile,
			"prefix_cache_capacity":         e.prefixCapacity,
			"unencrypted_http2":             e.unencryptedHTTP2,
			"http2_max_concurrent_streams":  e.http2MaxStreams,
			"prefix_cache_hit_factor":       e.prefixHitFactor,
			"tokens_min":                    e.tokensMin,
			"tokens_max":                    e.tokensMax,
		})
	default:
		writeJSONError(w, http.StatusNotFound, "未知的 admin 操作: "+action)
	}
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"message": msg, "type": "mock_error"},
	})
}

func main() {
	var (
		seed                     = flag.Int64("seed", 0, "explicit reproducible random seed; omitted retains the historical time-seeded behavior")
		deterministicRequestSeed = flag.Bool("deterministic-request-seed", false, "task-only request-keyed Mock work and injected errors; omitted retains historical shared RNG")
		showVersion              = flag.Bool("version", false, "print program version and exit")
		addr                     = flag.String("addr", "127.0.0.1:9001", "监听地址")
		maxRequestBodyBytes      = flag.Int64("max-request-body-bytes", defaultMaxRequestBodyBytes, "maximum chat request body bytes; must be positive")
		answerFixturePath       = flag.String("answer-fixture", "", "optional exact-request answer fixture; disabled by default")
		answerFixtureMaxBytes   = flag.Int64("answer-fixture-max-bytes", defaultAnswerFixtureMaxBytes, "maximum answer fixture file bytes")
		answerFixtureMiss       = flag.String("answer-fixture-miss", "reject", "unregistered fixture requests: reject or explicit legacy fallback")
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
		// 前缀缓存（KV 复用）。默认开启：这是真实 vLLM 的既有能力
		// （enable_prefix_caching），也是网关侧"前缀亲和"优化的作用对象。
		prefixCapacity  = flag.Int("prefix-cache-capacity", 64, "单实例可记住的前缀数量（0 关闭前缀缓存，用于消融）")
		prefixHitFactor = flag.Float64("prefix-cache-hit-factor", 0.25, "命中前缀缓存后 prefill 延迟的保留比例")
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
	e.stageTimingHeader = *stageTimingHeader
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

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("mock backend 异常退出: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Printf("mock backend 已停止 node=%s", *nodeID)
}
