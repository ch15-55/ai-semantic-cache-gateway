package collector

// 后端指标 adapter：把"某一种推理引擎暴露的指标格式"翻译成统一的 BackendMetrics。
//
// 为什么必须抽象这一层（实测缺陷）：
//
//	网关原来的采集器只认 vLLM 的指标名（vllm:num_requests_running 等）。
//	真机换成 llama.cpp 之后，/metrics 直接返回 501（因为 llama-server 默认
//	**不启用**指标端点，需要显式加 --metrics），于是 GPU 利用率、运行数、
//	队列深度三路信号全部不可用。调度器此时只能按"不确定"处理，
//	等于把智能路由退化成了盲选——而这条日志只在采集失败时打印一次，
//	不主动排查根本发现不了。
//
//	抽象之后，新增一种引擎只需要加一个 adapter，而不是改采集器主干。
//
// 各后端的指标可得性（实测，非推测）：
//
//	vLLM      : 运行数 / 排队数 / KV 缓存占用（可当 GPU 水位用）
//	llama.cpp : 运行数 / 排队数 / prefill 与 decode 吞吐 / 前缀缓存命中 token 数
//	            —— **不提供 GPU 利用率**
//	GPU 利用率 : llama.cpp 不提供，vLLM 只给 KV 占用（近似），
//	            真实利用率需要 NVML sidecar（DCGM exporter 或自建小服务）。
//
// 因此 GPUUsage 在 llama.cpp 上是 Unknown，由 NVMLSidecarAdapter 补齐；
// 补不上就是"未知"，绝不用 0 冒充。

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"maas-smart-gateway/internal/registry"
)

// MetricsAdapter 把一次采集到的指标文本翻译成 BackendMetrics。
//
// body 是实例 URL + metrics 路径的响应体。需要额外数据源（如 NVML sidecar）
// 的 adapter 自行抓取，因此 Scrape 接收 ctx 与 InstanceView。
type MetricsAdapter interface {
	// Name 返回 adapter 名称，用于配置选择与日志。
	Name() string
	// Scrape 解析指标。返回的 BackendMetrics 允许字段部分有效。
	// 只有在"完全无法解析"时才返回 error（例如文本根本不是 Prometheus 格式）。
	Scrape(ctx context.Context, inst registry.InstanceView, body string) (registry.BackendMetrics, error)
}

// ------------------------------------------------------------------ vLLM

// VLLMAdapter 解析 vLLM 的 Prometheus 指标。
type VLLMAdapter struct {
	// ModelName 用于带 model_name 标签的过滤。
	// 一台 vLLM 进程可承载多个模型，不过滤会把别的模型的负载算到本实例头上。
	//
	// 只在 LabelFilters 为 nil（未显式配置口径）时生效。
	ModelName func(inst registry.InstanceView) string

	// LabelFilters 覆盖默认的标签过滤口径，来自 M0 的
	// collector.metrics_label_filters（由采集器解析后注入）。
	//
	//   - nil（默认）：沿用历史口径——已知 backend_model 时按 model_name 精确过滤；
	//   - 非 nil：完全按该 map 过滤；**空 map 表示显式不加任何标签过滤**。
	//
	// 为什么要能覆盖：把"标签必须完全相等"这个假设焊死在代码里，会让
	// **标签值对不上**的后端（本地 Mock 的 model_name="mock" 对配置里的
	// qwen2.5-14b-instruct）每一条样本都被静默筛掉，而任何一处配置都改不动它。
	LabelFilters map[string]string
}

func (VLLMAdapter) Name() string { return "vllm" }

var vllmPrefixMetricPairs = []struct{ hits, queries string }{
	{"vllm:prefix_cache_hits", "vllm:prefix_cache_queries"},
	{"vllm:prefix_cache_hits_total", "vllm:prefix_cache_queries_total"},
	{"vllm:gpu_prefix_cache_hits", "vllm:gpu_prefix_cache_queries"},
}

func (a VLLMAdapter) Scrape(_ context.Context, inst registry.InstanceView, body string) (registry.BackendMetrics, error) {
	out := registry.BackendMetrics{Source: a.Name()}
	filters := a.labelFilters(inst)

	// 显存/计算水位。不同版本的 vLLM 与不同 exporter 用的名字不一样，
	// 因此按优先级依次尝试，取第一个能解析到的值。
	for _, name := range []string{
		"vllm:gpu_cache_usage_perc",
		"vllm:gpu_cache_usage_perc_avg",
		"vllm:kv_cache_usage_perc",
	} {
		if v, ok := registry.ParsePrometheusMetric(body, name, filters); ok {
			out.GPUUsage = registry.Some(v)
			break
		}
	}

	if v, ok := registry.ParsePrometheusMetric(body, "vllm:num_requests_running", filters); ok {
		out.Running = countMetric(v)
	}
	if v, ok := registry.ParsePrometheusMetric(body, "vllm:num_requests_waiting", filters); ok {
		out.Waiting = countMetric(v)
		// 同一个读数也是 decode 负载信号：vLLM 的 waiting 队列就是
		// "还没被调度进 decode 批次"的请求。
		//
		// 它与 Waiting 同源是**事实**而不是设计失误，因此两者同时给非 0
		// 权重等于把同一个物理量计入两次；M0 的样例配置把队列权重拆成
		// queue + decode_queue 两项，就是为此留出的调节手段。
		out.DecodeQueue = countMetric(v)
	}

	// 当前 decode 批次的待产出 Token 总数。
	//
	// 三种后端里只有 Mock 暴露它：vLLM 与 llama.cpp 实测都没有
	// "当前正在生成的 Token 总数"这一类 gauge（见 docs/interfaces/collector.md
	// 的 decode 字段表）。这里仍然解析，是为了让 M5 → M4 → M7 的
	// decode_tokens 管道在本地**可被端到端验证**；真机上它自然是无效位，
	// 调度按"不确定"处理，绝不会被 0 冒充成"没有在生成的 Token"。
	if v, ok := registry.ParsePrometheusMetric(body, "vllm:num_decoding_tokens", filters); ok {
		out.DecodingTokens = countMetric(v)
	}

	// KV Cache 使用率。vLLM 的 gpu_cache_usage_perc 本身就是 KV 占用率
	// （新版改名为 kv_cache_usage_perc）；这里与 GPUUsage 读同一个量，
	// 但名分不同：GPUUsage 回答"这块卡还有多少余量"，
	// KVCacheUsage 回答"KV 还能装多少上下文"，调度上用途不同。
	for _, name := range []string{
		"vllm:kv_cache_usage_perc",
		"vllm:gpu_cache_usage_perc",
	} {
		if v, ok := registry.ParsePrometheusMetric(body, name, filters); ok {
			out.KVCacheUsage = registry.Some(v)
			break
		}
	}

	// 后端 TPOT：time_per_output_token_seconds 直方图的累计和与样本数。
	//
	// 只接受**成对**读数：单独的 _sum 或 _count 都换算不出每 Token 耗时。
	// 区间增量由 M4 在连续两次有效采集之间计算（累计值本身没有时间维度，
	// 且引擎重启会归零）。
	if sum, ok := registry.ParsePrometheusMetric(body, "vllm:time_per_output_token_seconds_sum", filters); ok {
		if cnt, cntOK := registry.ParsePrometheusMetric(body, "vllm:time_per_output_token_seconds_count", filters); cntOK && sum >= 0 && countMetric(cnt).Valid {
			out.TPOTSecondsSum = registry.Some(sum)
			out.TPOTSampleCount = countMetric(cnt)
		}
	}

	// 前缀缓存命中与查询 token 的累计数（同源计数器）。
	//
	// 与 llama.cpp 的 llamacpp:prompt_tokens_cached_total 是同一个信号：
	// 它是前缀亲和唯一**可验证**的反馈——没有它，网关只能推测
	// "这个实例大概还记得这个前缀"，而 KV 可能早已被显存淘汰。
	// 不接受孤立的 hits：没有同源 queries 作为分母时，累计命中数不能
	// 校准为真实命中率。新旧 vLLM 分别使用标准与已弃用的成对指标名。
	for _, pair := range vllmPrefixMetricPairs {
		hits, hitsOK := registry.ParsePrometheusMetric(body, pair.hits, filters)
		queries, queriesOK := registry.ParsePrometheusMetric(body, pair.queries, filters)
		if hitsOK && queriesOK && countMetric(hits).Valid && countMetric(queries).Valid {
			out.PrefixCachedTokens = countMetric(hits)
			out.PrefixCacheQueries = countMetric(queries)
			break
		}
	}

	if !hasAnyField(out) {
		return out, fmt.Errorf(
			"未解析到任何 vLLM 指标（%s；检查后端是否暴露 vllm:* 指标，"+
				"以及标签值是否与过滤口径一致——两者不一致时每一条样本都会被筛掉，"+
				"可用 collector.metrics_label_filters 覆盖口径）", describeLabelFilters(filters))
	}
	return out, nil
}

// labelFilters 返回 vLLM 指标的安全筛选条件。两种口径，优先级从高到低：
//
//  1. **显式配置**（a.LabelFilters 非 nil，来自 collector.metrics_label_filters）：
//     完全按配置过滤；空 map 表示显式不加任何标签过滤。
//  2. **默认口径**（a.LabelFilters 为 nil）：实例已知 backend_model 时按
//     model_name 精确过滤。vLLM 为每项指标附加 model_name；一旦知道实例的
//     后端模型名，就绝不能退回无标签读取，否则同一进程承载多个模型时会把
//     其他模型的负载混进当前实例。
//
// 默认口径与改动前逐字节一致（有回归测试守着）。
func (a VLLMAdapter) labelFilters(inst registry.InstanceView) map[string]string {
	if a.LabelFilters != nil {
		if len(a.LabelFilters) == 0 {
			return nil
		}
		out := make(map[string]string, len(a.LabelFilters))
		for k, v := range a.LabelFilters {
			out[k] = v
		}
		return out
	}
	if a.ModelName == nil {
		return nil
	}
	if modelName := strings.TrimSpace(a.ModelName(inst)); modelName != "" {
		return map[string]string{"model_name": modelName}
	}
	return nil
}

// describeLabelFilters 把生效的标签过滤条件渲染成可读文本，供错误信息使用。
//
// 为什么错误信息里必须带上它：这条错误会以 metrics_scrape_failed 的形式
// 出现在访问日志里。实测踩过的坑正是——后端 /metrics 明明有内容、指标名也
// 对，只是 model_name 标签值与配置里的 backend_model 不一致，于是
// **每一条样本都被筛掉**，而错误信息只说"未解析到任何 vLLM 指标"，
// 排查者会去查后端暴露了什么，而不是查过滤口径。
func describeLabelFilters(filters map[string]string) string {
	if len(filters) == 0 {
		return "当前未启用标签过滤"
	}
	keys := make([]string, 0, len(filters))
	for k := range filters {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+filters[k])
	}
	return "当前标签过滤 " + strings.Join(parts, ",")
}

// ------------------------------------------------------------- llama.cpp

// llama.cpp 的指标名（实测自 llama-server --metrics）。
//
// 注意前缀是 llamacpp: 而不是 llama_: 名字写错不会有任何报错，
// 只会让所有字段静默变成"未知"，因此这里逐个列出并注明含义。
//
// 下面 8 个名字是在 llama.cpp b11050 的 `llama-server --metrics` 上
// **逐个抓取确认存在**的（见本次改动的实测记录）；该版本**不暴露**
// KV Cache 使用率与"当前生成 Token 总数"，因此 decode 负载里那两项
// 在 llama.cpp 上恒为无效位——这是引擎能力问题，不是采集缺陷，
// 应当在报告里单列，不要用 0 冒充。
const (
	llamaMetricRequestsProcessing = "llamacpp:requests_processing"        // gauge，正在处理的请求数
	llamaMetricRequestsDeferred   = "llamacpp:requests_deferred"          // gauge，排队等待的请求数
	llamaMetricPromptTokensPerSec = "llamacpp:prompt_tokens_seconds"      // gauge，prefill 吞吐 tokens/s
	llamaMetricPredictedTokPerSec = "llamacpp:predicted_tokens_seconds"   // gauge，decode 吞吐 tokens/s
	llamaMetricPromptCachedTotal  = "llamacpp:prompt_tokens_cached_total" // counter，前缀缓存命中的 token 累计数
	// 下面两个是累计值，成对使用才能得到区间平均 TPOT：
	// 累计生成耗时（秒） / 累计生成 Token 数。
	llamaMetricPredictedSecondsTotal = "llamacpp:tokens_predicted_seconds_total" // counter，累计 decode 耗时（秒）
	llamaMetricPredictedTokensTotal  = "llamacpp:tokens_predicted_total"         // counter，累计生成的 token 数
)

// LlamaCppAdapter 解析 llama.cpp llama-server 的 Prometheus 指标。
type LlamaCppAdapter struct{}

func (LlamaCppAdapter) Name() string { return "llamacpp" }

func (a LlamaCppAdapter) Scrape(_ context.Context, _ registry.InstanceView, body string) (registry.BackendMetrics, error) {
	out := registry.BackendMetrics{Source: a.Name()}

	if v, ok := registry.ParsePrometheusMetric(body, llamaMetricRequestsProcessing, nil); ok {
		out.Running = countMetric(v)
	}
	if v, ok := registry.ParsePrometheusMetric(body, llamaMetricRequestsDeferred, nil); ok {
		out.Waiting = countMetric(v)
		// 同一个读数也是 decode 负载信号：requests_deferred 就是
		// "因为槽位已满而排队等待"的请求（与 vLLM 的 waiting 队列同义）。
		out.DecodeQueue = countMetric(v)
	}
	if v, ok := registry.ParsePrometheusMetric(body, llamaMetricPromptTokensPerSec, nil); ok {
		out.PromptTokensPS = registry.Some(v)
	}
	if v, ok := registry.ParsePrometheusMetric(body, llamaMetricPredictedTokPerSec, nil); ok {
		out.DecodeTokensPS = registry.Some(v)
	}
	if v, ok := registry.ParsePrometheusMetric(body, llamaMetricPromptCachedTotal, nil); ok {
		out.PrefixCachedTokens = countMetric(v)
	}

	// 后端 TPOT：累计生成耗时 / 累计生成 Token 数。
	// llama.cpp 没有直方图，但这两个 counter 的区间增量同样给出
	// "每输出 Token 平均耗时"，与 vLLM 的直方图口径一致（秒/token）。
	if sec, ok := registry.ParsePrometheusMetric(body, llamaMetricPredictedSecondsTotal, nil); ok {
		if tok, tokOK := registry.ParsePrometheusMetric(body, llamaMetricPredictedTokensTotal, nil); tokOK && sec >= 0 && countMetric(tok).Valid {
			out.TPOTSecondsSum = registry.Some(sec)
			out.TPOTSampleCount = countMetric(tok)
		}
	}

	// GPUUsage 刻意留空：llama.cpp 不暴露 GPU 利用率。
	// 用 0 冒充会让调度器认为它完全空闲，这正是要避免的错误。
	if !hasAnyField(out) {
		return out, fmt.Errorf(
			"未解析到任何 llama.cpp 指标（llama-server 需以 --metrics 启动，否则 /metrics 返回 501）")
	}
	return out, nil
}

// ------------------------------------------------------------ NVML sidecar

// NVMLSidecarAdapter 在基础 adapter 之上补齐 GPU 利用率。
//
// 为什么需要 sidecar 而不是在网关进程里直接调 NVML/nvidia-smi：
//   - 网关可能跑在容器里，看不到宿主机的 GPU 设备；
//   - 直接 exec 外部进程会把采集协程阻塞在进程启动上，且引入注入面；
//   - 一台机器上的多个实例共享同一块 GPU，sidecar 天然是"按机器"聚合点。
//
// 支持的 sidecar 响应格式（按顺序尝试，覆盖常见做法）：
//
//  1. Prometheus：DCGM_FI_DEV_GPU_UTIL（DCGM exporter）、nvidia_gpu_utilization
//  2. JSON：{"gpu_usage": 0.25} 或 {"utilization_gpu": 25}
//  3. 纯文本：nvidia-smi --query-gpu=utilization.gpu --format=csv,noheader 的输出
//     （例如 "25 %" 或 "25"）
type NVMLSidecarAdapter struct {
	// Base 是负责解析主指标端点的 adapter。其 GPUUsage 若已有效则优先保留。
	Base MetricsAdapter
	// URLFor 返回某实例对应的 sidecar 地址；返回空串表示该实例没有 sidecar。
	URLFor func(inst registry.InstanceView) string
	// Client 用于抓取 sidecar；超时由调用方（采集器）通过 ctx 控制。
	Client *http.Client
	// MaxBytes 限制 sidecar 响应体大小。
	MaxBytes int64
}

func (NVMLSidecarAdapter) Name() string { return "nvml-sidecar" }

func (a NVMLSidecarAdapter) Scrape(ctx context.Context, inst registry.InstanceView, body string) (registry.BackendMetrics, error) {
	var out registry.BackendMetrics
	var baseErr error
	if a.Base != nil {
		out, baseErr = a.Base.Scrape(ctx, inst, body)
	} else {
		out = registry.BackendMetrics{}
	}
	out.Source = a.Name()

	if a.URLFor == nil || a.Client == nil {
		return out, baseErr
	}
	url := strings.TrimSpace(a.URLFor(inst))
	if url == "" {
		return out, baseErr
	}

	gpu, err := a.scrapeGPU(ctx, url)
	if err != nil {
		// sidecar 失败不应让整个采集失败：基础字段仍然可用。
		// 返回 baseErr（可能为 nil），GPU 保持"未知"。
		if baseErr != nil {
			return out, baseErr
		}
		return out, nil
	}
	// sidecar 的 GPU 读数覆盖基础 adapter 的近似值（KV 占用率）——
	// 真实利用率比"KV 占用"更直接地回答"这块卡还有多少余量"。
	out.GPUUsage = registry.Some(gpu)
	if !hasAnyField(out) {
		return out, fmt.Errorf("sidecar 与基础指标均无有效字段")
	}
	return out, nil
}

// scrapeGPU 从 sidecar 抓取并解析 GPU 利用率，返回 0~1。
func (a NVMLSidecarAdapter) scrapeGPU(ctx context.Context, url string) (float64, error) {
	limit := a.MaxBytes
	if limit <= 0 {
		limit = 1 << 16
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := a.Client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("sidecar 返回 HTTP %d", resp.StatusCode)
	}
	buf := make([]byte, 0, 512)
	tmp := make([]byte, 512)
	for {
		n, rerr := resp.Body.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			if int64(len(buf)) > limit {
				return 0, fmt.Errorf("sidecar 响应超过 %d 字节", limit)
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return 0, fmt.Errorf("读取 sidecar 响应失败: %w", rerr)
		}
	}
	return ParseGPUUsage(string(buf))
}

// ParseGPUUsage 从 sidecar 响应文本中解析 GPU 利用率，返回 0~1。
//
// 单独导出是为了能被单元测试直接覆盖——三种格式的容错逻辑是这一层
// 最容易出错、也最难在真机上复现的部分。
func ParseGPUUsage(body string) (float64, error) {
	trimmed := strings.TrimSpace(body)
	if trimmed == "" {
		return 0, fmt.Errorf("sidecar 响应为空")
	}

	// 1) Prometheus（DCGM exporter 等）
	for _, name := range []string{
		"DCGM_FI_DEV_GPU_UTIL",
		"nvidia_gpu_utilization",
		"nvidia_smi_utilization_gpu_ratio",
	} {
		if v, ok := registry.ParsePrometheusMetric(trimmed, name, nil); ok {
			return normalizeGPU(v), nil
		}
	}

	// 2) JSON
	if strings.HasPrefix(trimmed, "{") {
		var doc map[string]any
		if err := json.Unmarshal([]byte(trimmed), &doc); err == nil {
			for _, k := range []string{"gpu_usage", "gpu_utilization", "utilization_gpu", "gpu_util"} {
				raw, ok := doc[k]
				if !ok {
					continue
				}
				switch v := raw.(type) {
				case float64:
					return normalizeGPU(v), nil
				case string:
					if f, err := parseLooseNumber(v); err == nil {
						return normalizeGPU(f), nil
					}
				}
			}
		}
	}

	// 3) 纯文本（nvidia-smi csv/noheader 输出，例如 "25 %" / "25"）
	if f, err := parseLooseNumber(trimmed); err == nil {
		return normalizeGPU(f), nil
	}
	return 0, fmt.Errorf("无法从 sidecar 响应解析 GPU 利用率")
}

// parseLooseNumber 解析 "25"、"25 %"、"25.0 %" 这类宽松数字写法。
func parseLooseNumber(s string) (float64, error) {
	fields := strings.Fields(strings.TrimSpace(s))
	if len(fields) == 0 {
		return 0, fmt.Errorf("空字符串")
	}
	v, err := strconv.ParseFloat(strings.TrimSuffix(fields[0], "%"), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("GPU 利用率不是有限数字")
	}
	return v, nil
}

// countMetric prevents invalid exporter gauges/counters from wrapping during
// conversion and masquerading as a valid idle/negative routing signal.
func countMetric(v float64) registry.Optional[int64] {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v >= float64(math.MaxInt64) || math.Trunc(v) != v {
		return registry.None[int64]()
	}
	return registry.Some(int64(v))
}

// normalizeGPU 把各种量纲统一到 0~1。
//
// 为什么需要它：同一个物理量在不同来源里的量纲不同——
// DCGM_FI_DEV_GPU_UTIL 是 0~100，nvidia_smi_utilization_gpu_ratio 是 0~1，
// nvidia-smi 文本是 0~100。量纲混用会让"25"被当成 2500% 或 0.25%，
// 后者会让调度器认为满载节点完全空闲——静默且危险。
func normalizeGPU(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		v /= 100
	}
	if v > 1 {
		return 1
	}
	return v
}

// ------------------------------------------------------------------ 自动识别

// DetectAdapterName 依据指标文本内容判断后端类型。
//
// 用于 metrics_adapter=auto（默认）：真实部署里同一份配置可能先接 Mock、
// 再接 vLLM、最后接 llama.cpp，要求每次都改配置是没必要的摩擦。
func DetectAdapterName(body string) string {
	switch {
	case strings.Contains(body, "llamacpp:"):
		return "llamacpp"
	case strings.Contains(body, "vllm:"):
		return "vllm"
	default:
		return ""
	}
}

// hasAnyField 判断一次解析是否至少产出了一个有效字段。
//
// 核心字段与 decode 负载字段都算：一个只暴露 decode 信号的引擎
// （例如只提供 requests_deferred 的精简 exporter）不应该被报成
// "一个字段都没解析到"——那会让采集器走进 MarkMetricsStale 分支，
// 把本来可用的信号一起作废。
func hasAnyField(m registry.BackendMetrics) bool {
	if v, _ := m.ValidFields(); v > 0 {
		return true
	}
	if d, _ := m.ValidDecodeFields(); d > 0 {
		return true
	}
	return false
}
