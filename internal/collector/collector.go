// --- 模块边界声明 ---
// 模块: M5 负载采集 (internal/collector/)
// 职责: 周期性探测后端健康（GET /health）与抓取后端指标（GET /metrics），
//       解析后写入 registry。只负责"把外部事实搬进来"，不做调度判断。
// 允许修改: 本文件、internal/collector/ 下的文件。
// 禁止修改: 其他模块不得绕过 collector 直接写入 registry 的观测字段。
// 接口文档: docs/interfaces/collector.md
// 改接口时必须同步: docs/interfaces/collector.md「对外接口」与「变更记录」
// ---

// Package collector 周期性采集后端实例的健康状态与负载信号。
//
// 两类采集分开进行，因为它们的开销和时效性要求完全不同：
//
//	健康探测：轻量 GET /health，频率高（秒级），失败即触发熔断计数。
//	指标采集：GET /metrics 解析文本，频率低（数秒级），失败只标记数据失效。
//
// 把它们分开的另一个原因是故障语义不同：健康探测失败意味着"节点不能用"，
// 而指标采集失败只意味着"我们对它的了解变少了"——后者绝不能让节点下线，
// 否则一个 exporter 挂掉就会导致整个实例被摘除。
package collector

import (
	"context"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/registry"
)

// Config 是采集器配置。
type Config struct {
	// HealthInterval 是健康探测周期。
	HealthInterval time.Duration
	// MetricsInterval 是负载指标采集周期。
	MetricsInterval time.Duration
	// HealthTimeout 是单次健康探测超时。
	HealthTimeout time.Duration
	// MetricsTimeout 是单次指标采集超时。
	MetricsTimeout time.Duration
	// MetricsPath 是指标端点路径。
	MetricsPath string
	// HealthPath 是健康端点路径。
	HealthPath string
	// MaxMetricsBytes 限制单次指标响应体大小，防止异常后端拖垮网关。
	MaxMetricsBytes int64
	// MetricsAdapter 选择指标解析 adapter：
	// "auto"（默认，按指标内容识别）| "vllm" | "llamacpp" | "nvml-sidecar"。
	//
	// 单实例可用 SetMetricsSource 覆盖。之所以要能按实例配置：
	// 异构集群里 vLLM 与 llama.cpp 可能同时在线，一份配置要同时描述两者。
	MetricsAdapter string

	// MetricsLabelFilters 覆盖 vLLM 指标解析时的标签过滤口径，
	// 取值形如 `model_name=mock`；特殊取值 `*` 表示不加任何标签过滤。
	// 对应 M0 的 `collector.metrics_label_filters`。
	//
	// **为空（默认）时行为与改动前完全一致**：已知实例的 backend_model 时
	// 按 `model_name = backend_model` 精确过滤。非空时完全按本字段过滤。
	//
	// 为什么必须可配置：把"标签必须与 backend_model 完全相等"这个假设
	// 焊死在代码里，会让标签值对不上的后端（本地 Mock 是
	// `model_name="mock"`，而配置里写的是 `qwen2.5-14b-instruct`）
	// **每一条样本都被静默筛掉**——表现是 /metrics 上一个实例 gauge 都没有、
	// 调度器的 gpu/queue/decode 三路信号全部按"不确定"处理，
	// 而这在网关侧看不出任何"配置错了"的迹象。
	MetricsLabelFilters []string
}

// LabelFilterAll 是 MetricsLabelFilters 的特殊取值：不加任何标签过滤。
//
// 它与"未配置"是两件事：未配置 = 沿用默认的 model_name 精确过滤；
// 配置为 `*` = 显式接受后端暴露的全部模型。区分开才不会出现
// "写了个空列表以为关了过滤、实际还在过滤"这类静默偏差。
const LabelFilterAll = "*"

// 指标 adapter 名称常量。
const (
	AdapterAuto        = "auto"
	AdapterVLLM        = "vllm"
	AdapterLlamaCpp    = "llamacpp"
	AdapterNVMLSidecar = "nvml-sidecar"
)

// DefaultConfig 返回默认采集配置。
//
// 取值理由：
//   - 健康探测 3 秒：足够快地发现宕机，又不会给后端造成压力；
//   - 指标采集 5 秒：vLLM 的指标是累积量，5 秒粒度足以支撑调度决策，
//     同时把 /metrics 的解析开销摊薄；过于频繁会让网关自己成为后端负担。
func DefaultConfig() Config {
	return Config{
		HealthInterval:  3 * time.Second,
		MetricsInterval: 5 * time.Second,
		HealthTimeout:   2 * time.Second,
		MetricsTimeout:  2 * time.Second,
		MetricsPath:     "/metrics",
		HealthPath:      "/health",
		MaxMetricsBytes: 1 << 20, // 1 MiB
	}
}

// Collector 周期性地更新注册中心里的实例状态。
type Collector struct {
	cfg      Config
	reg      *registry.Registry
	breakers registry.BreakerConfig
	client   *http.Client
	log      *accesslog.Logger

	// modelName 是用于过滤 /metrics 的模型标签。
	// vLLM 的指标带 model_name 标签，一台机器可能承载多个模型，
	// 不过滤会把别的模型的负载算到当前实例头上。
	modelNameByInstance map[string]string

	// adapterByInstance / sidecarByInstance 是按实例覆盖的指标来源配置。
	adapterByInstance map[string]string
	sidecarByInstance map[string]string

	// metricsLabelFilters 是解析后的标签过滤口径。
	// nil（零值）表示沿用默认口径；非 nil 表示按它过滤（空 map = 不过滤）。
	metricsLabelFilters map[string]string

	mu       sync.Mutex
	lastErr  map[string]string
	probes   int64
	failures int64
	// 指标字段有效率统计：验收标准"预热后真实后端指标有效率 > 99%"
	// 必须能被直接计算出来，而不是靠人工判断。
	fieldsValid int64
	fieldsTotal int64
	// decodeFieldsValid / decodeFieldsTotal 是 decode 负载字段的单独统计。
	//
	// 单独统计而不是混进上面那一对：某些 decode 字段在特定引擎上**永久
	// 无效**是预期行为（llama.cpp b11050 不暴露 KV Cache 使用率与当前
	// 生成 Token 数）。把它们计入总有效率会让"真实后端指标有效率 > 99%"
	// 这条验收口径整体失真，把一个引擎能力问题伪装成采集器缺陷。
	decodeFieldsValid int64
	decodeFieldsTotal int64
	// adapterUses 记录各 adapter 实际被使用的次数，用于诊断
	// "配置写的是 vllm，实际一直在按 auto 跑"这类静默偏差。
	adapterUses map[string]int64
}

// New 创建采集器。
func New(cfg Config, reg *registry.Registry, breakers registry.BreakerConfig, log *accesslog.Logger) *Collector {
	if cfg.HealthInterval <= 0 {
		cfg.HealthInterval = 3 * time.Second
	}
	if cfg.MetricsInterval <= 0 {
		cfg.MetricsInterval = 5 * time.Second
	}
	if cfg.HealthTimeout <= 0 {
		cfg.HealthTimeout = 2 * time.Second
	}
	if cfg.MetricsTimeout <= 0 {
		cfg.MetricsTimeout = 2 * time.Second
	}
	if cfg.HealthPath == "" {
		cfg.HealthPath = "/health"
	}
	if cfg.MetricsPath == "" {
		cfg.MetricsPath = "/metrics"
	}
	if cfg.MaxMetricsBytes <= 0 {
		cfg.MaxMetricsBytes = 1 << 20
	}

	// 采集用的 client 与转发用的 client 分开：采集有明确超时，
	// 转发不能有总超时（长回答会被截断），两者不能共用。
	client := &http.Client{
		// Each operation has its own context deadline. A health timeout must not
		// silently shorten the independently configured metrics timeout.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			MaxIdleConns:        32,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     60 * time.Second,
		},
	}

	return &Collector{
		cfg:                 cfg,
		reg:                 reg,
		breakers:            breakers,
		client:              client,
		log:                 log,
		modelNameByInstance: make(map[string]string),
		adapterByInstance:   make(map[string]string),
		sidecarByInstance:   make(map[string]string),
		lastErr:             make(map[string]string),
		adapterUses:         make(map[string]int64),
		// 解析一次即可：过滤口径在进程生命周期内不变，
		// 而解析要给每个实例的每轮采集用（5 秒 × N 实例）。
		metricsLabelFilters: parseLabelFilterSpecs(cfg.MetricsLabelFilters),
	}
}

// parseLabelFilterSpecs 把 `collector.metrics_label_filters` 的字符串列表
// 解析成 vLLM adapter 使用的过滤条件。
//
// 返回 nil 表示**未配置**（调用方沿用默认口径：model_name = backend_model）；
// 返回非 nil（可能是空 map）表示**已显式配置口径**，空 map 即"不过滤"。
//
// 为什么用 nil 与非 nil 区分"未配置"和"配置为空"：默认口径是安全口径
// （多模型同进程时不会串负载），不能被一次空配置或手误条目悄悄关掉；
// 要关必须显式写 `*`。因此"一个合法条目都没解析出来"时回落到 nil
// （沿用默认口径），而不是当成"不过滤"。
//
// 非法条目被跳过而不是让采集失败：采集器不该因为一个配置手误停止工作，
// 而且 M0 的 Validate 已在启动阶段拦下这类输入并给出可操作的报错。
func parseLabelFilterSpecs(specs []string) map[string]string {
	if len(specs) == 0 {
		return nil
	}
	out := make(map[string]string, len(specs))
	for _, raw := range specs {
		spec := strings.TrimSpace(raw)
		if spec == "" {
			continue
		}
		if spec == LabelFilterAll {
			return map[string]string{}
		}
		key, value, ok := strings.Cut(spec, "=")
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		if !ok || key == "" || value == "" {
			continue
		}
		out[key] = value
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// LabelFilters 返回当前生效的标签过滤口径，供诊断与自检使用。
//
// configured 为 false 表示**未配置**、正在使用默认口径
// （已知 backend_model 时按 model_name 精确过滤）。
func (c *Collector) LabelFilters() (filters map[string]string, configured bool) {
	if c.metricsLabelFilters == nil {
		return nil, false
	}
	out := make(map[string]string, len(c.metricsLabelFilters))
	for k, v := range c.metricsLabelFilters {
		out[k] = v
	}
	return out, true
}

// Run 启动采集循环，直到 ctx 结束。
func (c *Collector) Run(ctx context.Context) {
	healthTicker := time.NewTicker(c.cfg.HealthInterval)
	metricsTicker := time.NewTicker(c.cfg.MetricsInterval)
	defer healthTicker.Stop()
	defer metricsTicker.Stop()

	// 立即先跑一轮，避免网关刚启动时所有实例都处于"未知"状态。
	c.probeAll(ctx)
	c.scrapeAll(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-healthTicker.C:
			c.probeAll(ctx)
		case <-metricsTicker.C:
			c.scrapeAll(ctx)
		}
	}
}

// probeAll 对所有实例执行一轮健康探测。
func (c *Collector) probeAll(ctx context.Context) {
	// 先处理冷却期结束后应转入半开的实例。
	for _, in := range c.reg.AllInstances() {
		inst := c.reg.Get(in.ID)
		if inst == nil {
			continue
		}
		if inst.TryHalfOpen(c.breakers) && c.log != nil {
			c.log.Info("breaker_half_open", map[string]any{
				"instance": in.ID,
				"model":    in.Model,
			})
		}
	}

	views := c.reg.AllInstances()
	var wg sync.WaitGroup
	for _, v := range views {
		inst := c.reg.Get(v.ID)
		if inst == nil {
			continue
		}
		wg.Add(1)
		go func(v registry.InstanceView, inst *registry.Instance) {
			defer wg.Done()
			c.probeOne(ctx, v, inst)
		}(v, inst)
	}
	wg.Wait()
}

// probeOne 探测单个实例。
func (c *Collector) probeOne(ctx context.Context, v registry.InstanceView, inst *registry.Instance) {
	probeCtx, cancel := context.WithTimeout(ctx, c.cfg.HealthTimeout)
	defer cancel()

	url := strings.TrimRight(v.URL, "/") + c.cfg.HealthPath
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, url, nil)
	if err != nil {
		c.countProbe(false)
		inst.MarkProbeFailure(c.breakers, err.Error())
		c.reportTransition(v, inst, err.Error())
		return
	}

	resp, err := c.client.Do(req)
	if err != nil {
		c.countProbe(false)
		inst.MarkProbeFailure(c.breakers, err.Error())
		c.reportTransition(v, inst, err.Error())
		return
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		c.countProbe(true)
		inst.MarkProbeSuccess(c.breakers)
		c.reportTransition(v, inst, "")
		return
	}
	reason := "健康检查返回 HTTP " + strconv.Itoa(resp.StatusCode)
	c.countProbe(false)
	inst.MarkProbeFailure(c.breakers, reason)
	c.reportTransition(v, inst, reason)
}

// countProbe 累加探测统计。
func (c *Collector) countProbe(ok bool) {
	c.mu.Lock()
	c.probes++
	if !ok {
		c.failures++
	}
	c.mu.Unlock()
}

// reportTransition 比较探测前后的状态，仅在状态发生变化时输出日志。
//
// 只在状态**变化**时打日志，而不是每次探测都打。否则 3 秒一次 × N 个实例
// 会在日志里产生大量噪声，把真正的故障信号淹没。
func (c *Collector) reportTransition(before registry.InstanceView, inst *registry.Instance, reason string) {
	after := inst.Snapshot()
	if before.Healthy == after.Healthy && before.Breaker == after.Breaker {
		return
	}
	if c.log == nil {
		return
	}

	fields := map[string]any{
		"instance": after.ID,
		"model":    after.Model,
		"healthy":  after.Healthy,
		"breaker":  after.Breaker.String(),
		"previous": before.Breaker.String(),
	}
	if reason != "" {
		fields["reason"] = reason
	}

	switch {
	case !after.Healthy && after.Breaker == registry.BreakerOpen:
		c.log.Warn("instance_circuit_opened", fields)
	case !after.Healthy:
		c.log.Warn("instance_unhealthy", fields)
	default:
		c.log.Info("instance_recovered", fields)
	}
}

// scrapeAll 对所有实例执行一轮指标采集。
func (c *Collector) scrapeAll(ctx context.Context) {
	views := c.reg.AllInstances()
	var wg sync.WaitGroup
	for _, v := range views {
		inst := c.reg.Get(v.ID)
		if inst == nil {
			continue
		}
		wg.Add(1)
		go func(v registry.InstanceView, inst *registry.Instance) {
			defer wg.Done()
			c.scrapeOne(ctx, v, inst)
		}(v, inst)
	}
	wg.Wait()
}

// scrapeOne 采集单个实例的负载指标。
func (c *Collector) scrapeOne(ctx context.Context, v registry.InstanceView, inst *registry.Instance) {
	scrapeCtx, cancel := context.WithTimeout(ctx, c.cfg.MetricsTimeout)
	defer cancel()

	url := strings.TrimRight(v.URL, "/") + c.cfg.MetricsPath
	req, err := http.NewRequestWithContext(scrapeCtx, http.MethodGet, url, nil)
	if err != nil {
		inst.MarkMetricsStale("构造指标请求失败: " + err.Error())
		return
	}

	capacityScrape := v.BeginCapacityScrape()
	defer capacityScrape.Fail()
	resp, err := c.client.Do(req)
	if err != nil {
		inst.MarkMetricsStale("指标采集失败: " + err.Error())
		c.logOnce(v.ID, "指标采集失败: "+err.Error())
		return
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		reason := "指标端点返回 HTTP " + strconv.Itoa(resp.StatusCode)
		// 501 值得单独点名：这是 llama.cpp 未启用 --metrics 时的固定返回，
		// 也是本项目真机上真实踩到的坑。只说"HTTP 501"，排查者很难联想到
		// "需要在 llama-server 启动参数里加 --metrics"。
		if resp.StatusCode == http.StatusNotImplemented {
			reason += "（llama.cpp 需以 --metrics 启动才有 /metrics 端点）"
		}
		inst.MarkMetricsStale(reason)
		c.logOnce(v.ID, reason)
		return
	}

	readLimit := c.cfg.MaxMetricsBytes
	if readLimit < math.MaxInt64 {
		readLimit++
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, readLimit))
	if err != nil {
		inst.MarkMetricsStale("读取指标失败: " + err.Error())
		c.logOnce(v.ID, "读取指标失败: "+err.Error())
		return
	}
	if int64(len(body)) > c.cfg.MaxMetricsBytes {
		reason := "指标响应超过配置的字节上限"
		inst.MarkMetricsStale(reason)
		c.logOnce(v.ID, reason)
		return
	}

	capacityScrape.Received()
	if ok := c.applyMetricsObserved(v, inst, string(body), capacityScrape); ok {
		// 只有**整条链路**成功（取到响应 + 至少解析出一个字段）才清除
		// 上次的错误记录，允许下次失败重新告警。
		//
		// 旧行为是"HTTP 200 就清除"，后果是"取到了响应但一个字段都没解析到"
		// 这类失败**每轮都重新告警一次**：去重状态被成功路径清空，
		// logOnce 形同虚设。这与本文档「禁止每次失败都打告警」的要求直接冲突，
		// 实测症状就是标签口径对不上时 5 秒一轮刷一条（87 次/轮）。
		c.clearScrapeError(v.ID)
	}
}

// clearScrapeError 清除某实例的告警去重状态。
//
// **只有整条采集链路成功时才能调用**：HTTP 200 但一个字段都没解析出来
// 同样算失败，此时清除去重状态会让下一轮重新告警，把 logOnce 变成"每轮必打"。
func (c *Collector) clearScrapeError(instanceID string) {
	c.mu.Lock()
	delete(c.lastErr, instanceID)
	c.mu.Unlock()
}

// applyMetrics 用适配的 adapter 解析指标文本并写入实例信号。
//
// 返回 true 表示"至少解析出一个字段并写入了信号"；false 表示这次采集
// 只留下了 stale 标记（调用方据此决定是否重置告警去重状态）。
//
// 与旧实现的差别：解析逻辑按后端类型分派（见 adapter.go），
// 且**只覆盖真的采到的字段**。旧实现把没解析到的运行数/队列深度
// 当成 0 并标记为有效，等于把"未知"伪造成"空闲"。
func (c *Collector) applyMetrics(v registry.InstanceView, inst *registry.Instance, body string) bool {
	return c.applyMetricsObserved(v, inst, body, nil)
}

func (c *Collector) applyMetricsObserved(v registry.InstanceView, inst *registry.Instance, body string, capacityScrape *registry.CapacityScrape) bool {
	name := c.adapterNameFor(v.ID)
	if name == "" || name == AdapterAuto {
		name = DetectAdapterName(body)
	}
	if name == "" {
		// 指标端点返回了 200 但内容不认识：典型原因是端点被反向代理到了
		// 别的服务，或者后端换引擎但没改配置。必须显式告警——
		// 否则表现只是"所有信号一直是未知"，静默且极难定位。
		inst.MarkMetricsStale("无法识别的指标格式")
		c.logOnce(v.ID, "指标格式无法识别（既不含 vllm: 也不含 llamacpp:），"+
			"请在配置中显式指定 metrics_adapter，并确认 /metrics 指向正确的服务")
		return false
	}

	adapter := c.buildAdapter(name, v)
	metrics, err := adapter.Scrape(context.Background(), v, body)

	valid, total := metrics.ValidFields()
	decodeValid, decodeTotal := metrics.ValidDecodeFields()
	c.mu.Lock()
	c.fieldsValid += int64(valid)
	c.fieldsTotal += int64(total)
	c.decodeFieldsValid += int64(decodeValid)
	c.decodeFieldsTotal += int64(decodeTotal)
	c.adapterUses[name]++
	c.mu.Unlock()

	if err != nil {
		// adapter 明确报告"一个字段都没解析到"：保留旧值、降置信度、
		// 并把 adapter 自己给出的原因（例如"llama-server 需要 --metrics
		// 才有 /metrics 端点"）透传到日志，而不是只说一句"采集失败"。
		inst.MarkMetricsStale(err.Error())
		c.logOnce(v.ID, err.Error())
		return false
	}
	inst.UpdateMetricsObserved(metrics, capacityScrape)
	return true
}

// buildAdapter 按名称构造 adapter。
func (c *Collector) buildAdapter(name string, v registry.InstanceView) MetricsAdapter {
	modelName := func(inst registry.InstanceView) string { return c.modelNameFor(inst) }
	// 标签过滤口径：nil 表示未配置（adapter 走默认口径），
	// 非 nil 表示按配置过滤（空 map = 不过滤）。
	filters := c.metricsLabelFilters
	switch name {
	case AdapterVLLM:
		return VLLMAdapter{ModelName: modelName, LabelFilters: filters}
	case AdapterNVMLSidecar:
		// 主指标端点仍要解析：sidecar 只补 GPU 利用率，
		// 运行数/排队数/吞吐依然来自后端自己的 /metrics。
		return NVMLSidecarAdapter{
			Base:     VLLMAdapter{ModelName: modelName, LabelFilters: filters},
			URLFor:   func(inst registry.InstanceView) string { return c.sidecarFor(inst.ID) },
			Client:   c.client,
			MaxBytes: 1 << 16,
		}
	default: // AdapterLlamaCpp
		return LlamaCppAdapter{}
	}
}

// SetMetricsSource 登记实例的指标 adapter 与 NVML sidecar 地址。
//
// adapterName 为空或 "auto" 表示按指标内容自动识别。
func (c *Collector) SetMetricsSource(instanceID, adapterName, sidecarURL string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if adapterName != "" {
		c.adapterByInstance[instanceID] = adapterName
	}
	if sidecarURL != "" {
		c.sidecarByInstance[instanceID] = sidecarURL
	}
}

// adapterNameFor 返回实例配置的 adapter 名（可能为空或 auto）。
func (c *Collector) adapterNameFor(instanceID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n, ok := c.adapterByInstance[instanceID]; ok {
		return n
	}
	return c.cfg.MetricsAdapter
}

// sidecarFor 返回实例配置的 sidecar 地址。
func (c *Collector) sidecarFor(instanceID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sidecarByInstance[instanceID]
}

// modelNameFor 返回实例对应的后端模型名，用于带标签的指标过滤。
//
// 接收 InstanceView 而不是 *Instance：adapter 拿到的是快照，
// 让它反向持有实例指针会破坏"采集只读快照"的一致性约定。
func (c *Collector) modelNameFor(inst registry.InstanceView) string {
	if inst.ID == "" {
		return ""
	}
	// 以注册中心为准：它是模型拓扑的唯一权威（运行时增删都经过它）。
	//
	// 为什么不能只靠启动时推入的 SetModelName 映射（实测缺陷）：
	// 通过 /admin/models **运行时新增**的实例不在那张表里，
	// 这里会返回空串 → /metrics 的 model_name 过滤失效 →
	// 该实例的 GPU/队列/并发信号永远采不到。表现是"实例健康且在接流量，
	// 但调度器眼里它始终是空信号"，属于最难排查的一类问题。
	//
	// 一台 vLLM 进程承载多个模型时更危险：过滤失效会把别的模型的负载
	// 算到当前实例头上，调度据此做出错误决策。
	if c.reg != nil {
		if mc, ok := c.reg.ModelConfig(inst.Model); ok && mc.BackendModel != "" {
			return mc.BackendModel
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.modelNameByInstance[inst.ID]
}

// SetModelName 登记实例对应的后端模型名。
func (c *Collector) SetModelName(instanceID, modelName string) {
	c.mu.Lock()
	c.modelNameByInstance[instanceID] = modelName
	c.mu.Unlock()
}

// logOnce 对同一实例的同类错误只告警一次，避免采集失败刷屏。
//
// 这是必要的：如果后端指标端点彻底挂掉，5 秒一次 × 多个实例 × 数小时
// 会产生几十万条重复日志。状态恢复后才会重新允许告警。
func (c *Collector) logOnce(instanceID, msg string) {
	c.mu.Lock()
	prev, seen := c.lastErr[instanceID]
	c.lastErr[instanceID] = msg
	c.mu.Unlock()

	if seen && prev == msg {
		return
	}
	if c.log != nil {
		c.log.Warn("metrics_scrape_failed", map[string]any{
			"instance": instanceID,
			"reason":   msg,
			"effect": "该实例的 GPU/队列/decode 负载信号标记为无效，" +
				"调度时按不确定处理（不会清零）；请求路径观测到的 TPOT 与长请求占比不受影响",
		})
	}
}

// Stats 返回采集统计。
func (c *Collector) Stats() (probes, failures int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.probes, c.failures
}

// MetricsFieldStats 返回指标字段的有效率统计。
//
// valid/total 是所有实例、所有采集轮次累计的字段级计数。
// 它是"预热后真实后端指标有效率 > 99%"这条验收标准的直接依据：
// 有效率 = valid / total，低于阈值说明某个 adapter 与后端实际暴露的
// 指标集不匹配（典型例子：llama.cpp 没有 GPU 指标，服务端不补 sidecar
// 时 GPU 字段永远无效——这是**预期**的，应当在报告里单列，
// 而不是笼统地说"指标不可用"）。
func (c *Collector) MetricsFieldStats() (valid, total int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fieldsValid, c.fieldsTotal
}

// DecodeFieldStats 返回 decode 负载字段的有效率统计（valid, total）。
//
// 与 MetricsFieldStats 分开统计的理由见 Collector.decodeFieldsValid：
// 某些引擎永久不暴露部分 decode 信号是**预期**的，不能计入
// "真实后端指标有效率 > 99%"这条验收口径。本方法用于把这类"引擎不提供"
// 如实单列，而不是笼统地说"指标不可用"。
func (c *Collector) DecodeFieldStats() (valid, total int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.decodeFieldsValid, c.decodeFieldsTotal
}

// AdapterUsage 返回各 adapter 被实际使用的次数。
func (c *Collector) AdapterUsage() map[string]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int64, len(c.adapterUses))
	for k, v := range c.adapterUses {
		out[k] = v
	}
	return out
}
