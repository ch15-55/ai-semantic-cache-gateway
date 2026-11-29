// 模块边界声明
// 职责 调试端点、实例诊断与 pprof。
// 接口文档 docs/interfaces/api.md

package api

import (
	"net/http"
	// pprof 注册在 /debug/pprof 下并复用同一套鉴权，
	// 用于定位"请求卡在某个调用里"这类只有栈能回答的问题。
	"net/http/pprof"
	"strings"
	"time"

	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// handlePprof 在鉴权之后把请求转交给标准 pprof 处理器。
//
// 不能直接把 pprof 处理器挂到 mux 上：那样会绕过鉴权，
// 把 goroutine 栈、堆信息、甚至 CPU profile 暴露给任何能访问端口的人
// ——这些内容包含内存地址与调用链，属于敏感信息。
func (s *Server) handlePprof(w http.ResponseWriter, r *http.Request) {
	// pprof 会导出 goroutine 栈、堆摘要与 CPU profile——它们包含内存地址
	// 与完整调用链，属于敏感信息。因此不能只验业务密钥：否则任意租户
	// 都能抓走整个进程的运行态。改用管理密钥。
	if err := s.authorizeAdmin(r); err != nil {
		WriteError(w, err)
		return
	}
	switch strings.TrimPrefix(r.URL.Path, "/debug/pprof/") {
	case "cmdline":
		pprof.Cmdline(w, r)
	case "profile":
		pprof.Profile(w, r)
	case "symbol":
		pprof.Symbol(w, r)
	case "trace":
		pprof.Trace(w, r)
	default:
		pprof.Index(w, r)
	}
}

// handleDebugRateLimit 暴露限流统计。
func (s *Server) handleDebugRateLimit(w http.ResponseWriter, r *http.Request) {
	if err := s.authorizeAdmin(r); err != nil {
		WriteError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if s.limiter == nil {
		writeJSON(w, map[string]any{"enabled": false, "note": "限流未启用"})
		return
	}
	writeJSON(w, s.limiter.Stats())
}

// handleDebugAffinity 暴露前缀亲和目录的运行状态。
//
// 这个接口对调优很关键：亲和收益有多少、命中率多高、有多少记录因实例
// 下线或过期被清除，都直接决定"Prefix Cache 这条优化路径是否真的在起作用"。
// 只看端到端延迟无法区分"亲和生效但收益小"与"亲和根本没命中"。
func (s *Server) handleDebugAffinity(w http.ResponseWriter, r *http.Request) {
	if err := s.authorizeAdmin(r); err != nil {
		WriteError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if s.affinity == nil {
		writeJSON(w, map[string]any{
			"enabled": false,
			"note":    "前缀亲和未启用（配置 prefix.enabled=false 或未启用动态调度）",
		})
		return
	}
	view := map[string]any{
		"enabled": true,
		"stats":   s.affinity.Stats(),
	}
	if events := s.kvEvents(); events != nil {
		view["kv_events"] = events.Status()
	}
	writeJSON(w, view)
}

// handleDebugCache 暴露缓存的运行统计。
//
// 分开暴露各层统计（而不是只给一个总命中率）是刻意的：L1 命中与 L2 命中
// 的含义完全不同——L1 命中说明本进程热点集中，L2 命中说明跨副本有共享价值。
// 只给总命中率会让"该不该上 Redis"这类决策失去依据。
//
// 支持 POST /debug/cache?action=reset 清空缓存。
// 这是对照实验的基础设施：每一轮压测必须从同一状态开始，
// 否则前一轮遗留的条目会让后一轮的命中率虚高、两轮不可比。
func (s *Server) handleDebugCache(w http.ResponseWriter, r *http.Request) {
	// 清空缓存是修改全局状态的写操作：它影响**所有**租户的命中率，
	// 因此必须走管理密钥。只验业务密钥时，任意租户都能反复清空
	// 全体租户的缓存，把一个诊断接口变成跨租户的性能 DoS。
	// 只读视图不改变任何状态，仍走业务密钥。
	if r.Method == http.MethodPost && r.URL.Query().Get("action") == "reset" {
		if err := s.authorizeAdmin(r); err != nil {
			WriteError(w, err)
			return
		}
	} else if err := s.authorize(r); err != nil {
		WriteError(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")

	// 重置缓存内容（清空条目 + 清零统计）。
	if r.Method == http.MethodPost && r.URL.Query().Get("action") == "reset" {
		if s.cache == nil {
			writeJSON(w, map[string]any{"ok": false, "note": "缓存未启用"})
			return
		}
		s.cache.Reset()
		if s.affinity != nil {
			// 亲和目录也必须清空：它记录"哪个前缀在哪个实例上出现过"，
			// 若不清空，清缓存后的第一批请求仍会被引向旧实例，
			// 而那里的 KV 其实已经失效了。
			s.affinity.Clear()
		}
		writeJSON(w, map[string]any{
			"ok":   true,
			"note": "缓存已清空，统计已重置",
		})
		return
	}

	if s.cache == nil {
		writeJSON(w, map[string]any{
			"enabled": false,
			"note":    "缓存未启用（配置 cache.enabled=false）",
		})
		return
	}
	writeJSON(w, s.cache.Stats())
}

// handleDebugInstances 是实例诊断接口。
func (s *Server) handleDebugInstances(w http.ResponseWriter, r *http.Request) {
	// 复位实例状态是修改全局状态的写操作：它清空所有实例的在途计数、
	// EWMA 与熔断状态，并清零调度器的派发份额与预留，影响**所有**租户。
	// 因此必须走管理密钥——只验业务密钥时，任意租户都能反复复位全局
	// 熔断与公平份额状态，既是跨租户的性能 DoS，也能让"过载"判定被
	// 外部随意清除。只读诊断（explain 与信号视图）仍走业务密钥。
	if r.Method == http.MethodPost && r.URL.Query().Get("action") == "reset" {
		if err := s.authorizeAdmin(r); err != nil {
			WriteError(w, err)
			return
		}
	} else if err := s.authorize(r); err != nil {
		WriteError(w, err)
		return
	}

	// 诊断模式：只打分不决策，用于排查调度倾斜。
	//
	// 存在的理由：调度倾斜只看最终流量分布**无法定位**——
	// 必须看到同一时刻各实例的成本分项，才能判断是哪个因子
	// 把决策推向了一侧。它不预留、不改状态，可随时调用。
	if model := r.URL.Query().Get("explain"); model != "" {
		s.explainRouting(w, model)
		return
	}

	// 复位实例状态：在途计数、EWMA、熔断、统计。
	//
	// 对照实验每一轮必须从同一状态开始；在途计数一旦泄漏（某个异常路径
	// 漏掉 OnRequestEnd）会让公平份额门控把实例长期排除，
	// 表现为"所有流量涌向另一个实例"。这个接口是恢复手段，
	// 也是排查这类问题的观测入口。
	if r.Method == http.MethodPost && r.URL.Query().Get("action") == "reset" {
		if s.reg == nil {
			writeJSON(w, map[string]any{"ok": false, "note": "注册中心未启用"})
			return
		}
		instances := s.reg.AllInstances()
		for _, v := range instances {
			if in := s.reg.Get(v.ID); in != nil {
				in.ResetForTest()
			}
		}
		// 同时清空调度器的派发份额历史。
		//
		// 派发份额是跨请求累积的状态：若不清空，对照实验的下一轮
		// 会继承上一轮的倾斜历史，头几秒的门控决策基于旧分布，
		// 两轮就不再是独立样本。预留计数也一并清零。
		if s.sched != nil {
			s.sched.ResetDispatchForTest()
		}
		writeJSON(w, map[string]any{
			"ok":    true,
			"reset": len(instances),
			"note":  "实例在途计数、EWMA、熔断状态与统计已复位；调度器派发份额与预留已清零",
		})
		return
	}

	if s.reg == nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		writeJSON(w, map[string]any{
			"enabled": false,
			"note":    "当前使用 P0 加权轮询基线（-routing=round_robin），未启用注册中心",
		})
		return
	}

	type signalView struct {
		GPUPerc  float64 `json:"gpu_perc"`
		GPUValid bool    `json:"gpu_valid"`
		Inflight int64   `json:"inflight"`
		// Backend*Valid 是各自的有效位。
		//
		// 必须逐字段暴露：一次采集可能只解析到部分指标（不同引擎暴露的
		// 指标集本就不同），把"没采到"显示成 0 会让排查者以为后端真的空闲。
		// 曾经的真机问题就是这样被掩盖的——/metrics 返回 501，
		// 而运行数/队列显示为 0 且看起来"有效"。
		BackendRunning    int64 `json:"backend_running,omitempty"`
		BackendRunningVal bool  `json:"backend_running_valid"`
		QueueDepth        int64 `json:"queue_depth,omitempty"`
		QueueDepthVal     bool  `json:"queue_depth_valid"`
		// MetricsConfidence 是这份负载信号的可信度（0~1）：
		// 采集成功回升、失败减半。用它区分"刚采到的真实值"与"陈旧值"。
		MetricsConfidence float64 `json:"metrics_confidence"`
		MetricsStale      string  `json:"metrics_stale_reason,omitempty"`
		MetricsScrapeOK   bool    `json:"metrics_scrape_success"`
		MetricsScrapedAt  int64   `json:"metrics_scraped_at_unix_ms"`
		MetricsScrapeAge  int64   `json:"metrics_scrape_age_ms"`
		// 后端自报的吞吐与前缀缓存命中计数，用于校准"预计等待时间"
		// 与验证前缀亲和是否真的命中。
		PromptTokensPS           float64 `json:"backend_prompt_tokens_ps,omitempty"`
		PromptTokensPSVal        bool    `json:"backend_prompt_tokens_ps_valid"`
		DecodeTokensPS           float64 `json:"backend_decode_tokens_ps,omitempty"`
		DecodeTokensPSVal        bool    `json:"backend_decode_tokens_ps_valid"`
		PrefixCachedTokens       int64   `json:"backend_prefix_cached_tokens,omitempty"`
		PrefixCachedVal          bool    `json:"backend_prefix_cached_valid"`
		BackendPrefixQueries     int64   `json:"backend_prefix_cache_queries,omitempty"`
		BackendPrefixQueriesVal  bool    `json:"backend_prefix_cache_queries_valid"`
		BackendPrefixHitRate     float64 `json:"backend_prefix_cache_hit_rate,omitempty"`
		BackendPrefixHitRateVal  bool    `json:"backend_prefix_cache_hit_rate_valid"`
		BackendTPOTMS            float64 `json:"backend_tpot_ms,omitempty"`
		BackendTPOTVal           bool    `json:"backend_tpot_valid"`
		BackendDecodeQueue       int64   `json:"backend_decode_queue_depth,omitempty"`
		BackendDecodeQueueVal    bool    `json:"backend_decode_queue_depth_valid"`
		BackendDecodingTokens    int64   `json:"backend_decoding_tokens,omitempty"`
		BackendDecodingTokensVal bool    `json:"backend_decoding_tokens_valid"`
		BackendKVCacheUsage      float64 `json:"backend_kv_cache_usage,omitempty"`
		BackendKVCacheUsageVal   bool    `json:"backend_kv_cache_usage_valid"`

		EWMATTFTMS    float64 `json:"ewma_ttft_ms"`
		EWMAErrorRate float64 `json:"ewma_error_rate"`
		Samples       int64   `json:"samples"`
		SignalAgeMS   int64   `json:"signal_age_ms"`

		// ---- 剩余 Token 工作量与三级过载门 ----
		//
		// 这一组**全部来自网关请求路径**，因此即使后端 /metrics 一个指标
		// 都采不到（本机 Mock 就是这种情况，见上面的 metrics_stale_reason），
		// 它们依然有值。这是排查"实例为什么被判成过载"的第一手证据。
		TokensInflight   int64   `json:"tokens_inflight"`
		ActiveDecode     int64   `json:"active_decode"`
		InstantTPOTMS    float64 `json:"instant_tpot_ms,omitempty"`
		InstantTPOTValid bool    `json:"instant_tpot_valid"`
		EWMATPOTMS       float64 `json:"ewma_tpot_ms,omitempty"`
		EWMATPOTValid    bool    `json:"ewma_tpot_valid"`
		PrefillMSPerTok  float64 `json:"prefill_ms_per_token,omitempty"`
		PrefillValid     bool    `json:"prefill_valid"`
		OverloadState    string  `json:"overload_state,omitempty"`

		// ---- B15 冻结 §8：per-instance 运行量（**纯新增字段**）----
		//
		// 这一组把"这台机器现在的运行状态"补齐到可判定的程度：
		// 拐点、控制器槽位、在途 Token、解码吞吐（含来源）、样本数、
		// 置信度、信号时间戳、守卫状态与基线年龄。
		//
		// 命名与 `?explain=` 的候选行**完全一致**（同一个
		// `instanceRuntimeFacts` 生产）：两个诊断面若各起一套名字，
		// "对着两屏数据排查"就变成了人工翻译。
		//
		// 既有的 `inflight` / `samples` / `signal_age_ms` /
		// `metrics_confidence` / `tokens_inflight` **一字未改**；
		// 新增键与它们并存（`inflight_output_tokens` 与 `tokens_inflight`
		// 取同一个值，只是补上冻结契约要求的名字）。
		KneeConcurrency int64 `json:"knee_concurrency"`
		// ⚠️ 冻结 §8-(b) 的三个条件键在这里**不得带 `omitempty`**：用
		// `omitempty` 把"假 0"换成"键缺失"是被裁决明确否决的形态（§8 的
		// "必须包含"是可判定性要求，键消失时"没有这个数"与"没接线"无法
		// 区分）。不可用时**显式赋 `nil`** ⇒ JSON `null`，与 `?explain=` 的
		// 候选行同形（裁决 2 / 2b）。
		Slots                *int64   `json:"slots"`
		SlotsSource          string   `json:"slots_source"`
		SlotsProvenance      string   `json:"slots_provenance"`
		InflightOutputTok    int64    `json:"inflight_output_tokens"`
		DecodeThroughput     *float64 `json:"decode_throughput_tok_s"`
		ThroughputSource     string   `json:"decode_throughput_source"`
		ThroughputProvenance string   `json:"decode_throughput_provenance"`
		SampleCount          int64    `json:"sample_count"`
		InstantSampleCount   int64    `json:"instant_sample_count"`
		LongRequestSamples   int64    `json:"long_request_samples"`
		// D3：`confidence` 不可用时必须是 **`null`**（此前是无 `omitempty` 的
		// `float64` ⇒ 序列化出 `0`，会被读成"置信度为 0（很低）"）。它的真伪
		// 键改名为 `metrics_confidence_source`：原名的前缀 `confidence` 会让人
		// 以为它描述的是 §4 的别名（字符串），而它描述的其实是 M4 的 0..1 浮点。
		Confidence         *float64 `json:"confidence"`
		MetricsConfSource  string   `json:"metrics_confidence_source"`
		MetricsConfProv    string   `json:"metrics_confidence_provenance"`
		SignalTSMS         *int64   `json:"signal_ts_ms"`
		SignalTSSource     string   `json:"signal_ts_source"`
		SignalTSProvenance string   `json:"signal_ts_provenance"`
		DecodeSignalAgeMS  int64    `json:"decode_signal_age_ms,omitempty"`
		UpdatedTSMS        int64    `json:"updated_ts_ms,omitempty"`
		PrefixHitTokens    int64    `json:"prefix_hit_tokens"`
		PrefixHitValid     bool     `json:"prefix_hit_tokens_valid"`
		PrefixHitRate      float64  `json:"prefix_hit_rate,omitempty"`
		// ❗ 这三个字段**不带 `omitempty`**：值与真伪都是**有意发射**的（受
		// TestGuardStateEmittedDeliberately 守护）——靠 `omitempty` 把空串藏成"键缺失"
		// 会让"没有这个数"与"没接线"无法区分。
		GuardState       string `json:"guard_state"`
		GuardStateSource string `json:"guard_state_source"`
		TransitionReason string `json:"transition_reason"`
		GuardReasonText  string `json:"guard_reason_text,omitempty"`
		// ⚠️ 不带 `omitempty`：来源键恒出现，值键就不能在"值为 0"时消失——
		// 否则会出现 `baseline_age_source: "config"` 而值键**根本不存在**，
		// 那与"没有这个数"长得一模一样（R2 违约）。
		BaselineAgeMS     *float64 `json:"baseline_age_ms"`
		BaselineAgeSource string   `json:"baseline_age_source,omitempty"`
		BaselineMS        float64  `json:"baseline_ms,omitempty"`
		TailMS            float64  `json:"tail_ms,omitempty"`
	}
	type instanceView struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Role    string `json:"role,omitempty"`
		Healthy bool   `json:"healthy"`
		Breaker string `json:"breaker"`
		MaxCtx  int    `json:"max_context"`
		// Reserved 是调度器为该实例预留但尚未释放的名额数。
		// 正常应在个位数以内；持续偏高说明释放路径有泄漏。
		Reserved         int        `json:"reserved"`
		Signals          signalView `json:"signals"`
		LastErr          string     `json:"last_error,omitempty"`
		Total            int64      `json:"total_requests"`
		Failures         int64      `json:"total_failures"`
		HealthyEjections int64      `json:"healthy_ejections_total"`

		// ---- 守卫四元组与槽位占比（B15 §5，**纯新增字段**）----
		//
		// §5 要求必露 `guard_state` / `transition_reason` / `sample_count` /
		// `baseline_age_ms` 四元组，并要求"slots==1 的样本占比有上界"这条
		// 约束可断言。没有这几个字段时，吸收态（保护态把槽位永久钉在下界）
		// 在诊断面上与"一切正常"长得一样——这正是它历史上被漏掉的原因。
		//
		// `slots` 与四元组平级而不是嵌在 `control` 里：`slots` 是控制器对
		// **准入预算**的直接约束（`capacity:decode_streams` 的生效上限），
		// 排查"请求为什么被挡下"时第一眼要看的就是它。
		// ⚠️ `slots` 在此层**不得带 `omitempty`**，且不可用时必须是 **nil
		// （JSON null）而不是 0**：此前它是无 `omitempty` 的 `int64`，控制器
		// 未启用时原样序列化出 **`slots: 0`**——一个"假 0"，会被读成"控制器
		// 开着且收敛到 0 个槽位"（裁决 2b）。
		//
		// 来源键必须与值键**同层**：`signals.slots_source` 在下一层，**不能**
		// 给这一层的值作证——层级不对等的证据不算证据（裁决 2）。
		Slots            *int64  `json:"slots"`
		SlotsSource      string  `json:"slots_source"`
		SlotsProvenance  string  `json:"slots_provenance"`
		SlotsFloorShare  float64 `json:"slots_floor_share"`
		SlotsFloorSample int64   `json:"slots_floor_samples"`
		GuardState       string  `json:"guard_state"`
		TransitionReason string  `json:"transition_reason"`
		SampleCount      int     `json:"sample_count"`
		BaselineAgeMS    float64 `json:"baseline_age_ms"`
		// Control 是守卫与控制器状态的可解释面（**纯新增**）。
		//
		// 存在理由：`guard_state` 只回答"现在在不在守卫里"，回答不了
		// "它进了几次、出了几次、为什么出不来、恢复条件到底可不可达"。
		// 那四个问题正是本次修订要解决的对象。
		Control     *controlView                 `json:"control,omitempty"`
		PrefixJoint *prefixJointView             `json:"prefix_joint,omitempty"`
		SoftPD      *routing.SoftPDInstanceState `json:"soft_pd,omitempty"`
	}

	views := s.reg.AllInstances()
	out := make([]instanceView, 0, len(views))

	// 预留数用于排查"保留名额泄漏"。
	// 泄漏会让公平份额门控把健康实例误判为超额并长期剔除，
	// 表现为请求在网关内挂起而实例看起来完全正常。
	var reserved map[string]int
	if s.sched != nil {
		reserved = s.sched.ReservedSnapshot()
	}
	// 守卫状态与槽位占比：控制器是**带记忆的反馈回路**，
	// 它的"记忆"必须在诊断面上可见（见 controlView 的说明）。
	var control map[string]routing.ControlStateView
	var prefixJoint map[string]routing.PrefixControlView
	if s.sched != nil {
		control = s.sched.ControlSnapshot()
		prefixJoint = s.sched.PrefixControlSnapshot()
	}

	for _, v := range views {
		overload := ""
		if s.sched != nil {
			overload = s.sched.OverloadSnapshot()[v.ID]
		}
		// B15 冻结 §8 的 per-instance 运行量：与 `?explain=` 共用同一个
		// 生产函数，两个面因此永远同源。
		facts := s.instanceRuntimeFacts(v)
		iv := instanceView{
			SoftPD:           s.sched.SoftPDInstanceView(v),
			ID:               v.ID,
			Model:            v.Model,
			Role:             string(v.Role),
			Healthy:          v.Healthy,
			Breaker:          v.Breaker.String(),
			MaxCtx:           v.MaxCtx,
			Reserved:         reserved[v.ID],
			HealthyEjections: v.HealthyEjections,
			Signals: signalView{
				GPUPerc:                  v.Signals.GPUUsage,
				GPUValid:                 v.Signals.GPUValid,
				Inflight:                 v.Signals.Concurrency,
				BackendRunning:           v.Signals.BackendRunning,
				BackendRunningVal:        v.Signals.BackendRunningVal,
				QueueDepth:               v.Signals.QueueDepth,
				QueueDepthVal:            v.Signals.QueueDepthVal,
				MetricsConfidence:        v.Signals.MetricsConfidence,
				MetricsStale:             v.Signals.MetricsStaleReason,
				MetricsScrapeOK:          metricsScrapeSucceeded(v.Signals),
				MetricsScrapedAt:         v.Signals.MetricsScrapedAt.UnixMilli(),
				MetricsScrapeAge:         elapsedMillis(v.Signals.MetricsScrapedAt),
				PromptTokensPS:           v.Signals.BackendPromptTokensPS,
				PromptTokensPSVal:        v.Signals.BackendPromptTokensPSVal,
				DecodeTokensPS:           v.Signals.BackendDecodeTokensPS,
				DecodeTokensPSVal:        v.Signals.BackendDecodeTokensPSVal,
				PrefixCachedTokens:       v.Signals.BackendPrefixCachedTokens,
				PrefixCachedVal:          v.Signals.BackendPrefixCachedTokensVal,
				BackendPrefixQueries:     v.Signals.BackendPrefixCacheQueries,
				BackendPrefixQueriesVal:  v.Signals.BackendPrefixCacheQueriesVal,
				BackendPrefixHitRate:     v.Signals.BackendPrefixCacheHitRate,
				BackendPrefixHitRateVal:  v.Signals.BackendPrefixCacheHitRateVal,
				BackendTPOTMS:            v.Signals.BackendTPOTMS,
				BackendTPOTVal:           v.Signals.BackendTPOTMSVal,
				BackendDecodeQueue:       v.Signals.DecodeQueueDepth,
				BackendDecodeQueueVal:    v.Signals.DecodeQueueDepthVal,
				BackendDecodingTokens:    v.Signals.DecodingTokens,
				BackendDecodingTokensVal: v.Signals.DecodingTokensVal,
				BackendKVCacheUsage:      v.Signals.KVCacheUsage,
				BackendKVCacheUsageVal:   v.Signals.KVCacheUsageVal,
				EWMATTFTMS:               v.Signals.EWMATTFTMS,
				EWMAErrorRate:            v.Signals.EWMAErrorRate,
				Samples:                  v.Signals.EWMASamples,
				SignalAgeMS:              v.Signals.WithElapsed().Milliseconds(),

				TokensInflight:   v.Signals.TokensInflight,
				ActiveDecode:     v.Signals.ActiveDecode,
				InstantTPOTMS:    v.Signals.InstantTPOTMS,
				InstantTPOTValid: v.Signals.InstantTPOTSamples > 0,
				EWMATPOTMS:       v.Signals.EWMATPOTMS,
				EWMATPOTValid:    v.Signals.EWMATPOTSamples > 0,
				PrefillMSPerTok:  v.Signals.EWMAPrefillMSPerToken,
				PrefillValid:     v.Signals.PrefillSamples > 0,
				OverloadState:    overload,

				// ---- B15 冻结 §8（纯新增）----
				KneeConcurrency:      factInt64(facts, "knee_concurrency"),
				Slots:                factInt64Ptr(facts, "slots"),
				SlotsSource:          factString(facts, "slots_source"),
				SlotsProvenance:      factString(facts, "slots_provenance"),
				InflightOutputTok:    v.Signals.TokensInflight,
				DecodeThroughput:     factFloatPtr(facts, "decode_throughput_tok_s"),
				ThroughputSource:     factString(facts, "decode_throughput_source"),
				ThroughputProvenance: factString(facts, "decode_throughput_provenance"),
				SampleCount:          v.Signals.EWMATPOTSamples,
				InstantSampleCount:   v.Signals.InstantTPOTSamples,
				LongRequestSamples:   v.Signals.LongRequestSamples,
				Confidence:           factFloatPtr(facts, "confidence"),
				MetricsConfSource:    factString(facts, "metrics_confidence_source"),
				MetricsConfProv:      factString(facts, "metrics_confidence_provenance"),
				SignalTSMS:           factInt64Ptr(facts, "signal_ts_ms"),
				SignalTSSource:       factString(facts, "signal_ts_source"),
				SignalTSProvenance:   factString(facts, "signal_ts_provenance"),
				DecodeSignalAgeMS:    factInt64(facts, "decode_signal_age_ms"),
				UpdatedTSMS:          factInt64(facts, "updated_ts_ms"),
				PrefixHitTokens:      v.Signals.BackendPrefixCachedTokens,
				PrefixHitValid:       v.Signals.BackendPrefixCachedTokensVal,
				PrefixHitRate:        factFloat(facts, "prefix_hit_rate"),
				GuardState:           firstNonEmpty(factString(facts, "guard_state"), routing.GuardStateNormal),
				GuardStateSource:     firstNonEmpty(factString(facts, "guard_state_source"), sourceConfig),
				TransitionReason:     firstNonEmpty(factString(facts, "transition_reason"), routing.ControlTransitionNone),
				GuardReasonText:      factString(facts, "guard_reason_text"),
				BaselineAgeMS:        factFloatPtr(facts, "baseline_age_ms"),
				BaselineAgeSource:    factString(facts, "baseline_age_source"),
				BaselineMS:           factFloat(facts, "baseline_ms"),
				TailMS:               factFloat(facts, "tail_ms"),
			},
			LastErr:  v.LastErr,
			Total:    v.Total,
			Failures: v.Failures,

			// 默认值：控制器未启用（或该实例还没有任何判定）时它们必须
			// 仍然是**合法且自解释**的，而不是空串或缺失——空串会让
			// "没开控制器"与"开了但状态未知"无法区分。
			GuardState:       routing.GuardStateNormal,
			TransitionReason: routing.ControlTransitionNone,
			// 与真值键**同层**的真伪与来源名（裁决 2）：没有 cv 条目时
			// 这一层的 `slots` 是 `null`，真伪必须是 `unavailable`，
			// **不能**留空串（空串与"取值不在冻结词汇内"无法区分）。
			SlotsSource:     sourceUnavailable,
			SlotsProvenance: "",
		}
		if cv, ok := control[v.ID]; ok {
			// 与 `instanceRuntimeFacts` 用**同一条判据、同一个 helper**：
			// `Slots <= 0` 表示控制器未启用（不得写成假 0）；真伪由
			// `slotsFrozenSource` 按格序给出（零观测 ⇒ config，不是 live）。
			if cv.Slots > 0 {
				slot := cv.Slots
				iv.Slots = &slot
				iv.SlotsSource = slotsFrozenSource(&cv)
				iv.SlotsProvenance = provenanceControl
			}
			iv.GuardState = cv.GuardStateName()
			iv.TransitionReason = cv.TransitionReasonName()
			iv.SampleCount = cv.SampleCount
			iv.BaselineAgeMS = cv.BaselineAgeMS
			iv.SlotsFloorShare = cv.FloorShare
			iv.SlotsFloorSample = cv.FloorSamples
			iv.Control = &controlView{
				Slots:            cv.Slots,
				GuardState:       cv.GuardStateName(),
				TransitionReason: cv.TransitionReasonName(),
				SampleCount:      cv.SampleCount,
				BaselineAgeMS:    cv.BaselineAgeMS,
				InGuard:          cv.InGuard,
				GuardReason:      cv.GuardReason,
				GuardEntries:     cv.GuardEntries,
				GuardExits:       cv.GuardExits,
				Decreases:        cv.Decreases,
				Increases:        cv.Increases,
				WorsenStreak:     cv.WorsenStreak,
				StableStreak:     cv.StableStreak,
				LastTailMS:       cv.LastTailMS,
				LastBaselineMS:   cv.LastBaseMS,
				FloorSamples:     cv.FloorSamples,
				FloorShare:       cv.FloorShare,
				WorsenSamples:    cv.WorsenSamples,
				RatioFloor:       cv.RatioFloor,
				GuardStall:       cv.GuardStall,
				GuardCrossUnit:   cv.GuardCrossUnit,
				EffectiveRecover: cv.EffectiveRecovery,
				RecoveryReach:    cv.InGuard && cv.RatioFloor > 0 && cv.RatioFloor <= cv.EffectiveRecovery,
				InAmpGuard:       cv.InAmpGuard,
				AmpReason:        cv.AmpReason,
				AmpEntries:       cv.AmpEntries,
				AmpExits:         cv.AmpExits,
				AmpDecreases:     cv.AmpDecreases,
				AmpIncreases:     cv.AmpIncreases,
				AmpKnee:          cv.AmpKnee,
			}
		}
		if pv, ok := prefixJoint[v.ID]; ok {
			iv.PrefixJoint = &prefixJointView{
				HitTokens:           pv.HitTokens,
				HitTokensTotal:      pv.HitTokensTotal,
				SavingMS:            pv.SavingMS,
				DecodePressureMS:    pv.DecodePressureMS,
				SavingPressureRatio: pv.SavingPressureRatio,
				RatioValid:          pv.RatioValid,
				Samples:             pv.Samples,
				TrackedPrefixes:     pv.TrackedPrefixes,
				MaxShare:            pv.MaxShare,
				MaxSharePrefix:      pv.MaxSharePrefix,
				HotShareFactor:      pv.HotShareFactor,
				HotSharePrefix:      pv.HotSharePrefix,
				BenefitSoftened:     pv.BenefitSoftenedTotal,
			}
		}
		out = append(out, iv)
	}

	// ---- 两个实例面的唯一收口点（E2）----
	//
	// `instances[]` 与 `instances[].signals` 是**两个**独立的投影面，而上一版的
	// R2/R3/R4 保证点只接在 `?explain=` 的候选行分支里 ⇒ 这两个面**完全没有**
	// 保证（裁决范围写的是"每一个投影面"）。这里把结构体面转成 map 面并逐面
	// 跑同一个 `finalizeProjectionRow`，保证点因此不再依赖"某个分支记得调用"。
	//
	// 转 map 的代价是对象内的键序从"结构体字段序"变成"字典序"。JSON 对象无序，
	// 键集合与取值逐位不变（`structToJSONMap` 用 `UseNumber` 保住字面量精度），
	// 因此对消费者无影响；但**以字节比对诊断响应**的脚本需要按 JSON 语义比较。
	finalizeInstanceFaces := func(views []instanceView) []map[string]any {
		outMaps := make([]map[string]any, 0, len(views))
		for i := range views {
			m, err := structToJSONMap(views[i])
			if err != nil {
				// 序列化失败不该发生；退回未收口的形态会让保证点静默失效，
				// 因此显式构造一个可判定的行，而不是绕过收口。
				m = map[string]any{"id": views[i].ID, "projection_error": err.Error()}
			}
			if sig, ok := m["signals"].(map[string]any); ok {
				m["signals"] = finalizeProjectionRow(faceInstancesSignals, sig)
			}
			outMaps = append(outMaps, finalizeProjectionRow(faceInstancesEntry, m))
		}
		return outMaps
	}

	resp := map[string]any{"enabled": true, "instances": finalizeInstanceFaces(out),
		"physical_pd_enabled": s.cfg.Load().Routing.DisaggregatedPD.Enabled}
	if sch := s.sched; sch != nil {
		decisions, filteredOut := sch.Stats()
		resp["scheduler"] = map[string]any{
			"weights":            sch.Weights(),
			"decisions_total":    decisions,
			"no_candidate_total": filteredOut,
		}
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, resp)
}

// metricsScrapeSucceeded reports whether a usable backend scrape has been
// accepted and has not since been marked stale. It deliberately does not
// treat gateway-local concurrency or request-path TPOT as scrape evidence.
func metricsScrapeSucceeded(signals registry.Signals) bool {
	fieldValid := signals.GPUValid || signals.BackendRunningVal || signals.QueueDepthVal ||
		signals.BackendPromptTokensPSVal || signals.BackendDecodeTokensPSVal ||
		signals.BackendPrefixCachedTokensVal || signals.BackendPrefixCacheQueriesVal
	return fieldValid && !signals.MetricsScrapedAt.IsZero() && signals.MetricsConfidence > 0 && signals.MetricsStaleReason == ""
}

func elapsedMillis(at time.Time) int64 {
	if at.IsZero() {
		return 0
	}
	return time.Since(at).Milliseconds()
}
