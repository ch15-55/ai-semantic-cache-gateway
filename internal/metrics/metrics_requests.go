// 模块边界声明
// 职责 请求、流式时延、重试和取消指标。
// 接口文档 docs/interfaces/metrics.md

package metrics

import (
	"math"
	"strconv"
	"time"
)

// ---- 便捷记录方法 ----
//
// 这些方法把"标签取值口径"集中在一处。若散落在各处手写
// m.RequestsTotal.WithLabelValues(...)，一个拼写差异就会产生
// 一条永远查不到的孤立时间序列。

// RecordRequest 记录一次完成的请求。
func (m *Metrics) RecordRequest(model string, status int, cacheStatus string, stream bool, d time.Duration) {
	if m == nil {
		return
	}
	m.RequestsTotal.WithLabelValues(model, strconv.Itoa(status), cacheStatus, boolLabel(stream)).Inc()
	m.RequestDuration.WithLabelValues(model, boolLabel(stream)).Observe(d.Seconds())
}

// ObserveLatencyPhase records an observed phase, including a measured zero.
// Unknown phases cannot create arbitrary metric label values.
func (m *Metrics) ObserveLatencyPhase(backendID, phase string, seconds float64) {
	if m == nil || seconds < 0 || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		return
	}
	switch phase {
	case "gateway_auth", "gateway_parse", "cache_exact", "cache_semantic",
		"queue_wait", "dispatch", "conn_wait", "upstream_headers", "backend_queue",
		"prefill", "retry", "first_token", "decode", "batch_wait", "prefill_interference":
	default:
		return
	}
	if backendID == "" {
		backendID = "unassigned"
	}
	m.latencyPhases.WithLabelValues(backendID, phase).Observe(seconds)
}

// ObserveTTFT 记录首 Token 延迟。
func (m *Metrics) ObserveTTFT(model, backendID, cacheStatus string, d time.Duration) {
	if m == nil || d <= 0 {
		return
	}
	m.TTFTHistogram.WithLabelValues(model, backendID, cacheStatus).Observe(d.Seconds())
}

// ObserveTPOT 记录每 Token 耗时。
func (m *Metrics) ObserveTPOT(model, backendID string, d time.Duration) {
	if m == nil || d <= 0 {
		return
	}
	m.TPOTHistogram.WithLabelValues(model, backendID).Observe(d.Seconds())
}

// RecordTokens 记录 Token 用量。
func (m *Metrics) RecordTokens(model string, prompt, completion int) {
	if m == nil {
		return
	}
	if prompt > 0 {
		m.TokensTotal.WithLabelValues(model, "prompt").Add(float64(prompt))
	}
	if completion > 0 {
		m.TokensTotal.WithLabelValues(model, "completion").Add(float64(completion))
	}
}

// RecordRateLimited 记录一次限流。
func (m *Metrics) RecordRateLimited(tenant, dimension string) {
	if m == nil {
		return
	}
	m.RateLimited.WithLabelValues(tenant, dimension).Inc()
}

// RecordRetry 记录一次重试。
func (m *Metrics) RecordRetry(model, result string) {
	if m == nil {
		return
	}
	m.Retries.WithLabelValues(model, result).Inc()
}

// RecordUpstreamFailure 记录一次上游失败。
func (m *Metrics) RecordUpstreamFailure(instance, kind string) {
	if m == nil {
		return
	}
	m.UpstreamFailures.WithLabelValues(instance, kind).Inc()
}

// 客户端取消的阶段标签取值（`routecache_client_cancelled_total{stage}`）。
const (
	// CancelStageQueued 是在网关等待队列里等待时客户端离开。
	CancelStageQueued = "queued"
	// CancelStageSending 是请求已发给后端、还没拿到首字节时客户端离开。
	CancelStageSending = "sending"
	// CancelStageStreaming 是流式转发（首 Token 之后）期间客户端离开。
	CancelStageStreaming = "streaming"
)

// RecordClientCancelled 记录一次客户端取消。
//
// **它绝不能与失败混在一起**：把取消记成服务端失败会误熔断健康实例，
// 形成自我维持的降级（`AGENTS.md` 红线）。此前取消只写进访问日志的
// terminal 字段，M2 侧没有任何计数器，于是"这一轮到底取消了多少"只能
// 去数日志行——而压测要求"零客户端取消"，那是一条必须能被指标直接
// 证伪的守卫。
func (m *Metrics) RecordClientCancelled(model, stage string) {
	if m == nil || stage == "" {
		return
	}
	m.ClientCancelled.WithLabelValues(model, stage).Inc()
}
