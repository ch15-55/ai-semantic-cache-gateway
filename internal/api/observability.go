package api

import (
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/routing"
	"math"
	"time"
)

// metricsCacheResult 把内部缓存状态常量映射为指标标签值。
//
// 单独做一层映射而不是直接把 cacheStatus 字符串当标签：标签值属于
// 对外契约（Grafana 面板、告警规则都依赖它），而内部常量可能重命名。
// 两者解耦后，内部改名不会静默破坏已上线的看板。
func metricsCacheResult(state string) metrics.CacheResult {
	switch state {
	case cacheStatusHit:
		return metrics.CacheResultHit
	case cacheStatusMerged:
		return metrics.CacheResultMerged
	case cacheStatusMiss:
		return metrics.CacheResultMiss
	case cacheStatusBypass:
		return metrics.CacheResultBypass
	case cacheStatusError:
		return metrics.CacheResultError
	default:
		return metrics.CacheResultDisabled
	}
}

// recordRequestMetrics 记录一次请求的最终指标。
//
// 由 defer 在处理器返回时调用，保证无论是正常返回、错误返回还是
// panic 恢复后，指标都被记录一次。漏记会让 QPS 与错误率长期偏低，
// 而监控数据偏低比偏高更危险——它会掩盖真实故障。
func (s *Server) recordRequestMetrics(fields map[string]any, start time.Time) {
	addTTFTPredictionResidual(fields)
	if s.sched != nil && fields["ttft_prediction_residual_valid"] == true {
		// Calibration must be keyed by the backend that generated the request.
		// `ttft_metric_backend_id=cache` is the cache-write clock and must not
		// turn a backend MISS into a synthetic "cache" residual bucket.
		backend, _ := fields["backend_id"].(string)
		if backend == "" {
			backend, _ = fields["ttft_metric_backend_id"].(string)
		}
		class, _ := fields["output_class"].(string)
		identityGeneration, _ := fields["backend_identity_generation"].(uint64)
		if parsed, ok := routing.ParseOutputClass(class); ok {
			if residual, ok := fields["ttft_prediction_residual_ms"].(float64); ok && backend != "" {
				s.sched.ObserveTTFTResidual(backend, identityGeneration, parsed, residual)
			}
		}
	}
	if s.metrics == nil {
		return
	}

	model, _ := fields["model"].(string)
	if model == "" {
		model = "unknown"
	}
	status, _ := fields["status"].(int)
	cacheStatus, _ := fields["cache_status"].(string)
	stream, _ := fields["stream"].(bool)

	s.metrics.RecordRequest(model, status, string(metricsCacheResult(cacheStatus)), stream, time.Since(start))
	if protocol, _ := fields["protocol"].(string); protocol != "" && cacheStatus != "" {
		s.metrics.RecordProtocolCache(protocol, metricsCacheResult(cacheStatus))
	}

	backendID, _ := fields["backend_id"].(string)
	if metricBackendID, ok := fields["ttft_metric_backend_id"].(string); ok && metricBackendID != "" {
		backendID = metricBackendID
	}
	if backendID != "" {
		ttftDuration := time.Duration(0)
		if ttftNS, ok := fields["ttft_ns"].(int64); ok && ttftNS > 0 {
			ttftDuration = time.Duration(ttftNS)
		} else if ttft, ok := fields["ttft_ms"].(int64); ok && ttft > 0 {
			ttftDuration = time.Duration(ttft) * time.Millisecond
		}
		if ttftDuration > 0 {
			s.metrics.ObserveTTFT(model, backendID, string(metricsCacheResult(cacheStatus)), ttftDuration)

			// ---- 冻结 §7：TTFT 维度的预测偏差 ----
			//
			// 决策时把 predicted_ttft_ms 写进了请求级 fields，实际 TTFT
			// 在这里才知道。两者配对即得偏差。**实际值缺失时不写**：
			// 用 0 当实际值会画出一条贴着 y=x 的假直线，
			// 而那正是"预测很准"的图形特征——一个会导致错误结论的假象。
			if tier, ok := metrics.NormalizeTier(decisionTier(fields)); ok {
				if predicted, ok := fields["predicted_ttft_ms"].(float64); ok && fields["ttft_prediction_residual_valid"] == true {
					observePredictionError(s.metrics, metrics.KindTTFT, tier, predicted, upstreamFirstVisibleTTFTMS(fields), true)
				}
			}
		}
	}
}

// addTTFTPredictionResidual pairs the decision-time prediction with the
// completed request's actual first-token time. Positive values mean the
// predictor underestimated latency. Cache replay and merge waiters are
// excluded because they did not execute this request on a backend.
func addTTFTPredictionResidual(fields map[string]any) {
	if fields == nil {
		return
	}
	status, _ := fields["status"].(int)
	terminal, _ := fields["terminal"].(string)
	if status < 200 || status >= 300 || terminal != "" {
		return
	}
	if stream, _ := fields["stream"].(bool); !stream || fields["backend_generation_complete"] != true {
		return
	}
	cacheStatus, _ := fields["cache_status"].(string)
	if cacheStatus == "HIT" || cacheStatus == "MERGED" || cacheStatus == "STORED_HIT" || cacheStatus == "MERGE_WAITER" {
		return
	}
	predicted, predictedOK := fields["predicted_ttft_ms"].(float64)
	if !predictedOK || predicted <= 0 || math.IsNaN(predicted) || math.IsInf(predicted, 0) {
		return
	}
	actual := upstreamFirstVisibleTTFTMS(fields)
	if actual <= 0 {
		return
	}
	fields["ttft_prediction_residual_valid"] = true
	fields["ttft_prediction_residual_ms"] = actual - predicted
}

// decisionTier 从请求级字段里取本次的输出长度档位。
//
// 档位由 M7 在决策时写入 `fields["output_class"]`（M11 不自己算档位——
// 档位口径属于 M7，复制一份到接入层必然与 M7 漂移）。
func decisionTier(fields map[string]any) string {
	tier, _ := fields["output_class"].(string)
	return tier
}

// recordCacheLookupMetric 记录一次缓存查询结果。
func (s *Server) recordCacheLookupMetric(state string, layer string) {
	if s.metrics == nil {
		return
	}
	s.metrics.RecordCacheLookup(metricsCacheResult(state))
	if layer != "" {
		s.metrics.RecordCacheLayerHit(layer)
	}
}
