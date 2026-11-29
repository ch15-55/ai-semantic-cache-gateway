package api

import (
	"io"
	"maas-smart-gateway/internal/cache"
	"net/http"
	"strconv"
	"time"
)

// recordCacheHit 把命中的缓存条目回放给客户端。
//
// 回放形态和 usage 由本次请求决定。
func (s *Server) recordCacheHit(
	fields map[string]any,
	lookup cache.LookupResult,
	start time.Time,
	w http.ResponseWriter,
	requestID string,
	req chatRequest,
	outcome string,
) {
	defer lookup.Entry.CompleteSemanticDelivery(false)
	if bill := req.billing; bill != nil {
		usage := bill.completionUsage(lookup.Entry.Value)
		if s.rejectBudget(w, fields, requestID, start, bill, bill.reserve(usage, outcome == "STORED_HIT")) {
			return
		}
		bill.settle(usage)
	}
	// cache_status 必须在**任何提前返回之前**写入 fields。
	//
	// 这一点极易被忽略：fields 是访问日志与请求级指标的载体，
	// 若在缓存命中路径上忘了写，requests_total 里这批请求会被记成
	// cache_status="disabled"，而 /debug/cache 统计的命中数却正常。
	// 结果是"缓存统计说有命中，但指标里看不到命中"——
	// 对账不上，排查方向会被完全带偏。这类不一致必须在源头消除。
	status := cacheStatusHit
	cascadeReason := "cache_hit"
	if outcome == "MERGE_WAITER" {
		status = cacheStatusMerged
		cascadeReason = "merged"
	}
	fields["cache_status"] = status
	fields["cache_outcome"] = outcome
	fields["cache_layer"] = lookup.Layer
	fields["cache_age_ms"] = time.Since(lookup.Entry.StoredAt).Milliseconds()
	setCascadeReplay(w, fields, lookup.Entry.Origin, cascadeReason)
	s.publishReplayObservation(fields)

	// 命中路径与合并路径都走这里，统一记录指标。
	s.recordHitMetrics(status, lookup.Layer)

	contentType := lookup.Entry.ContentType
	if contentType == "" {
		contentType = "application/json; charset=utf-8"
	}

	w.Header().Set("X-Cache-Status", status)
	w.Header().Set(headerCacheOutcome, outcome)
	mode, _ := fields["cache_delivery_mode"].(string)
	if mode == "" {
		mode = "complete_replay"
	}
	fields["cache_delivery_mode"] = mode
	fields["delivery_mode"] = mode
	w.Header().Set("X-Singleflight-Delivery-Mode", mode)
	setUnixTimeHeader(w.Header(), "X-Cache-Join-Enter-Unix-Ns", fields["cache_join_enter_unix_ns"])
	setUnixTimeHeader(w.Header(), "X-Cache-Join-Wake-Unix-Ns", fields["cache_join_wake_unix_ns"])
	setUnixTimeHeader(w.Header(), "X-Cache-Leader-Complete-Unix-Ns", fields["cache_leader_complete_unix_ns"])
	w.Header().Set("X-Cache-Layer", lookup.Layer) // 表达交付来源；显式 overlap 路径可能另有已取消的上游工作。
	w.Header().Set("Age", itoa64(int64(time.Since(lookup.Entry.StoredAt).Seconds())))

	// 命中路径不经过后端，因此不设置 X-Backend-Id：
	// 那个头表达的是"这个响应由哪个实例产出"，缓存命中时它没有意义，
	// 填一个值反而会误导排障。
	//
	// 回放方式必须服从**本次请求**要什么，而不是缓存条目恰好是什么形态。
	// 同一个内容可能被非流式请求写入、被流式请求读出；若按条目形态决定，
	// 一个 stream=true 的客户端会收到 Content-Type: application/json 的
	// 完整对象，SDK 按 SSE 解析时直接报错。
	delivered := false
	payload := lookup.Entry.Value
	if req.stripReplayReasoning {
		payload, _ = cache.StripCompletionReasoning(payload)
	}
	if req.Stream {
		firstWriteAt := time.Time{}
		err := replayAsStream(w, contentType, payload, req.StreamOptions.IncludeUsage, func() {
			if firstWriteAt.IsZero() {
				firstWriteAt = time.Now()
			}
		}, lookup.Decision.ToolOutcome == cache.ToolAllowedReadOnly)
		delivered = err == nil
		if !firstWriteAt.IsZero() {
			s.recordCacheTTFT(fields, start, firstWriteAt)
			fields["cache_first_write_unix_ns"] = firstWriteAt.UnixNano()
		}
		if err != nil {
			fields["error"] = "写缓存流响应失败: " + err.Error()
			fields["delivery_complete"] = false
		}
	} else {
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(http.StatusOK)
		err := writeCacheBody(w, payload, func() {
			firstWriteAt := time.Now()
			s.recordCacheTTFT(fields, start, firstWriteAt)
			fields["cache_first_write_unix_ns"] = firstWriteAt.UnixNano()
		})
		delivered = err == nil
		if err != nil {
			fields["error"] = "写缓存响应失败: " + err.Error()
			fields["delivery_complete"] = false
		}
	}

	lookup.Entry.CompleteSemanticDelivery(delivered)
	if observation := scalarObservationOf(fields); observation != nil {
		observation.responseTerminal(time.Now(), "cache_response_write_return")
	}
	fields["status"] = http.StatusOK
	s.logAccess(fields, start)
}

func setUnixTimeHeader(h http.Header, name string, value any) {
	if at, ok := value.(int64); ok && at > 0 {
		h.Set(name, strconv.FormatInt(at, 10))
	}
}

func (s *Server) recordCacheTTFT(fields map[string]any, start, firstWriteAt time.Time) {
	fields["ttft_metric_backend_id"] = "cache"
	fields["ttft_ns"] = firstWriteAt.Sub(start).Nanoseconds()
}

func writeCacheBody(w http.ResponseWriter, payload []byte, onFirstWrite func()) error {
	n, err := w.Write(payload)
	if n > 0 && onFirstWrite != nil {
		onFirstWrite()
	}
	if err != nil {
		return err
	}
	if n < len(payload) {
		return io.ErrShortWrite
	}
	return nil
}

// recordHitMetrics 记录一次缓存命中的指标。
//
// 单独抽出是因为命中路径有两个入口（直接命中已缓存条目、被 SingleFlight
// 合并），两处必须记录一致的指标，否则命中率会因入口不同而口径不一。
func (s *Server) recordHitMetrics(state string, layer string) {
	if s.metrics == nil {
		return
	}
	s.metrics.RecordCacheLookup(metricsCacheResult(state))
	if layer != "" {
		// 层标签用 "merge" 表达"未命中任何层但被合并"，
		// 与 L1/L2 区分开——它不走存储层，无法归入任何一层。
		s.metrics.RecordCacheLayerHit(layer)
	}
}
