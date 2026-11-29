// 模块边界声明
// 职责 将实时合并响应交付给订阅者。
// 接口文档 docs/interfaces/api.md

package api

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"maas-smart-gateway/internal/cache"
)

// serveLiveSubscriber streams one subscriber's independent view of a flight.
// Writes happen only in this goroutine; the upstream producer only publishes
// complete frames into the bounded cache journal.
func (s *Server) serveLiveSubscriber(w http.ResponseWriter, r *http.Request, sub *cache.LiveSubscription, fields map[string]any, start time.Time, outcome string, headersPrepared bool, bills ...*requestBudget) {
	observation := scalarObservationOf(fields)
	defer sub.Close()
	if outcome == "MERGE_WAITER" {
		fields["cache_status"] = cacheStatusMerged
		s.recordHitMetrics(cacheStatusMerged, "merge")
	} else {
		fields["cache_status"] = cacheStatusMiss
	}
	fields["cache_outcome"] = outcome
	if outcome == "MERGE_WAITER" {
		fields["cache_layer"] = "merge"
		s.publishReplayObservation(fields)
	}
	fields["cache_delivery_mode"] = "live_fanout"
	fields["delivery_mode"] = "live_fanout"
	if !headersPrepared {
		w.Header().Set("X-Cache-Status", fields["cache_status"].(string))
		w.Header().Set(headerCacheOutcome, outcome)
		w.Header().Set("X-Singleflight-Delivery-Mode", "live_fanout")
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-store")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
	}
	_, ok := w.(http.Flusher)
	if !ok {
		fields["status"] = http.StatusInternalServerError
		fields["error"] = "live fanout requires a flushing ResponseWriter"
		s.logAccess(fields, start)
		return
	}
	timeoutMS := s.cfg.Load().Cache.SingleflightSettings().SubscriberWriteTimeoutMS
	controller := http.NewResponseController(w)
	started := false
	complete := false
	frameCount := int64(0)
	var billing streamBilling
	var bill *requestBudget
	if len(bills) != 0 {
		bill = bills[0]
	}
	if bill != nil {
		defer func() {
			if frameCount > 0 {
				billing.settle(bill)
			}
		}()
	}
	writeFrame := func(frame []byte) error {
		if err := controller.SetWriteDeadline(time.Now().Add(time.Duration(timeoutMS) * time.Millisecond)); err != nil {
			return err
		}
		if !started {
			if !headersPrepared && fields[cascadeRequestField] != nil {
				setCascadeReplay(w, fields, sub.AnswerOrigin(), "merged")
			}
			w.WriteHeader(http.StatusOK)
			started = true
		}
		n, err := w.Write(frame)
		if err == nil && n != len(frame) {
			err = io.ErrShortWrite
		}
		if err == nil {
			err = controller.Flush()
		}
		return err
	}

	for {
		frame, ok, err := sub.Next(r.Context())
		if err != nil {
			if r.Context().Err() != nil {
				fields["status"] = statusClientClosedRequest
				fields["terminal"] = "client_canceled"
				fields["delivery_complete"] = false
			} else {
				fields["error"] = err.Error()
				fields["delivery_complete"] = false
				if started {
					// 错误帧构造失败时不写畸形帧（`data: ` 后跟空载荷会让 SDK 二次报错），
					// 但这次失败不能没有遥测：原因并进既有 error 字段，状态码照下面口径记。
					payload, marshalErr := json.Marshal(ErrorResponse{Error: APIError{Message: "上游流式响应不完整: " + err.Error(), Type: ErrTypeUpstream, Code: "upstream_stream_broken"}})
					if marshalErr != nil {
						fields["error"] = "上游流式响应不完整: " + err.Error() + "；构造错误帧失败: " + marshalErr.Error()
					} else {
						_ = writeFrame(append(append([]byte("data: "), payload...), '\n', '\n'))
					}
					// HTTP 头已随首帧提交（见上面的 writeFrame），线上的状态码改不动、只能是
					// 200。访问日志的 status 与 requests_total 不跟着说谎：交付不完整一律记
					// 502，与「响应头尚未提交」的分支同码，也与 delivery_complete=false 同口径。
					fields["status"] = http.StatusBadGateway
				} else {
					if !headersPrepared && fields[cascadeRequestField] != nil {
						setCascadeReplay(w, fields, sub.AnswerOrigin(), "merged")
					}
					WriteError(w, ErrGatewayInternal("流式响应未能完成"))
					fields["status"] = http.StatusBadGateway
				}
			}
			break
		}
		if !ok {
			complete = true
			fields["status"] = http.StatusOK
			break
		}
		if err := writeFrame(frame); err != nil {
			fields["error"] = "写 live fanout 响应失败: " + err.Error()
			fields["delivery_complete"] = false
			if r.Context().Err() != nil {
				fields["status"] = statusClientClosedRequest
				fields["terminal"] = "client_canceled"
			} else {
				// 同上：响应已开始而交付不完整（写超时/短写），不得记 200。
				fields["status"] = http.StatusBadGateway
			}
			break
		}
		frameCount++
		if bill != nil {
			for line := range bytes.SplitSeq(frame, []byte{'\n'}) {
				billing.line(line)
			}
		}
		if frameCount == 1 {
			at := time.Now()
			fields["cache_first_frame_unix_ns"] = at.UnixNano()
			fields["ttft_ns"] = at.Sub(start).Nanoseconds()
			// 只有"本次请求自己没有跑后端"的交付才允许把样本归入 cache 后端：合并等待者
			// 回放的是另一次生成的 prefix/tail，而 leader 的直播交付（outcome=MISS）背后
			// 是真实后端实例，写 cache 会把后端样本记进缓存组（见 docs/interfaces/api.md
			// 的「TTFT 残差反馈 M7」：不得把样本归入 cache 后端）。
			if outcome == "MERGE_WAITER" {
				fields["ttft_metric_backend_id"] = "cache"
			}
		}
		if !fieldsBool(fields, "cache_first_visible_seen") && sseFrameHasVisibleContent(frame) {
			at := time.Now()
			fields["cache_first_visible_seen"] = true
			fields["cache_first_visible_unix_ns"] = at.UnixNano()
			fields["first_visible_ttft_ns"] = at.Sub(start).Nanoseconds()
			observation.flushed(at)
		}
		if observation != nil && bytes.Equal(bytes.TrimSpace(frame), []byte("data: [DONE]")) {
			observation.responseTerminal(time.Now(), "live_sse_done_flush_return")
		}
	}
	fields["sse_frame_count"] = frameCount
	if complete {
		fields["delivery_complete"] = true
	}
}

func (s *Server) serveJoinedUpstreamFailure(w http.ResponseWriter, fields map[string]any, start time.Time, joined cache.JoinResult) {
	failure := joined.Failure
	setCascadeReplay(w, fields, failure.Origin, "merged")
	fields["cache_status"] = cacheStatusMiss
	fields["cache_outcome"] = cacheStatusMiss
	fields["cache_role"] = "waiter"
	fields["cache_delivery_mode"] = joined.DeliveryMode
	fields["delivery_mode"] = joined.DeliveryMode
	fields["status"] = http.StatusInternalServerError
	s.recordCacheLookupMetric(cacheStatusMiss, "")
	w.Header().Set("X-Cache-Status", cacheStatusMiss)
	w.Header().Set(headerCacheOutcome, cacheStatusMiss)
	w.Header().Set("X-Singleflight-Delivery-Mode", joined.DeliveryMode)
	contentType := failure.ContentType
	if contentType == "" {
		contentType = "application/json; charset=utf-8"
	}
	w.Header().Set("Content-Type", contentType)
	if failure.CacheControl != "" {
		w.Header().Set("Cache-Control", failure.CacheControl)
	}
	w.WriteHeader(http.StatusInternalServerError)
	if _, err := w.Write(failure.Body); err != nil {
		fields["error"] = "写合并响应失败: " + err.Error()
	}
	s.logAccess(fields, start)
}

func (s *Server) publishReplayObservation(fields map[string]any) {
	model, _ := fields["model"].(string)
	s.publishDecodeObservation(fields, cacheReplayObservation(), model, "", nil)
}

func fieldsBool(fields map[string]any, key string) bool {
	v, _ := fields[key].(bool)
	return v
}
