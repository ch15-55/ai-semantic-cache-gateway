package api

import (
	"context"
	"errors"
	"net/http"

	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func (s *Server) pickChatRoute(ctx context.Context, call chatIngress, body []byte, pool routing.PDPool) (registry.InstanceView, *routing.Decision, *routing.Lease, error) {
	s.estimateSLOPrefill(call, body, pool)
	view, dec, lease, err := s.sched.PickWithQueueSLO(withSLOEstimate(ctx, call.fields), call.req.Model, body, pool, nil)
	if err != nil && dec != nil {
		if dec.SLOHeadroom {
			call.fields["slo_headroom_wait"] = true
		} else {
			call.fields["route_reject"] = summarizeRejections(dec)
			s.recordRejections(call.req.Model, dec)
		}
	}
	if errors.Is(err, routing.ErrAllAtCapacity) {
		return s.awaitRedispatch(ctx, call.req.Model, body, dec, call.fields, pool)
	}
	return view, dec, lease, err
}

func (s *Server) rejectChatPick(call chatIngress, ctx context.Context, dec *routing.Decision, err error) string {
	w, req, fields, requestID, start := call.w, call.req, call.fields, call.requestID, call.start
	if call.cascade.checkFast() && ctx.Err() == nil && errors.Is(err, routing.ErrNoEndpoint) {
		return cascadeUpstreamError
	}
	switch {
	case errors.Is(err, routing.ErrContextLengthExceeded):
		fields["status"] = http.StatusBadRequest
		s.writeErr(w, requestID, ErrContextLengthExceeded(req.Model))
		s.logAccess(fields, start)
		return ""
	case errors.Is(err, routing.ErrQueueFull):
		// 429：网关队列满，属于**限流**而不是过载。
		fields["status"] = http.StatusTooManyRequests
		fields["rate_limit_dimension"] = "gateway_queue"
		w.Header().Set("Retry-After", "1")
		s.writeErr(w, requestID, ErrGatewayQueueFull(req.Model))
		s.logAccess(fields, start)
		return ""
	case errors.Is(err, routing.ErrQueueSLOShed), errors.Is(err, errQueueWaitTimeout), errors.Is(err, routing.ErrQueueClosed):
		// 503：排了队但后端确实腾不出容量。
		fields["status"] = http.StatusServiceUnavailable
		fields["overload"] = true
		if s.metrics != nil {
			// 网关级拒绝（整个模型下没有容量），**没有**可归因的实例。
			// 此前这里被写进 backend_rejected_total 的 instance 标签、
			// 传的却是模型名，于是同一个标签里混装了两种语义
			// （实例 ID 与模型名）。现在走独立的网关级指标。
			s.metrics.RecordGatewayGateRejected(req.Model, "backend_overloaded")
		}
		w.Header().Set("Retry-After", "1")
		apiErr := ErrQueueWaitTimeout(req.Model, s.queueWaited(fields))
		if errors.Is(err, routing.ErrQueueSLOShed) {
			apiErr = &APIError{Message: "网关排队期间已耗尽 TTFT SLO 预算", Type: ErrTypeOverloaded, Code: "queue_slo_shed"}
		}
		s.writeErr(w, requestID, apiErr)
		s.logAccess(fields, start)
		return ""
	case ctx.Err() != nil:
		// 客户端在排队期间离开了：与既有 sendErr 分支同一口径，
		// 记 499 而不是把它算成服务端失败。
		fields["status"] = statusClientClosedRequest
		fields["terminal"] = "client_canceled"
		s.logAccess(fields, start)
		return ""
	}
	// 区分"后端坏了"与"后端只是忙"。
	//
	// 全部实例都仅因并发上限被剔除时，系统是健康的、只是过载：
	// 应返回 503 + Retry-After 让客户端退避重试，
	// 而不是 502——502 意味着"上游故障"，会误导客户端放弃重试、
	// 也会让运维去排查一个根本没坏的实例。
	if errors.Is(err, routing.ErrAllAtCapacity) {
		fields["status"] = http.StatusServiceUnavailable
		fields["overload"] = true
		// Retry-After 让守规矩的客户端自动退避，是背压能被真正执行的前提。
		w.Header().Set("Retry-After", "1")
		if s.metrics != nil {
			// 与上面同一理由：网关级拒绝走独立指标，
			// instance 标签只放真实实例 ID。
			s.metrics.RecordGatewayGateRejected(req.Model, "backend_overloaded")
			// 归因：这次"全部候选都忙"里有多少是**只被准入门挡住**的。
			// 它与"回退放行"是两个不同的事实——
			//   gate_only  有候选、但被门挡住、且没有回退策略 ⇒ 拒绝
			//   fallback   有候选、被门挡住、回退策略把请求放了出去
			// 只看后端拒绝数无法区分"该扩容"与"该开回退"。
			if dec != nil && dec.FallbackGatedInstances > 0 {
				s.metrics.RecordSchedulerFallback(req.Model, "gate_only")
			} else {
				s.metrics.RecordSchedulerFallback(req.Model, "all_busy")
			}
		}
		s.writeErr(w, requestID, ErrBackendOverloaded(req.Model))
		s.logAccess(fields, start)
		return ""
	}
	fields["status"] = http.StatusBadGateway
	s.writeErr(w, requestID, ErrNoAvailableBackend(req.Model))
	s.logAccess(fields, start)
	return ""
}
