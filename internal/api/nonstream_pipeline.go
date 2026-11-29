// 模块边界声明
// 职责 JSON 响应透传、合并结果发布和写回。
// 接口文档 docs/interfaces/api.md

package api

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func (s *Server) pipeNonStream(call chatIngress, flow *streamCacheCtx,
	resp *backend.Response, endpointID string, inst *registry.Instance,
	decision *routing.Decision, attemptFailure registry.OutlierFailure, attemptOverloaded bool,
) {
	w, r, req, body := call.w, call.r, call.req, call.body
	fields, start, guard := call.fields, call.start, call.guard
	if bill := req.billing; bill != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		bill.settle(bill.completionUsage(resp.Body))
	}
	req.pii.upstreamResponse(resp)
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		s.observeNonstreamReasoning(call, resp.Body)
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 && s.assistantObservationEnabled(fields) {
		s.observeAssistantTurn(body, resp.Body, endpointID, fields)
	}

	// 非流式：透传状态码与响应体。
	if flow.completeLeader && resp.StatusCode == http.StatusInternalServerError {
		flow.joinHandle.FailUpstream500(cache.UpstreamFailure{
			ContentType:  resp.Header.Get("Content-Type"),
			CacheControl: resp.Header.Get("Cache-Control"),
			Body:         resp.Body,
			Origin:       call.cascade.origin(),
		})
	}
	for _, h := range []string{"Content-Type", "Content-Length", "Cache-Control"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
	}
	writeErr := r.Context().Err()
	if !flow.completeLeader || writeErr == nil {
		w.WriteHeader(resp.StatusCode)
		_, writeErr = w.Write(resp.Body)
	}
	if writeErr != nil {
		fields["error"] = "写响应失败: " + writeErr.Error()
	}
	if observation := scalarObservationOf(fields); observation != nil {
		observation.responseTerminal(time.Now(), "nonstream_write_return")
	}

	// 非流式请求拿不到真实的首 Token 时间，用总耗时作为上界。
	//
	// 这个值必须写进 fields：它是 routecache_ttft_seconds 直方图的数据来源，
	// 而 TTFT 是决赛的核心指标。曾经这里只更新了实例的 EWMA（供调度使用），
	// 没有写入 fields，导致**非流式请求的 TTFT 完全没有进入指标**——
	// 表现为 /metrics 里根本没有 routecache_ttft_seconds 这个家族，
	// 而调度用的 instance_ewma_ttft 却正常。两处数据来源不一致，
	// 会让"网关的 TTFT 表现如何"这个问题无法回答。
	elapsed := time.Since(start)
	fields["ttft_ms"] = elapsed.Milliseconds()

	// Token 用量：从响应体的 usage 字段提取，用于计算吞吐与成本。
	if prompt, completion, ok := parseUsage(resp.Body); ok {
		fields["prompt_tokens"] = prompt
		fields["completion_tokens"] = completion
		if s.metrics != nil {
			model, _ := fields["model"].(string)
			s.metrics.RecordTokens(model, prompt, completion)
		}
	}

	// 只缓存成功的响应。把错误响应写进缓存会让一次偶发故障被固化，
	// 在 TTL 到期前持续返回同一个错误——这类问题极难排查。
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		cacheAnswerAllowed := true
		if flow.state == cacheStatusMiss {
			answerDecision := s.cache.ValidateCacheAnswer(flow.semanticIn, resp.Body, resp.Header.Get("Content-Type"))
			cacheAnswerAllowed = answerDecision.Allowed
			if !cacheAnswerAllowed {
				fields["cache_answer_rejected"] = answerDecision.Reason
			}
		}
		if !cacheAnswerAllowed {
			if flow.joinHandle != nil {
				flow.joinHandle.Fail(errors.New("缓存响应缺少独立依据"))
			}
		} else if flow.joinHandle != nil {
			// leader：写缓存并唤醒等待者。
			fields["cache_leader_complete_unix_ns"] = time.Now().UnixNano()
			recordCacheWriteback(fields, flow.joinHandle.Complete(resp.Body, resp.Header.Get("Content-Type"), flow.bypassOnly, call.cascade.origin()))
		} else if flow.state == cacheStatusMiss && !flow.semanticOnly {
			s.storeCacheEntry(flow.key, resp.Body, resp.Header.Get("Content-Type"), flow.bypassOnly, fields, call.cascade.origin())
		}
		if flow.state == cacheStatusMiss && !flow.bypassOnly && cacheAnswerAllowed {
			s.cache.StoreSemanticAnswer(flow.semanticIn, cache.Entry{
				Value: resp.Body, ContentType: resp.Header.Get("Content-Type"), Origin: call.cascade.origin(),
			}, flow.semanticLookup)
		}
		// 推理成功：登记前缀亲和，让后续同前缀请求优先回到这个实例。
		s.observeAffinity(body, endpointID, fields)
	} else if flow.joinHandle != nil {
		// 上游返回 4xx/5xx：通知等待者自行处理，不写缓存。
		flow.joinHandle.Fail(errors.New("上游返回 HTTP " + strconv.Itoa(resp.StatusCode)))
	}

	// A complete JSON response does not expose a first-token observation.
	fields["upstream_ttft_unobserved_reason"] = "nonstream_response"
	if !flow.completeLeader && (r.Context().Err() != nil || writeErr != nil) || attemptOverloaded {
		guard.release()
	} else {
		guard.finishProbe(s.breakers, 0, attemptFailure != registry.OutlierNoFailure)
		s.finishRequest(inst, 0, attemptFailure, nil)
	}
	guard.doneMark()
	if decision != nil {
		fields["route_explain"] = decision.Explain()
	}
	fields["status"] = resp.StatusCode
	if flow.completeLeader && (r.Context().Err() != nil || writeErr != nil) {
		fields["status"], fields["terminal"] = statusClientClosedRequest, "client_canceled"
		if s.metrics != nil {
			s.metrics.RecordClientCancelled(req.Model, metrics.CancelStageSending)
		}
	}
	s.logAccess(fields, start)
}
