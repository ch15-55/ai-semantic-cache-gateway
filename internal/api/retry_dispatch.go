// 模块边界声明
// 职责 动态选点、上游调用与跨节点重试。
// 接口文档 docs/interfaces/api.md

package api

import (
	"context"
	"errors"
	"net/http"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// chatUpstreamAttempt is shared with the pending semantic lookup so a cache
// hit can release the response and reservations from the actual attempt.
type chatUpstreamAttempt struct {
	releaseOverlapWork func()
	actualDoStatus     int
	actualDoError      error
	attemptFailure     registry.OutlierFailure
	resp               *backend.Response
	inst               *registry.Instance
	lease              *routing.Lease
}

func (s *Server) dispatchChat(call chatIngress, ctx, workCtx context.Context,
	flow *streamCacheCtx, attemptState *chatUpstreamAttempt, overlap semanticExecution,
	finishPendingSemantic func() bool, closeCurrentResponse func(),
) (escalation string) {
	w, r, req, body := call.w, call.r, call.req, call.body
	cfg, modelCfg, mode := call.cfg, call.modelCfg, call.mode
	fields, start, requestID, guard := call.fields, call.start, call.requestID, call.guard
	var (
		attemptOverloaded bool
		sendErr           error
		adapterCalled     bool
		endpointID        string
		endpointURL       string
		endpointAPIKey    string
		decision          *routing.Decision
	)

	// ---------- 选点 ----------
	// P1 路径：两阶段动态调度（硬过滤 + 成本评分）。
	// P0 路径：加权轮询，保留用于对照实验。

	decisionStarted := time.Now()
	fields["gateway_decision_started_elapsed_ms"] = float64(decisionStarted.Sub(start).Microseconds()) / 1000
	dynamicRouting := mode != config.GatewayBaseline && s.sched != nil && s.reg != nil
	selectCtx := ctx
	if cfg.Routing.DisaggregatedPD.Enabled && call.modelCfg.UsesDisaggregatedPD() && flow.liveCtx != nil {
		selectCtx = flow.liveCtx
		stop := context.AfterFunc(r.Context(), flow.liveSub.Close)
		defer stop()
	}
	pd, planErr := s.preparePD(selectCtx, call)
	if planErr != nil {
		return s.rejectChatPick(call, selectCtx, nil, planErr)
	}
	if dynamicRouting {
		view, dec, l, err := s.pickChatRoute(selectCtx, call, body, pd.pool)
		if err != nil {
			if finishPendingSemantic != nil && finishPendingSemantic() {
				return
			}
			return s.rejectChatPick(call, selectCtx, dec, err)
		}
		endpointID, endpointURL = view.ID, view.URL
		endpointAPIKey = view.APIKey()
		decision = dec
		attemptState.lease = l
		attemptState.inst = s.reg.Get(view.ID)
		s.recordDecisionEvidence(fields, dec, endpointID)

		// The closure also covers an early return before registering live work.
		defer attemptState.lease.Cancel()
	} else {
		candidates := s.candidatesFor(req.Model)
		if len(candidates) == 0 {
			if finishPendingSemantic != nil && finishPendingSemantic() {
				return
			}
			fields["status"] = http.StatusBadGateway
			s.writeErr(w, requestID, ErrNoAvailableBackend(req.Model))
			s.logAccess(fields, start)
			return
		}
		picked, reason, err := s.selector.Pick(req.Model, candidates)
		if err != nil {
			if finishPendingSemantic != nil && finishPendingSemantic() {
				return
			}
			fields["status"] = http.StatusBadGateway
			s.writeErr(w, requestID, ErrNoAvailableBackend(req.Model))
			s.logAccess(fields, start)
			return
		}
		endpointID, endpointURL = picked.ID, picked.URL
		endpointAPIKey = picked.APIKey
		fields["route_reason"] = reason
	}
	fields["gateway_decision_completed_elapsed_ms"] = float64(time.Since(start).Microseconds()) / 1000
	// 选点结束。此刻之后的时间属于"选点完成 → 发出上游请求"这一段。
	phaseTimelineOf(fields).markDecisionDone(time.Now())

	fields["backend_id"] = endpointID

	// 记录调度决策指标：选中分布、成本打分、亲和度与门控、硬过滤剔除原因。
	//
	// 这些指标是消融实验与调优的数据基础：
	//   - route_decisions 的分布能直接看出负载是否均衡；
	//   - route_cost 的分布能验证评分是否落在合理区间；
	//   - affinity_raw 与 affinity_gate 分开记录，才能回答
	//     "亲和的收益有多少被负载保护吃掉了"。
	if decision != nil {
		s.recordDecisionMetrics(req.Model, decision, fields)
	}

	// 改写 model 字段为后端真实模型名，其余字段原样保留。
	upstreamBody, err := pd.upstreamBody(body, modelCfg.BackendModel)
	if err != nil {
		if finishPendingSemantic != nil && finishPendingSemantic() {
			return
		}
		fields["status"] = http.StatusInternalServerError
		s.writeErr(w, requestID, ErrGatewayInternal("改写请求体失败: "+err.Error()))
		s.logAccess(fields, start)
		return
	}

	// 请求开始：增加该实例的在途计数。
	// 这一步必须在真正发出请求之前完成，否则并发信号会滞后一整轮请求，
	// 调度器就会基于过期数据做决策。
	//
	// Token 工作量凭据：与在途计数同时登记，请求结束（正常 / 失败 / 断开）
	// 时释放。
	//
	// **断开也必须释放**：这是这一组状态里最容易漏、后果也最重的一条。
	// 用户按一次停止按钮就取消连接，若这时不扣减，实例的 tokens_inflight
	// 会永久保留这个请求的预计输出量，于是它越来越"像过载"，
	// 最终被调度器无理由地跳过——而它其实是健康的、甚至已经空闲。
	//
	// 用闭包读变量而不是拷贝当前值：重试会换实例、换凭据，
	// 闭包读到的始终是最新的那个；而 Finish 幂等，多释放一次也没有副作用。
	//
	// 归还走 `releaseWork`：它在 M4 的 `Finish` 之后**紧接着**向 M7 发布一次
	// 容量释放事件（capacity-release 顺序：先减可见计数、再唤醒）。
	// F11 起这个顺序由 M7 的 `Scheduler.FinishWork` 一次调用保证，
	// M11 不再并排写两行（见 `releaseWork` 的说明）。
	// 少了这一步，网关队列只能靠 50ms 的兜底节拍等容量，
	// 而它本来可以在这一次释放的瞬间就被唤醒。
	var work *registry.WorkTicket
	releaseCurrentWork := func() {
		if overlap != nil {
			overlap.cancelGeneration(context.Canceled)
		}
		if work != nil {
			s.releaseWork(work, endpointID, decision, attemptState.lease)
			work = nil
			if overlap != nil {
				fields["semantic_overlap_work_released_elapsed_ns"] = time.Since(start).Nanoseconds()
			}
		}
	}
	attemptState.releaseOverlapWork = releaseCurrentWork
	defer releaseCurrentWork()
	// Own any returned response before the first Do. In particular a semantic
	// panic must close it before the later WorkTicket/outer inflight defers run.
	defer closeCurrentResponse()

	// ---------- 发送（含一次跨节点重试） ----------
	//
	// 重试的边界刻意划在"发出请求 → 收到响应头/状态码"这一段：
	// 此时还**没有任何字节写给客户端**，换实例重放不会造成内容重复。
	// 一旦进入 pipeStream（流式）或开始写响应体，就不允许再重试了——
	// 那属于"客户端已经看到了一部分内容"，重发比失败更糟。
	//
	// 未在流式/非流式之间区分：无论哪种，这里的重试都发生在写首字节之前。
	attempted := make(map[string]bool, 2)
	var (
		retryReason  string
		retriedCount int
	)
	if s.retryBudget != nil {
		s.retryBudget.onRequest()
	}

	for attempt := 0; ; attempt++ {
		attempted[endpointID] = true

		registerWork := func() {
			if attemptState.inst == nil {
				return
			}
			// 登记在途请求，并把凭据记下来：panic 时由最外层的兜底释放，
			// 正常路径由下面 5 处显式 doneMark() 标记收尾。
			guard.start(attemptState.inst)
			guard.probe = attemptState.lease.InferenceProbe()

			// 登记预计剩余 Token 工作量。
			//
			// 取值来自 Decision.RequiredTokens —— 与 M7 在准入时做 Token 预算
			// 预占用的是**同一个数**。两边各算一遍会让"预占了 1200、
			// 实际登记 1000"这类偏移悄悄积累，Token 预算随之失真。
			//
			// 顺序：OnRequestStart → BeginWork → lease.Commit。
			// 与"先真实计数、再释放预留"是同一条规则：两步之间宁可多算一份
			// （保守方向），也不能出现"预留已释放、真实值还没加上"的空窗。
			required := int64(0)
			prompt := int64(0)
			if decision != nil {
				required = decision.RequiredTokens
				if pd.pool != routing.PDDecode {
					prompt = int64(decision.PromptTokens)
				}
			}
			work = attemptState.inst.BeginPrefillWork(required, prompt)
		}
		// 预留移交：真实在途计数已经加上，预留的使命到此结束。
		//
		// 这里修的是一个"双计数"缺陷。原实现让预留一直持有到请求结束
		// （defer s.sched.Release），于是整个请求期间
		// effectiveInflight = 真实在途 + 预留 = 2：
		// 并发上限为 N 的实例实际只能容纳 N/2 个请求。
		//
		// 顺序不可颠倒：必须先 OnRequestStart 再 Commit。
		// 反过来会留下一个空窗——预留已释放而真实计数还没加上，
		// 同批次的并发决策看到"这个实例很空"后会一起涌进来。
		ordinaryEvent(r.Context(), ordinaryLifecycleEvent{Kind: "lease_transfer_enter", Instance: attemptState.inst, Work: work, Guard: guard, Lease: attemptState.lease})
		if attemptState.lease != nil && decision != nil && decision.DecodeGuard != nil {
			if !attemptState.lease.CommitRegistered(registerWork) {
				fields["status"] = http.StatusInternalServerError
				fields["error"] = "调度租约已结算，无法登记请求工作量"
				s.writeErr(w, requestID, ErrGatewayInternal("调度租约已结算"))
				s.logAccess(fields, start)
				return
			}
		} else {
			registerWork()
			if attemptState.lease != nil {
				attemptState.lease.Commit()
			}
		}
		ordinaryEvent(r.Context(), ordinaryLifecycleEvent{Kind: "dispatch_registered", Instance: attemptState.inst, Work: work, Guard: guard, Lease: attemptState.lease})

		sendCtx := ctx
		if flow.liveCtx != nil {
			sendCtx = backend.WithRequestID(flow.liveCtx, requestID)
		}
		sendCtx = attemptState.lease.WorkContext(sendCtx)
		if overlap != nil && overlap.ready() && finishPendingSemantic() {
			return
		}
		phases := phaseTimelineOf(fields)
		attemptDispatchAt := time.Time{}
		attemptHeaderAt := time.Time{}
		var connWait *backend.ConnWait
		var capacityChoice *registry.CapacityAdmission
		if decision != nil {
			capacityChoice = decision.Capacity
		}
		sendCtx, recordAttempt := scalarObservationOf(fields).prepareAttempt(sendCtx, capacityChoice)
		if s.missTail != nil || s.phaseStats != nil {
			connWait = &backend.ConnWait{}
			sendCtx = backend.WithConnWait(sendCtx, connWait)
		}
		adapterCalled = false
		var quality cascadeCheck
		callAdapter := func() (*backend.Response, error) {
			adapterCalled = true
			fields["backend_id"] = endpointID
			if attempt > 0 {
				// A retry may terminate inside this loop (for example client
				// cancellation). Retain its identity at actual callback entry.
				fields["retries"] = attempt
				fields["retry_final_backend"] = endpointID
			}
			dispatchElapsedMS := float64(time.Since(start).Microseconds()) / 1000
			fields["gateway_dispatch_started_elapsed_ms"] = dispatchElapsedMS
			attempts, _ := fields["gateway_dispatch_attempts_elapsed_ms"].([]float64)
			fields["gateway_dispatch_attempts_elapsed_ms"] = append(attempts, dispatchElapsedMS)
			w.Header().Set("X-Backend-Id", endpointID)
			if decision != nil {
				w.Header().Set("X-Route-Strategy", decision.Strategy)
			}
			if overlap != nil {
				fields["request_execution_pre_adapter_callback_entered"] = true
				calls, _ := fields["semantic_overlap_do_calls"].(int)
				fields["semantic_overlap_do_calls"] = calls + 1
				fields["semantic_overlap_attempt_backend_id"] = endpointID
				fields["semantic_overlap_do_start_elapsed_ns"] = time.Since(start).Nanoseconds()
			}
			do := func(callCtx context.Context) (*backend.Response, error) {
				attemptDispatchAt = time.Now()
				fields["upstream_attempt_dispatch_elapsed_ns"] = attemptDispatchAt.Sub(start).Nanoseconds()
				delete(fields, "upstream_ttft_unobserved_reason")
				s.observePDDispatch(call, pd, endpointID, attemptDispatchAt)
				phases.markDispatched(attemptDispatchAt)
				recordAttempt(attemptDispatchAt)
				buckets := cfg.Routing.Queue.InputBuckets
				if req.Stream && s.breakers.Outlier.WindowSeconds > 0 && decision != nil && len(buckets) > 0 &&
					decision.PromptTokens > 0 {
					// Only selected upstream responses contribute completed samples.
					short := decision.PromptTokens < buckets[0]
					guard.outlierMedium = !short && len(buckets) > 1 && decision.PromptTokens < buckets[1]
					guard.outlierLatency = short || guard.outlierMedium
					if overlap == nil && short {
						guard.outlierFirstToken = attemptState.inst.BeginOutlierFirstToken(s.breakers, attemptDispatchAt)
						guard.outlierLatency = guard.outlierFirstToken != nil
					}
				}
				reply, err := s.adapter.Do(backend.WithAPIKey(callCtx, endpointAPIKey), endpointID, endpointURL, upstreamBody, req.Stream)
				attemptHeaderAt = time.Now()
				if err == nil && reply != nil && reply.Stream != nil && reply.StatusCode >= 200 && reply.StatusCode < 300 {
					// Accepted streams can be waiting for prefill. Only a
					// completed response can later supply a latency sample.
					guard.finishOutlierFirstToken()
				}
				return reply, err
			}
			if call.cascade.checkFast() {
				return cascadeAdapter(call, sendCtx, do, &quality)
			}
			if req.Stream && cfg.Retry.FirstChunkTimeoutMS > 0 {
				return boundFirstChunk(sendCtx, time.Duration(cfg.Retry.FirstChunkTimeoutMS)*time.Millisecond, do)
			}
			return do(sendCtx)
		}
		if overlap != nil {
			attemptState.resp, sendErr, adapterCalled = overlap.invoke(sendCtx, callAdapter)
			if !adapterCalled {
				skips, _ := fields["request_execution_pre_adapter_skips"].(int)
				fields["request_execution_pre_adapter_skips"] = skips + 1
				fields["request_execution_pre_adapter_skip_elapsed_ns"] = time.Since(start).Nanoseconds()
				fields["request_execution_pre_adapter_skip_cause"] = preAdapterSkipCause(sendCtx, r.Context())
				fields["request_execution_pre_adapter_callback_entered"] = false
			}
		} else {
			attemptState.resp, sendErr = callAdapter()
		}
		if sendErr != nil || attemptState.resp == nil || attemptState.resp.Stream == nil || attemptState.resp.StatusCode < 200 || attemptState.resp.StatusCode >= 300 {
			guard.finishOutlierFirstToken()
		}
		attemptOverloaded = upstreamBackpressure(attemptState.resp)
		attemptState.attemptFailure = registry.OutlierNoFailure
		if adapterCalled && !attemptOverloaded && workCtx.Err() == nil &&
			(flow.liveCtx == nil || flow.liveCtx.Err() == nil) && !semanticCacheCancellation(sendCtx, sendErr) {
			attemptState.attemptFailure = upstreamAttemptFailure(attemptState.resp, sendErr)
		}
		if overlap != nil {
			attemptState.actualDoStatus = 0
			if attemptState.resp != nil {
				attemptState.actualDoStatus = attemptState.resp.StatusCode
			}
			attemptState.actualDoError = sendErr
			if adapterCalled {
				fields["semantic_overlap_do_return_elapsed_ns"] = time.Since(start).Nanoseconds()
				fields["semantic_overlap_returned_status"] = nil
			}
			if attemptState.resp != nil {
				fields["semantic_overlap_returned_status"] = attemptState.actualDoStatus
			}
			if adapterCalled && sendErr != nil {
				fields["semantic_overlap_do_error"] = sendErr.Error()
			}
		}
		// 收到上游响应头：此后到首字之间的时间都属于上游。
		if adapterCalled {
			phases.markHeadersReceived(attemptHeaderAt)
		}
		if connWait != nil && connWait.Observed.Load() {
			fields["conn_wait_observed"] = true
			fields["conn_wait_ms"] = float64(connWait.NS.Load()) / 1e6
			phases.setConnWait(float64(connWait.NS.Load()) / 1e6)
		}
		if attemptState.resp != nil {
			if queueMS, prefillMS, ok := parseMockStageTiming(attemptState.resp.Header.Get("X-Mock-Stage-Timing")); ok {
				fields["stage_timing_valid"] = true
				fields["stage_queue_wait_ms"] = queueMS
				fields["stage_prefill_ms"] = prefillMS
				phases.setUpstreamStages(queueMS, prefillMS)
			}
		}

		if overlap != nil && sendErr == nil && attemptState.resp != nil && attemptState.resp.StatusCode >= 200 && attemptState.resp.StatusCode < 300 {
			overlap.upstreamReturned()
		}
		if core, ok := overlap.(*requestExecution); ok && adapterCalled && sendErr == nil && attemptState.resp != nil && attemptState.resp.Stream != nil && core.lookupPriority && !core.ready() {
			// The body is not read until proof resolves. Its eventual first read
			// cannot establish when the backend made that content available.
			fields["upstream_ttft_unobserved_reason"] = "semantic_lookup_after_headers"
		}
		// Decide cache provenance before writing any body or considering a retry.
		if finishPendingSemantic != nil && finishPendingSemantic() {
			return
		}

		if !adapterCalled {
			// A canceled pre-adapter decision is neither an upstream failure
			// nor an attempt eligible for a cross-node retry.
			break
		}
		if call.cascade != nil {
			if reason := s.screenCascadeAttempt(call, workCtx, flow, attemptState, quality, sendErr, closeCurrentResponse); reason != "" {
				return reason
			}
		}
		// 成功且状态码不需要重试：跳出。
		status := 0
		if attemptState.resp != nil {
			status = attemptState.resp.StatusCode
		}
		if sendErr == nil && !s.retryableStatus(status) {
			// Only explicit staged overlap waited after these headers. Keep
			// other cores (including live-fanout producer ownership) unchanged.
			core, stagedOverlap := overlap.(*requestExecution)
			if !stagedOverlap || !core.lookupPriority || workCtx.Err() == nil {
				break
			}
		}

		// 客户端已经离开时不重试。
		//
		// **这里必须把取消记成 499，而不是让它掉到后面的 5xx 分支**：
		// 原来的写法只 `break`（不设 status），于是这个 break 走完之后
		// 状态码仍是零值/默认值，尾部把它当成上游错误写进请求指标——
		// 这是**唯一一处"客户端断开被记成 5xx"**的地方，而它的后果
		// 与 `AGENTS.md` 红线点名的那条完全一致：每轮压测收尾的取消
		// 都会变成服务端失败，连续几条就能把一个健康实例熔断。
		cancelErr := workCtx.Err()
		if cancelErr == nil && flow.liveCtx != nil {
			cancelErr = flow.liveCtx.Err()
		}
		if cancelErr != nil {
			// resp 可能已经拿到响应头（"上游回了一个可重试的状态码、
			// 同时客户端断开"这一种组合）：不关掉它会泄漏连接，
			// 而这条路径原来根本走不到这里（它会掉进 5xx 分支）。
			closeCurrentResponse()
			guard.release()
			fields["status"] = statusClientClosedRequest
			fields["terminal"] = "client_canceled"
			if s.metrics != nil {
				s.metrics.RecordClientCancelled(req.Model, metrics.CancelStageSending)
			}
			if flow.joinHandle != nil {
				flow.joinHandle.Fail(cancelErr)
			}
			if decision != nil {
				fields["route_explain"] = decision.Explain()
			}
			s.logAccess(fields, start)
			return
		}

		if pd.pool == routing.PDDecode {
			// The connector may have already consumed the transfer.
			break
		}
		remaining := s.instancesRemaining(req.Model, attempted, mode == config.GatewayBaseline, pd.pool)
		retryRequest := r
		if flow.completeLeader || (call.cascade != nil && flow.liveMode) {
			retryRequest = r.WithContext(workCtx)
		}
		if rerr := s.shouldRetry(attempt, retryRequest, attempted, remaining, sendErr, status); rerr != nil {
			retryReason = rerr.Error()
			break
		}

		// ---- 收尾这次失败的尝试 ----
		//
		// 必须在这里就释放在途计数并投出熔断票，而不是等重试结束后一并处理：
		// 失败的那次尝试确实发生过了，它的耗时与失败都应当计入该实例的
		// EWMA 与错误率；否则一个持续失败的节点会因为在"重试成功"的
		// 请求里从不被记账而长期保持健康假象。
		closeCurrentResponse()
		if backend.IsLocalResourceError(sendErr) {
			fields["upstream_failure_scope"] = "gateway_local"
		}
		s.finishFailedAttempt(guard, attemptState.inst, attemptState.attemptFailure)
		// Settle the failed attempt while endpointID and decision still own
		// its ticket. The retry must see the released work, and the capacity
		// notification must name the instance that actually finished.
		if work != nil {
			s.releaseWork(work, endpointID, decision, attemptState.lease)
			work = nil
		}
		// 上游失败计数（`upstream_failures_total`）：**此前已定义但生产
		// 零调用者**，于是"上游到底失败了多少、是哪一类"在指标上恒为空。
		// 这里是"尝试过但失败了"这一事实的归属点。
		if s.metrics != nil && attemptState.inst != nil && attemptState.attemptFailure != registry.OutlierNoFailure {
			s.metrics.RecordUpstreamFailure(attemptState.inst.ID, upstreamFailureKind(status, sendErr))
		}
		// 重试段：本次失败尝试所耗的时间。
		//
		// 它必须单独计时：重试会把"第一次尝试的耗时"整体搬进 TTFT，
		// 不切出来的话，TTFT 的 P99 里会混进一整次失败的往返——
		// 而那一段既不是排队，也不是上游 prefill，
		// 混在一起会让"该优化哪一段"的判断彻底失真。
		if !attemptDispatchAt.IsZero() {
			phases.addRetryMS(float64(time.Since(attemptDispatchAt).Nanoseconds()) / 1e6)
			attemptDispatchAt = time.Time{}
		}

		// ---- 换一个实例再试 ----
		// Closing the failed response can block. Recheck the client after
		// that real ownership barrier, before reserving or invoking a retry.
		if workCtx.Err() != nil {
			fields["status"] = statusClientClosedRequest
			fields["terminal"] = "client_canceled"
			if s.metrics != nil {
				s.metrics.RecordClientCancelled(req.Model, metrics.CancelStageSending)
			}
			if flow.joinHandle != nil {
				flow.joinHandle.Fail(workCtx.Err())
			}
			s.logAccess(fields, start)
			return
		}
		// The response and work are settled. Release any unconfirmed
		// warmup from this failed attempt before reserving its replacement.
		attemptState.lease.Cancel()
		next, nextInst, nextDecision, nextLease, perr := s.pickForRetry(withSLOEstimate(selectCtx, fields), req.Model, body, attempted, dynamicRouting, pd.pool)
		if perr != nil {
			// The failed response and its accounting are already settled.
			// Do not fall through to resp.StatusCode or settle it a second time.
			fields["retry_skipped_reason"] = "重新选点失败: " + perr.Error()
			phaseTimelineOf(fields).setInstance(endpointID)
			apiErr := ErrNoAvailableBackend(req.Model)
			if errors.Is(perr, routing.ErrAllAtCapacity) {
				apiErr = ErrBackendOverloaded(req.Model)
				fields["overload"] = true
				w.Header().Set("Retry-After", "1")
			}
			fields["status"] = apiErr.HTTPStatus()
			s.writeErr(w, requestID, apiErr)
			s.logAccess(fields, start)
			return
		}
		if s.metrics != nil {
			s.metrics.RecordRetry(req.Model, "attempted")
		}
		retriedCount++
		endpointID, endpointURL, endpointAPIKey = next.ID, next.URL, next.APIKey
		attemptState.inst, decision, attemptState.lease = nextInst, nextDecision, nextLease
		defer attemptState.lease.Cancel()
		s.recordDecisionEvidence(fields, nextDecision, endpointID)
		fields["retried_to"] = endpointID
	}

	// 最终生效的实例：慢尾按实例集中度统计时用它。
	phaseTimelineOf(fields).setInstance(endpointID)
	if retryReason != "" {
		fields["retry_skipped_reason"] = retryReason
	}
	// 重试成功：把这次"救回来的失败"记进指标。
	// 它衡量的是重试的真实价值，而不是重试发生了多少次。
	if retriedCount > 0 && sendErr == nil && attemptState.resp != nil && !retryableStatus(attemptState.resp.StatusCode) && s.metrics != nil {
		s.metrics.RecordRetry(req.Model, "recovered")
	}

	if sendErr != nil {
		closeCurrentResponse()
		if workCtx.Err() != nil || flow.liveCtx != nil && flow.liveCtx.Err() != nil {
			// 中立收尾：只释放在途计数，不投熔断票、不污染错误率。
			guard.release()
			if flow.joinHandle != nil {
				// 等待者必须被释放，否则它们会一直挂着。
				// 传错误让它们自行重试，而不是共享一个失败结果。
				flow.joinHandle.Fail(sendErr)
			}
			fields["status"] = statusClientClosedRequest
			fields["terminal"] = "client_canceled"
			fields["error"] = sendErr.Error()
			if s.metrics != nil {
				s.metrics.RecordClientCancelled(req.Model, metrics.CancelStageSending)
			}
			if decision != nil {
				fields["route_explain"] = decision.Explain()
			}
			s.logAccess(fields, start)
			return
		}

		if errors.Is(sendErr, errFirstChunkAfterHeadersTimeout) {
			guard.release()
			releaseCurrentWork()
			if flow.joinHandle != nil {
				flow.joinHandle.Fail(sendErr)
			}
			fields["status"] = http.StatusServiceUnavailable
			fields["error"] = sendErr.Error()
			fields["upstream_failure_scope"] = "upstream_prefill"
			fields["overload"] = true
			if decision != nil {
				fields["route_explain"] = decision.Explain()
			}
			apiErr := ErrBackendOverloaded(req.Model)
			apiErr.Message = "后端已接收请求，但等待首个 SSE 事件超时，请退避后重试。"
			w.Header().Set("Retry-After", "1")
			s.writeErr(w, requestID, apiErr)
			s.logAccess(fields, start)
			return
		}
		if !adapterCalled || backend.IsLocalResourceError(sendErr) {
			fields["upstream_failure_scope"] = "gateway_local"
			if !adapterCalled {
				fields["upstream_failure_scope"] = "gateway_pre_adapter"
			}
		}
		s.finishFailedAttempt(guard, attemptState.inst, attemptState.attemptFailure)
		// 真实的上游失败（不是客户端取消）：这里才是 `upstream_failures_total`
		// 该被写入的地方——取消走上面那条分支，**不得**记成上游失败。
		if adapterCalled && s.metrics != nil && attemptState.inst != nil {
			s.metrics.RecordUpstreamFailure(attemptState.inst.ID, upstreamFailureKind(0, sendErr))
		}
		if flow.joinHandle != nil {
			// 告知等待者本次失败，让它们自行重试；
			// 不把错误广播出去，避免一个偶发失败拖垮一整批请求。
			flow.joinHandle.Fail(sendErr)
		}
		fields["status"] = http.StatusBadGateway
		fields["error"] = sendErr.Error()
		if decision != nil {
			fields["route_explain"] = decision.Explain()
		}
		s.writeErr(w, requestID, s.classifyUpstreamError(endpointURL, sendErr))
		s.logAccess(fields, start)
		return
	}

	if attemptState.resp.Stream != nil {
		stream := *flow
		stream.overloaded = attemptOverloaded
		stream.releaseWork = releaseCurrentWork
		s.pipeStream(w, r, attemptState.resp, fields, start, requestID, endpointID,
			attemptState.inst, decision, attemptState.attemptFailure != registry.OutlierNoFailure, body, stream, work)
		return
	}

	s.pipeNonStream(call, flow, attemptState.resp, endpointID, attemptState.inst, decision, attemptState.attemptFailure, attemptOverloaded)
	return ""
}
