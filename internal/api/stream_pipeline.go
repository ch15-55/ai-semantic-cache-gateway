// 模块边界声明
// 职责 SSE 转发、终止帧及取消收尾。
// 接口文档 docs/interfaces/api.md

package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// pipeStream 把上游 SSE 流逐块转发给客户端。
//
// 这是 P0 阶段最关键的代码路径，三个必须遵守的约束：
//  1. 不做整体缓冲：每读到一行就立即 Flush，否则 TTFT 会退化成总时长；
//  2. 客户端断开即停：r.Context() 被取消时立刻终止上游，避免继续烧 GPU；
//  3. 上游中断不能静默：已经把 200 和 SSE 头发给客户端后无法再改状态码，
//     因此只能补发一条 error 事件并记录日志，让客户端知道流是异常结束的。
//
// streamCacheCtx 把缓存写回所需的上下文打包传给 pipeStream。
//
// 单独定义一个结构体而不是给 pipeStream 再加三个参数：
// 流式转发的参数已经很多，继续平铺会让调用点难以阅读，
// 而且这几项在语义上是"缓存相关"的一组，聚合后意图更清晰。
type streamCacheCtx struct {
	cascade           *cascadeRequest
	pii               *piiRedactor
	billing           *requestBudget
	key               cache.Key
	state             string
	bypassOnly        bool
	semanticOnly      bool
	readOnlyTools     bool
	joinHandle        *cache.JoinHandle
	liveSub           *cache.LiveSubscription
	liveMode          bool
	liveCtx           context.Context
	completeLeader    bool
	overloaded        bool
	semanticIn        cache.SemanticInput
	semanticLookup    cache.SemanticLookupResult
	semanticAbandoned bool
	// guard 是本次请求在实例上的**在途登记凭据**（见 inflightTicket）。
	//
	// 它必须一路传进流式路径：流式收尾发生在 pipeStream 内部的 finish 闭包里，
	// 而"panic 时把槽位还回去"的兜底在最外层。两者要认得出"这一次是不是
	// 已经正常收尾过"，只能靠同一个凭据对象。
	guard *inflightTicket
	// Shares the handler's once-only work release with the terminal stream path.
	releaseWork func()
}

func (s *Server) pipeStream(w http.ResponseWriter, r *http.Request, resp *backend.Response, fields map[string]any, start time.Time, requestID string, endpointID string, inst *registry.Instance, decision *routing.Decision, upstreamFailed bool, reqBody []byte, streamCache streamCacheCtx, work *registry.WorkTicket) {
	observation := scalarObservationOf(fields)
	clientWriter := w
	reasoning := s.beginReasoningStream(clientWriter)
	var liveDeliveryFields map[string]any
	var liveWriterDone chan struct{}
	// 记录该实例在本请求开始前的 TPOT 基线。
	//
	// 取值时机必须在"本请求自己的解码样本写回实例 EWMA"之前，
	// 否则"本请求比同实例基线慢多少"会把它自己算进基线：
	// 越慢的请求越会把自己的慢样本摊薄到基线里，于是慢请求被自己掩盖。
	if phases := phaseTimelineOf(fields); phases != nil && inst != nil {
		phases.setInstanceEWMATPOT(inst.Snapshot().Signals.EWMATPOTMS)
	}
	if streamCache.liveMode && streamCache.liveSub != nil && streamCache.joinHandle != nil {
		if streamCache.cascade != nil {
			streamCache.joinHandle.SetLiveAnswerOrigin(streamCache.cascade.origin())
		}
		liveDeliveryFields = make(map[string]any, len(fields))
		for key, value := range fields {
			liveDeliveryFields[key] = value
		}
		liveWriterDone = make(chan struct{})
		w.Header().Set("X-Cache-Status", cacheStatusMiss)
		w.Header().Set(headerCacheOutcome, "MISS")
		w.Header().Set("X-Singleflight-Delivery-Mode", "live_fanout")
		w = newLiveFanoutResponseWriter(clientWriter.Header(), streamCache.joinHandle, s.cfg.Load().Cache.SingleflightSettings().MaxJournalBytes)
	}
	upstreamCtx := r.Context()
	if streamCache.liveCtx != nil {
		upstreamCtx = streamCache.liveCtx
	} else if streamCache.completeLeader {
		upstreamCtx = streamCache.joinHandle.Context()
	}
	var ordinary *ordinarySSEPump
	var reader *bufio.Reader
	if !streamCache.liveMode {
		reader = backend.NewSSEReader(resp.Stream)
		ordinary = newOrdinarySSEPump(upstreamCtx, resp, reader)
		defer ordinary.close(true)
	}
	upstreamFailure := registry.OutlierNoFailure
	if upstreamFailed {
		upstreamFailure = registry.OutlierStatus5xx
	}
	traceAccount := func(kind string) {
		if ordinary != nil {
			ordinaryEvent(r.Context(), ordinaryLifecycleEvent{
				Kind: kind, Pump: ordinary, Reader: reader, Response: resp,
				Instance: inst, Work: work, Guard: streamCache.guard,
			})
		}
	}
	// releaseSchedulerSlot 归还实例在途槽。成功路径在上游正文读完后就调用，
	// 缓存写入和指标整理不再占着并发上限；finish 再调用是空操作。
	slotReleased := false
	releaseSchedulerSlot := func(failure registry.OutlierFailure, neutral bool) {
		if slotReleased {
			return
		}
		if ordinary != nil {
			ordinary.close(true)
		}
		slotReleased = true
		traceAccount("guard_mark_enter")
		noHealthVote := neutral || streamCache.overloaded || !streamCache.liveMode && !streamCache.completeLeader && r.Context().Err() != nil
		if !noHealthVote {
			streamCache.guard.finishProbe(s.breakers, upstreamFirstVisibleTTFTMS(fields),
				failure != registry.OutlierNoFailure)
		}
		streamCache.guard.doneMark()
		traceAccount("guard_mark_returned")
		traceAccount("inflight_end_enter")
		if noHealthVote {
			if inst != nil {
				inst.OnRequestEndCanceled()
			}
		} else {
			s.finishRequest(inst, upstreamFirstVisibleTTFTMS(fields), failure, streamCache.guard)
		}
		traceAccount("inflight_end_returned")
		traceAccount("work_finish_enter")
		if streamCache.releaseWork != nil {
			streamCache.releaseWork()
		} else {
			s.releaseWork(work, endpointID, decision)
		}
		traceAccount("work_finish_returned")
	}

	_, ok := w.(http.Flusher)
	if !ok {
		fields["upstream_failure_scope"] = "gateway_local"
		releaseSchedulerSlot(registry.OutlierNoFailure, true)
		fields["status"] = http.StatusInternalServerError
		fields["error"] = "ResponseWriter 不支持 Flush"
		s.writeErr(w, requestID, ErrGatewayInternal("当前服务器不支持流式响应"))
		streamCache.cascade.charge(nil, 0)
		s.logAccess(fields, start)
		return
	}

	markClientGone := func() {
		fields["status"] = statusClientClosedRequest
		fields["terminal"] = "client_canceled"
		if streamCache.joinHandle != nil {
			streamCache.joinHandle.Fail(errors.New("leader 的客户端已断开"))
		}
		if s.metrics != nil {
			model, _ := fields["model"].(string)
			s.metrics.RecordClientCancelled(model, metrics.CancelStageStreaming)
		}
	}
	var leaderWriter *completeReplayWriter
	if streamCache.completeLeader {
		leaderWriter = &completeReplayWriter{
			ResponseWriter: w,
			client:         r.Context(),
			flight:         streamCache.joinHandle,
			ctx:            upstreamCtx,
			controller:     http.NewResponseController(w),
		}
		w = leaderWriter
	}
	controller := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-store")
	w.Header().Set("Connection", "keep-alive")
	// 关闭 Nginx 等反向代理的缓冲，否则流式会被攒成一坨再发。
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if err := controller.Flush(); err != nil {
		markClientGone()
		releaseSchedulerSlot(registry.OutlierNoFailure, true)
		streamCache.cascade.charge(nil, 0)
		s.logAccess(fields, start)
		return
	}
	headerFlushMS := float64(time.Since(start).Microseconds()) / 1000
	var bodyFlushMS float64 = -1
	if liveWriterDone != nil {
		go func() {
			defer close(liveWriterDone)
			s.serveLiveSubscriber(clientWriter, r, streamCache.liveSub, liveDeliveryFields, start, "MISS", true)
		}()
	}

	if ordinary == nil {
		reader = backend.NewSSEReader(resp.Stream)
		defer backend.ReleaseSSEReader(reader)
	}
	// chunks 是**输出块**数（进度口径，不是 Token 数）。类型定为 int64：
	// 它同时喂 `work.Generated()`（int64）、`OnRequestDecodeUnit`（int64）
	// 与 `reportDecodeObservation`（int64），三者同为 int64 才不会到处转换。
	var chunks int64
	var firstTokenMS float64 = -1
	var decodeExposure decodeExposureCollector
	var firstSSEFrameMS float64 = -1
	var firstVisibleContentSeen bool
	var affinityObserved bool

	// firstTokenAt 是**首 Token 到达的墙钟时刻**，零值表示还没观测到首 Token。
	//
	// 它存在的唯一理由（裁决：解码窗口双减法）：纯解码窗口必须由**两个时刻相减**
	// 得到，而不是"一个时长减去另一个时长"。改动前 `GenMS = nowMS − ttft` 之后
	// 又减了一次 `queue_wait_ms`，而 `ttft` 自请求到达起算⇒**已经不含排队** ⇒
	// 排队被减了两次：排队过的请求 `tpot_pure_ms` 系统性偏低（实测一条 3.04×），
	// 且排队超过解码时长的请求落进 `reason=gen_ms_le_0` 而**整条退出卡尺**——
	// 卡的正是"排队最久"的那一类样本，于是过载时 P95/P99 被系统性拉快。
	// **幸存者偏差出现在卡尺内部**，比单条数值偏低严重得多。
	//
	// 为什么用"两个时刻"而不是"把 QueueWaitMS 传 0"：后者把正确性建立在
	// "`ttft` 确实已经不含排队"这个**约定**上，而约定会漂移（本仓库已因
	// "相邻两行不会漂移"吃过一次亏，即 F11）。直接相减则**没有可减错的东西**。
	//
	// `firstTokenMS` 由 first-visible 内容时刻派生；`ttft_ms` 仍保留首 SSE
	// 数据帧的兼容口径，二者在 role-only 首帧时会有可观测差值。
	var firstTokenAt time.Time

	// ---- 实时进度上报 ----
	//
	// 进度单位是**输出增量块**（SSE 的 data 行）：OpenAI 兼容实现
	// （含本仓库的 Mock）每个 chunk 携带一个 token 的增量文本，
	// 因此块数与 token 数在量级上一致。网关不对输出做分词——在流式路径上
	// 跑分词器会给每个请求叠加毫秒级开销，直接冲击 KPI-04。
	//
	// 如实说明这个口径：它把 role 首块与 finish_reason 尾块也计入了，
	// 因此是**略微偏大的上界**。它用于两件事，两者对常数偏移都不敏感：
	//   · 区间 TPOT = 区间耗时 / 区间内新增块数（比值）；
	//   · tokens_inflight 的进度扣减（剩余量按比例下降）。
	var (
		progressChunks     int64
		lastReportedChunks int64
		lastReportAt       = time.Now()
	)
	chunkInterval, intervalMS := s.progressSettings()
	reportProgress := func() {
		if work == nil || progressChunks <= lastReportedChunks {
			return
		}
		// 取先到者：每 ChunkInterval 个块，或每 IntervalMS 毫秒。
		//
		// 两个条件缺一不可：只看块数时，一个很慢的实例（例如 8ms/块 →
		// 128ms 才报告一次）在长请求上依然迟钝；只看时间时，一个极快的
		// 输出流会在 500ms 内产生上千块，而每一块的 TPOT 噪声都会被平均掉。
		dueByChunks := progressChunks-lastReportedChunks >= int64(chunkInterval)
		dueByTime := time.Since(lastReportAt).Milliseconds() >= int64(intervalMS)
		if !dueByChunks && !dueByTime {
			return
		}
		work.Advance(progressChunks)
		lastReportedChunks = progressChunks
		lastReportAt = time.Now()
	}

	// 流式收集器始终创建，而不是只在需要写缓存时创建。
	//
	// 原因：它承担两项彼此独立的职责——
	//   1. 写入缓存时需要完整内容（仅 MISS 时需要）；
	//   2. 提取流末尾的 usage 分片以计算 TPOT 与 Token 用量（**无论是否缓存都需要**）。
	//
	// 曾经只在 cacheStatus == MISS 时创建，导致 BYPASS（例如 temperature>0）
	// 的流式请求完全没有 TPOT 与 Token 指标——而这类请求在真实流量里占比很高，
	// 结果是"指标里看不到 TPOT"，很容易被误判成"上游没返回 usage"。
	//
	// 收集是纯内存操作且带大小上限，常开的代价可以忽略。
	collector := newStreamCollector(1 << 20)
	collector.allowLengthFinishReason = s.cache.AllowsLengthFinishReason()
	collector.allowReasoning = s.cache.AllowsReasoningCompletion()
	var billing *streamBilling
	if streamCache.billing != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		billing = &streamBilling{}
		defer billing.settle(streamCache.billing)
	}
	emit := func(frame []byte) error {
		collector.Write(frame)
		_, err := w.Write(frame)
		return err
	}
	deliver := emit
	if streamCache.pii != nil {
		deliver = newPIISSE(streamCache.pii, emit).line
	}
	writeLine := func(line []byte) error {
		if billing != nil {
			billing.line(line)
		}
		return deliver(line)
	}
	// needCache 决定是否把收集到的内容写入缓存。
	needCache := streamCache.state == cacheStatusMiss

	// finish 统一收尾，保证每条返回路径都更新实例信号。
	// 漏掉任何一条都会让 EWMA 与在途计数永久漂移，属于最难排查的一类 bug。
	finish := func(failure registry.OutlierFailure, neutral bool) {
		releaseSchedulerSlot(failure, neutral)
		if liveWriterDone != nil {
			<-liveWriterDone
			for key, value := range liveDeliveryFields {
				fields[key] = value
			}
		}
		s.publishReasoningTiming(clientWriter, fields, start, reasoning)
		// 纯 prefill 样本仅采用后端明确回传的分阶段实测值。
		//
		// 非流式请求的"TTFT"其实是整段耗时，把它当 prefill 会系统性高估，
		// 因此那条路径不调用（见 handleChatCompletions 的非流式分支）。
		//
		// prompt tokens 统一用 M6 的**估算值**（Decision.PromptTokens）而不是
		// 末尾 usage 分片里的真实值：真实值只在流正常结束时才有，
		// 若混用会让"同一个信号一部分来自真实值、一部分来自估算值"，
		// 两条来源悄悄漂移——这正是本仓库在 TPOT 上避免过的问题。
		stageValid, _ := fields["stage_timing_valid"].(bool)
		stagePrefill, _ := fields["stage_prefill_ms"].(float64)
		if inst != nil && failure == registry.OutlierNoFailure && !neutral && !streamCache.overloaded &&
			(streamCache.completeLeader || streamCache.liveMode || r.Context().Err() == nil) &&
			stageValid && stagePrefill >= 0 && decision != nil && decision.PromptTokens > 0 {
			alpha := 0.2
			if s.reg != nil {
				alpha = s.reg.EWMAAlpha()
			}
			inst.OnPrefillSample(alpha, stagePrefill, decision.PromptTokens)
			// 独立的 prefill 指标（任务书 §七 的 `prefill_ms`）。
			//
			// 写的是**扣掉网关排队后的 prefill 时长**：TTFT 含排队、
			// prefill 不含，两者混成一个指标时无法回答"变慢的是网关还是
			// 后端"。排队时长从访问日志字段取（awaitRedispatch 已算好），
			// 不重新计时——两处计时必然漂移。
			if s.metrics != nil {
				prefillMS := stagePrefill
				if prefillMS > 0 {
					model, _ := fields["model"].(string)
					s.metrics.ObservePrefill(model, endpointID, decision.OutputClass,
						time.Duration(prefillMS*float64(time.Millisecond)))
				}
			}
		}
		if decision != nil {
			fields["route_explain"] = decision.Explain()
			fields["route_strategy"] = decision.Strategy
		}
		fields["chunks"] = chunks
		if streamCache.cascade != nil {
			var usage *cascadeUsage
			if collector.usageSeen {
				usage = &cascadeUsage{Prompt: collector.promptTokens, Completion: collector.completionTokens}
			}
			streamCache.cascade.charge(usage, int(chunks))
		}
		s.logAccess(fields, start)
	}

	// flushCache 在流正常结束后写缓存。
	//
	// 只在流**完整结束**时写入：中途断开的上游响应是残缺的，
	// 若把它写进缓存，后续请求会命中一份被截断的答案。
	flushCache := func() {
		if !needCache || s.cache == nil {
			return
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 || !streamCache.liveMode && upstreamCtx.Err() != nil {
			if streamCache.joinHandle != nil {
				streamCache.joinHandle.Fail(errors.New("上游错误或请求取消，不写缓存"))
			}
			return
		}
		payload := collector.ExtractChatCompletion(streamCache.readOnlyTools || s.cache.StrictCompletionEnabled() || s.cache.AnswerGuardEnabled() || streamCache.cascade.checkFast())
		if payload == nil && streamCache.readOnlyTools {
			payload = collector.extractToolCompletion()
		}
		if payload == nil {
			if streamCache.joinHandle != nil {
				// Upstream SSE has already ended with a valid [DONE], so live
				// subscribers received a complete response even if the bounded cache
				// collector overflowed or reconstruction rejected its payload.
				// Do not cache it; wake complete-replay fallback waiters to retry.
				if streamCache.liveMode {
					streamCache.joinHandle.CompleteUncacheable(errors.New("完整流无法重建为缓存响应"))
				} else {
					streamCache.joinHandle.Fail(errors.New("流式响应无法还原为完整内容"))
				}
			}
			return
		}
		answerDecision := s.cache.ValidateCacheAnswer(streamCache.semanticIn, payload, "application/json; charset=utf-8")
		if c := streamCache.cascade; c.checkFast() {
			if reason := checkCascadeJSON(payload, c.rule, c.expected).reason; reason != "" {
				answerDecision = cache.AnswerCacheDecision{Reason: "cascade_" + reason}
			}
		}
		if !answerDecision.Allowed {
			fields["cache_answer_rejected"] = answerDecision.Reason
			if streamCache.joinHandle != nil {
				streamCache.joinHandle.CompleteUncacheable(errors.New("缓存响应未通过入库校验"))
			}
			return
		}
		if streamCache.joinHandle != nil {
			// leader：写缓存并唤醒等待者。
			fields["cache_leader_complete_unix_ns"] = time.Now().UnixNano()
			recordCacheWriteback(fields, streamCache.joinHandle.Complete(payload, "application/json; charset=utf-8", streamCache.bypassOnly, streamCache.cascade.origin()))
		} else if !streamCache.semanticOnly {
			s.storeCacheEntry(streamCache.key, payload, "application/json; charset=utf-8",
				streamCache.bypassOnly, fields, streamCache.cascade.origin())
		}
		if !streamCache.bypassOnly && !streamCache.semanticAbandoned {
			s.cache.StoreSemanticAnswer(streamCache.semanticIn, cache.Entry{
				Value: payload, ContentType: "application/json; charset=utf-8", Origin: streamCache.cascade.origin(),
			}, streamCache.semanticLookup)
		} else if streamCache.semanticAbandoned {
			// An execution selection is not an M8-issued lookup result. A
			// canceled lookup never authorizes a new semantic profile write.
			fields["request_execution_semantic_writeback_skipped"] = true
		}
	}

	recordStreamMetrics := func(ttft float64) {
		s.recordStreamMetrics(ttft, collector, decision, fields, inst, work, start, firstTokenAt, chunks, &decodeExposure)
	}

	// releaseJoin 确保 leader 在任何异常退出路径上都唤醒等待者。
	// 漏掉任何一条路径，等待者会一直阻塞到自己的超时，表现为"偶发卡顿"。
	releaseJoin := func(reason error) {
		if streamCache.joinHandle != nil {
			streamCache.joinHandle.Fail(reason)
		}
	}

	// handleClientGone 收尾"写给客户端失败"这一条路径。
	//
	// 客户端断开是正常现象（用户取消、压测停止），记录但不告警。
	// 客户端计时保留，取消请求不贡献后端延迟样本。
	//
	// 刻意不写缓存：客户端断开意味着上游响应可能被截断，
	// 缓存一份残缺答案的代价远大于少一次命中。
	// 但必须释放等待者，让它们自行重试。
	//
	// 抽成闭包而不是在两条写出路径上各写一遍：每一次写出（数据行、以及
	// 与数据行同一次 Flush 写出的结束空行）失败时的处置必须**逐字相同**，
	// 复制两份迟早会漂移——漂移的后果是某一条路径漏掉 `finish`，
	// 让实例的在途计数永久 +1。
	handleClientGone := func() {
		markClientGone()
		finish(registry.OutlierNoFailure, true)
	}
	handleLiveWriteFailure := func(err error) {
		fields["status"] = http.StatusBadGateway
		fields["error"] = err.Error()
		fields["upstream_failure_scope"] = "gateway_local"
		releaseJoin(err)
		finish(registry.OutlierNoFailure, true)
	}
	visibleEvents := sseVisibilityObserver{limit: collector.limit}
	observeVisibleLine := func(line []byte) time.Time {
		reasoning.observeLine(line)
		visible, at := visibleEvents.Observe(line)
		if !visible {
			return time.Time{}
		}
		if !firstVisibleContentSeen {
			firstVisibleContentSeen = true
			firstTokenAt = at
			firstTokenMS = float64(at.Sub(start).Milliseconds())
			fields["first_visible_ttft_ns"] = at.Sub(start).Nanoseconds()
			fields["first_visible_ttft_ms"] = float64(at.Sub(start)) / float64(time.Millisecond)
			recordUpstreamFirstVisible(fields, start, at)
			streamCache.guard.finishOutlierFirstToken()
			if streamCache.guard != nil && upstreamCtx.Err() == nil && !streamCache.overloaded {
				streamCache.guard.probe.ObserveTTFT(s.breakers, upstreamFirstVisibleTTFTMS(fields))
			}
			observation.visible(at)
			if work != nil {
				work.StartDecode()
			}
			// Prefill succeeded once the first visible content token arrived; record
			// prefix affinity early so concurrent bursts during decode hit this replica.
			if !affinityObserved && upstreamCtx.Err() == nil {
				affinityObserved = true
				s.observeAffinity(reqBody, endpointID, fields)
			}
		}
		// 可见内容事件：首条给出 TTFT 的终点，末条给出解码窗口的终点，
		// 相邻间隔用于识别"这一轮是不是被卡在等 batch 轮转"。
		phaseTimelineOf(fields).markVisible(at)
		return at
	}

	for {
		var line []byte
		var err error
		if ordinary != nil {
			line, err = ordinary.next()
		} else {
			line, err = reader.ReadBytes('\n')
		}
		if len(line) > 0 {
			observeAt := observeVisibleLine(line)
			if firstSSEFrameMS < 0 {
				firstSSEFrameMS = float64(time.Since(start).Milliseconds())
				fields["ttft_ms"] = int64(firstSSEFrameMS)
			}
			// 统计输出增量块并按其驱动进度上报。
			// 只认真正的数据行：`[DONE]` 与空行不算进度。
			isData := isSSEDataLine(line)
			isTerminal := isSSEDoneLine(line)
			if isData {
				progressChunks++
				reportProgress()
			}
			observePending := func() {
				if observeAt.IsZero() {
					return
				}
				decodeExposure.Observe(inst, observeAt)
				observeAt = time.Time{}
			}
			if werr := writeLine(line); werr != nil {
				observePending()
				if streamCache.liveMode {
					handleLiveWriteFailure(werr)
					return
				}
				handleClientGone()
				return
			}
			// complete_replay forwards the backend stream directly. A terminal
			// line is recognized below and ends this handler, so complete its SSE
			// event here before returning. Keep the live-fanout path unchanged: it
			// already forwards complete frames through its subscriber journal.
			if isTerminal {
				if ordinary != nil {
					ordinary.markComplete()
				} else {
					resp.MarkStreamComplete()
				}
			}
			if isTerminal && (!streamCache.liveMode || streamCache.pii != nil) {
				separator := terminalSSEBlankLine(line)
				if at := observeVisibleLine(separator); !at.IsZero() {
					observeAt = at
				}
				if werr := writeLine(separator); werr != nil {
					observePending()
					handleClientGone()
					return
				}
			}
			// ---- 同一次 Flush 里带上本事件的结束空行 ----
			//
			// SSE 的一个输出增量是 `data: ...\n` 加一个空行。逐行 Flush 时，
			// 一个增量要烧两次 Flush：两次 write 系统调用、两个 TCP 段
			// （连接默认 TCP_NODELAY，每次 Write 都会立刻出段），接收端也多一次唤醒。
			//
			// 这里只合并**已经在读缓冲里**的字节：空行必须是与数据行同一次读
			// 拿到的（上游把整个事件作为一次写发出时就是如此）。因此
			//   · 字节序列、先后顺序完全不变，只是同一次 Flush 写出；
			//   · 首 Token 的发出时刻与合并前逐字节相同——**绝不为了合并而等待**。
			//
			// 反过来做（把空行留到下一次 Flush）是**不允许**的：按 SSE 规范，
			// 事件在空行处才被派发（openai-python 的 SSEDecoder 就是这样），
			// 于是客户端的首 Token 回调会被推迟一个分量，TTFT 反而变差。
			//
			// 只合并"紧跟的空行"：缓冲里若是下一行数据（例如上游少发了一个空行），
			// 一律留给下一轮走**原本的处理路径**——那里有 `[DONE]` 判定、
			// 块计数与首 Token 判定，吞掉它们会改变对外语义。
			if (isData || (streamCache.liveMode && isTerminal && streamCache.pii == nil)) && reader.Buffered() > 0 {
				// ⚠️ `Peek` 的 n **必须**限制在已缓冲的字节数以内：`bufio.Peek(n)`
				// 在缓冲里少于 n 个字节时会调用 `fill()`，也就是**阻塞式读一次
				// 上游**。用 `Peek(2)` 会在这里制造一个"等下一个 chunk 到达"的
				// 阻塞点：实测（Mock `-tpot-ms 4`）TTFT 被推迟了整整一个 TPOT
				// 区间（+4.4ms），而 E2E 不变——因为延迟被下一个 chunk 的到达
				// 吸收掉了，只看总时长完全看不出来。
				if head, _ := reader.Peek(min(reader.Buffered(), 2)); isSSESeparatorPrefix(head) {
					if sep, _ := reader.ReadBytes('\n'); len(sep) > 0 {
						if at := observeVisibleLine(sep); !at.IsZero() {
							observeAt = at
						}
						// 收集器必须看到**同样的字节序列**，否则缓存写回与
						// usage/timings 扫描的输入会与改动前分叉。
						if werr := writeLine(sep); werr != nil {
							observePending()
							if streamCache.liveMode {
								handleLiveWriteFailure(werr)
								return
							}
							handleClientGone()
							return
						}
					}
				}
			}
			if isTerminal && !upstreamFailed && s.assistantObservationEnabled(fields) {
				s.observeStreamAssistantTurn(reqBody, collector, line, endpointID, fields)
			}
			if streamCache.liveMode || bodyFlushMS < 0 || isTerminal || !bufferedSSELineReady(reader) {
				if err := controller.Flush(); err != nil {
					observePending()
					handleClientGone()
					return
				}
				if !streamCache.liveMode && observation != nil && isTerminal {
					observation.responseTerminal(time.Now(), "sse_done_flush_return")
				}
				if bodyFlushMS < 0 && firstTokenMS >= 0 {
					if !streamCache.liveMode && observation != nil {
						observation.flushed(time.Now())
					}
					bodyFlushMS = float64(time.Since(start).Microseconds()) / 1000
				}
			}
			// First visible output is flushed before observation. Later bytes
			// already in the read buffer share writes without waiting on input.
			observePending()
			if isTerminal {
				if streamCache.liveMode {
					if sink, ok := w.(*liveFanoutResponseWriter); ok {
						if frameErr := sink.Finish(); frameErr != nil {
							handleLiveWriteFailure(frameErr)
							return
						}
					}
				}
				// Read the chunked trailer through the same buffered reader.
				// Closing resp.Stream directly skips bytes already sitting in
				// this buffer and then blocks until the cleanup timer, while
				// the upstream connection stays checked out. Drain first, return
				// the connection, then do cache and metrics work.
				// 不能把这一段挪到处理函数返回之后：返回会取消请求 context，
				// 上游连接会被拆掉而不是放回池里。
				if ordinary != nil {
					ordinary.close(false)
				} else {
					resp.CloseWithReader(reader)
				}
				releaseSchedulerSlot(upstreamFailure, false)
				fields["backend_generation_complete"] = !upstreamFailed
				fields["status"] = http.StatusOK
				flushCache()
				recordStreamMetrics(firstTokenMS)
				if leaderWriter != nil && leaderWriter.clientGone() {
					markClientGone()
				}
				// 流式响应完整结束：兜底登记前缀亲和（若首个可见内容已触发则跳过重复写入）。
				if !upstreamFailed && !affinityObserved {
					s.observeAffinity(reqBody, endpointID, fields)
				}
				if s.log != nil && s.requests.Load()%256 == 0 {
					s.log.Warn("stream_timing", map[string]any{
						"ingress_ms":      fields["ingress_ms"],
						"decision_ms":     fields["gateway_decision_started_elapsed_ms"],
						"dispatch_ms":     fields["gateway_dispatch_started_elapsed_ms"],
						"semantic_ms":     fields["semantic_query_ms"],
						"ttft_ms":         firstTokenMS,
						"header_flush_ms": headerFlushMS,
						"body_flush_ms":   bodyFlushMS,
					})
				}
				finish(upstreamFailure, false)
				return
			}
			// `bytes.TrimSpace` 与原来的 `strings.TrimSpace(string(line))` 判定等价
			// （两者都按 Unicode 空白裁剪），但**不再为每一行分配一个 string**：
			// 一次输出增量两行，一个请求上千行，这是流式热路径上最便宜的一处收益。
			if len(bytes.TrimSpace(line)) > 0 {
				chunks++
			}
		}
		if err != nil {
			// The live reader belongs to the flight, which is canceled when
			// its last subscriber leaves. Check before Fail cancels it too.
			if upstreamCtx.Err() != nil {
				handleClientGone()
				return
			}
			failure := upstreamFailure
			if failure == registry.OutlierNoFailure {
				failure = registry.OutlierStreamRead
			}
			if errors.Is(err, io.EOF) {
				err = errors.New("上游在终止事件前结束")
			} else if streamCache.pii != nil {
				err = errors.New("上游流式响应中断")
			}
			// Preserve the error and reserve the completion marker for a
			// complete upstream response. Partial content never reaches writeback.
			payload, _ := json.Marshal(ErrorResponse{Error: APIError{
				Message: "上游流式响应中断: " + err.Error(),
				Type:    ErrTypeUpstream,
				Code:    "upstream_stream_broken",
			}})
			if !streamCache.liveMode {
				if _, err := w.Write(backend.FormatSSE(payload)); err != nil || controller.Flush() != nil {
					handleClientGone()
					return
				}
			}
			fields["status"] = http.StatusBadGateway
			fields["error"] = err.Error()
			releaseJoin(err)
			if leaderWriter != nil && leaderWriter.clientGone() {
				markClientGone()
			}
			finish(failure, false)
			return
		}
	}
}
