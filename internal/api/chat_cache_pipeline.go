// 模块边界声明
// 职责 L1/L2/L3 查找、合并及语义并行任务的生命周期。
// 接口文档 docs/interfaces/api.md

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

// ---------------------------------------------------------------- 业务接口

// chatRequest 是接入层需要读取的请求字段。
// 其余字段不解析、不丢弃，通过原始字节透传，保证业务无感。
type chatRequest struct {
	cacheTags            []string
	invalidCacheTags     bool
	stripReplayReasoning bool
	cascadeScope         string
	cascadeMulti         bool
	toolPolicy           *config.CachePolicyConfig
	pii                  *piiRedactor
	billing              *requestBudget
	Model                string          `json:"model"`
	Messages             json.RawMessage `json:"messages"`
	Tools                json.RawMessage `json:"tools"`
	ToolChoice           json.RawMessage `json:"tool_choice"`
	ResponseFormat       json.RawMessage `json:"response_format"`
	N                    json.RawMessage `json:"n"`
	MaxTokens            *int64          `json:"max_tokens"`
	MaxCompletionTokens  *int64          `json:"max_completion_tokens"`
	Stream               bool            `json:"stream"`
	StreamOptions        struct {
		IncludeUsage *bool `json:"include_usage"`
	} `json:"stream_options"`
}

// l3QueryBudget 返回 L3 查询的时间预算（来自既有的 `cache.l3.query_budget_ms`，
// **不新增任何配置键**）。
//
// # 它为什么存在
//
// M8 的 L3 预算门（`semanticCache.admitStage2`）按"**父上下文**的剩余 deadline
// 小于 `cache.l3.min_stage2_budget_ms`"决定跳过第二阶段。修前 M11 传进去的是
// 没有任何 deadline 的请求上下文，因此那道门**结构上不可能触发**（实测
// `parent.Deadline() ok=false`）——"配置被接受、被校验、从未生效"的又一实例。
// 本函数给出该截止时刻的**唯一**时间基准：请求起点 + 本值。
//
// # 为什么返回 0 表示"不装 deadline"
//
// L3 未启用、未配置或配置为 0 时**不改变任何行为**（与引入本项之前逐位一致），
// 这也让"关掉这个机制"有一个不需要新增键的出口。
// l3LookupBudget is the caller deadline for one semantic lookup.
// sync_budget_ms, when set, covers slot wait, stage 1, embedding, search and rerank.
// Zero keeps the existing query_budget_ms behavior.
func (s *Server) l3LookupBudget(cfg *config.Config) time.Duration {
	if s == nil || cfg == nil || cfg.Cache.L3 == nil || !cfg.Cache.L3.Enabled {
		return 0
	}
	if cfg.Cache.L3.CompleteLookup {
		return 0
	}
	if ms := cfg.Cache.L3.SyncBudgetMS; ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return s.l3QueryBudget(cfg)
}

func (s *Server) l3QueryBudget(cfg *config.Config) time.Duration {
	if s == nil || cfg == nil || cfg.Cache.L3 == nil || !cfg.Cache.L3.Enabled {
		return 0
	}
	if ms := cfg.Cache.L3.QueryBudgetMS; ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return 0
}

// l3OverloadBudgets selects optional per-lookup ceilings from this model's routing backlog.
func (s *Server) l3OverloadBudgets(cfg *config.Config, model string) (query, syncBudget time.Duration) {
	base := s.l3LookupBudget(cfg)
	if base == 0 {
		return 0, 0
	}
	l3 := cfg.Cache.L3
	if l3.OverloadQueryBudgetMS == 0 && l3.OverloadSyncBudgetMS == 0 {
		return 0, 0
	}
	query = time.Duration(l3.OverloadQueryBudgetMS) * time.Millisecond
	syncBudget = max(base, query, time.Duration(l3.OverloadSyncBudgetMS)*time.Millisecond)
	if (query == s.l3QueryBudget(cfg) && syncBudget == base) ||
		!s.sched.Queue().HasWaitingModel(model) || !s.cache.SemanticRerankAvailable() {
		return 0, 0
	}
	return query, syncBudget
}

// l3CallContext keeps preprocessing outside the L3 budget while preserving
// earlier caller deadlines and cancellation. A disabled budget adds no context.
func l3CallContext(parent context.Context, started time.Time, budget time.Duration) (context.Context, context.CancelFunc) {
	if budget <= 0 {
		return parent, func() {}
	}
	return context.WithDeadline(parent, started.Add(budget))
}

// handleChatCache owns cache-join and semantic-overlap defers across dispatch.
func (s *Server) handleChatCache(call chatIngress, ctx, workCtx context.Context) {
	w, r, req, body := call.w, call.r, call.req, call.body
	cfg, modelCfg, mode := call.cfg, call.modelCfg, call.mode
	fields, start, requestID, guard := call.fields, call.start, call.requestID, call.guard

	// ---------- 缓存查询 ----------
	// 顺序很关键：缓存查询放在调度之前。
	// 命中时完全不需要调度器介入，也就不必消耗后端信号；若先选点，
	// 缓存命中就白做了一次调度计算，还会因在途计数增减污染负载信号。
	flow := streamCacheCtx{state: cacheStatusDisabled, guard: guard, pii: req.pii, billing: req.billing}
	var attemptState chatUpstreamAttempt
	var (
		overlap               semanticExecution
		stagedDispatch        func() (string, bool)
		finishPendingSemantic func() bool
	)
	closeCurrentResponse := func() {
		if attemptState.resp != nil {
			attemptState.resp.Close()
			attemptState.resp = nil
			if overlap != nil {
				fields["semantic_overlap_response_close_elapsed_ns"] = time.Since(start).Nanoseconds()
			}
		}
	}
	if s.cache != nil && s.cache.Enabled() && (mode == "" || mode == config.GatewayFull) {
		var lookup cache.LookupResult
		var lerr error
		policy := cfg.Cache.Policy
		if req.toolPolicy != nil {
			policy = req.toolPolicy
		}
		if policy != nil && policy.DenyTools && (len(policy.ReadOnlyTools) > 0 || policy.AutoDetectReadonlyAnnotations) &&
			!cache.ToolJSONUnambiguous(body) {
			lookup.Decision = cache.Decision{Reason: "工具请求 JSON 存在歧义", ToolOutcome: cache.ToolDeniedInvalid}
		} else {
			lookup, lerr = s.buildLookup(req.Model, modelCfg, body, req, r, fields)
		}
		if outcome := lookup.Decision.ToolOutcome; outcome != "" {
			fields["cache_tool_policy"] = string(outcome)
			s.metrics.RecordToolPolicy(string(outcome))
		}
		// 精确缓存查询段结束（含 L1/L2 命中判定）。
		phaseTimelineOf(fields).markCacheExactDone(time.Now())
		if lerr == nil {
			flow.key = lookup.Key
			flow.bypassOnly = lookup.Decision.BypassOnly
			flow.semanticOnly = lookup.SemanticOnly
			flow.readOnlyTools = lookup.Decision.ToolOutcome == cache.ToolAllowedReadOnly
			if s.cache.SemanticEnabled() || flow.readOnlyTools {
				flow.semanticIn = cache.SemanticInputFromKeyInput(lookup.Input)
			}
			switch {
			case lookup.Hit:
				flow.state = cacheStatusHit
				s.recordCacheHit(fields, lookup, start, w, requestID, req, "STORED_HIT")
				return
			case !lookup.Cacheable && !flow.semanticOnly:
				flow.state = cacheStatusBypass
				fields["cache_reason"] = lookup.Decision.Reason
			default:
				flow.state = cacheStatusMiss
				// L3 is intentionally evaluated only after an exact miss. A
				// semantic dependency failure is failure-open and does not alter
				// the ordinary L1/L2 miss path.
				staged := cfg.Cache.L3 != nil && cfg.Cache.L3.ExecutionCore == "staged"
				modular := cfg.Cache.L3 != nil && (cfg.Cache.L3.ExecutionCore == "modular" || staged)
				completeLookup := cfg.Cache.L3 != nil && cfg.Cache.L3.CompleteLookup
				overlapEligible := req.billing == nil && call.cascade == nil && !flow.semanticOnly && !completeLookup && req.Stream && s.cache.SemanticEnabled() && cfg.Cache.L3 != nil &&
					!(cfg.Routing.DisaggregatedPD.Enabled && modelCfg.UsesDisaggregatedPD()) &&
					(cfg.Cache.L3.OverlapUpstream || modular) && cfg.Cache.SingleflightSettings().DeliveryMode != "live_fanout"
				joinBeforeLookup := !flow.semanticOnly && (overlapEligible || (completeLookup && req.Stream && s.cache.SemanticEnabled() && cfg.Cache.SingleflightSettings().DeliveryMode != "live_fanout"))
				if joinBeforeLookup {
					var handled bool
					flow.joinHandle, handled = s.overlapJoin(ctx, lookup, fields, w, requestID, start, req)
					if handled {
						return
					}
					if flow.joinHandle != nil {
						flow.completeLeader = true
						workCtx = flow.joinHandle.Context()
						ctx = workCtx
						defer func() { flow.joinHandle.Fail(errJoinAborted) }()
					}
				}
				semanticStarted := time.Now()
				flow.semanticIn.DeliveryContext = r.Context()
				// Budget only this semantic lookup. Body reads and the exact-cache
				// path must not expire it before any semantic work has started.
				// The original request context still owns fallback and generation.
				flow.semanticIn.QueryBudget, flow.semanticIn.SyncBudget = s.l3OverloadBudgets(cfg, req.Model)
				lookupBudget := s.l3LookupBudget(cfg)
				if flow.semanticIn.SyncBudget > 0 {
					lookupBudget = flow.semanticIn.SyncBudget
					fields["semantic_overload_query_budget_ms"] = max(s.l3QueryBudget(cfg), flow.semanticIn.QueryBudget).Milliseconds()
					fields["semantic_overload_sync_budget_ms"] = lookupBudget.Milliseconds()
				}
				l3ctx, l3cancel := l3CallContext(ctx, semanticStarted, lookupBudget)
				var l3Trace *cache.SemanticTrace
				if l3DiagnosticsAllowed(r, flow.semanticIn.TenantID, flow.semanticIn.Model) {
					l3Trace = &cache.SemanticTrace{}
					flow.semanticIn.Diagnostic = l3Trace
					l3Trace.Add("exact_lookup", map[string]any{"outcome": "MISS", "layer": "L1/L2", "cacheable": lookup.Cacheable, "reason": lookup.Decision.Reason})
				}
				// Pass the exact-miss result so L3 reuses its key instead of hashing
				// the body again. exactGate still rechecks L1/L2 for a backfill.
				if s.phaseStats != nil {
					flow.semanticIn.Observer = &cache.SemanticObserver{}
				}
				if overlapEligible && flow.joinHandle != nil {
					if staged {
						flow.semanticIn.Progress = cache.NewSemanticLookupProgress()
					}
					lookupSemantic := func() cache.SemanticLookupResult {
						return s.cache.LookupSemantic(l3ctx, flow.semanticIn, lookup)
					}
					if modular {
						core := newRequestExecutionWithLookupPriority(ctx, lookupSemantic, l3cancel, staged && cfg.Cache.L3.OverlapUpstream)
						core.trace = l3Trace
						overlap = core
						fields[requestExecutionField] = core
						fields["request_execution_core"] = "modular"
						if staged {
							fields["request_execution_core"] = "staged"
							if cfg.Cache.L3.OverlapUpstream {
								fields["request_execution_staged_overlap"] = true
							}
							stagedDispatch = func() (string, bool) {
								return core.awaitStagedDispatch(workCtx, flow.semanticIn.Progress.Stage1())
							}
						}
					} else {
						overlap = newSemanticOverlap(ctx, lookupSemantic, l3cancel)
						fields["request_execution_core"] = "legacy"
					}
					defer overlap.close()
					ctx = overlap.generationContext()
					if timeline := phaseTimelineOf(fields); timeline != nil {
						timeline.semanticParallel = true
					}
					fields["semantic_overlap_enabled"] = true
					fields["semantic_overlap_do_calls"] = 0
					fields["semantic_overlap_lookup_start_elapsed_ns"] = semanticStarted.Sub(start).Nanoseconds()
					fields["semantic_overlap_remote_end_elapsed_ns"] = nil
					fields["semantic_overlap_canceled_output_work_units"] = nil
					applied := false
					finishPendingSemantic = func() bool {
						if applied {
							return false
						}
						waitStarted := time.Now()
						result := overlap.wait()
						fields["request_execution_lookup_wait_ms"] = max(0, result.finished.Sub(waitStarted).Seconds()*1000)
						applied = true
						if result.panicked != nil {
							panic(result.panicked)
						}
						flow.semanticAbandoned = result.lookup.Reason == "execution_upstream_selected"
						if !flow.semanticAbandoned {
							flow.semanticLookup = result.lookup
						}
						finishedTrace := l3Trace
						if result.lookup.Reason == "execution_upstream_selected" {
							finishedTrace = nil // Actual task trace is read after terminal join.
						}
						s.observeSemanticResult(fields, w, requestID, result.lookup, semanticStarted, result.finished, finishedTrace)
						fields["semantic_overlap_lookup_done_elapsed_ns"] = result.finished.Sub(start).Nanoseconds()
						if !result.canceled.IsZero() {
							fields["semantic_overlap_cancel_requested_elapsed_ns"] = result.canceled.Sub(start).Nanoseconds()
						}
						if !result.lookup.Hit || workCtx.Err() != nil {
							if s.metrics != nil {
								s.recordCacheLookupMetric(cacheStatusMiss, "")
							}
							return false
						}
						// Do has returned (or was never called). Close the actual
						// response before releasing either real-work account.
						closeCurrentResponse()
						if attemptState.lease != nil {
							attemptState.lease.Cancel()
						}
						if attemptState.attemptFailure != registry.OutlierNoFailure {
							s.finishFailedAttempt(guard, attemptState.inst, attemptState.attemptFailure)
							if s.metrics != nil && attemptState.inst != nil {
								s.metrics.RecordUpstreamFailure(attemptState.inst.ID, upstreamFailureKind(attemptState.actualDoStatus, attemptState.actualDoError))
							}
							fields["semantic_overlap_upstream_failed_before_cache_selection"] = true
						} else {
							guard.release()
							if backend.IsLocalResourceError(attemptState.actualDoError) {
								fields["upstream_failure_scope"] = "gateway_local"
							}
						}
						if attemptState.releaseOverlapWork != nil {
							attemptState.releaseOverlapWork()
						}
						flow.joinHandle.Complete(result.lookup.Entry.Value, result.lookup.Entry.ContentType, flow.bypassOnly)
						// These headers describe response provenance, not the
						// separate canceled attempt retained in the access row.
						w.Header().Del("X-Backend-Id")
						w.Header().Del("X-Route-Strategy")
						flow.state = cacheStatusHit
						s.recordCacheHit(fields, cache.LookupResult{Hit: true, Entry: result.lookup.Entry,
							Layer: result.lookup.Layer, Key: flow.key, Decision: lookup.Decision},
							start, w, requestID, req, "STORED_HIT")
						return true
					}
				} else {
					semantic := s.cache.LookupSemantic(l3ctx, flow.semanticIn, lookup)
					flow.semanticLookup = semantic
					l3cancel()
					s.observeSemanticResult(fields, w, requestID, semantic, semanticStarted, time.Now(), l3Trace)
					if completeLookup && workCtx.Err() != nil {
						fields["cache_status"], fields["cache_outcome"] = flow.state, flow.state
						fields["status"], fields["terminal"] = statusClientClosedRequest, "client_canceled"
						s.logAccess(fields, start)
						return
					}
					if semantic.Hit {
						if flow.joinHandle != nil {
							flow.joinHandle.Complete(semantic.Entry.Value, semantic.Entry.ContentType, flow.bypassOnly || semantic.Promoted, semantic.Entry.Origin)
						} else if !flow.semanticOnly && !semantic.Promoted && r.Context().Err() == nil {
							s.storeCacheEntry(flow.key, semantic.Entry.Value, semantic.Entry.ContentType, flow.bypassOnly, fields, semantic.Entry.Origin)
						}
						s.recordCacheHit(fields, cache.LookupResult{Hit: true, Entry: semantic.Entry, Layer: semantic.Layer,
							Key: flow.key, Decision: lookup.Decision}, start, w, requestID, req, "STORED_HIT")
						return
					}
				}
				// 未命中且可缓存：尝试并入已有调用。
				//
				// 这一步是防击穿的关键。若不做合并，N 个并发相同请求会各自
				// 打出一次推理，缓存刚写入就已被同一批请求全部穿透——
				// 表现为"缓存看起来完全无效"，但根因不在缓存层。
				if flow.joinHandle == nil && !flow.semanticOnly {
					joinEnteredAt := time.Now()
					var joined cache.JoinResult
					var jerr error
					liveSettings := cfg.Cache.SingleflightSettings()
					_, supportsFlush := w.(http.Flusher)
					if req.Stream && supportsFlush && liveSettings.DeliveryMode == "live_fanout" {
						joined, jerr = s.cache.JoinLive(ctx, flow.key, true, cache.FanoutOptions{
							MaxJournalBytes:         liveSettings.MaxJournalBytes,
							MaxSubscribers:          liveSettings.MaxSubscribers,
							MaxSubscriberQueueBytes: liveSettings.MaxSubscriberQueueBytes,
							MaxTotalQueueBytes:      liveSettings.MaxTotalQueueBytes,
							MaxActiveFlights:        liveSettings.MaxActiveFlights,
						}, lookup.Input)
						flow.liveMode = joined.Subscription != nil
					} else {
						joined, jerr = s.cache.Join(ctx, flow.key, true, lookup.Input)
					}
					if jerr == nil {
						switch joined.Status {
						case cache.JoinWaiter:
							flow.state = cacheStatusMerged
							fields["cache_delivery_mode"] = joined.DeliveryMode
							fields["delivery_mode"] = joined.DeliveryMode
							joinWokeAt := time.Now()
							fields["cache_join_enter_unix_ns"] = joinEnteredAt.UnixNano()
							fields["cache_join_wake_unix_ns"] = joinWokeAt.UnixNano()
							if joined.Subscription != nil {
								if bill := req.billing; bill != nil && s.rejectBudget(w, fields, requestID, start, bill, bill.reserve(bill.estimate, false)) {
									joined.Subscription.Close()
									return
								}
								fields["cache_delivery_mode"] = "live_fanout"
								fields["delivery_mode"] = "live_fanout"
								fields["cache_join_enter_unix_ns"] = joinEnteredAt.UnixNano()
								fields["cache_join_wake_unix_ns"] = time.Now().UnixNano()
								s.serveLiveSubscriber(w, r, joined.Subscription, fields, start, "MERGE_WAITER", false, req.billing)
								s.logAccess(fields, start)
								return
							}
							if joined.Entry != nil {
								fields["cache_leader_complete_unix_ns"] = joined.Entry.StoredAt.UnixNano()
							}
							s.recordCacheHit(fields, cache.LookupResult{
								Hit:      true,
								Entry:    joined.Entry,
								Layer:    "merge",
								Key:      flow.key,
								Decision: lookup.Decision,
							}, start, w, requestID, req, "MERGE_WAITER")
							return
						case cache.JoinStoredHit:
							flow.state = cacheStatusHit
							fields["cache_delivery_mode"] = "complete_replay"
							s.recordCacheHit(fields, cache.LookupResult{Hit: true, Entry: joined.Entry, Layer: joined.Layer, Key: flow.key, Decision: lookup.Decision}, start, w, requestID, req, "STORED_HIT")
							return
						case cache.JoinUpstreamFailure:
							s.serveJoinedUpstreamFailure(w, fields, start, joined)
							return
						case cache.JoinLeader:
							flow.joinHandle = joined.Handle
							flow.liveSub = joined.Subscription
							flow.liveMode = flow.liveSub != nil
							fields["cache_role"] = "leader"
							if flow.liveMode {
								flow.liveCtx = flow.joinHandle.Context()
								fields["cache_delivery_mode"] = "live_fanout"
								fields["delivery_mode"] = "live_fanout"
							} else {
								fields["cache_delivery_mode"] = joined.DeliveryMode
								fields["delivery_mode"] = joined.DeliveryMode
								if joined.DeliveryMode == "complete_replay" {
									flow.completeLeader = true
									workCtx = flow.joinHandle.Context()
									ctx = workCtx
								}
							}

							// 兜底：成为 leader 之后，这条请求路径上还有若干条
							// **提前返回**的分支——选点失败、请求体改写失败、
							// 上游返回 4xx、客户端取消等。
							//
							// 没有这个兜底时，这些分支直接 return，joinHandle
							// 永远不会被 Complete 或 Fail，于是所有合并进来的
							// 等待者只能一直阻塞到超时。表现是"偶发的一批请求
							// 集体变慢"，而且只在并发相同请求时才复现。
							//
							// Complete / Fail 是原子互斥的（见 claimFinish），
							// 因此正常路径上先 Complete、再执行这个 defer 也不会
							// 重复通知或重复写缓存。
							defer func() {
								flow.joinHandle.Fail(errJoinAborted)
							}()
							if flow.liveSub != nil {
								defer flow.liveSub.Close()
							}
						default:
							fields["cache_role"] = "solo"
						}
					}
				}
			}
		} else {
			// 键构造失败（例如 messages 结构异常）：不阻断业务，
			// 只是这一次不走缓存。缓存永远不该成为可用性的单点。
			flow.state = cacheStatusError
			fields["cache_error"] = lerr.Error()
		}
	}
	fields["cache_status"] = flow.state
	fields["cache_outcome"] = flow.state
	if flow.state == cacheStatusMiss {
		mode, _ := fields["cache_delivery_mode"].(string)
		if mode == "" {
			mode = "complete_replay"
			fields["cache_delivery_mode"] = mode
			fields["delivery_mode"] = mode
		}
		w.Header().Set("X-Singleflight-Delivery-Mode", mode)
	}
	if flow.state == cacheStatusHit {
		fields["cache_outcome"] = "STORED_HIT"
	}
	if flow.state == cacheStatusMerged {
		fields["cache_outcome"] = "MERGE_WAITER"
	}
	w.Header().Set("X-Cache-Status", flow.state)
	w.Header().Set("X-Cache-Outcome", fields["cache_outcome"].(string))
	if s.metrics != nil && overlap == nil {
		s.recordCacheLookupMetric(flow.state, "")
	}
	if stagedDispatch != nil {
		waitStarted := time.Now()
		verdict, ready := stagedDispatch()
		fields["request_execution_stage1_verdict"] = verdict
		fields["request_execution_dispatch_wait_ns"] = time.Since(waitStarted).Nanoseconds()
		if ready && finishPendingSemantic() {
			return
		}
		if workCtx.Err() != nil {
			fields["status"] = statusClientClosedRequest
			fields["terminal"] = "client_canceled"
			s.logAccess(fields, start)
			return
		}
	}

	if bill := req.billing; bill != nil && s.rejectBudget(w, fields, requestID, start, bill, bill.reserve(bill.estimate, false)) {
		return
	}
	if call.cascade != nil {
		s.dispatchCascade(call, ctx, workCtx, &flow)
		return
	}
	s.dispatchChat(call, ctx, workCtx, &flow, &attemptState, overlap, finishPendingSemantic, closeCurrentResponse)
}

func l3DiagnosticsAllowed(r *http.Request, tenant, model string) bool {
	return os.Getenv("MAAS_GATEWAY_ENABLE_L3_DIAGNOSTICS") == "1" && r != nil &&
		isLoopbackRemote(r.RemoteAddr) && strings.HasPrefix(tenant, "test-") && strings.HasPrefix(model, "test-")
}
