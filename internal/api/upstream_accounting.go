// 模块边界声明
// 职责 上游结果记账、工作凭据与队列重新派发。
// 接口文档 docs/interfaces/api.md

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// upstreamFailureKind 把一次上游失败归类成稳定的短标签。
//
// 分类的价值在于**处置不同**：`timeout` 该调超时或换后端，`status_5xx`
// 说明后端自己出错（该熔断），`transport` 是连接层问题（该查网络/端口），
// `status_4xx` 是请求本身的问题（不该熔断，该查客户端）。
// 合成一个 `error` 会让这四种混成一类——而 `routecache_upstream_failures_total`
// 存在的全部意义就是回答"上游为什么失败"。
//
// 标签值一旦发布不得再改（M2 契约）。
func upstreamFailureKind(status int, err error) string {
	switch {
	case status >= 500:
		return "status_5xx"
	case status >= 400:
		return "status_4xx"
	case errors.Is(err, errFirstChunkTimeout):
		return "timeout"
	case err == nil:
		return "unknown"
	}
	msg := err.Error()
	if strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline exceeded") {
		return "timeout"
	}
	// 其余连接层错误统一归为 transport：它们的处置相同（查网络、查端口、
	// 查后端的 ResponseHeaderTimeout），再细分只会增加基数而不改变动作。
	return "transport"
}

func upstreamBackpressure(resp *backend.Response) bool {
	if resp == nil {
		return false
	}
	switch resp.StatusCode {
	case http.StatusTooManyRequests:
		return true
	case http.StatusServiceUnavailable:
		var payload ErrorResponse
		return json.Unmarshal(resp.Body, &payload) == nil && payload.Error.Code == "backend_overloaded"
	default:
		return false
	}
}

func upstreamAttemptFailure(resp *backend.Response, err error) registry.OutlierFailure {
	var preludeErr firstSSEReadError
	var netErr net.Error
	switch {
	case errors.Is(err, errFirstChunkAfterHeadersTimeout), backend.IsLocalResourceError(err):
		return registry.OutlierNoFailure
	case errors.As(err, &preludeErr):
		return registry.OutlierStreamRead
	case errors.Is(err, errFirstChunkTimeout), errors.Is(err, context.DeadlineExceeded),
		errors.As(err, &netErr) && netErr.Timeout():
		return registry.OutlierResponseHeaderTimeout
	case err != nil:
		return registry.OutlierTransport
	case resp != nil && resp.StatusCode >= 500 && resp.StatusCode < 600:
		return registry.OutlierStatus5xx
	default:
		return registry.OutlierNoFailure
	}
}

func (s *Server) finishFailedAttempt(guard *inflightTicket, inst *registry.Instance, failure registry.OutlierFailure) {
	if failure == registry.OutlierNoFailure {
		guard.release()
		return
	}
	guard.finishProbe(s.breakers, 0, true)
	s.finishRequest(inst, 0, failure, nil)
	guard.doneMark()
}

// finishRequest 收尾一次请求：更新在途计数与 EWMA 信号。
//
// **失败请求不参与延迟统计**，这是本函数最关键的一条规则。
//
// 原因：失败请求的"耗时"不反映实例的服务速度，而反映它有多久才放弃。
// 一次连接超时的请求会记录一个巨大的耗时（实测中出现过 20 秒），
// 把它喂进 EWMA 会让该实例的延迟估值长期停在荒谬的水平，
// 进而被调度器持续排除、被熔断反复摘除——形成自我维持的降级：
//
//	失败 → EWMA 被污染到 20s → 调度器避开它 / 熔断摘除
//	→ 它收不到请求 → 健康探测虽然成功但 EWMA 无法被正常样本纠正
//	→ 一直"看起来坏了" → 集群可用容量减半甚至归零
//
// 实测后果：两个实例的 EWMA 都停在 18~20 秒、熔断都打开，
// 网关返回 502「没有可用后端实例」，而两个 mock 直连都是 188ms 正常。
//
// 失败只影响错误率（用于熔断判定），不影响延迟估值。
func (s *Server) finishRequest(inst *registry.Instance, ttftMS float64, failure registry.OutlierFailure, ticket *inflightTicket) {
	if inst == nil {
		return
	}
	passiveTTFT := 0.0
	if ticket != nil && ticket.outlierLatency {
		passiveTTFT = ttftMS
	}
	if ticket != nil && ticket.outlierMedium {
		inst.ObserveMediumPromptOutlierResult(s.breakers, passiveTTFT, failure)
	} else {
		inst.ObserveOutlierResult(s.breakers, passiveTTFT, failure)
	}
	alpha := 0.2
	if s.reg != nil {
		alpha = s.reg.EWMAAlpha()
	}

	if failure != registry.OutlierNoFailure {
		// 只记失败，不喂延迟样本。
		// 传入 ttftMS=0 会被 OnRequestEnd 理解为"没有有效延迟样本"，
		// 但仍会更新错误率与在途计数。
		inst.OnRequestEnd(alpha, 0, true)
		inst.MarkRequestFailure(s.breakers)
		if s.metrics != nil {
			view := inst.Snapshot()
			s.metrics.RecordInstanceError(view.ID, view.Model)
		}
		return
	}

	inst.OnRequestEnd(alpha, ttftMS, false)
	inst.MarkRequestSuccess(s.breakers)
}

// observeAffinity 在推理成功后登记前缀亲和。
//
// 抽成独立方法的原因：非流式与流式两条路径都要调用，且必须保证
// "只有在真正成功时才登记"这一语义在两条路径上完全一致。
func (s *Server) observeAffinity(body []byte, instanceID string, fields map[string]any) {
	if s.affinity == nil || instanceID == "" || fields["gateway_mode"] == string(config.GatewayBaseline) ||
		fields["pd_mode"] == pdDisaggregated {
		return
	}
	model, _ := fields["model"].(string)
	if actual, ok := fields["cascade_model"].(string); ok {
		model = actual
	}
	s.affinity.observeModel(body, model, instanceID)
}

// summarizeRejections 把剔除原因压缩成可放进日志的一小段文本。
// 只保留前若干个，避免候选实例很多时日志字段过长。
//
// 准入门的剔除额外带上「门:维度」（`queue:waiting_requests` 这类），
// 否则"实例等待队列已达上限"与"实例准入容量预算已满"在日志里只是两个
// 中文原因串，看不出被突破的是哪一项预算——而调查时第一件要知道的
// 恰恰是"该削峰还是该扩容"。
func summarizeRejections(d *routing.Decision) string {
	if d == nil || len(d.Rejected) == 0 {
		return ""
	}
	const maxItems = 4
	parts := make([]string, 0, maxItems)
	for i, r := range d.Rejected {
		if i >= maxItems {
			parts = append(parts, "...")
			break
		}
		item := r.InstanceID + ":" + string(r.Reason)
		if r.Gate != "" {
			item += "[" + r.Gate + ":" + r.Dimension + "]"
		}
		if r.StageOrDefault() == routing.RejectStageReserve {
			item += "(reserve)"
		}
		parts = append(parts, item)
	}
	return strings.Join(parts, ",")
}

// queueWaitField 是访问日志里记录排队时长的字段名（毫秒）。
//
// 单独抽成常量：它同时被"写日志"与"读回来生成 503 文案"两处使用，
// 两处写死字符串迟早会漂移，而漂移的症状是错误消息里的等待时长恒为 0。
const queueWaitField = "queue_wait_ms"

// queuePickCallsField 是访问日志里记录**本次请求一共调了几次 Pick** 的字段名。
//
// 它是"一次入队"这条约束的直接证据：改造前是 `queue.Wait` → `Pick` →
// 再入队 → 再 `Pick` 的循环，Pick 次数随等待时长增长；改造后它恒为
// `1 + queue_redispatch_attempts`，而后者有配置上限。
const queuePickCallsField = "queue_pick_calls"

// queueCapacityReasonField 是访问日志里记录 503 **明确容量原因**的字段名。
//
// "任何 503 都必须有明确的容量原因"必须落在可查的字段上，而不是靠
// 错误消息里的中文串——后者一改就会让所有依赖它的核对脚本失效。
const queueCapacityReasonField = "queue_capacity_reason"

// awaitRedispatch 在网关队列里等待一次**重新派发**的机会。
//
// 只在 `Pick` 返回 `ErrAllAtCapacity`（"所有候选都只是忙"）时调用：
// 后端坏了（`ErrNoEndpoint`）时排队没有意义——那不是容量问题，
// 等多久都不会变好。
//
// 返回值的语义：
//
//	(err == nil)              拿到了新的选点结果与**租约**，调用方按正常路径发送
//	ErrQueueFull              等待队列已满 → 调用方返回 429（限流）
//	errQueueWaitTimeout       排队超时/复检用尽 → 调用方返回 503（过载）
//	ErrQueueClosed            网关退出中   → 调用方返回 503
//	ctx.Err()                 客户端离开   → 调用方按 499 收尾
//	其它                      交给既有错误映射
//
// **这个函数不做任何准入判定**：能不能派发仍然完全由 `Scheduler.Pick`
// 决定（并发名额、Token 预算、Token 速率、三项准入预算在同一个原子步骤里
// 判定）。队列只决定"什么时候允许再去试一次"。把它做成第二套准入会形成
// 两个真相来源，而两者的一致性没法靠测试长期守住。
//
// **一次入队（本函数的核心契约）**：这里只调用 `queue.Enqueue` 一次，
// 拿到返回值即终态。放行与"原子复检 + 选点 + 租约"是**同一步**，
// 因此不存在"被放行又失败 ⇒ 重新入队"的回路，`queue_reentries` 恒为
// 0 或 1，`queue_pick_calls` 恒为 `1 + queue_redispatch_attempts`
// （后者不超过 `routing.queue.max_redispatch_attempts`）。
//
// **重新选点发生在任何字节发给后端之前**，因此它与"首 Token 之后不得重试"
// 那条约束无关——那条约束管的是 M11 的跨节点重试（见发送段）。
func (s *Server) awaitRedispatch(
	ctx context.Context,
	model string,
	body []byte,
	dec *routing.Decision,
	fields map[string]any,
	pool routing.PDPool,
) (registry.InstanceView, *routing.Decision, *routing.Lease, error) {
	queue := s.sched.Queue()
	if queue == nil || !queue.Enabled() {
		// 队列未启用（默认）：原样返回过载错误，调用方走既有的 503 路径。
		return registry.InstanceView{}, dec, nil, routing.ErrAllAtCapacity
	}

	// 档位直接取自 M7 算出的 `Decision.OutputClass`（一次纯分类，
	// 与分池开关无关）。解析失败时按短档处理——短档是优先档，
	// 让无法归类的请求走优先路径比让它们排到长请求后面更安全。
	class := routing.OutputClassShort
	className := ""
	if dec != nil && dec.OutputClass != "" {
		className = dec.OutputClass
		if c, ok := routing.ParseOutputClass(dec.OutputClass); ok {
			class = c
		}
	}
	inputTokens := s.sched.EstimateQueuedInput(model, body)
	lane := queue.InputLane(class, inputTokens)

	// 等待上限来自队列配置（铁律 6）。用**派生的** context 而不是改请求的
	// context：排队超时只应该结束这次排队，不应该取消整个请求上下文——
	// 后者会让调用方误以为是客户端离开。
	qctx, cancel := context.WithTimeout(ctx, queue.MaxWait())
	defer cancel()
	if queue.SLOEnabled() {
		if obs, ok := fields[sloObservationField].(*sloObservation); ok {
			qctx = routing.WithQueueSLO(qctx, obs.target)
		}
	}

	start := time.Now()

	// 唯一的入队点。回调就是 M7 既有的 `Pick`——**不新建第二套选点**。
	out := s.sched.EnqueueInputInPDPool(qctx, class, inputTokens, model, body, pool)

	waited := time.Since(start)
	// 排队段的起止时刻：排队是 TTFT 里唯一可能长达秒级的一段，
	// 不把它单独切出来，"TTFT 的 P99 由哪一段贡献"这个问题就没有答案。
	phases := phaseTimelineOf(fields)
	phases.markQueueStart(start)
	phases.markQueueFinished(start.Add(waited))

	fields[queueWaitField] = waited.Milliseconds()
	fields["queue_class"] = className
	fields["queue_lane"] = lane.String()
	// queue_reentries ∈ {0,1}：入队后有没有发生过重新派发。
	fields["queue_reentries"] = out.Reentries
	fields[queuePickCallsField] = 1 + out.RedispatchAttempts
	fields["queue_redispatch_attempts"] = out.RedispatchAttempts
	s.publishQueueDepth(queue)
	if s.metrics != nil {
		s.metrics.ObserveQueueWait(model, className, waited)
	}

	if out.Err == nil {
		return out.Grant.View, out.Grant.Decision, out.Grant.Lease, nil
	}

	reason := "wait_timeout"
	err := error(errQueueWaitTimeout)
	switch {
	case errors.Is(out.Err, routing.ErrQueueSLOShed):
		reason = "slo_shed"
		err = routing.ErrQueueSLOShed
	case errors.Is(out.Err, routing.ErrQueueFull):
		reason = "queue_full"
		err = routing.ErrQueueFull
	case errors.Is(out.Err, routing.ErrQueueClosed):
		reason = "closed"
		err = routing.ErrQueueClosed
	case errors.Is(out.Err, routing.ErrQueueRedispatch):
		// 复检次数用尽：**容量确实腾不出来**，语义是过载（503）。
		// 仍记 wait_timeout（M2 的原因是既有取值集合，不得新增），
		// 但与"等满窗口"的区别由 queue_redispatch_attempts 表达。
		reason = "wait_timeout"
	case errors.Is(out.Err, context.DeadlineExceeded) || errors.Is(out.Err, routing.ErrQueueWaitTimeout):
		reason = "wait_timeout"
	case ctx.Err() != nil:
		reason = "client_canceled"
		err = ctx.Err()
	}
	fields["queue_reject"] = reason
	// 任何 503 都必须有明确的容量原因：这一列直接来自 M7 的准入判定，
	// 不是从错误文案里反推出来的。
	if out.CapacityReason != "" {
		fields[queueCapacityReasonField] = string(out.CapacityReason)
		fields["queue_capacity_admission_reason"] = out.CapacityAdmissionReason
	}
	if s.metrics != nil {
		s.metrics.RecordQueueRejected(model, className, reason)
		// 排队期间的客户端取消：**独立阶段**（queued）。
		//
		// 它必须与队列满（429）和等待超时（503）分开：
		//   queue_full / wait_timeout 是**服务端**的容量事实，
		//   client_canceled 是**客户端**离开，与服务端是否过载无关。
		// 合成一类会让"这轮到底有多少请求因为排队被拒"把用户
		// 主动取消也算进去，而实验要求的是"零客户端取消"——
		// 那是一条必须能被指标直接证伪的守卫。
		if reason == "client_canceled" {
			s.metrics.RecordClientCancelled(model, metrics.CancelStageQueued)
		}
	}
	return registry.InstanceView{}, dec, nil, err
}

// releaseWork 归还 Token 工作量凭据，并向 M7 发布一次**容量释放事件**。
//
// # 为什么是**一次**调用（F11）
//
// `WorkTicket` 属于 M4，M7 不得改它的实现（铁律 5）——但"先减计数、
// 再出锁发布"这条顺序是共享契约（capacity-release）：反过来（先唤醒后释放）
// 会让被唤醒的那次复检必然落空，既烧掉一次复检额度又虚增唤醒次数。
//
// 改动前这条顺序只由 M11 的两行**位置关系**保证，而位置关系不是判据：
// 它不会在重构时报警，且 M7 之外仍能写出"只发布、不减少"的组合
// （旧 `NotifyCapacityRelease` 就是这样一个口，现已 Deprecated）。
// 现在 M7 把两件事合成 `Scheduler.FinishWork(work, instanceID, class)`：
//
//	① work.Finish()          —— 减少 M4 的 inflight / Token 工作量 / decode 流计数
//	② publishCapacityRelease —— 发布一次容量释放事件（实例 + lane）
//
// 顺序写死在 M7 的实现里，M11 拿不到"半个动作"。**不要再把两步拆回来**：
// 拆开就重新引入了 F11，而症状是"过载时队列等待者只能靠兜底节拍放行"。
//
// ⚠️ `FinishWork` **不触碰** M7 的 `s.reserved`：并发名额与 Token 预留在
// 请求**开始**时已由 `Lease.Commit` 归还。在这里再减一次会偷掉**别的**
// 在途请求的预留，使实例被系统性低估（放进来过多请求）。
//
// 没有调度器（未启用动态调度）时仍然要把 M4 的记账还回去——否则
// inflight 与 Token 工作量会一直挂着，`/debug/instances` 与后续告警都会偏高。
func (s *Server) releaseWork(work *registry.WorkTicket, endpointID string, decision *routing.Decision, leases ...*routing.Lease) {
	class := routing.OutputClassShort
	if decision != nil && decision.OutputClass != "" {
		if c, ok := routing.ParseOutputClass(decision.OutputClass); ok {
			class = c
		}
	}
	if s.sched == nil || endpointID == "" {
		if work != nil {
			work.Finish()
		}
		return
	}
	s.sched.FinishWork(work, endpointID, class, leases...)
}

// publishQueueDepth 刷新等待队列深度的 Gauge。
//
// 只在排队路径上调用：没有排队时深度就是 0，而"最后一次排队结束后
// 刷新为 0"正好把这点表达出来——不需要额外的定时器。
func (s *Server) publishQueueDepth(queue *routing.Queue) {
	if s.metrics == nil || queue == nil {
		return
	}
	s.metrics.SetQueueDepth(routing.LaneShort.String(), queue.Depth(routing.LaneShort))
	s.metrics.SetQueueDepth(routing.LaneLong.String(), queue.Depth(routing.LaneLong))
}

// queueWaited 从访问日志字段里取回本次排队时长。
//
// 从 fields 读而不是把时长再传一层：它已经在 awaitRedispatch 里算好并
// 写进日志，传第二遍就有两个来源，迟早漂移。
func (s *Server) queueWaited(fields map[string]any) time.Duration {
	if ms, ok := fields[queueWaitField].(int64); ok && ms > 0 {
		return time.Duration(ms) * time.Millisecond
	}
	return 0
}

// inflightTicket 是一次请求在**某个实例**上的在途登记凭据。
//
// 它修的是一个"漏一次就永久泄漏"的缺陷：`inst.OnRequestStart()`（在途 +1）
// 与它的配对面（`OnRequestEnd` / `OnRequestEndCanceled`，在途 −1）分散在
// 六条返回路径上——重试收尾、客户端取消、上游失败、非流式成功、
// 流式 finish、以及**任何一条 panic 路径**。前五条都在正常代码里，
// 第六条在整包 0 处 `recover()` 的现实下**没有任何东西接管**：
// 一次 panic 就会让该实例的在途计数永久 +1，而它的后果是
// "这个完全健康的实例被调度器与准入门无理由跳过"（在途数永远偏高）。
//
// 凭据让登记与释放**配对且幂等**：正常路径调 done() 标记已收尾，
// 最外层的 panic 兜底再调 release()，已经收尾过就什么都不做。
type inflightTicket struct {
	inst              *registry.Instance
	probe             *registry.InferenceProbe
	outlierFirstToken *registry.OutlierFirstToken
	outlierLatency    bool
	outlierMedium     bool
	done              bool
}

func (t *inflightTicket) finishOutlierFirstToken() {
	if t != nil {
		t.outlierFirstToken.Finish()
		t.outlierFirstToken = nil
	}
}

func (t *inflightTicket) finishProbe(cfg registry.BreakerConfig, ttft float64, failed bool) {
	if t != nil {
		t.probe.Finish(cfg, ttft, failed)
		t.probe = nil
	}
}

func (t *inflightTicket) cancelProbe() {
	if t != nil {
		t.probe.Cancel()
		t.probe = nil
	}
}

// start 在实例上登记一次在途请求（幂等：同一次请求只登记一次）。
func (t *inflightTicket) start(inst *registry.Instance) {
	if t == nil || inst == nil {
		return
	}
	inst.OnRequestStart()
	t.inst = inst
	t.done = false
	t.outlierLatency = false
	t.outlierMedium = false
}

// done 标记"这次登记已被正常路径释放"。
func (t *inflightTicket) doneMark() {
	if t == nil {
		return
	}
	t.cancelProbe()
	t.finishOutlierFirstToken()
	t.done = true
}

// release 是 panic 兜底：还没正常收尾时把槽位还回去（幂等）。
//
// 用 OnRequestEndCanceled 而不是 OnRequestEnd：panic 不是后端的错，
// 不能投熔断票、也不能污染错误率——与"客户端取消记 499"是同一条理由。
func (t *inflightTicket) release() {
	if t == nil || t.done || t.inst == nil {
		return
	}
	t.inst.OnRequestEndCanceled()
	t.doneMark()
}

// candidatesFor 取出某模型的候选实例。
func (s *Server) candidatesFor(model string) []routing.Candidate {
	m := s.cands.Load()
	if m == nil {
		return nil
	}
	return (*m)[model]
}

// classifyUpstreamError 把底层网络错误映射为可读的上游错误。
func (s *Server) classifyUpstreamError(endpoint string, err error) *APIError {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errFirstChunkTimeout) {
		return &APIError{
			Message: "后端推理服务响应超时: " + endpoint,
			Type:    ErrTypeTimeout,
			Code:    "upstream_timeout",
		}
	}
	if errors.Is(err, context.Canceled) {
		return &APIError{
			Message: "请求已被取消。",
			Type:    ErrTypeAPI,
			Code:    "request_canceled",
		}
	}
	return ErrUpstreamUnreachable(endpoint, err.Error())
}

// rewriteModel 只替换 JSON 顶层的 model 字段，其余字节保持不变。
//
// 采用 map 解码后重编码会丢失字段顺序、整数精度（大整数会变浮点）和
// 未知字段，因此这里改用 json.RawMessage 逐字段搬运。
func rewriteModel(body []byte, backendModel string) ([]byte, error) {
	// 对外名与后端名相同时，整段重编码只是把同一份大请求体再解析再序列化一遍。
	// 字节原样返回与“改写后的 model 仍是这个名字”语义相同，且不会碰到 messages。
	if current, ok := topLevelJSONString(body, "model"); ok && current == backendModel {
		return body, nil
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(backendModel)
	if err != nil {
		return nil, err
	}
	raw["model"] = encoded
	return json.Marshal(raw)
}
