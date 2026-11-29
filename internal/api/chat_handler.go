// 模块边界声明
// 职责 HTTP 请求校验、鉴权、限流与聊天流水线入口。
// 接口文档 docs/interfaces/api.md

package api

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
)

type chatIngress struct {
	w         http.ResponseWriter
	r         *http.Request
	req       chatRequest
	body      []byte
	cfg       *config.Config
	modelCfg  *config.ModelConfig
	mode      config.GatewayMode
	fields    map[string]any
	start     time.Time
	requestID string
	guard     *inflightTicket
	cascade   *cascadeRequest
}

// handleChatCompletions 是核心转发入口。
func (s *Server) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	s.handleChat(w, r, nil)
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request, output *protocolWriter) {
	protocol := protocolOpenAIChat
	if output != nil {
		protocol = output.protocol
	}
	s.flow.offered.Add(1)
	start := time.Now()
	requestID := newRequestID()

	fields := map[string]any{
		"request_id": requestID,
		"path":       r.URL.Path,
		"client_ip":  clientIP(r),
		"protocol":   string(protocol),
	}
	cfg, pii, toolPolicy := s.inferenceConfig()
	readDeadline := inferenceBodyDeadline(w, cfg.Server.ReadBodyTimeoutMS)
	var slo *sloObservation
	if cfg.Routing.Queue.SLO.Enabled {
		slo = newSLOObservation(cfg.Routing.Queue.SLO, r.Header, start)
		fields[sloObservationField] = slo
	}
	if raw := r.Header.Get("X-Client-Ready-Unix-Nano"); raw != "" {
		if ns, err := strconv.ParseInt(raw, 10, 64); err == nil && ns > 0 {
			fields["ingress_ms"] = float64(start.Sub(time.Unix(0, ns)).Microseconds()) / 1000
		}
	}
	if raw := r.Header.Get("X-Trace-Index"); raw != "" {
		if traceIndex, err := strconv.Atoi(raw); err == nil && traceIndex >= 0 {
			fields["trace_index"] = traceIndex
		}
	}

	// 分段归因时间线：只打**事件时刻**，相减统一在请求结束时做。
	//
	// 挂在 fields 上而不是层层传参，是因为请求路径上已经有十几处在传递
	// fields；再加一个参数会让每一次函数签名变更都变成破坏性改动。
	// 该键在 logAccess 里被取出并删除，不会进入访问日志。
	//
	// observeIngressTiming 负责写「连接侧」的入口窗口字段
	// （active→handler、accept→active 以及 Accept 侧字段）。
	// 它内部对「没有安装连接 hooks」是空操作，因此单独打开
	// Accept 前观测（latency_phases 关闭）时也能拿到那组字段。
	if s.phaseStats != nil || s.acceptTiming != nil {
		observeIngressTiming(r, start, fields)
	}
	if s.phaseStats != nil {
		fields[phaseTimelineField] = newPhaseTimeline(start)
		fields[scalarObservationField] = &scalarObservation{origin: start}
		fields["handler_enter_unix_ns"] = start.UnixNano()
	}
	if s.reg.CapacityObserverEnabled() {
		observation := scalarObservationOf(fields)
		if observation == nil {
			observation = &scalarObservation{origin: start}
			fields[scalarObservationField] = observation
		}
		observation.capacityEnabled = true
	}

	if r.Method != http.MethodPost {
		fields["status"] = http.StatusMethodNotAllowed
		s.writeErr(w, requestID, &APIError{
			Message: "仅支持 POST 方法。",
			Type:    ErrTypeInvalidRequest,
			Code:    "method_not_allowed",
		})
		s.logAccess(fields, start)
		return
	}

	releaseLimit, err := s.authorizeLimited(w, r, fields)
	if err != nil {
		fields["status"] = err.HTTPStatus()
		s.writeErr(w, requestID, err)
		s.logAccess(fields, start)
		return
	}

	if releaseLimit != nil {
		defer releaseLimit()
	}

	// 鉴权与限流段结束。
	phaseTimelineOf(fields).markAuthDone(time.Now())

	s.requests.Add(1)
	if s.metrics != nil {
		// 在途计数必须在整个请求处理期间保持，因此用 defer 递减。
		// 它是判断"网关自身是否成为瓶颈"的关键指标。
		s.metrics.InflightRequests.Inc()
		defer s.metrics.InflightRequests.Dec()
	}

	// ---------- panic 兜底 ----------
	//
	// 这是整个 M11 里**唯一**的 recover()。它存在的理由有两条，都与
	// 「一次 panic 不能被记成一次正常的失败」有关：
	//
	//  1. **在途槽位**：`inst.OnRequestStart()` 之后若发生 panic，没有任何
	//     配对释放 ⇒ 该实例的在途计数永久 +1。后果不是"这一次请求错了"，
	//     而是"这个健康的实例从此被调度器与准入门无理由跳过"——
	//     一处 panic 污染的是全局选点。凭据的 release 修的是这一条。
	//  2. **可观测量**：不 recover 时 panic 会一路冒到 net/http 的
	//     connection handler，客户端收到一个没有正文的断连，而在指标上
	//     这次请求既不计失败也不计成功——错误率因此系统性偏低，
	//     而"监控偏低比偏高更危险"（它会掩盖真实故障）。
	//
	// 注意它**不吞掉 panic 的语义**：记录一条 error 级日志 + 计一次 500，
	// 不重新抛出（重新抛出会让连接被直接断开，客户端拿不到任何响应）。
	if slo != nil {
		w = wrapSLOResponse(w, slo)
	}
	w, responseState := trackResponseCommit(w)
	guard := &inflightTicket{}
	defer func() {
		rec := recover()
		if rec == nil {
			return
		}
		guard.release()
		fields["status"] = http.StatusInternalServerError
		// A panic value may contain a prompt or credential from a dependency.
		fields["error"] = "request handler panic"
		fields["panic_type"] = fmt.Sprintf("%T", rec)
		fields["terminal"] = "panic"
		if !responseState.committed {
			s.writeErr(w, requestID, ErrGatewayInternal("request handler failed"))
		}
		if s.metrics != nil {
			// 走**标准的终止计数**：panic 在指标上必须表现为一次 500，
			// 否则错误率会系统性偏低。不用任何"专用计数器"——
			// 专用计数器会让它从 requests_total{status="500"} 里消失，
			// 而错误率正是告警读的那一条。
			s.recordRequestMetrics(fields, start)
		}
		s.logAccess(fields, start)
	}()

	body, bodyErr := readInferenceBody(w, r, s.maxRequestBody(), readDeadline)
	if bodyErr != nil {
		fields["status"] = bodyErr.HTTPStatus()
		s.writeErr(w, requestID, bodyErr)
		s.logAccess(fields, start)
		return
	}
	bodyBytes := len(body)
	if output != nil {
		translated, stream, decodeErr := decodeProtocolRequest(protocol, body)
		output.requestStream = stream
		fields["stream"] = stream
		if decodeErr != nil {
			fields["status"] = http.StatusBadRequest
			s.writeErr(w, requestID, ErrBadJSON(decodeErr.Error()))
			s.logAccess(fields, start)
			return
		}
		body = translated
	}
	var req chatRequest
	if err := decodeChatRequest(body, output == nil, &req); err != nil {
		fields["status"] = http.StatusBadRequest
		s.writeErr(w, requestID, ErrBadJSON(err.Error()))
		s.logAccess(fields, start)
		return
	}
	if s.cache.TagsEnabled() {
		var tagErr error
		body, req.cacheTags, tagErr = s.readCacheTags(r, body)
		if tagErr != nil {
			fields["cache_tags_reason"] = tagErr.Error()
			if cfg.Cache.Tags.InvalidPolicy != "ignore" {
				fields["status"] = http.StatusBadRequest
				s.writeErr(w, requestID, invalidCacheTagRequest(tagErr.Error()))
				s.logAccess(fields, start)
				return
			}
			req.invalidCacheTags = true
		}
	}
	if (s.cache != nil && s.cache.Enabled()) || s.affinity != nil {
		defer forgetNormalizedMessages(body)
	}
	fields["stream"] = req.Stream
	req.stripReplayReasoning = cfg.Cache.ReasoningStripOnReplay || omitReplayReasoning(r)

	if req.Model == "" {
		fields["status"] = http.StatusBadRequest
		s.writeErr(w, requestID, ErrMissingParam("model"))
		s.logAccess(fields, start)
		return
	}

	// 读体与解析段结束。
	parsedAt := time.Now()
	phaseTimelineOf(fields).markParseDone(parsedAt)
	fields["gateway_parse_done_elapsed_ms"] = parsedAt.Sub(start).Seconds() * 1000
	if !nonemptyMessageArray(req.Messages) {
		fields["status"] = http.StatusBadRequest
		s.writeErr(w, requestID, ErrMissingParam("messages"))
		s.logAccess(fields, start)
		return
	}

	if param := invalidInferenceTokenLimit(req); param != "" {
		fields["status"] = http.StatusBadRequest
		s.writeErr(w, requestID, &APIError{Message: param + " must be a positive integer", Type: ErrTypeInvalidRequest,
			Code: "invalid_parameter", Param: param})
		s.logAccess(fields, start)
		return
	}
	modelCfg, ok := cfg.Model(req.Model)
	cascadeRule := cfg.Routing.Cascade.Rule(req.Model)
	if !ok && cascadeRule == nil {
		fields["status"] = http.StatusNotFound
		s.writeErr(w, requestID, ErrModelNotFound(req.Model))
		s.logAccess(fields, start)
		return
	}
	// Unrecognized model names are client-controlled and must never create
	// persistent Prometheus label series (including rejected requests).
	fields["model"] = req.Model
	req.pii, req.toolPolicy = pii, toolPolicy
	if cfg.Budget.Enabled {
		req.billing = s.newRequestBudget(cfg, req, body, r)
		fields["tenant"] = req.billing.tenant
		if s.rejectBudget(w, fields, requestID, start, req.billing, s.budget.Check(req.billing.tenant)) {
			return
		}
		defer req.billing.cancel()
	}
	mode := s.gatewayMode()
	if mode != "" {
		fields["gateway_mode"] = string(mode)
	}
	if s.globalSlots != nil {
		select {
		case s.globalSlots <- struct{}{}:
			defer func() { <-s.globalSlots }()
		default:
			fields["status"] = http.StatusTooManyRequests
			fields["rate_limit_dimension"] = "gateway_concurrency"
			w.Header().Set("Retry-After", "1")
			s.writeErr(w, requestID, ErrGatewayConcurrency())
			s.logAccess(fields, start)
			return
		}
	}
	if s.metrics != nil {
		s.metrics.RequestBodyBytes.WithLabelValues(req.Model).Observe(float64(bodyBytes))
	}

	// 把 request_id 注入 context：既用于上游透传，也用于后续链路追踪。
	ctx := backend.WithRequestID(r.Context(), requestID)
	workCtx := r.Context()

	// 响应头回传 request_id，便于客户端与评审复现定位。
	w.Header().Set("X-Request-Id", requestID)

	call := chatIngress{
		w: w, r: r, req: req, body: body, cfg: cfg, modelCfg: modelCfg, mode: mode,
		fields: fields, start: start, requestID: requestID, guard: guard,
	}
	initCascade(&call, cascadeRule)
	s.handleChatCache(call, ctx, workCtx)
}

// newRequestID 生成一个按时间有序、进程内唯一的请求 ID。
// 格式：req_<39位毫秒时间戳>_<进程内自增序号>_<4字节随机数>
func newRequestID() string {
	n := atomic.AddUint64(&requestCounter, 1)
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		// 随机源不可用时退化为时间纳秒，仍然保持唯一性可达。
		return "req_" + strconv.FormatInt(time.Now().UnixMilli(), 10) + "_" +
			strconv.FormatUint(n, 10) + "_" + strconv.FormatInt(time.Now().UnixNano()&0xffff, 16)
	}
	return "req_" + strconv.FormatInt(time.Now().UnixMilli(), 10) + "_" +
		strconv.FormatUint(n, 10) + "_" + hex.EncodeToString(b[:])
}
