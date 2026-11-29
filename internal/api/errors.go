// Package api 实现 OpenAI 兼容的接入层。
//
// P0 目标（对应验收 FR-01/FR-02）：
//   - 提供 POST /v1/chat/completions，兼容主流 OpenAI SDK；
//   - 支持 stream=true / false 两种模式，流式为逐字节透传；
//   - 鉴权失败返回 401，限流返回 429，参数错误返回 400，且错误体符合 OpenAI 格式；
//   - 每个请求生成 request_id，贯穿日志与响应头。
package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"maas-smart-gateway/internal/budget"
)

// OpenAI 兼容错误类型常量。
const (
	ErrTypeInvalidRequest = "invalid_request_error"
	ErrTypeAuthentication = "authentication_error"
	ErrTypePermission     = "permission_error"
	ErrTypeNotFound       = "not_found_error"
	// ErrTypeRateLimit 表示触发了限流（针对某个客户端的配额）。
	ErrTypeRateLimit = "rate_limit_error"
	// ErrTypeOverloaded 表示服务整体过载（后端容量不足），与"某个客户端超额"不同。
	//
	// 单独设一个类型而不是复用 ErrTypeRateLimit：两者的处置方式不同——
	// 限流要调客户端的配额，过载要扩容或降载。混在一起会让容量告警失去意义。
	ErrTypeOverloaded = "overloaded_error"
	ErrTypeAPI        = "api_error"
	ErrTypeUpstream   = "upstream_error"
	ErrTypeTimeout    = "timeout_error"
)

// APIError 是符合 OpenAI 错误格式的响应体。
type APIError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Param   string `json:"param,omitempty"`
	Code    string `json:"code,omitempty"`
}

// ErrorResponse 是 OpenAI 约定的错误外壳 {"error": {...}}。
type ErrorResponse struct {
	Error APIError `json:"error"`
}

// HTTPStatus 把错误类型映射为 HTTP 状态码。
func (e *APIError) HTTPStatus() int {
	switch e.Code {
	case "request_too_large":
		return http.StatusRequestEntityTooLarge
	case "unsupported_media_type":
		return http.StatusUnsupportedMediaType
	case "read_body_timeout":
		return http.StatusRequestTimeout
	}
	switch e.Type {
	case ErrTypeInvalidRequest:
		return http.StatusBadRequest
	case ErrTypeAuthentication:
		return http.StatusUnauthorized
	case ErrTypePermission:
		return http.StatusForbidden
	case ErrTypeNotFound:
		return http.StatusNotFound
	case ErrTypeRateLimit, budget.DailyExceeded, budget.TPMExceeded:
		return http.StatusTooManyRequests
	case ErrTypeOverloaded:
		// 503 而不是 429：429 表达"你请求太多了"，503 表达"我这个服务现在撑不住"。
		// 后端并发打满属于后者。
		return http.StatusServiceUnavailable
	case ErrTypeTimeout:
		return http.StatusGatewayTimeout
	case ErrTypeUpstream:
		return http.StatusBadGateway
	default:
		return http.StatusInternalServerError
	}
}

// WriteError 写出 OpenAI 兼容的错误响应。
// 注意：调用方必须保证在此之前没有写过响应体，否则会污染流式输出。
func WriteError(w http.ResponseWriter, err *APIError) {
	status := err.HTTPStatus()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	writeJSON(w, ErrorResponse{Error: *err})
}

// writeJSON 输出 JSON，并关闭 HTML 转义。
//
// 标准库 json.Encoder 默认会把中文转义成 \uXXXX。虽然合法，但评审通过 curl
// 查看错误信息时几乎不可读。关闭转义后中文原样输出，仍不影响任何标准 SDK。
func writeJSON(w io.Writer, v any) {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

// 常用错误构造器，避免各处手写字符串导致口径不一致。

// ErrMissingAPIKey 表示请求未携带 API Key。
func ErrMissingAPIKey() *APIError {
	return &APIError{
		Message: "缺少 API Key。请在 Authorization: Bearer <key> 或 api-key 头中提供。",
		Type:    ErrTypeAuthentication,
		Code:    "missing_api_key",
	}
}

// ErrInvalidAPIKey 表示 API Key 校验失败。
func ErrInvalidAPIKey() *APIError {
	return &APIError{
		Message: "API Key 无效。",
		Type:    ErrTypeAuthentication,
		Code:    "invalid_api_key",
	}
}

// ErrModelNotFound 表示请求的模型未在网关注册。
func ErrModelNotFound(model string) *APIError {
	return &APIError{
		Message: "模型 " + model + " 不存在。请检查网关配置中的 models 列表。",
		Type:    ErrTypeNotFound,
		Param:   "model",
		Code:    "model_not_found",
	}
}

func ErrContextLengthExceeded(model string) *APIError {
	return &APIError{
		Message: "请求超过模型 " + model + " 的上下文长度硬上限。",
		Type:    ErrTypeInvalidRequest,
		Param:   "messages",
		Code:    "context_length_exceeded",
	}
}

// ErrNoAvailableBackend 表示该模型当前没有任何可用实例。
// 这是"快速失败"路径：宁可明确报错，也不要让请求无限排队。
func ErrNoAvailableBackend(model string) *APIError {
	return &APIError{
		Message: "模型 " + model + " 当前没有可用后端实例（全部不健康或已熔断）。",
		Type:    ErrTypeUpstream,
		Code:    "no_available_backend",
	}
}

// ErrBackendOverloaded 表示所有实例都健康，但并发都已达到上限。
//
// 与 ErrNoAvailableBackend 的区别不是措辞问题，而是**语义与处置**：
//
//	后端故障 → 502：调用方重试也没用，需要人工介入
//	后端过载 → 503 + Retry-After：调用方退避重试即可成功
//
// 把过载报成 502 会误导两件事：客户端以为服务坏了而放弃重试，
// 运维以为后端起不来而去查一个根本没坏的实例。
// 实测踩过这个坑：50 req/s、缓存关闭时两个实例各自达到并发上限，
// 网关返回 502「没有可用后端实例」，而两个后端当时的健康状态完全正常。
func ErrBackendOverloaded(model string) *APIError {
	return &APIError{
		Message: "模型 " + model + " 的所有后端实例并发已达上限，请退避后重试。",
		Type:    ErrTypeOverloaded,
		Code:    "backend_overloaded",
	}
}

// ErrGatewayConcurrency reports saturation of the global gateway slots.
func ErrGatewayConcurrency() *APIError {
	return &APIError{
		Message: "网关并发已达上限，请稍后重试。",
		Type:    ErrTypeRateLimit,
		Code:    "rate_limit_exceeded",
	}
}

// ErrGatewayQueueFull 表示网关的等待队列已满，请求连排队的位置都没有。
//
// 语义是**限流**（429）：不是后端坏了、也不是后端满了，而是"来得太快，
// 网关侧连暂存的位置都不够"。客户端退避后重试即可恢复，与 M10 的
// 租户限流属于同一族处置方式。
//
// `code` 刻意**复用既有的 `rate_limit_exceeded`**，不新增取值：
// 错误码 `code` 的取值集合是 M11 的对外契约（`tests/contract_openai_sdk.py`
// 与下游脚本依赖它），新增取值会让"未知 code"变成下游的一个分支。
// 区分"租户限流"与"队列满"靠的是 message 与访问日志的 `queue_reject` 字段。
func ErrGatewayQueueFull(model string) *APIError {
	return &APIError{
		Message: "模型 " + model + " 的网关请求队列已满，请稍后重试。",
		Type:    ErrTypeRateLimit,
		Code:    "rate_limit_exceeded",
	}
}

// ErrQueueWaitTimeout 表示请求已经在网关队列里排过队，但等待超过上限
// 仍未获得派发机会。
//
// 语义是**过载**（503）：与 429 的区别不是措辞，而是**已经发生了什么**——
//
//	429 请求根本没进队列（网关侧的等待位不够）
//	503 请求排了队、后端确实腾不出容量
//
// 两者的处置方式不同：429 要调客户端的发送速率，503 要扩容或降载。
// 合并成一个状态码会让容量告警失去意义（与 ErrNoAvailableBackend /
// ErrBackendOverloaded 必须分开是同一条理由）。
//
// `code` 同样**复用既有的 `backend_overloaded`**，理由见上。
func ErrQueueWaitTimeout(model string, waited time.Duration) *APIError {
	return &APIError{
		Message: fmt.Sprintf(
			"模型 %s 的后端实例在 %.1f 秒的网关排队等待内仍未腾出容量，请退避后重试。",
			model, waited.Seconds()),
		Type: ErrTypeOverloaded,
		Code: "backend_overloaded",
	}
}

// ErrAdminDisabled 表示未配置管理密钥，管理接口被关闭。
//
// 刻意给出"怎么配"而不是笼统的 403：默认关闭的接口若只说"禁止访问"，
// 运维会以为是自己密钥错了，从而花时间排查一个配置缺失问题。
func ErrAdminDisabled() *APIError {
	return &APIError{
		Message: "管理接口未启用：请在 auth.admin_api_keys 中配置独立的管理密钥；" +
			"若确需用业务密钥调用（仅限演示），显式设置 auth.allow_admin_with_api_key: true。",
		Type: ErrTypePermission,
		Code: "admin_not_configured",
	}
}

// ErrAdminForbidden 表示调用者使用的不是管理密钥。
func ErrAdminForbidden() *APIError {
	return &APIError{
		Message: "该密钥无权调用管理接口。管理接口（/admin/*）能修改模型拓扑，" +
			"因此要求 auth.admin_api_keys 中的专用密钥，不接受业务密钥。",
		Type: ErrTypePermission,
		Code: "admin_forbidden",
	}
}

// ErrBadJSON 表示请求体不是合法 JSON。
func ErrBadJSON(detail string) *APIError {
	return &APIError{
		Message: "请求体不是合法的 JSON: " + detail,
		Type:    ErrTypeInvalidRequest,
		Code:    "invalid_json",
	}
}

// ErrMissingParam 表示缺少必填参数。
func ErrMissingParam(param string) *APIError {
	return &APIError{
		Message: "缺少必填参数: " + param,
		Type:    ErrTypeInvalidRequest,
		Param:   param,
		Code:    "missing_required_parameter",
	}
}

// ErrUnsupportedParam 表示参数取值不受支持。
func ErrUnsupportedParam(param, detail string) *APIError {
	return &APIError{
		Message: detail,
		Type:    ErrTypeInvalidRequest,
		Param:   param,
		Code:    "unsupported_value",
	}
}

// ErrBodyTooLarge 表示请求体超限。
func ErrBodyTooLarge(limit int64) *APIError {
	return &APIError{
		Message: "请求体超过网关允许的上限。",
		Type:    ErrTypeInvalidRequest,
		Code:    "request_too_large",
	}
}

// ErrUpstreamFailed 表示后端推理服务返回了失败状态。
func ErrUpstreamFailed(status int, detail string) *APIError {
	return &APIError{
		Message: "后端推理服务返回错误（HTTP " + strconv.Itoa(status) + "）: " + detail,
		Type:    ErrTypeUpstream,
		Code:    "upstream_error",
	}
}

// ErrUpstreamUnreachable 表示无法连接后端推理服务。
func ErrUpstreamUnreachable(endpoint string, detail string) *APIError {
	return &APIError{
		Message: "无法连接后端推理服务 " + endpoint + ": " + detail,
		Type:    ErrTypeUpstream,
		Code:    "upstream_unreachable",
	}
}

// ErrGatewayInternal 表示网关内部错误。
func ErrGatewayInternal(detail string) *APIError {
	return &APIError{
		Message: "网关内部错误: " + detail,
		Type:    ErrTypeAPI,
		Code:    "internal_error",
	}
}
