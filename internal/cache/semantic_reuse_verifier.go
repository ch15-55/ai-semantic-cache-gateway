// --- 模块边界声明 ---
// 模块: M8 多级缓存 (internal/cache/)
// 职责: 缓存答案的语义复用复核器——把「当前用户问题 / 候选缓存的原问题 /
//       候选缓存的完整答案」三项完整文本交给模型复核，只产出
//       Equivalent / Different / Unknown 三种**意见**。
// 允许修改: internal/cache/semantic_reuse_verifier.go、
//           internal/cache/semantic_reuse_verifier_http.go、
//           internal/cache/semantic_reuse_verifier_test.go。
// 禁止修改: 本组件**不放行缓存**——它不返回答案、不参与命中判定、不持有任何缓存
//           条目；租户、版本、上下文等安全检查仍由原系统负责，本组件不得绕过；
//           不得接入生产缓存放行路径；不得记录密钥、完整问题、答案、原始模型响应
//           或敏感 URL；不得读取环境变量；不得提供默认公网地址；不得自动重试或重定向。
// 接口文档: docs/interfaces/cache.md（本组件尚未接入生产，接入时须同步「对外接口」
//           与「变更记录」）。
// ---

package cache

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// semanticReuseDecision 是复核器给出的三种意见。
//
// 零值是 Unknown：任何无法确定、组件关闭或调用异常的情形都必须落在 Unknown 上，
// 不得因为结构体未初始化或错误路径漏赋值而意外产出 Equivalent。
type semanticReuseDecision int

const (
	// semanticReuseUnknown 表示无法确定、组件关闭或调用异常。它是零值，也是
	// 失败路径上唯一允许出现的意见。
	semanticReuseUnknown semanticReuseDecision = iota
	// semanticReuseEquivalent 表示两个问题在完整任务上等价，且候选缓存答案
	// 完整满足当前请求。
	semanticReuseEquivalent
	// semanticReuseDifferent 表示存在明确的不兼容。
	semanticReuseDifferent
)

// String 返回复核意见的稳定文本形式。
func (d semanticReuseDecision) String() string {
	switch d {
	case semanticReuseEquivalent:
		return "equivalent"
	case semanticReuseDifferent:
		return "different"
	default:
		return "unknown"
	}
}

// semanticReuseVerifierOptions 是复核器的构造参数。
//
// 六个字段全部由调用方注入：组件不读取环境变量，也不提供任何默认公网地址。
// Endpoint 必须是完整请求 URL（协议 + 主机 + 路径），组件不会猜测或拼接路径。
type semanticReuseVerifierOptions struct {
	// Enabled 为总开关。默认 false：关闭时复核意见恒为 Unknown，且不产生任何网络请求。
	Enabled bool
	// Endpoint 是 OpenAI-compatible chat-completions 的完整请求 URL，不允许 URL 内嵌凭据。
	Endpoint string
	// Model 是复核使用的模型名。
	Model string
	// APIKey 可选。为空时不发送 Authorization 头（本地模型网关常见）。
	APIKey string
	// Timeout 是单次复核调用的超时上限，必须为正。
	Timeout time.Duration
	// MaxResponseBytes 是单次复核响应的字节上限。0 表示使用组件默认上限；
	// 负数非法（构造后视为未配置）。
	MaxResponseBytes int64
}

// semanticReuseReview 是复核器的三项完整文本输入。
type semanticReuseReview struct {
	// CurrentQuestion 是当前用户问题的完整文本。
	CurrentQuestion string
	// CachedQuestion 是候选缓存的原问题全文。
	CachedQuestion string
	// CachedAnswer 是候选缓存的完整答案全文。
	CachedAnswer string
}

// semanticReuseVerifier 是一次复核调用的执行体。
//
// 它只在构造后被并发读取，自身无状态；HTTP 客户端在构造时建好并复用连接。
type semanticReuseVerifier struct {
	options semanticReuseVerifierOptions
	client  *http.Client
	limit   int64
	ready   bool
}

// newSemanticReuseVerifier 按注入参数建立复核器。
//
// 组件默认关闭。关闭，或缺少必要配置（Endpoint/Model/Timeout/响应上限非法）时，
// 构造出的复核器处于未就绪状态：复核意见恒为 Unknown，且网络请求数必须为 0。
func newSemanticReuseVerifier(options semanticReuseVerifierOptions) *semanticReuseVerifier {
	verifier := &semanticReuseVerifier{options: options}
	if !options.Enabled {
		return verifier
	}
	limit, err := semanticReuseResponseLimit(options.MaxResponseBytes)
	if err != nil {
		return verifier
	}
	if !semanticReuseEndpointValid(options.Endpoint) || options.Model == "" || options.Timeout <= 0 {
		return verifier
	}
	verifier.limit = limit
	verifier.client = &http.Client{
		Timeout: options.Timeout,
		Transport: &http.Transport{
			// 不启用环境代理：本组件不读取任何环境变量，避免代理把内网模型请求
			// 转发到外部，也让组件的出站目标完全由 Endpoint 决定。
			Proxy:               nil,
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     90 * time.Second,
		},
		// 不自动重定向：3xx 按非成功响应处理，避免把问题、答案或密钥发到
		// 未配置的目标地址。
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	verifier.ready = true
	return verifier
}

// Review 给出复核意见。
//
// 返回值恒为三选一：Equivalent / Different / Unknown。任何异常——组件关闭、
// 配置缺失、取消、超时、网络错误、非成功状态、响应或判定文本不合法——都返回
// Unknown，绝不返回 Equivalent。
//
// 重要：Equivalent 只是模型的复核意见，**不是**允许返回缓存的凭证。租户、版本、
// 上下文等安全检查仍由原系统负责，本组件不参与、也不绕过这些检查。
func (v *semanticReuseVerifier) Review(ctx context.Context, review semanticReuseReview) (semanticReuseDecision, error) {
	decision, err := v.review(ctx, review)
	if err != nil {
		return semanticReuseUnknown, err
	}
	return decision, nil
}

// review 是 Review 的内部实现，额外把失败原因交回调用方（仅用于可观测性，
// 失败时意见仍然是 Unknown）。
func (v *semanticReuseVerifier) review(ctx context.Context, review semanticReuseReview) (semanticReuseDecision, error) {
	if v == nil || !v.ready || v.client == nil {
		return semanticReuseUnknown, errors.New("semantic reuse verifier is disabled or not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		// 统一成安全错误：取消/超时身份保留，但错误链不再携带原始 cause。
		return semanticReuseUnknown, semanticReuseSafeErrorFor(err, semanticReuseErrorFailed)
	}
	// 缺任何一项文本都无法复核：空问题没有任务可判，空答案不满足任何请求。
	// 这里不发请求，直接退回 Unknown。
	if strings.TrimSpace(review.CurrentQuestion) == "" ||
		strings.TrimSpace(review.CachedQuestion) == "" ||
		strings.TrimSpace(review.CachedAnswer) == "" {
		return semanticReuseUnknown, errors.New("semantic reuse review input is incomplete")
	}
	decision, err := v.request(ctx, review)
	if err != nil {
		return semanticReuseUnknown, err
	}
	return decision, nil
}

// close 释放空闲连接。复核器不做后台工作，调用它只是为了让测试和装配可以
// 及时收回连接。
func (v *semanticReuseVerifier) close() {
	if v != nil && v.client != nil {
		v.client.CloseIdleConnections()
	}
}

// semanticReuseEndpointValid 要求 Endpoint 是完整的 http/https 请求 URL。
// 组件不做任何路径猜测或拼接。
func semanticReuseEndpointValid(endpoint string) bool {
	parsed, err := url.Parse(endpoint)
	if err != nil {
		return false
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return false
	}
	// URL userinfo 会让 net/http 在 APIKey 为空时隐式发送 Basic Authorization。
	// 认证只接受显式 APIKey，避免配置绕过无 Authorization 的约定。
	return parsed.Hostname() != "" && parsed.User == nil
}
