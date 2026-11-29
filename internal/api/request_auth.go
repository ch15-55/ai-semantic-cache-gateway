// 模块边界声明
// 职责 请求与运维鉴权及错误响应。
// 接口文档 docs/interfaces/api.md

package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"math"
	"net/http"
	"strconv"
	"strings"
)

// ---------------------------------------------------------------- 内部工具

type apiKeyHashes [][sha256.Size]byte

func hashAPIKeys(keys map[string]struct{}) apiKeyHashes {
	digests := make(apiKeyHashes, 0, len(keys))
	for key := range keys {
		digests = append(digests, sha256.Sum256([]byte(key)))
	}
	return digests
}

func (keys apiKeyHashes) accepts(key string) bool {
	digest := sha256.Sum256([]byte(key))
	matched := 0
	for _, allowed := range keys {
		matched |= subtle.ConstantTimeCompare(allowed[:], digest[:])
	}
	return matched == 1
}

// authorize 校验 API Key，支持 Authorization: Bearer 与 api-key 两种头。
func (s *Server) authorize(r *http.Request) *APIError {
	if len(s.keys) == 0 && s.anonOK {
		return nil
	}
	key := extractAPIKey(r)
	if key == "" {
		return ErrMissingAPIKey()
	}
	if !s.keys.accepts(key) {
		return ErrInvalidAPIKey()
	}
	return nil
}

// authorizeLimited admits only authenticated tenants. Acquire rolls back rejected requests.
func (s *Server) authorizeLimited(w http.ResponseWriter, r *http.Request, fields map[string]any) (func(), *APIError) {
	if err := s.authorize(r); err != nil {
		return nil, err
	}
	if s.limiter == nil || !s.limiter.Enabled() {
		return nil, nil
	}
	tenant := s.principalFromRequest(r).TenantID
	fields["tenant"] = tenant
	verdict := s.limiter.Acquire(tenant)
	if verdict.Allowed {
		return func() { s.limiter.Release(tenant) }, nil
	}
	if s.metrics != nil {
		s.metrics.RecordRateLimited(tenant, verdict.Dimension)
	}
	retryAfter := max(1, int(math.Ceil(verdict.RetryAfter.Seconds())))
	w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
	fields["rate_limit_dimension"] = verdict.Dimension
	return nil, &APIError{
		Message: "请求超出配额（维度: " + verdict.Dimension + "，限额: " +
			strconv.Itoa(verdict.Limit) + "）。请稍后重试。",
		Type: ErrTypeRateLimit,
		Code: "rate_limit_exceeded",
	}
}

// authorizeAdmin 校验管理接口（/admin/*）的调用者。
//
// 与 authorize 的关键区别：管理接口能改路由拓扑（摘除模型、热加载后端地址），
// 因此**不能**与业务接口共用同一份密钥白名单——否则任何能调推理接口的业务方
// 都能改拓扑，这是权限提升而不只是便利性问题。
//
// 校验顺序：
//  1. 配了 admin_api_keys → 只认这些密钥（业务密钥即使有效也被拒）。
//  2. 没配 admin_api_keys 且 AllowAdminWithAPIKey=true → 回落到业务密钥，
//     用于演示环境；这是**显式**打开的行为，不是默认。
//  3. 都没配 → 403 并说明怎么配，而不是默默放行。
func (s *Server) authorizeAdmin(r *http.Request) *APIError {
	if len(s.adminKeys) == 0 {
		if s.allowAdminWithAPIKey && len(s.keys) > 0 {
			return s.authorize(r)
		}
		return ErrAdminDisabled()
	}
	key := extractAPIKey(r)
	if key == "" {
		return ErrMissingAPIKey()
	}
	if !s.adminKeys.accepts(key) {
		return ErrAdminForbidden()
	}
	return nil
}

// extractAPIKey 从请求头中提取密钥。
func extractAPIKey(r *http.Request) string {
	if h := r.Header.Get("Authorization"); h != "" {
		if len(h) > 7 && strings.EqualFold(h[:7], "Bearer ") {
			return strings.TrimSpace(h[7:])
		}
		return strings.TrimSpace(h)
	}
	if h := r.Header.Get("api-key"); h != "" {
		return strings.TrimSpace(h)
	}
	if h := r.Header.Get("x-api-key"); h != "" {
		return strings.TrimSpace(h)
	}
	return ""
}

// writeErr 写出错误响应。
func (s *Server) writeErr(w http.ResponseWriter, requestID string, err *APIError) {
	w.Header().Set("X-Request-Id", requestID)
	WriteError(w, err)
}
