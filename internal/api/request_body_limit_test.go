package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestMaxRequestBodyValue 覆盖上限取值的三条路径：
// 未配置回落 8 MiB、配置生效、以及换入新配置快照后立即生效（/admin/reload 语义）。
func TestMaxRequestBodyValue(t *testing.T) {
	unconfigured := testServer(testConfig())
	if got := unconfigured.maxRequestBody(); got != defaultMaxRequestBody {
		t.Fatalf("未配置时应回落 %d，实际 %d", int64(defaultMaxRequestBody), got)
	}

	cfg := testConfig()
	cfg.Server.MaxRequestBodyBytes = 1024
	s := testServer(cfg)
	if got := s.maxRequestBody(); got != 1024 {
		t.Fatalf("应使用配置值 1024，实际 %d", got)
	}

	// 热加载：换入新快照后下一次请求就该用新值。
	next := testConfig()
	next.Server.MaxRequestBodyBytes = 4096
	s.cfg.Store(next)
	if got := s.maxRequestBody(); got != 4096 {
		t.Fatalf("换入新配置后应改用 4096，实际 %d", got)
	}

	zeroed := testConfig()
	zeroed.Server.MaxRequestBodyBytes = 0
	if got := testServer(zeroed).maxRequestBody(); got != defaultMaxRequestBody {
		t.Fatalf("显式写 0 等价于未配置，应回落 %d，实际 %d", int64(defaultMaxRequestBody), got)
	}
}

// postChat 发一个 /v1/chat/completions 请求并返回响应记录器。
func postChat(s *Server, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer sk-test")
	s.Handler().ServeHTTP(rec, req)
	return rec
}

// decodeAPIError 取出响应里的 OpenAI 错误对象。
func decodeAPIError(t *testing.T, rec *httptest.ResponseRecorder) ErrorResponse {
	t.Helper()
	var body ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("响应体应为 OpenAI 错误结构，解析失败: %v，原文: %s", err, rec.Body.String())
	}
	return body
}

// TestRequestBodyLimitRejectsOverLimit 走完整 HTTP 路径，证明配置值真的被用于
// 读取上限判定，而不是只算出来没人用。
//
// 超限返回 HTTP 413，客户端仍可按 request_too_large 识别错误。
func TestRequestBodyLimitRejectsOverLimit(t *testing.T) {
	cfg := testConfig()
	cfg.Server.MaxRequestBodyBytes = 1024
	s := testServer(cfg)

	rec := postChat(s, strings.Repeat("a", 2048))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("超过 1024 字节应被拒（413），实际 %d，正文: %s", rec.Code, rec.Body.String())
	}
	if got := decodeAPIError(t, rec).Error.Code; got != "request_too_large" {
		t.Fatalf("错误码应为 request_too_large，实际 %q", got)
	}
}

// TestRequestBodyLimitAcceptsUnderLimit 是上一条的反面：同样的配置下，未超限的
// 请求必须能继续走到 JSON 解析（错误码变成 invalid_json），
// 否则"限制生效"就可能是"一律拒绝"的假象。
func TestRequestBodyLimitAcceptsUnderLimit(t *testing.T) {
	cfg := testConfig()
	cfg.Server.MaxRequestBodyBytes = 1 << 20
	s := testServer(cfg)

	rec := postChat(s, strings.Repeat("a", 2048))
	body := decodeAPIError(t, rec)
	if body.Error.Code == "request_too_large" {
		t.Fatalf("未超限的请求不应被判超限，正文: %s", rec.Body.String())
	}
	if body.Error.Code != "invalid_json" {
		t.Fatalf("非法 JSON 应报 invalid_json（证明请求体已被读完并进入解析），实际 %q", body.Error.Code)
	}
}

// TestDefaultRequestBodyLimitUnchanged 守住默认值：不配该键时上限仍是 8 MiB。
func TestDefaultRequestBodyLimitUnchanged(t *testing.T) {
	s := testServer(testConfig())

	rec := postChat(s, strings.Repeat("a", defaultMaxRequestBody+1))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("未配置时 8 MiB+1 字节应被拒（413），实际 %d", rec.Code)
	}
	if got := decodeAPIError(t, rec).Error.Code; got != "request_too_large" {
		t.Fatalf("未配置时应按默认 8 MiB 判超限（request_too_large），实际 %q", got)
	}
}

// TestRequestBodyLimitExactBoundary 用任务书点名的边界锁定判定口径：
// 配 1 MiB 时，恰好 1 MiB 不算超限（继续进入解析），1 MiB + 1 字节必须被拒。
func TestRequestBodyLimitExactBoundary(t *testing.T) {
	cfg := testConfig()
	cfg.Server.MaxRequestBodyBytes = 1 << 20
	s := testServer(cfg)

	rec := postChat(s, strings.Repeat("a", (1<<20)+1))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("1 MiB + 1 字节应被拒（413），实际 %d", rec.Code)
	}
	if got := decodeAPIError(t, rec).Error.Code; got != "request_too_large" {
		t.Fatalf("1 MiB + 1 字节应报 request_too_large，实际 %q", got)
	}

	rec = postChat(s, strings.Repeat("a", 1<<20))
	if got := decodeAPIError(t, rec).Error.Code; got != "invalid_json" {
		t.Fatalf("恰好 1 MiB 不应被判超限（应继续解析并报 invalid_json），实际 %q", got)
	}
}
