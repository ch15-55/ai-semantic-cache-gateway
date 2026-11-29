package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/config"
)

// testConfig 构造一份用于接入层测试的最小配置。
func testConfig() *config.Config {
	return &config.Config{
		Server: config.ServerConfig{Listen: "127.0.0.1:0"},
		Auth:   config.AuthConfig{APIKeys: []string{"sk-test"}},
		Models: []config.ModelConfig{{
			Name:         "m1",
			BackendModel: "backend-m1",
			Endpoints: []config.EndpointConfig{
				{ID: "e1", URL: "http://127.0.0.1:9", Weight: 1},
			},
		}},
	}
}

func testServer(cfg *config.Config) *Server {
	return New(cfg, accesslog.New(nil, accesslog.LevelError), nil, nil)
}

// TestRewriteModelPreservesOtherFields 是本项最关键的一条测试。
//
// 网关必须只改 model 字段，其他一切原样透传。如果用 map[string]any 解码再编码，
// 会丢失字段顺序、把大整数变成浮点、并可能改写未知字段的表示形式，
// 直接破坏"业务无感"这一核心卖点。
func TestRewriteModelPreservesOtherFields(t *testing.T) {
	original := []byte(`{"model":"front-name","messages":[{"role":"user","content":"你好"}],"temperature":0,"top_p":1,"tools":[{"type":"function","function":{"name":"f"}}],"max_tokens":1024,"response_format":{"type":"json_object"},"seed":9007199254740993}`)

	out, err := rewriteModel(original, "backend-name")
	if err != nil {
		t.Fatalf("改写失败: %v", err)
	}

	var m map[string]json.RawMessage
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatalf("改写结果不是合法 JSON: %v", err)
	}

	var model string
	if err := json.Unmarshal(m["model"], &model); err != nil {
		t.Fatalf("model 字段解析失败: %v", err)
	}
	if model != "backend-name" {
		t.Errorf("model 应被改写为 backend-name，实际 %q", model)
	}

	// 逐个确认其余字段没有丢失。
	for _, key := range []string{"messages", "temperature", "top_p", "tools", "max_tokens", "response_format", "seed"} {
		if _, ok := m[key]; !ok {
			t.Errorf("字段 %s 在改写后丢失", key)
		}
	}

	// seed 是大整数，必须保持整数精度（9007199254740993 超出 float64 精确表示范围）。
	if got := string(m["seed"]); got != "9007199254740993" {
		t.Errorf("大整数精度被破坏：期望 9007199254740993，实际 %s", got)
	}

	// 未知字段也必须保留，保证上游新增参数时网关不需要改代码。
	withUnknown := []byte(`{"model":"f","messages":[],"some_new_param":{"nested":[1,2,3]}}`)
	out2, err := rewriteModel(withUnknown, "b")
	if err != nil {
		t.Fatalf("改写失败: %v", err)
	}
	if !strings.Contains(string(out2), "some_new_param") {
		t.Error("未知字段 some_new_param 在改写后丢失")
	}
}

func TestRewriteModelInvalidJSON(t *testing.T) {
	if _, err := rewriteModel([]byte("{not-json"), "b"); err == nil {
		t.Fatal("非法 JSON 应当报错")
	}
}

func TestSpecifiedBackendModelUsed(t *testing.T) {
	out, err := rewriteModel([]byte(`{"model":"m1","messages":[]}`), "backend-m1")
	if err != nil {
		t.Fatalf("改写失败: %v", err)
	}
	var m map[string]any
	_ = json.Unmarshal(out, &m)
	if m["model"] != "backend-m1" {
		t.Errorf("期望 backend-m1，实际 %v", m["model"])
	}
}

// TestAuthorize 覆盖鉴权的各条路径。
func TestAuthorize(t *testing.T) {
	s := testServer(testConfig())

	cases := []struct {
		name    string
		headers map[string]string
		wantNil bool
	}{
		{"Bearer 正确密钥", map[string]string{"Authorization": "Bearer sk-test"}, true},
		{"Bearer 小写前缀", map[string]string{"Authorization": "bearer sk-test"}, true},
		{"裸密钥无前缀", map[string]string{"Authorization": "sk-test"}, true},
		{"api-key 头", map[string]string{"api-key": "sk-test"}, true},
		{"x-api-key 头", map[string]string{"x-api-key": "sk-test"}, true},
		{"无任何头", map[string]string{}, false},
		{"错误密钥", map[string]string{"Authorization": "Bearer wrong"}, false},
		{"空 Bearer", map[string]string{"Authorization": "Bearer "}, false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			for k, v := range c.headers {
				req.Header.Set(k, v)
			}
			err := s.authorize(req)
			if c.wantNil && err != nil {
				t.Errorf("期望通过鉴权，实际被拒绝: %+v", err)
			}
			if !c.wantNil && err == nil {
				t.Error("期望鉴权失败，实际通过了")
			}
		})
	}
}

// TestAnonymousModeAllowsMissingKey 验证显式开启匿名时不再要求密钥。
func TestAnonymousModeAllowsMissingKey(t *testing.T) {
	cfg := testConfig()
	cfg.Auth = config.AuthConfig{AllowAnonymous: true}
	s := testServer(cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	if err := s.authorize(req); err != nil {
		t.Errorf("匿名模式应放行，实际被拒绝: %+v", err)
	}
}

func TestErrorHTTPStatusMapping(t *testing.T) {
	cases := []struct {
		err  *APIError
		want int
	}{
		{ErrMissingAPIKey(), http.StatusUnauthorized},
		{ErrInvalidAPIKey(), http.StatusUnauthorized},
		{ErrModelNotFound("x"), http.StatusNotFound},
		{ErrMissingParam("model"), http.StatusBadRequest},
		{ErrBadJSON("x"), http.StatusBadRequest},
		{ErrNoAvailableBackend("x"), http.StatusBadGateway},
		{ErrGatewayInternal("x"), http.StatusInternalServerError},
	}
	for _, c := range cases {
		if got := c.err.HTTPStatus(); got != c.want {
			t.Errorf("%s: 期望 %d，实际 %d", c.err.Code, c.want, got)
		}
	}
}

// TestWriteErrorShape 验证错误响应体符合 OpenAI 约定。
func TestWriteErrorShape(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteError(rec, ErrModelNotFound("nope"))

	if rec.Code != http.StatusNotFound {
		t.Fatalf("期望 404，实际 %d", rec.Code)
	}
	var body ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("响应体解析失败: %v", err)
	}
	if body.Error.Type != ErrTypeNotFound {
		t.Errorf("期望 type=%s，实际 %s", ErrTypeNotFound, body.Error.Type)
	}
	if body.Error.Param != "model" {
		t.Errorf("期望 param=model，实际 %s", body.Error.Param)
	}
	// 中文错误信息应可直接阅读，不应被转义成 \uXXXX。
	if !strings.Contains(rec.Body.String(), "模型") {
		t.Errorf("错误信息中的中文不应被转义: %s", rec.Body.String())
	}
}

// TestRequestIDUnique 验证请求 ID 在大量生成下保持唯一。
// request_id 是"单请求可追踪"的基础，重复会导致日志无法定位。
func TestRequestIDUnique(t *testing.T) {
	const n = 100000
	seen := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		id := newRequestID()
		if _, dup := seen[id]; dup {
			t.Fatalf("请求 ID 重复: %s", id)
		}
		seen[id] = struct{}{}
		if !strings.HasPrefix(id, "req_") {
			t.Fatalf("请求 ID 前缀错误: %s", id)
		}
	}
}

func TestClientIP(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.RemoteAddr = "10.1.2.3:5678"
	if got := clientIP(req); got != "10.1.2.3" {
		t.Errorf("期望 10.1.2.3，实际 %s", got)
	}

	req.Header.Set("X-Forwarded-For", "203.0.113.9, 10.0.0.1")
	if got := clientIP(req); got != "203.0.113.9" {
		t.Errorf("应取 XFF 首个地址，实际 %s", got)
	}
}

// TestReadyzReportsCandidates 验证就绪检查如实反映配置的候选数。
func TestReadyzReportsCandidates(t *testing.T) {
	s := testServer(testConfig())
	rec := httptest.NewRecorder()
	s.handleReadyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("期望 200，实际 %d", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("解析失败: %v", err)
	}
	if body["status"] != "ok" {
		t.Errorf("期望 status=ok，实际 %v", body["status"])
	}
}

// TestReadyzUnavailableWhenNoEndpoint 验证没有候选实例时必须报 503，
// 而不是假装就绪——否则负载均衡器会把流量打到一个无法服务的网关。
func TestGlobalGatewayConcurrencyReturns429(t *testing.T) {
	cfg := testConfig()
	cfg.Gateway.MaxConcurrency = 1
	s := testServer(cfg)
	s.globalSlots <- struct{}{}
	defer func() { <-s.globalSlots }()
	rec := doChat(t, s, chatBody)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "1" ||
		!strings.Contains(rec.Body.String(), "rate_limit_exceeded") {
		t.Fatalf("status=%d retry=%q body=%s", rec.Code, rec.Header().Get("Retry-After"), rec.Body)
	}
}

func TestReadyzUnavailableWhenNoEndpoint(t *testing.T) {
	cfg := testConfig()
	cfg.Models[0].Endpoints = nil
	s := testServer(cfg)

	rec := httptest.NewRecorder()
	s.handleReadyz(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("期望 503，实际 %d", rec.Code)
	}
}
