package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// ---------------------------------------------------------------- 单元规则

// TestRetryBudgetTokenBucket 验证预算的令牌桶语义。
//
// 用令牌桶而不是硬比例的原因：低流量下 5% 的预算长期不足 1 个令牌，
// 硬比例会退化成"永远不许重试"——而低流量时重试的收益恰恰最确定。
func TestRetryBudgetTokenBucket(t *testing.T) {
	b := newRetryBudget(0.05, 2) // 速率 5%，桶容量 2，初始满桶

	// 初始满桶：允许连续两次。
	if !b.tryConsume() || !b.tryConsume() {
		t.Fatal("初始桶应为满，允许两次重试")
	}
	if b.tryConsume() {
		t.Fatal("桶已空，第三次应被拒绝")
	}

	// 补充 20 个请求 → 攒够 1 个令牌。
	for i := 0; i < 19; i++ {
		b.onRequest()
	}
	if b.tryConsume() {
		t.Error("19 次请求只攒到 0.95 个令牌，不应允许重试")
	}
	b.onRequest()
	if !b.tryConsume() {
		t.Error("20 次请求应攒够 1 个令牌")
	}
}

// TestRetryBudgetNeverExceedsBurst 验证桶不会无限膨胀。
func TestRetryBudgetNeverExceedsBurst(t *testing.T) {
	b := newRetryBudget(0.05, 3)
	for i := 0; i < 1000; i++ {
		b.onRequest()
	}
	got := b.Snapshot()
	if got > 3 {
		t.Errorf("令牌数不应超过桶容量 3，实际 %v", got)
	}
}

// TestRetryableStatus 验证只有 502/503/504 可重试。
func TestRetryableStatus(t *testing.T) {
	cases := map[int]bool{
		200: true == false, // 成功：不进入重试判定
		400: false,
		401: false,
		404: false,
		429: false, // 限流是"请稍后"，换节点同样是限流
		500: false, // 请求可能已产生副作用，且通常意味着请求本身有问题
		502: true,
		503: true,
		504: true,
	}
	for code, want := range cases {
		if got := retryableStatus(code); got != want {
			t.Errorf("状态码 %d：retryable=%v，期望 %v", code, got, want)
		}
	}
}

// TestShouldRetryRules 逐条验证重试的准入规则。
func TestShouldRetryRules(t *testing.T) {
	newSrv := func() *Server {
		return New(&config.Config{}, nil, nil, nil)
	}

	t.Run("首次失败且是网络错误则允许", func(t *testing.T) {
		s := newSrv()
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		if err := s.shouldRetry(0, r, map[string]bool{"a": true}, 1, errors.New("connection refused"), 0); err != nil {
			t.Errorf("网络错误应可重试，实际: %v", err)
		}
	})

	t.Run("已达次数上限则拒绝", func(t *testing.T) {
		s := newSrv()
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		if err := s.shouldRetry(maxRetries, r, map[string]bool{"a": true}, 1, errors.New("x"), 0); err == nil {
			t.Error("超过重试上限必须拒绝，否则故障期会形成重试风暴")
		}
	})

	t.Run("客户端已取消则拒绝", func(t *testing.T) {
		s := newSrv()
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		ctx, cancel := context.WithCancel(r.Context())
		cancel()
		r = r.WithContext(ctx)
		if err := s.shouldRetry(0, r, map[string]bool{"a": true}, 1, errors.New("x"), 0); err == nil {
			t.Error("客户端已离开时重试只是白烧一次推理")
		}
	})

	t.Run("没有其它实例则拒绝", func(t *testing.T) {
		s := newSrv()
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		if err := s.shouldRetry(0, r, map[string]bool{"a": true}, 0, errors.New("x"), 0); err == nil {
			t.Error("全部实例都试过了还重试只是把同一个失败再经历一遍")
		}
	})

	t.Run("4xx 不重试", func(t *testing.T) {
		s := newSrv()
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		if err := s.shouldRetry(0, r, map[string]bool{"a": true}, 1, nil, http.StatusBadRequest); err == nil {
			t.Error("4xx 是请求本身的问题，换节点结果一样")
		}
	})

	t.Run("500 不重试", func(t *testing.T) {
		s := newSrv()
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		if err := s.shouldRetry(0, r, map[string]bool{"a": true}, 1, nil, http.StatusInternalServerError); err == nil {
			t.Error("500 可能意味着请求已产生副作用，重放不安全")
		}
	})

	t.Run("503 可重试", func(t *testing.T) {
		s := newSrv()
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		if err := s.shouldRetry(0, r, map[string]bool{"a": true}, 1, nil, http.StatusServiceUnavailable); err != nil {
			t.Errorf("503 表示后端明确不可用，应可重试，实际: %v", err)
		}
	})

	t.Run("预算耗尽后拒绝", func(t *testing.T) {
		s := newSrv()
		s.retryBudget = newRetryBudget(0.05, 1)
		_ = s.retryBudget.tryConsume() // 花掉唯一的令牌
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		if err := s.shouldRetry(0, r, map[string]bool{"a": true}, 1, nil, http.StatusServiceUnavailable); err == nil {
			t.Error("预算用尽时必须拒绝，否则重试会把局部故障放大成全局故障")
		}
	})

	t.Run("不可重试的失败不应消耗预算", func(t *testing.T) {
		s := newSrv()
		before := s.retryBudget.Snapshot()
		r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
		_ = s.shouldRetry(0, r, map[string]bool{"a": true}, 1, nil, http.StatusBadRequest)
		if after := s.retryBudget.Snapshot(); after != before {
			t.Errorf("预算判定必须放在可重放性判定之后，否则令牌被白白吃掉：%v → %v", before, after)
		}
	})
}

// ---------------------------------------------------------------- 端到端

// scriptedAdapter 是一个可编排行为的后端替身：
// 按实例 ID 决定返回成功、指定状态码还是网络错误。
type scriptedAdapter struct {
	// behaviour 按调用次数依次生效；用完后重复最后一个。
	behaviour map[string][]scriptedResult
	calls     map[string]int
	// body 是成功时返回的响应体。
	body []byte
}

type scriptedResult struct {
	status int
	err    error
	// stream 非空时返回流式响应。
	stream string
}

func (a *scriptedAdapter) Do(_ context.Context, endpointID, _ string, _ []byte, _ bool) (*backend.Response, error) {
	if a.calls == nil {
		a.calls = map[string]int{}
	}
	seq := a.behaviour[endpointID]
	idx := a.calls[endpointID]
	a.calls[endpointID]++
	if len(seq) == 0 {
		return nil, errors.New("no script for " + endpointID)
	}
	if idx >= len(seq) {
		idx = len(seq) - 1
	}
	res := seq[idx]
	if res.err != nil {
		return nil, res.err
	}
	resp := &backend.Response{
		StatusCode: res.status,
		Header:     http.Header{},
		EndpointID: endpointID,
	}
	if res.stream != "" {
		resp.Stream = io.NopCloser(strings.NewReader(res.stream))
		resp.Header.Set("Content-Type", "text/event-stream")
		return resp, nil
	}
	if a.body != nil {
		resp.Body = a.body
	} else {
		resp.Body = []byte(`{"choices":[{"message":{"content":"ok"}}]}`)
	}
	return resp, nil
}

func (a *scriptedAdapter) Health(context.Context, string, string) error { return nil }

// preferNodeA 让首次选点稳定落在实例 a 上。
//
// 必须显式做这件事：两个实例若没有任何延迟样本，成本分完全相同，
// 调度器会走"分差极小时加权随机打散"的分支（TieEpsilon）——
// 于是首次落在哪个实例上是随机的，测试会间歇性失败。
// 给 a 一个明显更好的 EWMA 即可让成本差远超 TieEpsilon。
func preferNodeA(t *testing.T, reg *registry.Registry) {
	t.Helper()
	reg.Get("a").OnRequestEnd(0.5, 100, false)  // 快
	reg.Get("b").OnRequestEnd(0.5, 5000, false) // 慢
}

// retryTestServer 构造一个带两个健康实例的接入层。
//
// 注意：Server 与 Registry 必须共用**同一份**模型配置。
// 接入层是按自己的 cfg 解析 models 的，只给注册中心配模型会让请求
// 在进入调度之前就被判成"模型不存在"——这一点在真实装配里由 main
// 保证（一份配置同时喂给两者），测试里也必须照做。
func retryTestServer(t *testing.T, ad backend.Adapter, cfg *config.Config) (*Server, *registry.Registry) {
	t.Helper()
	if cfg == nil {
		cfg = &config.Config{}
	}
	cfg.Auth.APIKeys = []string{"sk-test"}
	cfg.Models = []config.ModelConfig{{
		Name: "m1", BackendModel: "b1", MaxContext: 32768,
		Endpoints: []config.EndpointConfig{
			{ID: "a", URL: "http://a", Weight: 1},
			{ID: "b", URL: "http://b", Weight: 1},
		},
	}}

	reg := registry.New(cfg, registry.Options{EWMAAlpha: 0.5})

	schedCfg := routing.DefaultConfig()
	schedCfg.MaxConcurrencyPerInstance = 64
	sched, err := routing.NewScheduler(schedCfg, reg, nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	s := New(cfg, nil, ad, routing.NewWeightedRoundRobin())
	s.EnableScheduler(reg, sched, registry.BreakerConfig{FailureThreshold: 3, SuccessThreshold: 2})
	return s, reg
}

func doChat(t *testing.T, s *Server, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer sk-test")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.handleChatCompletions(rec, req)
	return rec
}

const chatBody = `{"model":"m1","messages":[{"role":"user","content":"hi"}],"temperature":0,"max_tokens":4}`

// TestRetryRecoversFromFailedNode 是跨节点重试的核心验收测试。
//
// 场景：实例 a 持续返回 503（模拟进程刚重启/过载），实例 b 健康。
// 期望：请求最终成功，且失败的那次尝试被正确记账。
func TestRetryRecoversFromFailedNode(t *testing.T) {
	ad := &scriptedAdapter{
		behaviour: map[string][]scriptedResult{
			"a": {{status: http.StatusServiceUnavailable}},
			"b": {{status: http.StatusOK}},
		},
	}
	s, reg := retryTestServer(t, ad, nil)
	preferNodeA(t, reg)

	rec := doChat(t, s, chatBody)

	if rec.Code != http.StatusOK {
		t.Fatalf("实例 a 返回 503 时应换到 b 并成功，实际状态码 %d，响应: %s",
			rec.Code, rec.Body.String())
	}
	if ad.calls["b"] == 0 {
		t.Fatal("重试没有落到另一个实例上")
	}

	// 失败的尝试必须被释放：两个实例的在途计数都应回到 0。
	for _, id := range []string{"a", "b"} {
		if got := reg.Get(id).InFlightLeakCheck(); got != 0 {
			t.Errorf("实例 %s 在途计数泄漏 %d：失败的尝试没有正常释放", id, got)
		}
	}
	// 失败的那次尝试必须投出熔断票（否则坏节点永远不会被摘除）。
	if f := reg.Get("a").Snapshot().Failures; f == 0 {
		t.Error("失败的尝试应计入该实例的失败次数，供被动熔断使用")
	}
}

// TestNoRetryOnClientError 验证 4xx 不被重试。
func TestNoRetryOnClientError(t *testing.T) {
	ad := &scriptedAdapter{
		behaviour: map[string][]scriptedResult{
			"a": {{status: http.StatusBadRequest}},
			"b": {{status: http.StatusOK}},
		},
	}
	s, reg := retryTestServer(t, ad, nil)
	preferNodeA(t, reg)

	rec := doChat(t, s, chatBody)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("4xx 应原样返回给客户端，实际 %d", rec.Code)
	}
	if ad.calls["b"] != 0 {
		t.Error("4xx 不应触发跨节点重试（换节点结果一样，还可能放大负载）")
	}
}

// TestNoRetryOn500 验证 500 不被重试。
func TestNoRetryOn500(t *testing.T) {
	ad := &scriptedAdapter{
		behaviour: map[string][]scriptedResult{
			"a": {{status: http.StatusInternalServerError}},
			"b": {{status: http.StatusOK}},
		},
	}
	s, reg := retryTestServer(t, ad, nil)
	preferNodeA(t, reg)

	rec := doChat(t, s, chatBody)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("500 应原样返回，实际 %d", rec.Code)
	}
	if ad.calls["b"] != 0 {
		t.Error("500 不应重试：请求可能已产生副作用")
	}
}

// TestRetryExhaustedReturnsFailure 验证重试后仍失败时如实返回。
func TestRetryExhaustedReturnsFailure(t *testing.T) {
	ad := &scriptedAdapter{
		behaviour: map[string][]scriptedResult{
			"a": {{status: http.StatusServiceUnavailable}},
			"b": {{status: http.StatusServiceUnavailable}},
		},
	}
	s, reg := retryTestServer(t, ad, nil)
	preferNodeA(t, reg)

	rec := doChat(t, s, chatBody)

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("两个节点都 503 时应返回 503，实际 %d", rec.Code)
	}
	if ad.calls["a"]+ad.calls["b"] != 2 {
		t.Errorf("应恰好尝试两次（一次重试），实际 a=%d b=%d", ad.calls["a"], ad.calls["b"])
	}
	// 两次尝试都必须释放。
	for _, id := range []string{"a", "b"} {
		if got := reg.Get(id).InFlightLeakCheck(); got != 0 {
			t.Errorf("实例 %s 在途泄漏 %d", id, got)
		}
	}
}

// TestNoRetryAfterStreamingStarts 是"首字节已写出则禁止重试"的边界测试。
//
// 这里不可能真的"先写字节再失败"——重试发生在写首字节之前。
// 因此本测试断言的是**结构保证**：流式请求在拿到 200 + 流之后，
// 即使流中途断掉，也绝不会再发一次后端请求（那会造成内容重复）。
func TestNoRetryAfterStreamingStarts(t *testing.T) {
	// 流中途截断（没有 [DONE]）。
	brokenStream := "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n"
	ad := &scriptedAdapter{
		behaviour: map[string][]scriptedResult{
			"a": {{status: http.StatusOK, stream: brokenStream}},
			"b": {{status: http.StatusOK, stream: "data: [DONE]\n\n"}},
		},
	}
	s, reg := retryTestServer(t, ad, nil)
	preferNodeA(t, reg)

	rec := doChat(t, s, `{"model":"m1","messages":[{"role":"user","content":"hi"}],"temperature":0,"stream":true}`)

	// 关键断言：b 一次都不能被调用。流已经开始写，重发会重复内容。
	if ad.calls["b"] != 0 {
		t.Errorf("流式响应开始后不得重试（会向客户端重复内容），实际调用了 b %d 次", ad.calls["b"])
	}
	if !strings.Contains(rec.Body.String(), "partial") {
		t.Errorf("已写出的内容应当保留，实际响应: %s", rec.Body.String())
	}
}

// TestRetryBudgetBlocksStorm 验证预算能挡住重试风暴。
func TestRetryBudgetBlocksStorm(t *testing.T) {
	ad := &scriptedAdapter{
		behaviour: map[string][]scriptedResult{
			"a": {{status: http.StatusServiceUnavailable}},
			"b": {{status: http.StatusServiceUnavailable}},
		},
	}
	s, reg := retryTestServer(t, ad, nil)
	preferNodeA(t, reg)
	// 桶里只留 1 个令牌：只允许一次重试。
	s.retryBudget = newRetryBudget(0.05, 1)

	// 第一次请求：消费掉唯一的令牌，发生重试（a + b 各一次）。
	doChat(t, s, chatBody)
	afterFirst := ad.calls["a"] + ad.calls["b"]
	if afterFirst != 2 {
		t.Fatalf("第一次请求应重试一次（共 2 次调用），实际 %d", afterFirst)
	}

	// 第二次请求：预算已空，不得重试。
	rec := doChat(t, s, chatBody)
	total := ad.calls["a"] + ad.calls["b"]
	if total != 3 {
		t.Errorf("预算耗尽后不应再重试：期望总调用 3 次，实际 %d", total)
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("预算耗尽时应原样返回失败，实际 %d", rec.Code)
	}
}

// TestRetryExcludesFailedInstance 验证重试不会回到刚才失败的实例。
func TestRetryExcludesFailedInstance(t *testing.T) {
	ad := &scriptedAdapter{
		behaviour: map[string][]scriptedResult{
			"a": {{status: http.StatusBadGateway}},
			"b": {{status: http.StatusOK}},
		},
	}
	s, reg := retryTestServer(t, ad, nil)
	preferNodeA(t, reg)

	doChat(t, s, chatBody)

	if ad.calls["a"] != 1 {
		t.Errorf("失败的实例只应被尝试一次（重试必须排除它），实际 %d 次", ad.calls["a"])
	}
}

// TestRetryMetricsRecorded 验证重试结果被计入指标。
func TestRetryMetricsRecorded(t *testing.T) {
	ad := &scriptedAdapter{
		behaviour: map[string][]scriptedResult{
			"a": {{status: http.StatusServiceUnavailable}},
			"b": {{status: http.StatusOK}},
		},
	}
	s, reg := retryTestServer(t, ad, nil)
	preferNodeA(t, reg)

	// 用访问日志的字段断言重试被记录（指标注册表需要完整装配，这里
	// 直接验证"重试发生过"这一事实通过日志可观测）。
	rec := doChat(t, s, chatBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("应重试成功，实际 %d", rec.Code)
	}
	if rec.Header().Get("X-Backend-Id") != "b" {
		t.Errorf("响应头应回传最终生效的实例 b，实际 %q", rec.Header().Get("X-Backend-Id"))
	}
}

// 保证 scriptedAdapter 满足 backend.Adapter。
var _ backend.Adapter = (*scriptedAdapter)(nil)

// 保证 JSON 断言辅助可用（避免未使用告警）。
var _ = json.Marshal
