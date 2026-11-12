package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/ratelimit"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// 本文件是本轮四项审查缺陷修复的回归测试（全部属 M11 接入层）。
//
// 三项缺陷的共性：它们都不是"功能少了一个分支"，而是**安全/资源语义被写反**——
// 拒绝反而放大攻击面（D1）、可伪造的头决定信任级别（D2）、只读接口名下有写能力（D3）。
// 因此每条测试都断言"攻击者视角下会发生什么"，而不只是断言函数返回值。

// TestRateLimitRejectionDoesNotReleaseInflight 是 D1（拒绝路径重复 Release）的回归测试。
//
// 缺陷原状：拒绝分支之后还挂着一个 defer Release。Acquire 在每条拒绝路径上
// 已经自行回滚了名额，于是每拒绝一次，全局在途计数就被多减 1。
// 后果不是"计数看着不对"，而是 GlobalBurst 失效：连续被拒即可把计数压到 0，
// 之后**任意**请求都能通过全局并发闸门——限流器反而成了绕过限流的手段。
func TestRateLimitRejectionDoesNotReleaseInflight(t *testing.T) {
	s := New(testConfig(), nil, backend.NewHTTPAdapter(), nil)
	l := ratelimit.New(ratelimit.Config{
		Enabled:     true,
		GlobalBurst: 1,
		IdleTTL:     time.Minute,
	})
	s.EnableRateLimit(l)

	// 前置条件：模拟"已有 1 个请求在途"，它占住唯一的全局并发名额。
	// 刻意不调用 Release —— 这正是"在途"的定义。
	if h := l.Acquire("in-flight"); !h.Allowed {
		t.Fatalf("占位请求应被放行，实际被拒（维度 %s）", h.Dimension)
	}
	if got := l.Stats().GlobalInflight; got != 1 {
		t.Fatalf("前置条件不成立：GlobalInflight=%d，期望 1", got)
	}

	post := func() *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model":"m1","messages":[{"role":"user","content":"hi"}]}`))
		r.Header.Set("Authorization", "Bearer sk-test")
		r.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		s.handleChatCompletions(rec, r)
		return rec
	}

	// 全局并发已满，本次请求必须被拒。
	if rec := post(); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("全局并发已满时应返回 429，实际 %d（body=%s）", rec.Code, rec.Body.String())
	}

	// 核心断言：被拒的请求不能释放别人的在途名额。
	if got := l.Stats().GlobalInflight; got != 1 {
		t.Fatalf("被拒的请求释放了不属于它的名额：GlobalInflight=%d，期望 1（在途的那个请求还没结束）", got)
	}

	// 后果断言：限额必须仍然生效——连续被拒之后仍然拒。
	// 修复前计数被压到 0，第 3 次起会被放行。
	for i := 2; i <= 4; i++ {
		if rec := post(); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("第 %d 次连续请求被放行（%d）：全局并发上限已被绕过", i, rec.Code)
		}
	}
	if got := l.Stats().GlobalInflight; got != 1 {
		t.Fatalf("连续拒绝后 GlobalInflight=%d，期望仍为 1", got)
	}
	l.Release("in-flight")
	if rec := post(); rec.Code == http.StatusTooManyRequests {
		t.Fatalf("原请求释放额度后，新请求仍被全局并发拒绝：%d", rec.Code)
	}
}

func TestTenantRateLimitRejectionDoesNotReleaseOtherRequest(t *testing.T) {
	cfg := testConfig()
	cfg.Auth.KeyTenants = map[string]string{"sk-test": "tenant-a"}
	s := New(cfg, nil, backend.NewHTTPAdapter(), nil)
	l := ratelimit.New(ratelimit.Config{
		Enabled: true, GlobalBurst: 10, DefaultBurst: 1, IdleTTL: time.Minute,
	})
	s.EnableRateLimit(l)
	if !l.Acquire("tenant-a").Allowed {
		t.Fatal("占用 tenant-a 唯一配额失败")
	}
	r := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m1","messages":[{"role":"user","content":"hi"}]}`))
	r.Header.Set("Authorization", "Bearer sk-test")
	r.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, r)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("tenant 配额满时 API 应返回 429，实际 %d: %s", rec.Code, rec.Body.String())
	}
	if got := l.Stats().GlobalInflight; got != 1 {
		t.Fatalf("租户拒绝路径释放了另一请求的全局额度：GlobalInflight=%d", got)
	}
	l.Release("tenant-a")
	r2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m1","messages":[{"role":"user","content":"hi"}]}`))
	r2.Header.Set("Authorization", "Bearer sk-test")
	r2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec2, r2)
	if rec2.Code == http.StatusTooManyRequests {
		t.Fatalf("原 tenant 请求释放配额后 API 仍返回 429: %s", rec2.Body.String())
	}
}

// TestPrincipalRejectsForgedForwardedFor 是 D2（可信代理判断用可伪造的头）的回归测试。
//
// 缺陷原状：fromTrustedProxy 用 clientIP(r) 判断来源，而 clientIP 优先读
// X-Forwarded-For。于是**直连**网关的人只要自己塞一个
// `X-Forwarded-For: 127.0.0.1` 就自封为可信代理，再用 X-Tenant-Id 冒充任意租户。
// 租户是缓存键的第一个维度也是限流的计价单位，这一个头同时突破缓存隔离与配额。
//
// 注意：仅断言"不可信来源被拒"是不够的——修复前的实现在无 XFF 时也是对的。
// 必须显式伪造 XFF，才能钉住这条路径。
func TestPrincipalRejectsForgedForwardedFor(t *testing.T) {
	s := newIdentityServer(t, config.AuthConfig{
		APIKeys:        []string{"sk-legit"},
		TrustedProxies: []string{"127.0.0.1"},
	})

	// 判定来源必须使用真实连接对端，不使用伪造的 XFF。
	r := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	r.RemoteAddr = "192.0.2.9:54321"
	r.Header.Set("Authorization", "Bearer sk-legit")
	r.Header.Set("X-Forwarded-For", "127.0.0.1") // 伪造：自封可信代理
	r.Header.Set("X-Tenant-Id", "victim-tenant") // 伪造：冒充别人的租户

	p := s.principalFromRequest(r)
	if p.Source == "trusted_proxy" {
		t.Fatal("仅凭可伪造的 X-Forwarded-For 就采信 X-Tenant-Id：" +
			"任何持合法密钥的人都能冒充任意租户（缓存隔离与租户限流同时失效）")
	}
	if p.TenantID == "victim-tenant" {
		t.Fatal("伪造的 X-Forwarded-For 不得让 X-Tenant-Id 生效")
	}

	s = newIdentityServer(t, config.AuthConfig{
		APIKeys: []string{"sk-legit"}, KeyTenants: map[string]string{"sk-legit": "fixed-tenant"},
		TrustedProxies: []string{"127.0.0.1"},
	})
	r.RemoteAddr = "127.0.0.1:54321"
	p = s.principalFromRequest(r)
	if p.TenantID != "fixed-tenant" || p.Source != "key_map" {
		t.Fatalf("固定 key→tenant 映射被请求头覆盖：tenant=%q source=%q", p.TenantID, p.Source)
	}

	proxy := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	proxy.RemoteAddr = "127.0.0.1:54321"
	proxy.Header.Set("Authorization", "Bearer sk-legit")
	proxy.Header.Set("X-Tenant-Id", "proxy-tenant")
	if p = newIdentityServer(t, config.AuthConfig{APIKeys: []string{"sk-legit"}, TrustedProxies: []string{"127.0.0.1"}}).principalFromRequest(proxy); p.TenantID != "proxy-tenant" || p.Source != "trusted_proxy" {
		t.Fatalf("合法可信代理租户头未生效：tenant=%q source=%q", p.TenantID, p.Source)
	}
}

// TestDebugResetRequiresAdminKey 是 D3（业务密钥可重置全局状态）的回归测试。
//
// 缺陷原状：/debug/cache 与 /debug/instances 只验业务密钥，而它们支持
// `action=reset`——前者清空全体租户的缓存并连带清空亲和目录，后者复位所有实例的
// 在途计数、EWMA、熔断，并清零调度器的派发份额与预留。任意持业务密钥者一个 POST
// 就能把缓存命中率归零、把"过载"判定清掉：这是跨租户的性能 DoS。
//
// 修复采取**读写分离**（server.go:343-351、server.go:3650-3658）：写（reset）
// 走 authorizeAdmin，只读视图仍走 authorize。本测试把这个边界钉死——
// 只读一侧被改成 authorizeAdmin 会打断实验脚本，reset 退回 authorize 则缺陷复发。
func TestDebugResetRequiresAdminKey(t *testing.T) {
	cfg := testConfig()
	cfg.Auth.AdminAPIKeys = []string{"sk-admin"}
	s := testServer(cfg)
	o, err := cache.New(cache.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	temperature := 0.0
	input := cache.KeyInput{TenantID: "tenant-a", Model: "m1", NormalizedMessages: []byte(`"prompt"`), Parameters: cache.GenerationParams{Temperature: &temperature}}
	check := cache.CheckInput{Temperature: &temperature}
	key, err := cache.BuildKey(input)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Store(key, []byte(`{"ok":true}`), "application/json", false); err != nil {
		t.Fatal(err)
	}
	s.EnableCache(o)

	reg := registry.New(cfg, registry.Options{EWMAAlpha: 0.5})
	reg.Get("e1").OnRequestStart()
	reg.Get("e1").ForceOpen()
	sched, err := routing.NewScheduler(routing.DefaultConfig(), reg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sched.Close)
	s.EnableScheduler(reg, sched, registry.BreakerConfig{FailureThreshold: 3, SuccessThreshold: 2})
	h := s.Handler()

	resets := []string{"/debug/cache?action=reset", "/debug/instances?action=reset"}

	for _, ep := range resets {
		if ep == "/debug/cache?action=reset" {
			if result, err := o.Lookup(input, check); err != nil || result.Entry == nil {
				t.Fatalf("reset 前真实缓存条目不可读：result=%+v err=%v", result, err)
			}
		}
		instanceBefore := reg.Get("e1").Snapshot()
		// 业务密钥执行 reset：必须被拒。
		r := httptest.NewRequest(http.MethodPost, ep, nil)
		r.Header.Set("Authorization", "Bearer sk-biz")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s 用业务密钥期望 403，实际 %d（body=%s）：全局状态可被任意租户重置",
				ep, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "admin_forbidden") {
			t.Errorf("%s 错误码应为 admin_forbidden，实际 body=%s", ep, rec.Body.String())
		}
		if ep == "/debug/cache?action=reset" {
			if result, err := o.Lookup(input, check); err != nil || result.Entry == nil {
				t.Errorf("业务密钥拒绝后缓存状态被改动：result=%+v err=%v", result, err)
			}
		} else {
			instanceAfter := reg.Get("e1").Snapshot()
			if instanceAfter.Signals.Concurrency != instanceBefore.Signals.Concurrency || instanceAfter.Breaker != instanceBefore.Breaker || instanceAfter.Total != instanceBefore.Total {
				t.Errorf("业务密钥拒绝后实例状态变化：before=%+v after=%+v", instanceBefore, instanceAfter)
			}
		}

		// 管理密钥必须完成真实状态重置。
		r2 := httptest.NewRequest(http.MethodPost, ep, nil)
		r2.Header.Set("Authorization", "Bearer sk-admin")
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, r2)
		if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), `"ok":true`) {
			t.Errorf("%s 管理 reset 未成功：status=%d body=%s", ep, rec2.Code, rec2.Body.String())
		}
		if ep == "/debug/cache?action=reset" {
			result, err := o.Lookup(input, check)
			if err != nil || result.Entry != nil {
				t.Errorf("管理员 reset 后缓存条目仍存在：result=%+v err=%v", result, err)
			}
		} else {
			instanceAfter := reg.Get("e1").Snapshot()
			if instanceAfter.Signals.Concurrency != 0 || instanceAfter.Breaker != registry.BreakerClosed || instanceAfter.Total != 0 {
				t.Errorf("管理员 reset 未清空实例状态：%+v", instanceAfter)
			}
		}
	}

	// 只读视图仍接受业务密钥。这是刻意保留的（实验脚本用业务密钥读数）：
	// 若它变成 403，说明读写分离被过度收紧成"整个接口都要管理密钥"。
	for _, ep := range []string{"/debug/cache", "/debug/instances"} {
		r := httptest.NewRequest(http.MethodGet, ep, nil)
		r.Header.Set("Authorization", "Bearer sk-biz")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code == http.StatusForbidden {
			t.Errorf("%s 只读视图拒绝了业务密钥（%d）：读写分离被破坏，实验脚本读不到诊断数据",
				ep, rec.Code)
		}
	}
}

// TestPprofEndpointsRequireAdminKey 钉住 pprof 的管理密钥门槛。
//
// pprof 导出 goroutine 栈、堆摘要、CPU profile 与命令行：含内存地址与完整
// 调用链，属于进程级敏感信息。它没有"只读所以放行业务密钥"的例外——
// 只验业务密钥时，任意租户都能抓走整个进程的运行态。
func TestPprofEndpointsRequireAdminKey(t *testing.T) {
	s := adminTestServer(t, []string{"sk-admin"}, false)
	h := s.Handler()

	for _, ep := range []string{"/debug/pprof/", "/debug/pprof/cmdline", "/debug/pprof/heap", "/debug/pprof/profile?seconds=1"} {
		r := httptest.NewRequest(http.MethodGet, ep, nil)
		r.Header.Set("Authorization", "Bearer sk-biz")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s 用业务密钥期望 403，实际 %d（body=%s）", ep, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "admin_forbidden") {
			t.Errorf("%s 错误码应为 admin_forbidden，实际 body=%s", ep, rec.Body.String())
		}

		// 管理密钥：必须通过鉴权（不再 403）。
		r2 := httptest.NewRequest(http.MethodGet, ep, nil)
		r2.Header.Set("Authorization", "Bearer sk-admin")
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, r2)
		if rec2.Code != http.StatusOK {
			t.Errorf("%s 用管理密钥未成功（%d）：body=%s", ep, rec2.Code, rec2.Body.String())
		}
		if strings.HasPrefix(ep, "/debug/pprof/profile") && rec2.Body.Len() < 100 {
			t.Errorf("%s 未导出 CPU profile 数据（仅 %d 字节）", ep, rec2.Body.Len())
		}
	}
}

// TestDebugResetClosedWithoutAdminKeys 验证未配置管理密钥时写路径默认关闭。
//
// "没配就沿用业务密钥"的默认行为在评审或生产里没人会记得它开着——
// 默认值必须取安全侧。但只读视图必须仍然可用，否则未配管理密钥的部署
// 会连诊断数据都看不到，逼运维去改配置绕过——那才是真正的不安全。
func TestDebugResetClosedWithoutAdminKeys(t *testing.T) {
	s := adminTestServer(t, nil, false)
	h := s.Handler()

	// 写路径：关闭，且错误码要指明是"配置缺失"而不是"密钥错误"。
	r := httptest.NewRequest(http.MethodPost, "/debug/cache?action=reset", nil)
	r.Header.Set("Authorization", "Bearer sk-biz")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("未配置管理密钥时 reset 应关闭（403），实际 %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "admin_not_configured") {
		t.Errorf("应返回 admin_not_configured 以便运维定位配置缺失，实际 body=%s", rec.Body.String())
	}

	// 读路径：仍可用（不能被写路径的收紧连带关掉）。
	r2 := httptest.NewRequest(http.MethodGet, "/debug/cache", nil)
	r2.Header.Set("Authorization", "Bearer sk-biz")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, r2)
	if rec2.Code == http.StatusForbidden {
		t.Errorf("未配置管理密钥时只读诊断被连带关闭（%d）：运维将失去唯一的观测入口", rec2.Code)
	}
}
