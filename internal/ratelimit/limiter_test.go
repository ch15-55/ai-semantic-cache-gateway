package ratelimit

import (
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDisabledLimiterAllowsEverything(t *testing.T) {
	l := New(Config{Enabled: false})
	for i := 0; i < 1000; i++ {
		if r := l.Acquire("t1"); !r.Allowed {
			t.Fatalf("未启用限流时应全部放行，第 %d 次被拒", i)
		}
	}
	if l.Enabled() {
		t.Error("Enabled() 应为 false")
	}
}

func TestNilLimiterSafe(t *testing.T) {
	var l *Limiter
	if l.Enabled() {
		t.Error("nil 限流器不应报告启用")
	}
	if r := l.Acquire("t"); !r.Allowed {
		t.Error("nil 限流器应放行")
	}
	l.Release("t") // 不应 panic
	if st := l.Stats(); st.Enabled {
		t.Error("nil 限流器统计应为零值")
	}
}

func TestGlobalInflightTrackedWithoutGlobalBurst(t *testing.T) {
	l := New(Config{Enabled: true, DefaultBurst: 1})
	for _, tenant := range []string{"alpha", "beta"} {
		if r := l.Acquire(tenant); !r.Allowed {
			t.Fatalf("acquire %s: %+v", tenant, r)
		}
	}
	if r := l.Acquire("alpha"); r.Allowed || r.Dimension != "concurrency" {
		t.Fatalf("expected tenant concurrency rejection: %+v", r)
	}
	if n := l.Stats().GlobalInflight; n != 2 {
		t.Fatalf("after admissions: got %d, want 2", n)
	}
	l.Release("alpha")
	l.Release("alpha")
	l.Release("missing")
	if n := l.Stats().GlobalInflight; n != 1 {
		t.Fatalf("after alpha release: got %d, want 1", n)
	}
	l.Release("beta")
	if n := l.Stats().GlobalInflight; n != 0 {
		t.Fatalf("after all releases: got %d, want 0", n)
	}
}

// TestTenantQPSLimit 验证租户 QPS 限制生效。
func TestTenantQPSLimit(t *testing.T) {
	l := New(Config{Enabled: true, DefaultQPS: 5, IdleTTL: time.Minute})

	allowed := 0
	for i := 0; i < 10; i++ {
		if l.Acquire("t1").Allowed {
			allowed++
		}
	}
	if allowed != 5 {
		t.Errorf("QPS=5 时一个窗口内应放行 5 次，实际 %d", allowed)
	}
}

// TestTenantQPSWindowResets 验证窗口滑动后配额恢复。
func TestTenantQPSWindowResets(t *testing.T) {
	l := New(Config{Enabled: true, DefaultQPS: 3, IdleTTL: time.Minute})

	for i := 0; i < 3; i++ {
		if !l.Acquire("t1").Allowed {
			t.Fatalf("第 %d 次应放行", i)
		}
	}
	if l.Acquire("t1").Allowed {
		t.Fatal("超出配额应被拒")
	}

	time.Sleep(1100 * time.Millisecond)

	if !l.Acquire("t1").Allowed {
		t.Error("新窗口内应恢复配额")
	}
}

// TestTenantIsolation 验证一个租户的用量不影响另一个租户。
//
// 这是多租户限流的核心：若计数按全局累积，一个租户的突发流量
// 会把其他所有租户一起挡在门外。
func TestTenantIsolation(t *testing.T) {
	l := New(Config{Enabled: true, DefaultQPS: 3, IdleTTL: time.Minute})

	for i := 0; i < 3; i++ {
		l.Acquire("noisy")
	}
	if l.Acquire("noisy").Allowed {
		t.Fatal("noisy 应已超限")
	}

	// quiet 租户应为全新配额。
	for i := 0; i < 3; i++ {
		if !l.Acquire("quiet").Allowed {
			t.Fatalf("quiet 租户第 %d 次不应受影响", i)
		}
	}
}

// TestTenantOverride 验证租户级覆盖生效。
func TestTenantOverride(t *testing.T) {
	l := New(Config{
		Enabled:         true,
		DefaultQPS:      2,
		IdleTTL:         time.Minute,
		TenantOverrides: map[string]TenantLimit{"vip": {QPS: 10}},
	})

	for i := 0; i < 10; i++ {
		if !l.Acquire("vip").Allowed {
			t.Fatalf("vip 租户配额为 10，第 %d 次不应被拒", i)
		}
	}
	if l.Acquire("vip").Allowed {
		t.Error("vip 超过 10 次应被拒")
	}

	// 普通租户仍按默认配额。
	for i := 0; i < 2; i++ {
		if !l.Acquire("normal").Allowed {
			t.Fatalf("normal 租户按默认配额，第 %d 次不应被拒", i)
		}
	}
	if l.Acquire("normal").Allowed {
		t.Error("normal 超过默认配额应被拒")
	}
}

// TestConcurrencyLimit 验证并发上限通过计数而非请求速率生效。
//
// 对大模型网关而言并发限制往往比 QPS 更关键：单次请求可能持续数十秒，
// QPS 低但并发高同样会打满后端。
func TestConcurrencyLimit(t *testing.T) {
	l := New(Config{Enabled: true, DefaultBurst: 3, IdleTTL: time.Minute})

	// 并发占用 3 个名额。
	for i := 0; i < 3; i++ {
		if !l.Acquire("t1").Allowed {
			t.Fatalf("第 %d 个并发应放行", i)
		}
	}
	// 第 4 个应被拒。
	r := l.Acquire("t1")
	if r.Allowed {
		t.Fatal("超出并发上限应被拒")
	}
	if r.Dimension != "concurrency" {
		t.Errorf("拒绝维度应为 concurrency，实际 %s", r.Dimension)
	}

	// 释放一个后应能再进一个。
	l.Release("t1")
	if !l.Acquire("t1").Allowed {
		t.Error("释放后应能再获取名额")
	}
}

// TestReleaseNeverGoesNegative 验证重复释放不会把计数弄成负数。
//
// 负数会让该租户获得"额外"配额，等于绕过限流。
func TestReleaseNeverGoesNegative(t *testing.T) {
	l := New(Config{Enabled: true, DefaultBurst: 2, IdleTTL: time.Minute})

	l.Acquire("t1")
	for i := 0; i < 10; i++ {
		l.Release("t1")
	}

	// 并发计数归零后，应仍能正常获取 2 个名额。
	for i := 0; i < 2; i++ {
		if !l.Acquire("t1").Allowed {
			t.Fatalf("第 %d 个名额应可获取（计数不应为负）", i)
		}
	}
	if l.Acquire("t1").Allowed {
		t.Error("超出上限应被拒")
	}
}

// TestGlobalConcurrencyLimit 验证全局并发上限。
func TestGlobalConcurrencyLimit(t *testing.T) {
	l := New(Config{Enabled: true, GlobalBurst: 2, IdleTTL: time.Minute})

	if !l.Acquire("t1").Allowed {
		t.Fatal("第 1 个应放行")
	}
	if !l.Acquire("t2").Allowed {
		t.Fatal("第 2 个应放行")
	}
	r := l.Acquire("t3")
	if r.Allowed {
		t.Fatal("全局并发超限应被拒")
	}
	if r.Dimension != "global_concurrency" {
		t.Errorf("维度应为 global_concurrency，实际 %s", r.Dimension)
	}
}

// TestGlobalQPSLimit 验证全局 QPS 上限。
func TestGlobalQPSLimit(t *testing.T) {
	l := New(Config{Enabled: true, GlobalQPS: 4, IdleTTL: time.Minute})

	allowed := 0
	for i := 0; i < 10; i++ {
		if l.Acquire(string(rune('a' + i))).Allowed {
			allowed++
		}
	}
	if allowed != 4 {
		t.Errorf("全局 QPS=4 应放行 4 次，实际 %d", allowed)
	}
}

// TestQueuedRequestOnTenantRejectionRollsBackGlobal 验证租户级被拒时回滚全局名额。
//
// 若不回滚，全局并发计数会被"被拒的请求"永久占用，
// 最终导致所有租户都无法通过——限流器把自己锁死。
func TestQueuedRequestOnTenantRejectionRollsBackGlobal(t *testing.T) {
	l := New(Config{
		Enabled:      true,
		GlobalBurst:  100,
		DefaultBurst: 1,
		IdleTTL:      time.Minute,
	})

	// 占满租户级并发。
	if !l.Acquire("t1").Allowed {
		t.Fatal("第 1 个应放行")
	}
	// 第 2 个被租户级拒绝，此时全局名额应被回滚。
	if l.Acquire("t1").Allowed {
		t.Fatal("租户级并发超限应被拒")
	}

	// 全局在途应只剩 1（来自成功的那次），而不是 2。
	st := l.Stats()
	if st.GlobalInflight != 1 {
		t.Errorf("被拒请求不应占用全局名额，期望 1，实际 %d", st.GlobalInflight)
	}
}

// TestPurgeIdle 验证空闲租户被回收。
//
// 这是安全要求：租户 ID 来自请求头，若不回收，随机租户 ID 可以
// 制造无限多的计数条目，把限流器变成内存耗尽攻击面。
func TestPurgeIdle(t *testing.T) {
	l := New(Config{Enabled: true, DefaultQPS: 10, IdleTTL: 50 * time.Millisecond})

	for i := 0; i < 100; i++ {
		tenant := "tenant-" + string(rune('a'+i%26)) + string(rune('0'+i/26))
		if l.Acquire(tenant).Allowed {
			l.Release(tenant)
		}
	}
	if st := l.Stats(); st.ActiveTenants == 0 {
		t.Fatal("应已建立租户记录")
	}

	time.Sleep(80 * time.Millisecond)
	removed := l.PurgeIdle()
	if removed == 0 {
		t.Error("应回收空闲租户")
	}
	if st := l.Stats(); st.ActiveTenants != 0 {
		t.Errorf("回收后不应有活跃租户，实际 %d", st.ActiveTenants)
	}
}

// TestPurgeSkipsInflightTenants 验证有在途请求的租户不被回收。
//
// 若被回收，该租户的并发计数会丢失，下次请求从 0 开始，
// 等于绕过了并发限制。
func TestPurgeSkipsInflightTenants(t *testing.T) {
	l := New(Config{Enabled: true, DefaultBurst: 1, IdleTTL: 30 * time.Millisecond})

	if !l.Acquire("busy").Allowed {
		t.Fatal("应放行")
	}
	time.Sleep(60 * time.Millisecond)

	l.PurgeIdle()

	// busy 的并发名额仍被占用，因此第二个请求应被拒。
	if l.Acquire("busy").Allowed {
		t.Error("有在途请求的租户不应被回收，其并发限制应仍生效")
	}
}

// TestStats 验证统计口径。
func TestStats(t *testing.T) {
	l := New(Config{Enabled: true, DefaultQPS: 2, IdleTTL: time.Minute})

	l.Acquire("t1")
	l.Acquire("t1")
	l.Acquire("t1") // 被拒

	st := l.Stats()
	if st.Allowed != 2 {
		t.Errorf("放行数应为 2，实际 %d", st.Allowed)
	}
	if st.Rejected != 1 {
		t.Errorf("拒绝数应为 1，实际 %d", st.Rejected)
	}
}

// TestRetryAfterPositive 验证被拒时给出正的重试等待时间。
func TestRetryAfterPositive(t *testing.T) {
	l := New(Config{Enabled: true, DefaultQPS: 1, IdleTTL: time.Minute})

	l.Acquire("t1")
	r := l.Acquire("t1")
	if r.Allowed {
		t.Fatal("应被拒")
	}
	if r.RetryAfter <= 0 {
		t.Errorf("RetryAfter 应为正，实际 %v", r.RetryAfter)
	}
	if r.Limit != 1 {
		t.Errorf("Limit 应为 1，实际 %d", r.Limit)
	}
}

// TestConcurrentAcquireRelease 验证并发下计数不串（配合 -race 使用）。
func TestConcurrentAcquireRelease(t *testing.T) {
	l := New(Config{Enabled: true, DefaultQPS: 100000, DefaultBurst: 100000, IdleTTL: time.Minute})

	var wg sync.WaitGroup
	var allowed atomic.Int64

	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			tenant := "t" + string(rune('0'+worker%4))
			for i := 0; i < 500; i++ {
				if l.Acquire(tenant).Allowed {
					allowed.Add(1)
					l.Release(tenant)
				}
			}
		}(w)
	}
	wg.Wait()

	if allowed.Load() == 0 {
		t.Error("高配额下应有请求被放行")
	}
	st := l.Stats()
	if st.GlobalInflight != 0 {
		t.Errorf("全部释放后全局在途应为 0，实际 %d", st.GlobalInflight)
	}
}

func TestConcurrentTenantShardsRespectGlobalLimits(t *testing.T) {
	const tenants, global = 256, 37
	for _, globalQPS := range []int{0, global} {
		limiter := New(Config{Enabled: true, DefaultBurst: 1, GlobalBurst: global, GlobalQPS: globalQPS})
		start := make(chan struct{})
		results := make(chan Result, tenants)
		for i := 0; i < tenants; i++ {
			go func() {
				<-start
				results <- limiter.Acquire(strconv.Itoa(i))
			}()
		}
		close(start)
		accepted := make([]string, 0, global)
		for i := 0; i < tenants; i++ {
			if result := <-results; result.Allowed {
				accepted = append(accepted, result.Tenant)
			} else if result.Dimension != "global_concurrency" {
				t.Fatalf("unexpected rejection: %+v", result)
			}
		}
		if got := limiter.Stats(); len(accepted) != global || got.GlobalInflight != global ||
			got.Allowed != global || got.Rejected != tenants-global {
			t.Fatalf("accepted=%d stats=%+v", len(accepted), got)
		}
		var wg sync.WaitGroup
		for _, tenant := range accepted {
			wg.Go(func() { limiter.Release(tenant) })
		}
		wg.Wait()
		if got := limiter.Stats().GlobalInflight; got != 0 {
			t.Fatalf("global count after release = %d", got)
		}
	}
}

func TestConcurrentGlobalQPSAcrossWindows(t *testing.T) {
	const limit, workers, requests = 37, 16, 16
	l := New(Config{Enabled: true, GlobalQPS: limit, DefaultQPS: requests * 2})
	for round := 0; round < 2; round++ {
		l.globalWindow.Store(&globalQPSWindow{end: time.Now().Add(-time.Second)})
		var allowed atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range workers {
			wg.Go(func() {
				tenant := strconv.Itoa(i)
				<-start
				for range requests {
					result := l.Acquire(tenant)
					if result.Allowed {
						allowed.Add(1)
						l.Release(tenant)
					} else if result.Dimension != "global_qps" {
						t.Errorf("unexpected rejection: %+v", result)
					}
				}
			})
		}
		close(start)
		wg.Wait()
		if n := allowed.Load(); n != limit {
			t.Fatalf("window %d admitted %d, want %d", round, n, limit)
		}
	}
}

func BenchmarkLimiterParallelGlobalQPS(b *testing.B) {
	limiter := New(Config{Enabled: true, DefaultBurst: 1, GlobalQPS: math.MaxInt})
	var next atomic.Uint64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		tenant := strconv.FormatUint(next.Add(1), 10)
		for pb.Next() {
			if !limiter.Acquire(tenant).Allowed {
				b.Error("isolated tenant was rejected")
			}
			limiter.Release(tenant)
		}
	})
}

func BenchmarkLimiterParallelTenants(b *testing.B) {
	limiter := New(Config{Enabled: true, DefaultBurst: 1})
	var next atomic.Uint64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		tenant := strconv.FormatUint(next.Add(1), 10)
		for pb.Next() {
			if !limiter.Acquire(tenant).Allowed {
				b.Error("isolated tenant was rejected")
			}
			limiter.Release(tenant)
		}
	})
}
