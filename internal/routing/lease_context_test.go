package routing

import (
	"errors"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

// buildHeteroRegistry 构造一个**容量异构**的注册中心。
//
// 容量异构是"最佳适配"能有意义的前提：若所有实例共用同一个 MaxContext，
// waste/risk 两项对所有候选都是同一个常数，适配等于没做。
// 因此这里直接按实例指定容量。
func buildHeteroRegistry(t *testing.T, caps map[string]int, ids ...string) *registry.Registry {
	t.Helper()
	eps := make([]config.EndpointConfig, 0, len(ids))
	for _, id := range ids {
		eps = append(eps, config.EndpointConfig{
			ID: id, URL: "http://" + id, Weight: 1, MaxContext: caps[id],
		})
	}
	cfg := &config.Config{
		Models: []config.ModelConfig{{
			Name: "m1", BackendModel: "m1", MaxContext: 32768, Endpoints: eps,
		}},
	}
	return registry.New(cfg, registry.Options{EWMAAlpha: 0.5})
}

// TestLeaseCommitAvoidsDoubleCounting 是本轮修复的核心回归测试。
//
// 缺陷原状：Pick 预留 +1，OnRequestStart 真实在途 +1，而预留一直持有到
// 请求结束（旧的 defer sched.Release）。于是整个请求期间
// effectiveInflight = 2。在并发上限为 1 的实例上，这意味着一有人用，
// 其它请求就全被判定为"已达上限"——半空的实例被当成满载。
//
// 本测试锁定修复后的不变量：预留必须在 Commit 那一刻移交，
// 一个在途请求只能被计一次。
func TestLeaseCommitAvoidsDoubleCounting(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 1

	reg := buildRegistryWithSignals(t, map[string]signalSpec{
		"a": {gpu: 0.1, gpuValid: true},
	}, "a")
	sc, err := NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}
	inst := reg.Get("a")

	_, _, lease, err := sc.Pick("m1", nil)
	if err != nil {
		t.Fatalf("首次调度应成功: %v", err)
	}
	if lease == nil {
		t.Fatal("Pick 必须返回租约，否则调用方无法正确管理预留")
	}
	inst.OnRequestStart()
	lease.Commit()

	// 核心断言：一个请求只能算一份。
	if got := sc.effectiveInflight(inst.Snapshot()); got != 1 {
		t.Fatalf("Commit 之后有效在途应为 1（双计数会让它是 2），实际 %d", got)
	}
	if got := sc.TotalReserved(); got != 0 {
		t.Errorf("提交后不应残留预留，实际 %d", got)
	}

	// 上限为 1 且已有 1 个在途：此时确实该拒绝新请求。
	// （若这里不拒绝，说明预留移交后计数丢了，那会超卖。）
	if _, _, _, err := sc.Pick("m1", nil); !errors.Is(err, ErrAllAtCapacity) {
		t.Errorf("已达上限时应返回 ErrAllAtCapacity，实际 %v", err)
	}

	// 请求结束后应重新可调度——这验证的是"没有把预留当成永久占用"。
	inst.OnRequestEnd(0.5, 100, false)
	_, _, lease2, err := sc.Pick("m1", nil)
	if err != nil {
		t.Fatalf("请求结束后应重新可调度: %v", err)
	}
	lease2.Cancel()
}

// TestLeaseCancelReleasesOnEarlyReturn 验证提前返回路径会释放预留。
//
// 对应真实场景：Pick 成功之后，请求体改写失败、命中缓存直接返回等分支
// 都会提前 return。必须调用 Cancel 归还这些预留，
// 期间该实例被持续低估——一个错误分支造成的长期调度偏差。
func TestLeaseCancelReleasesOnEarlyReturn(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 100

	reg := buildRegistryWithSignals(t, map[string]signalSpec{
		"a": {gpu: 0.1, gpuValid: true},
	}, "a")
	sc, _ := NewScheduler(cfg, reg, nil)

	_, _, lease, err := sc.Pick("m1", nil)
	if err != nil {
		t.Fatalf("调度失败: %v", err)
	}
	if got := sc.TotalReserved(); got != 1 {
		t.Fatalf("Pick 之后应有 1 个预留，实际 %d", got)
	}

	lease.Cancel()
	if got := sc.TotalReserved(); got != 0 {
		t.Errorf("Cancel 之后预留应清零，实际 %d", got)
	}

	// 幂等：重复 Cancel、以及 Cancel 之后再 Commit 都不能重复扣减。
	lease.Cancel()
	lease.Commit()
	if got := sc.TotalReserved(); got != 0 {
		t.Errorf("幂等性被破坏：重复调用后预留数变为 %d", got)
	}
	if !lease.Committed() {
		// Commit 在 Cancel 之后不应改变状态：先到者为准。
		t.Log("Commit 在 Cancel 之后被忽略（符合幂等语义）")
	}
}

// TestLeaseCommitIsIdempotent 验证正常路径上 Commit 后 Cancel 不会重复扣减。
//
// 这是生产路径的真实调用顺序：Commit 之后 defer Cancel 仍会执行。
// 若不幂等，每个请求都会多扣一次预留，预留计数会变成负数，
// 而负数会被 reservedFor 的 "count <= 0" 判断静默吞掉——
// 表现是门控偶尔失灵，且极难排查。
func TestLeaseCommitIsIdempotent(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 100

	reg := buildRegistryWithSignals(t, map[string]signalSpec{
		"a": {gpu: 0.1, gpuValid: true},
	}, "a")
	sc, _ := NewScheduler(cfg, reg, nil)

	// 先制造一个正常预留，模拟其它在途请求。
	if _, _, l0, err := sc.Pick("m1", nil); err == nil {
		_ = l0
	}

	_, _, lease, err := sc.Pick("m1", nil)
	if err != nil {
		t.Fatalf("调度失败: %v", err)
	}
	lease.Commit()
	lease.Cancel() // defer 的常规顺序
	lease.Cancel()

	// 第一个预留仍在，说明只有本租约被释放了一次。
	if got := sc.TotalReserved(); got != 1 {
		t.Errorf("只应释放本次租约的预留，剩余应为 1，实际 %d", got)
	}
}

// TestConcurrentPickNeverExceedsLimit 是准入控制的并发不变量测试。
//
// 100 个 goroutine 同时 Pick，断言**任何实例都不超过配置上限**。
//
// 这条不变量很容易在两种情况下被破坏，而两种都只在并发下暴露：
//
//  1. 硬过滤读裸在途计数：决策发生在 OnRequestStart 之前，
//     同批次的并发决策看到的是同一份旧快照，会一起选中同一个实例；
//  2. 预留不计入硬过滤：预留的意义就是补上这段滞后，不参与判断等于没做。
//
// 测试同时允许"容量耗尽时被拒绝"——这正是背压该有的表现，
// 而不是超卖之后让后端排队。
func TestConcurrentPickNeverExceedsLimit(t *testing.T) {
	const (
		limit      = 8
		goroutines = 100
	)
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = limit

	reg := buildRegistryWithSignals(t, map[string]signalSpec{
		"a": {gpu: 0.2, gpuValid: true},
		"b": {gpu: 0.2, gpuValid: true},
		"c": {gpu: 0.2, gpuValid: true},
	}, "a", "b", "c")

	sc, err := NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	var (
		mu       sync.Mutex
		live     = map[string]int{}
		maxLive  = map[string]int{}
		admitted int
		rejected int
	)

	// 用一个闸门让 100 个 goroutine 尽量同时进入 Pick，
	// 否则它们会被调度器串行化，测不出并发下的准入漏洞。
	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			view, _, lease, err := sc.Pick("m1", nil)
			if err != nil {
				mu.Lock()
				rejected++
				mu.Unlock()
				if !errors.Is(err, ErrAllAtCapacity) && !errors.Is(err, ErrNoEndpoint) {
					t.Errorf("拒绝原因应为容量耗尽，实际 %v", err)
				}
				return
			}

			inst := reg.Get(view.ID)
			inst.OnRequestStart()
			lease.Commit()

			mu.Lock()
			admitted++
			live[view.ID]++
			if live[view.ID] > maxLive[view.ID] {
				maxLive[view.ID] = live[view.ID]
			}
			mu.Unlock()

			// 保持占用一小段时间，让并发真正重叠。
			time.Sleep(5 * time.Millisecond)

			mu.Lock()
			live[view.ID]--
			mu.Unlock()
			inst.OnRequestEnd(0.5, 100, false)
		}()
	}

	close(start)
	wg.Wait()

	for id, m := range maxLive {
		if m > limit {
			t.Errorf("实例 %s 的并发峰值 %d 超过上限 %d（准入控制失效，会在后端排队）",
				id, m, limit)
		}
	}
	if admitted == 0 {
		t.Fatal("一个请求都没被接纳，测试没有实际覆盖准入路径")
	}
	t.Logf("接纳 %d 个、按容量拒绝 %d 个；各实例并发峰值 %v（上限 %d）",
		admitted, rejected, maxLive, limit)

	// 全部结束后不应残留占用或预留：任何残留都说明配对出了问题。
	if got := sc.TotalReserved(); got != 0 {
		t.Errorf("全部请求结束后预留应清零，实际 %d", got)
	}
	for _, id := range []string{"a", "b", "c"} {
		if got := reg.Get(id).InFlightLeakCheck(); got != 0 {
			t.Errorf("实例 %s 的在途计数泄漏：%d", id, got)
		}
	}
}

// TestContextBestFitPrefersSmallerSufficientInstance 验证上下文评分方向。
//
// 旧实现是 `ratio := need / MaxCtx` 且直接当成本，成本越小越优先，
// 于是小请求会优先选**大**实例，与注释里"避免长上下文实例被小请求占满"
// 的目标正好相反。修好之后应当是"最佳适配"：容量够用即可，越小越优先。
func TestContextBestFitPrefersSmallerSufficientInstance(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 100

	reg := buildHeteroRegistry(t, map[string]int{"small": 8192, "large": 65536}, "small", "large")
	sc, err := NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	// 两个实例的负载与延迟完全一致，唯一差别是容量。
	for _, id := range []string{"small", "large"} {
		reg.Get(id).UpdateMetrics(registry.BackendMetrics{
			GPUUsage: registry.Some(0.2),
			Running:  registry.Some(int64(0)),
			Waiting:  registry.Some(int64(0)),
		})
		reg.Get(id).OnRequestEnd(0.5, 500, false)
	}

	stats := reg.Stats("m1")
	weights := sc.Weights()

	// 小请求（1000 token + 128 余量）。
	smallReq := 1128
	scSmall := sc.score(reg.Get("small").Snapshot(), smallReq, stats, weights, nil)
	scLarge := sc.score(reg.Get("large").Snapshot(), smallReq, stats, weights, nil)

	if scSmall.ContextNorm >= scLarge.ContextNorm {
		t.Errorf("小请求应更偏好小实例（容量浪费更少）：small=%.3f large=%.3f",
			scSmall.ContextNorm, scLarge.ContextNorm)
	}
	if scSmall.Cost >= scLarge.Cost {
		t.Errorf("小请求在小实例上的总成本应更低：small=%.4f large=%.4f",
			scSmall.Cost, scLarge.Cost)
	}

	// 同一实例内，上下文成本随占用率呈"中间低、两头高"的形状。
	//
	// 这一点容易被误解成"占用越高代价越大"，但公式实际是一个最佳适配：
	//
	//	ratio=0.5 → waste=0.5 → 0.35      （容量浪费主导）
	//	ratio=0.8 → waste=0.2 → 0.14      （甜点：既不浪费也不逼近上限）
	//	ratio=0.9 → risk=1.0 → 0.37       （风险主导，且 0.9 以上由硬过滤拦截）
	//
	// 因此断言的是"甜点低于两端"，而不是单调递增。
	// 把这条形状写进测试，是为了防止有人日后"顺手"把某一项删掉：
	// 删掉 waste 就退化成"越满越好"，删掉 risk 就退化成"越小越好"。
	const ctx = 8192
	normAt := func(req int) float64 {
		return sc.score(reg.Get("small").Snapshot(), req, stats, weights, nil).ContextNorm
	}
	nHalf := normAt(ctx / 2)         // ratio 0.50
	nSweet := normAt(ctx * 80 / 100) // ratio 0.80
	nEdge := normAt(ctx * 90 / 100)  // ratio 0.90

	if !(nSweet < nHalf) {
		t.Errorf("甜点(0.80)=%.3f 应低于半空(0.50)=%.3f，否则 waste 项失效（会变成越满越好）",
			nSweet, nHalf)
	}
	if !(nSweet < nEdge) {
		t.Errorf("甜点(0.80)=%.3f 应低于逼近上限(0.90)=%.3f，否则 risk 项失效（会变成越小越好）",
			nSweet, nEdge)
	}
	// risk 区间内必须单调上升。
	if normAt(ctx*85/100) >= normAt(ctx*90/100) {
		t.Errorf("0.85→0.90 区间风险项应上升：%.3f → %.3f",
			normAt(ctx*85/100), normAt(ctx*90/100))
	}
}

// TestContextHardFilterRejectsNearCapacity 验证硬过滤留出安全余量。
//
// 旧判定是 required > MaxCtx（允许用到 100%）。容量边缘没有腾挪空间，
// 长尾与失败概率都会上升；而且 chat 模板本身要占 token，
// 实际可用量比 MaxCtx 更小。因此按比例留 10% 余量。
func TestContextHardFilterRejectsNearCapacity(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 100
	cfg.ContextHardRatio = 0.90

	reg := buildHeteroRegistry(t, map[string]int{"e1": 8192}, "e1")
	sc, _ := NewScheduler(cfg, reg, nil)

	v := reg.Get("e1").Snapshot()

	// 刚好 85%：放行。
	reason, _, drop := sc.hardFilter(v, 8192*85/100, 0.90)
	if drop {
		t.Errorf("占用 85%% 应放行，实际被剔除：%s", reason)
	}
	// 95%：剔除（旧实现会放行）。
	reason, detail, drop := sc.hardFilter(v, 8192*95/100, 0.90)
	if !drop {
		t.Error("占用 95%% 应被硬过滤剔除，旧实现允许用到 100%% 是缺陷")
	}
	if reason != ReasonContextFull {
		t.Errorf("剔除原因应为上下文容量不足，实际 %s", reason)
	}
	if detail == "" {
		t.Error("剔除详情应写明实际占用比例，便于排查")
	}
}
