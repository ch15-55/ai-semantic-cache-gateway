package routing

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"sync/atomic"
	"testing"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

// testLoadGate 是 loadGate 的测试包装：只验证**绝对负载**门控，
// 因此传入一个"单健康实例、无在途"的中性统计，使公平份额门控不生效。
//
// 公平份额门控由 TestFairShareGate* 系列单独覆盖。
func testLoadGate(sig registry.Signals) float64 {
	sc, err := NewScheduler(DefaultConfig(), nil, nil)
	if err != nil {
		// DefaultConfig 一定合法，这里不会失败。
		panic(err)
	}
	return sc.loadGate(sig, registry.ClusterStats{
		HealthyCount:     1, // 单实例：公平份额门控不参与
		TotalConcurrency: 0,
	})
}

// fakeAffinity 是可控的亲和度提供者。
type fakeAffinity struct {
	weights map[string]float64
	// calls 记录被查询的实例，用于验证"每个候选查询一次"。
	calls atomic.Int64
}

func (f *fakeAffinity) Affinity(model, instanceID string, body []byte) float64 {
	f.calls.Add(1)
	return f.weights[instanceID]
}

func buildRegistryWithSignals(t *testing.T, specs map[string]signalSpec, ids ...string) *registry.Registry {
	t.Helper()
	eps := make([]config.EndpointConfig, 0, len(ids))
	for _, id := range ids {
		eps = append(eps, config.EndpointConfig{ID: id, URL: "http://" + id, Weight: 1})
	}
	cfg := &config.Config{
		Models: []config.ModelConfig{{
			Name: "m1", BackendModel: "m1", MaxContext: 32768, Endpoints: eps,
		}},
	}
	reg := registry.New(cfg, registry.Options{EWMAAlpha: 0.5})
	for id, spec := range specs {
		inst := reg.Get(id)
		if inst == nil {
			t.Fatalf("实例 %s 不存在", id)
		}
		inst.UpdateMetrics(registry.BackendMetrics{
			GPUUsage: registry.Optional[float64]{Value: spec.gpu, Valid: spec.gpuValid},
			Running:  registry.Some(spec.running),
			Waiting:  registry.Some(spec.queue),
		})
	}
	return reg
}

// signalSpec 描述要注入的负载信号。
type signalSpec struct {
	gpu      float64
	gpuValid bool
	running  int64
	queue    int64
}

// TestLoadGateIdleInstance 验证完全空闲的实例门控系数为 1。
func TestLoadGateIdleInstance(t *testing.T) {
	gate := testLoadGate(registry.Signals{
		GPUUsage:          0,
		GPUValid:          true,
		QueueDepth:        0,
		QueueDepthVal:     true,
		BackendRunning:    0,
		BackendRunningVal: true,
		EWMAErrorRate:     0,
	})
	if gate != 1.0 {
		t.Errorf("空闲实例的门控系数应为 1，实际 %v", gate)
	}
}

// TestLoadGateSaturatedByGPU 验证显存打满时门控系数归零。
//
// 这是本设计的核心保障：显存已满的实例不应因为"可能缓存了该前缀"
// 而继续接收流量。
func TestLoadGateSaturatedByGPU(t *testing.T) {
	gate := testLoadGate(registry.Signals{
		GPUUsage:          1.0,
		GPUValid:          true,
		QueueDepth:        0,
		QueueDepthVal:     true,
		BackendRunningVal: true,
	})
	if gate != 0 {
		t.Errorf("显存打满时门控系数应为 0，实际 %v", gate)
	}
}

// TestLoadGateSaturatedByQueue 验证队列排满时门控系数归零。
func TestLoadGateSaturatedByQueue(t *testing.T) {
	gate := testLoadGate(registry.Signals{
		GPUValid:          true,
		GPUUsage:          0,
		QueueDepth:        16, // 归一化上界
		QueueDepthVal:     true,
		BackendRunningVal: true,
	})
	if gate != 0 {
		t.Errorf("队列排满时门控系数应为 0，实际 %v", gate)
	}
}

// TestLoadGateTakesMinimumAcrossDimensions 验证门控取各维度最紧张的一个。
//
// 取最小值而不是平均值：只要有一个维度饱和，这个实例就不适合再接收
// "为了亲和"的流量。平均值会让"显存有余量但队列排满"这种情况看起来还行，
// 实际把请求送过去只会继续排队。
func TestLoadGateTakesMinimumAcrossDimensions(t *testing.T) {
	gate := testLoadGate(registry.Signals{
		GPUUsage:          0.0, // 完全空闲
		GPUValid:          true,
		QueueDepth:        0,
		QueueDepthVal:     true,
		BackendRunning:    32, // 并发饱和
		BackendRunningVal: true,
	})
	if gate != 0 {
		t.Errorf("并发饱和时门控应取该维度的 0，实际 %v", gate)
	}
}

// TestLoadGateInvalidGPUIsNeutral 验证显存信号缺失时按不确定处理（0.5）。
//
// 与评分逻辑保持一致：把"采集不到"当成 0 会让一个满载但监控中断的实例
// 看起来完全空闲，从而拿到满额亲和奖励。
func TestLoadGateInvalidGPUIsNeutral(t *testing.T) {
	gate := testLoadGate(registry.Signals{
		GPUValid:          false,
		QueueDepthVal:     false,
		BackendRunningVal: false,
	})
	if gate != 0.5 {
		t.Errorf("信号全缺失时门控应为 0.5，实际 %v", gate)
	}
}

// TestLoadGateErrorRateZeroesGate 验证高错误率实例即使空闲也拿不到亲和奖励。
func TestLoadGateErrorRateZeroesGate(t *testing.T) {
	gate := testLoadGate(registry.Signals{
		GPUUsage:          0,
		GPUValid:          true,
		QueueDepth:        0,
		QueueDepthVal:     true,
		BackendRunning:    0,
		BackendRunningVal: true,
		EWMAErrorRate:     1.0,
	})
	if gate != 0 {
		t.Errorf("错误率拉满时门控应为 0，实际 %v", gate)
	}
}

// TestLoadGateNeverNegative 验证门控系数不会为负。
func TestLoadGateNeverNegative(t *testing.T) {
	// 构造越界输入：显存 1.5、并发 1000。
	gate := testLoadGate(registry.Signals{
		GPUUsage:          1.5,
		GPUValid:          true,
		QueueDepth:        1000,
		QueueDepthVal:     true,
		BackendRunning:    1000,
		BackendRunningVal: true,
		EWMAErrorRate:     5,
	})
	if gate < 0 || math.IsNaN(gate) {
		t.Errorf("门控系数不应为负或 NaN，实际 %v", gate)
	}
}

// TestAffinityBonusScaledByGate 验证亲和奖励确实被门控缩放。
func TestAffinityBonusScaledByGate(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 100
	sc, err := NewScheduler(cfg, buildRegistryWithSignals(t, map[string]signalSpec{
		"busy": {gpu: 0.9, gpuValid: true, queue: 0, running: 0},
		"idle": {gpu: 0.0, gpuValid: true, queue: 0, running: 0},
	}, "busy", "idle"), nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	aff := &fakeAffinity{weights: map[string]float64{"busy": 1.0, "idle": 1.0}}
	sc.SetAffinityProvider(aff)

	views := sc.reg.Instances("m1")
	stats := sc.reg.Stats("m1")

	var busyB, idleB ScoreBreakdown
	for _, v := range views {
		b := sc.score(v, 100, stats, sc.Weights(), nil)
		if v.ID == "busy" {
			busyB = b
		} else {
			idleB = b
		}
	}

	// 两者原始亲和度相同（都是 1.0）。
	if busyB.AffinityRaw != 1.0 || idleB.AffinityRaw != 1.0 {
		t.Fatalf("原始亲和度应都是 1.0，实际 busy=%v idle=%v", busyB.AffinityRaw, idleB.AffinityRaw)
	}
	// 但门控后 busy 的亲和度应明显低于 idle。
	if busyB.AffinityGate >= idleB.AffinityGate {
		t.Errorf("忙碌实例的门控系数应更低：busy=%v idle=%v", busyB.AffinityGate, idleB.AffinityGate)
	}
	if busyB.AffinityNorm >= idleB.AffinityNorm {
		t.Errorf("忙碌实例的最终亲和度应更低：busy=%v idle=%v", busyB.AffinityNorm, idleB.AffinityNorm)
	}
	// 忙碌实例（显存 0.9）的门控应约为 0.1。
	if math.Abs(busyB.AffinityGate-0.1) > 0.01 {
		t.Errorf("显存 0.9 的实例门控应约为 0.1，实际 %v", busyB.AffinityGate)
	}
}

// TestAffinityDoesNotOverrideLoadProtection 是本项最重要的一条测试。
//
// 场景：实例 A 有完美亲和（缓存了该前缀）但已接近饱和；
// 实例 B 没有亲和但完全空闲。
//
// 期望：调度器仍然选 B。
// 若选 A，说明亲和压倒了负载保护——那会把流量持续堆到少数热点实例上，
// 直接推高 P99，而 P99 正是决赛的核心指标。
func TestAffinityDoesNotOverrideLoadProtection(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 100
	sc, err := NewScheduler(cfg, buildRegistryWithSignals(t, map[string]signalSpec{
		// saturated：有亲和但显存几乎打满
		"saturated": {gpu: 0.99, gpuValid: true, queue: 0, running: 0},
		// fresh：无亲和但完全空闲，且 TTFT 更优
		"fresh": {gpu: 0.0, gpuValid: true, queue: 0, running: 0},
	}, "saturated", "fresh"), nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	// saturated 的 TTFT 更差（它更忙），fresh 更快。
	sc.reg.Get("saturated").OnRequestEnd(0.5, 2000, false)
	sc.reg.Get("fresh").OnRequestEnd(0.5, 200, false)

	aff := &fakeAffinity{weights: map[string]float64{
		"saturated": 1.0, // 完美亲和
		"fresh":     0.0, // 没有亲和
	}}
	sc.SetAffinityProvider(aff)

	counts := map[string]int{}
	for i := 0; i < 100; i++ {
		view, _, _, err := sc.Pick("m1", nil)
		if err != nil {
			t.Fatalf("调度失败: %v", err)
		}
		counts[view.ID]++
	}

	if counts["fresh"] <= counts["saturated"] {
		t.Errorf("负载保护应压过亲和：空闲实例应获得更多流量，实际 fresh=%d saturated=%d",
			counts["fresh"], counts["saturated"])
	}
	if float64(counts["fresh"])/100.0 < 0.8 {
		t.Errorf("空闲实例占比应超过 80%%，实际 %d/100", counts["fresh"])
	}
}

// TestAffinityWinsWhenLoadComparable 验证负载相近时亲和确实起作用。
//
// 这是另一侧：门控不能把亲和压得完全无效，否则这条优化路径等于没做。
func TestAffinityWinsWhenLoadComparable(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 100
	// 两个实例负载完全相同、TTFT 完全相同，唯一区别是亲和。
	sc, err := NewScheduler(cfg, buildRegistryWithSignals(t, map[string]signalSpec{
		"cached": {gpu: 0.2, gpuValid: true, queue: 0, running: 0},
		"other":  {gpu: 0.2, gpuValid: true, queue: 0, running: 0},
	}, "cached", "other"), nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	sc.reg.Get("cached").OnRequestEnd(0.5, 500, false)
	sc.reg.Get("other").OnRequestEnd(0.5, 500, false)

	aff := &fakeAffinity{weights: map[string]float64{"cached": 1.0, "other": 0.0}}
	sc.SetAffinityProvider(aff)

	counts := map[string]int{}
	for i := 0; i < 200; i++ {
		view, _, lease, err := sc.Pick("m1", nil)
		if err != nil {
			t.Fatalf("调度失败: %v", err)
		}
		counts[view.ID]++
		// 走完整的生产生命周期，避免预留泄漏污染后续决策。
		inst := sc.reg.Get(view.ID)
		inst.OnRequestStart()
		lease.Commit()
		inst.OnRequestEnd(0.5, 0, false)
	}

	if counts["cached"] <= counts["other"] {
		t.Errorf("负载相同时有亲和的实例应获得更多流量，实际 cached=%d other=%d",
			counts["cached"], counts["other"])
	}
	if float64(counts["cached"])/200.0 < 0.7 {
		t.Errorf("有亲和的实例占比应超过 70%%，实际 %d/200", counts["cached"])
	}
}

// TestNoAffinityProviderIsSafe 验证未设置亲和提供者时不影响调度。
func TestNoAffinityProviderIsSafe(t *testing.T) {
	cfg := DefaultConfig()
	sc, err := NewScheduler(cfg, buildRegistryWithSignals(t, map[string]signalSpec{
		"a": {gpu: 0.1, gpuValid: true},
		"b": {gpu: 0.1, gpuValid: true},
	}, "a", "b"), nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	for i := 0; i < 20; i++ {
		if _, _, _, err := sc.Pick("m1", nil); err != nil {
			t.Fatalf("无亲和提供者时调度失败: %v", err)
		}
	}
}

// TestAffinityQueriedOncePerCandidate 验证亲和度按候选数查询。
func TestAffinityQueriedOncePerCandidate(t *testing.T) {
	cfg := DefaultConfig()
	sc, err := NewScheduler(cfg, buildRegistryWithSignals(t, map[string]signalSpec{
		"a": {gpu: 0.1, gpuValid: true},
		"b": {gpu: 0.1, gpuValid: true},
		"c": {gpu: 0.1, gpuValid: true},
	}, "a", "b", "c"), nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	aff := &fakeAffinity{weights: map[string]float64{}}
	sc.SetAffinityProvider(aff)

	if _, _, _, err := sc.Pick("m1", nil); err != nil {
		t.Fatalf("调度失败: %v", err)
	}
	if calls := aff.calls.Load(); calls != 3 {
		t.Errorf("3 个候选应查询 3 次亲和，实际 %d 次", calls)
	}
}

// TestAffinityDecayAffectsScore 验证亲和度衰减会降低其收益。
func TestAffinityDecayAffectsScore(t *testing.T) {
	cfg := DefaultConfig()
	sc, err := NewScheduler(cfg, buildRegistryWithSignals(t, map[string]signalSpec{
		"a": {gpu: 0.1, gpuValid: true},
	}, "a"), nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	// 用两个不同亲和度的假提供者，比较成本差异。
	high := &fakeAffinity{weights: map[string]float64{"a": 1.0}}
	sc.SetAffinityProvider(high)
	stats := sc.reg.Stats("m1")
	view := sc.reg.Instances("m1")[0]
	highCost := sc.score(view, 100, stats, sc.Weights(), nil).Cost

	low := &fakeAffinity{weights: map[string]float64{"a": 0.1}}
	sc.SetAffinityProvider(low)
	lowCost := sc.score(view, 100, stats, sc.Weights(), nil).Cost

	if highCost >= lowCost {
		t.Errorf("亲和度高的实例成本应更低：high=%v low=%v", highCost, lowCost)
	}
}

type keyedTestAffinity struct {
	observed map[string]map[string]float64
}

func (k *keyedTestAffinity) PrefixKey(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	var payload struct {
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || len(payload.Messages) == 0 {
		return ""
	}
	sum := sha256.Sum256([]byte(payload.Messages[0].Content))
	return hex.EncodeToString(sum[:])
}

func (k *keyedTestAffinity) Affinity(model, instanceID string, body []byte) float64 {
	return k.AffinityFromKey(model, instanceID, k.PrefixKey(body))
}

func (k *keyedTestAffinity) AffinityFromKey(_, instanceID, key string) float64 {
	if k == nil || key == "" {
		return 0
	}
	return k.observed[key][instanceID]
}

func (k *keyedTestAffinity) observe(body []byte, instanceID string) {
	key := k.PrefixKey(body)
	if key == "" {
		return
	}
	if k.observed == nil {
		k.observed = make(map[string]map[string]float64)
	}
	if k.observed[key] == nil {
		k.observed[key] = make(map[string]float64)
	}
	k.observed[key][instanceID] = 1.0
}

func TestLoadGateHighConcurrencyScalesRunningNorm(t *testing.T) {
	cfg125 := DefaultConfig()
	cfg125.MaxConcurrencyPerInstance = 125
	sc125, err := NewScheduler(cfg125, nil, nil)
	if err != nil {
		t.Fatalf("NewScheduler(125): %v", err)
	}
	gate125 := sc125.loadGate(registry.Signals{
		GPUUsage:          0.65,
		GPUValid:          true,
		QueueDepth:        0,
		QueueDepthVal:     true,
		BackendRunning:    125,
		BackendRunningVal: true,
	}, registry.ClusterStats{HealthyCount: 1})
	if gate125 < 0.30 {
		t.Fatalf("maxConc=125 running=125 gate=%v, want >= 0.30", gate125)
	}

	cfg256 := DefaultConfig()
	cfg256.MaxConcurrencyPerInstance = 256
	sc256, err := NewScheduler(cfg256, nil, nil)
	if err != nil {
		t.Fatalf("NewScheduler(256): %v", err)
	}
	gate256 := sc256.loadGate(registry.Signals{
		GPUUsage:          0.50,
		GPUValid:          true,
		QueueDepth:        0,
		QueueDepthVal:     true,
		BackendRunning:    125,
		BackendRunningVal: true,
	}, registry.ClusterStats{HealthyCount: 1})
	if gate256 < 0.49 {
		t.Fatalf("maxConc=256 running=125 gate=%v, want >= 0.49", gate256)
	}
}

func TestColdPrefixHomeHintRoutesConsistentlyAndRespectsLoad(t *testing.T) {
	body := []byte(`{"model":"m1","messages":[{"role":"system","content":"tenant-alpha shared prompt prefix for cold home routing"},{"role":"user","content":"unique q1"}]}`)

	cfg := DefaultConfig()
	cfg.MaxConcurrencyPerInstance = 125
	sc, err := NewScheduler(cfg, buildRegistryWithSignals(t, map[string]signalSpec{
		"mock-a": {gpu: 0.2, gpuValid: true, queue: 0, running: 20},
		"mock-b": {gpu: 0.2, gpuValid: true, queue: 0, running: 20},
		"mock-c": {gpu: 0.2, gpuValid: true, queue: 0, running: 20},
		"mock-d": {gpu: 0.2, gpuValid: true, queue: 0, running: 20},
	}, "mock-a", "mock-b", "mock-c", "mock-d"), nil)
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	for _, id := range []string{"mock-a", "mock-b", "mock-c", "mock-d"} {
		sc.reg.Get(id).OnRequestEnd(0.5, 500, false)
	}
	aff := &keyedTestAffinity{}
	sc.SetAffinityProvider(aff)

	home := coldPrefixHomeCandidate(aff.PrefixKey(body), sc.reg.Instances("m1"))
	if home == "" {
		t.Fatal("expected non-empty cold prefix home")
	}
	for i := 0; i < 16; i++ {
		view, _, lease, err := sc.Pick("m1", body)
		if err != nil {
			t.Fatalf("Pick %d: %v", i, err)
		}
		if view.ID != home {
			lease.Cancel()
			t.Fatalf("cold wave %d picked %s, want consistent home %s", i, view.ID, home)
		}
		lease.Cancel()
	}

	// (b) Saturate the home replica: load protection must override cold hint.
	sc.reg.Get(home).UpdateMetrics(registry.BackendMetrics{
		GPUUsage: registry.Some(0.99),
		Running:  registry.Some(int64(120)),
		Waiting:  registry.Some(int64(8)),
	})
	sc.reg.Get(home).OnRequestEnd(0.9, 3000, false)
	awayCount := 0
	for i := 0; i < 20; i++ {
		view, _, lease, err := sc.Pick("m1", body)
		if err != nil {
			t.Fatalf("Pick saturated %d: %v", i, err)
		}
		if view.ID != home {
			awayCount++
		}
		lease.Cancel()
	}
	if awayCount < 16 {
		t.Fatalf("saturated home was not overridden by load protection: away=%d/20", awayCount)
	}

	// (c) Restore home metrics and observe prefix on another replica: hint steps aside.
	sc.reg.Get(home).UpdateMetrics(registry.BackendMetrics{
		GPUUsage: registry.Some(0.2),
		Running:  registry.Some(int64(20)),
		Waiting:  registry.Some(int64(0)),
	})
	sc.reg.Get(home).OnRequestEnd(0.9, 500, false)
	other := "mock-a"
	if home == "mock-a" {
		other = "mock-b"
	}
	aff.observe(body, other)
	otherCount := 0
	for i := 0; i < 20; i++ {
		view, _, lease, err := sc.Pick("m1", body)
		if err != nil {
			t.Fatalf("Pick observed %d: %v", i, err)
		}
		if view.ID == other {
			otherCount++
		}
		lease.Cancel()
	}
	if otherCount < 16 {
		t.Fatalf("observed affinity on %s did not suppress cold hint on %s: other=%d/20", other, home, otherCount)
	}
}
