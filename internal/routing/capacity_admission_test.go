package routing

import (
	"errors"
	"math"
	"math/rand"
	"testing"

	"maas-smart-gateway/internal/registry"
)

// ------------------------------------------------------------------
// 测试辅助
// ------------------------------------------------------------------

// capacityCfg 返回一份启用了容量感知评分的调度配置。
func capacityCfg(mutate func(*Config)) Config {
	sc := DefaultConfig()
	sc.Strategy = StrategyCapacityAware
	sc.MaxConcurrencyPerInstance = 100
	sc.TieEpsilon = 0 // 关掉 tie 打散，让"谁更优"是确定性的
	if mutate != nil {
		mutate(&sc)
	}
	return sc
}

// admissionCfg 返回一份启用了网关准入的配置。
func admissionCfg(defaultBudget AdmissionBudget, mutate func(*Config)) Config {
	sc := DefaultConfig()
	sc.MaxConcurrencyPerInstance = 100
	sc.Admission.Enabled = true
	sc.Admission.Default = defaultBudget
	if mutate != nil {
		mutate(&sc)
	}
	return sc
}

// fairShareCfg 返回一份启用了按档公平调度的配置。
func fairShareCfg(mutate func(*Config)) Config {
	sc := DefaultConfig()
	sc.MaxConcurrencyPerInstance = 100
	sc.TieEpsilon = 0
	sc.FairShare.Enabled = true
	if mutate != nil {
		mutate(&sc)
	}
	return sc
}

// newSchedulerFromConfig 用给定配置构造调度器。
func newSchedulerFromConfig(t *testing.T, sc Config, reg *registry.Registry, tokens int) *Scheduler {
	t.Helper()
	s, err := NewScheduler(sc, reg, fakeEstimator{tokens: tokens})
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}
	return s
}

// setKVUsage 通过 M4 的公开入口写入 KV Cache 使用率与有效位。
//
// 走 UpdateMetrics 而不是直接改信号：有效位是"未知 ≠ 0"这条语义的载体，
// 测试必须能够**分别**构造"有值"与"无值"两种局面，否则
// "无信号时整条跳过"这条保证无法被验证。
func setKVUsage(reg *registry.Registry, id string, usage float64, valid bool) {
	inst := reg.Get(id)
	if inst == nil {
		return
	}
	var v registry.Optional[float64]
	if valid {
		v = registry.Some(usage)
	} else {
		v = registry.None[float64]()
	}
	inst.UpdateMetrics(registry.BackendMetrics{KVCacheUsage: v})
}

// setActiveDecode 把某实例的解码流数顶到指定值。
//
// 走 M11 的真实路径（OnRequestStart → BeginWork → StartDecode），
// 而不是直接改信号：ActiveDecode 是"首 Token 之后"才增加的，
// 用真实路径构造才能保证测的是与生产一致的口径。
func setActiveDecode(t *testing.T, reg *registry.Registry, id string, n int) {
	t.Helper()
	inst := reg.Get(id)
	if inst == nil {
		t.Fatalf("实例 %s 不存在", id)
	}
	for i := 0; i < n; i++ {
		inst.OnRequestStart()
		tk := inst.BeginWork(1)
		tk.StartDecode()
	}
}

// seedThroughput 用 EWMA TPOT 样本给某实例一个确定的"每 Token 毫秒数"，
// 从而给实时吞吐一个确定的值（capacity = 1000 / tpotMS）。
//
// 用 EWMA（而不是瞬时值）是因为它的新鲜度依据 LastDecodeSampleAt，
// 在测试里立即写入即视为新鲜；瞬时值另有 InstantTPOTAt 的判定。
func seedThroughput(reg *registry.Registry, id string, tpotMS float64) {
	reg.Get(id).OnRequestDecode(1.0, tpotMS, 64)
}

// ------------------------------------------------------------------
// 一、OFF 面不变性：三个开关都不开时，新参数一次都不读
// ------------------------------------------------------------------

// TestNewMechanismsOffKeepPickBitIdentical 锁定"OFF 面行为逐位不变"。
//
// 构造方式与 TestOutputPoolsOffKeepsCostBitIdentical 同构：在关闭状态下
// 塞进"一旦被读到就必然改变结果"的参数（极小的 KV 阈值、1 Token 的准入
// 预算、把首选实例权重压到 0.001 的公平权重），然后断言两次决策的
// 成本分**逐位相同**（math.Float64bits 相等）。
//
// 为什么必须是逐位而不是近似：近似相等无法排除"新逻辑被读到了、
// 只是影响很小"这种情况，而本项承诺的是"一次都不读"。
func TestNewMechanismsOffKeepPickBitIdentical(t *testing.T) {
	build := func() (*registry.Registry, *Scheduler) {
		reg := buildRegistry(t, 32768, "e1", "e2")
		// 两个实例只差 TTFT，让首选是确定的（e1 更快）。
		reg.Get("e1").OnRequestEnd(1.0, 100, false)
		reg.Get("e2").OnRequestEnd(1.0, 400, false)
		return reg, newTestScheduler(t, reg, 100)
	}

	_, plain := build()
	// **随机源固定下来**（与本包 queue_test.go 里同一处既有缺陷，见那里的说明）：
	// 两个实例的 TTFT 是 100 / 400，成本分差恰好落在 tie 阈值 0.02 之内
	// ⇒ 走 `pickRandomAmongTies` 的加权随机分支。不固定随机源时，
	// 断言的是"两次独立抽签结果相同"，是一条概率性通过的守卫。
	plain.rnd = rand.New(rand.NewSource(1))
	_, decPlain, _, err := plain.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("基线选点失败: %v", err)
	}

	reg2, _ := build()
	sc := DefaultConfig()
	sc.MaxConcurrencyPerInstance = 100
	// 全部塞成"如果被读到就一定改变结果"的值。
	sc.Capacity = DefaultCapacityConfig()
	sc.Capacity.QueueWeight = 1e6
	sc.Capacity.TokenWeight = 1e6
	sc.Capacity.KVPressureThreshold = 1e-9
	sc.Capacity.KVPressureExitThreshold = 1e-12
	sc.Capacity.TieEpsilon = 1e-12
	sc.Admission.Enabled = false
	sc.Admission.Default = AdmissionBudget{
		MaxWaitingRequests: 1, MaxInflightTokens: 1, MaxDecodeStreams: 1,
	}
	sc.Admission.Fallback = AdmissionFallbackLeastPressure
	sc.FairShare.Enabled = false
	sc.FairShare.InstanceWeights = map[string]float64{"e1": 0.001}
	loud := newSchedulerFromConfig(t, sc, reg2, 100)
	// 与基线同一个随机源：两次决策必须用同一条随机序列才有可比性。
	loud.rnd = rand.New(rand.NewSource(1))

	_, decLoud, _, err := loud.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("关闭态选点失败: %v", err)
	}

	if math.Float64bits(decPlain.Cost) != math.Float64bits(decLoud.Cost) {
		t.Fatalf("三个开关都不开时成本分必须逐位一致：基线=%v 关闭态=%v",
			decPlain.Cost, decLoud.Cost)
	}
	if decPlain.Chosen != decLoud.Chosen {
		t.Fatalf("三个开关都不开时选点必须一致：%s vs %s", decPlain.Chosen, decLoud.Chosen)
	}
	if decPlain.Strategy != decLoud.Strategy {
		t.Fatalf("策略标签必须一致：%s vs %s", decPlain.Strategy, decLoud.Strategy)
	}
	if len(decPlain.Candidates) != len(decLoud.Candidates) {
		t.Fatalf("候选数必须一致：%d vs %d", len(decPlain.Candidates), len(decLoud.Candidates))
	}
	for i := range decPlain.Candidates {
		if math.Float64bits(decPlain.Candidates[i].Cost) != math.Float64bits(decLoud.Candidates[i].Cost) {
			t.Fatalf("第 %d 个候选的成本分必须逐位一致：%v vs %v", i,
				decPlain.Candidates[i].Cost, decLoud.Candidates[i].Cost)
		}
	}
	// 关闭态下这些新字段必须保持零值，证明确实没有计算过。
	for _, c := range decLoud.Candidates {
		if c.CapacityWork != 0 || c.CapacityTokensPerSec != 0 || c.KVPressurePenalty != 0 {
			t.Fatalf("容量字段在关闭态必须保持零值，实际 %+v", c)
		}
	}
}

// TestNewMechanismDefaultsAreOff 锁定三个新块的默认取值。
//
// 它们是"默认不改变现有行为"这条承诺在配置层的证据。
func TestNewMechanismDefaultsAreOff(t *testing.T) {
	sc := DefaultConfig()
	if sc.Strategy != StrategyWeightedCost {
		t.Errorf("默认策略必须是 weighted_cost，实际 %q", sc.Strategy)
	}
	if sc.Admission.Enabled {
		t.Error("网关准入默认必须关闭：开启它会改变候选集与错误码")
	}
	if sc.FairShare.Enabled {
		t.Error("按档公平调度默认必须关闭：开启它会改变选点")
	}
	if sc.Capacity.KVPressureThreshold <= 0 {
		t.Error("容量感知的 KV 硬过滤默认应给出阈值（只在 capacity_aware 策略下被读到）")
	}
	if sc.Capacity.TieEpsilon != DefaultCapacityTieEpsilon {
		t.Errorf("默认容量模式 tie 阈值应为 %v，实际 %v", DefaultCapacityTieEpsilon, sc.Capacity.TieEpsilon)
	}
	if sc.Capacity.TieEpsilon >= sc.TieEpsilon {
		t.Errorf("容量模式的 tie 阈值必须**窄于**基础值：%v 应 < %v",
			sc.Capacity.TieEpsilon, sc.TieEpsilon)
	}
	// 默认回退必须是 off：它是"允许超预算"的泄压阀，不能默认生效。
	if got := DefaultAdmissionConfig().Fallback; got != AdmissionFallbackOff {
		t.Errorf("准入回退默认必须是 off，实际 %q", got)
	}
}

// ------------------------------------------------------------------
// 二、改造 1：容量感知评分
// ------------------------------------------------------------------

// TestCapacityAwarePrefersFasterInstanceAtEqualWork 验证 work 相同时，
// 吞吐更高的实例分数更低（这正是"把工作量与消化速度分开"的意义）。
func TestCapacityAwarePrefersFasterInstanceAtEqualWork(t *testing.T) {
	reg := buildRegistry(t, 32768, "fast", "slow")
	// 8ms/Token 与 16ms/Token：吞吐 125 与 62.5 Token/s。
	seedThroughput(reg, "fast", 8)
	seedThroughput(reg, "slow", 16)
	// TTFT 反过来：让加权成本更偏好 slow，以证明选择确实由 work/capacity 决定。
	reg.Get("fast").OnRequestEnd(1.0, 900, false)
	reg.Get("slow").OnRequestEnd(1.0, 100, false)
	// **work 必须非零**：work 全为 0 时两台分数都是 0（严格相等），
	// 决策会落到 tie 路径上，测不出"谁更快"。
	reg.Get("fast").SetTokensInflightForTest(4000)
	reg.Get("slow").SetTokensInflightForTest(4000)

	s := newSchedulerFromConfig(t, capacityCfg(nil), reg, 100)
	view, dec, _, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("选点失败: %v", err)
	}
	if view.ID != "fast" {
		t.Fatalf("work 相同时应选中吞吐更高的实例，实际 %s（候选：%+v）", view.ID, dec.Candidates)
	}
	if dec.CostUnit != "capacity" {
		t.Errorf("容量感知模式下 CostUnit 应为 capacity，实际 %q", dec.CostUnit)
	}
	if dec.Strategy != strategyLowestCapacity {
		t.Errorf("策略标签应为 %q，实际 %q", strategyLowestCapacity, dec.Strategy)
	}
	// 分数应当是 work / capacity：吞吐 125 的那台分数更低。
	for _, c := range dec.Candidates {
		if c.CapacityTokensPerSec <= 0 {
			t.Fatalf("候选 %s 的吞吐必须已算出，实际 %v", c.InstanceID, c.CapacityTokensPerSec)
		}
		if c.CapacitySource == "" {
			t.Fatalf("候选 %s 的吞吐来源必须被记录", c.InstanceID)
		}
		if c.CapacityWork <= 0 {
			t.Fatalf("候选 %s 的 work 必须非零（否则测不出 faster/slower 的差别），实际 %v",
				c.InstanceID, c.CapacityWork)
		}
	}
	fast, slow := dec.Candidates[0], dec.Candidates[1]
	if fast.InstanceID != "fast" {
		fast, slow = slow, fast
	}
	if math.Abs(fast.CapacityTokensPerSec-125) > 1e-6 {
		t.Errorf("fast 的吞吐应为 125 Token/s，实际 %v", fast.CapacityTokensPerSec)
	}
	if math.Abs(slow.CapacityTokensPerSec-62.5) > 1e-6 {
		t.Errorf("slow 的吞吐应为 62.5 Token/s，实际 %v", slow.CapacityTokensPerSec)
	}
	// work 相同 ⇒ 分数之比应当正好是吞吐之比的倒数。
	if math.Abs(fast.Cost*2-slow.Cost) > 1e-9*slow.Cost {
		t.Errorf("work 相同时分数应满足 score_fast × 2 = score_slow，实际 %v / %v",
			fast.Cost, slow.Cost)
	}
}

// TestCapacityThroughputPrefersMeasuredValueWithoutNewSamples 验证
// "无新样本时保留上一次有效值，**不立刻回退到集群平均值**"。
//
// 构造：两个实例各有一个吞吐样本，随后把集群里**更慢**的实例的样本刷新，
// 制造"集群中位数已经变慢"的局面；再对**没有新样本**的实例读取吞吐，
// 它必须仍然是自己的旧值，而不是集群中位数。
func TestCapacityThroughputPrefersMeasuredValueWithoutNewSamples(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b")
	seedThroughput(reg, "a", 8)   // 125 Token/s
	seedThroughput(reg, "b", 100) // 10 Token/s

	sc := capacityCfg(nil)
	// 关闭 TTL 过期路径（0 会被 normalize 成默认值，这里用一个很大的值）
	sc.Capacity.ThroughputTTLMS = 1 << 30
	s := newSchedulerFromConfig(t, sc, reg, 100)

	// 第一次决策：两个实例都被观测，吞吐被写入。
	if _, _, _, err := s.Pick("m1", nil); err != nil {
		t.Fatalf("选点失败: %v", err)
	}
	before := s.CapacitySnapshot()
	if math.Abs(before["a"]-125) > 1e-6 {
		t.Fatalf("a 的吞吐应为 125，实际 %v", before["a"])
	}

	// 制造一个"集群中位数被拖慢"的局面：让 b 的 TPOT 变得很大。
	// 同时 a 再没有任何新样本。
	reg.Get("b").OnRequestDecode(1.0, 500, 64)

	snap := s.CapacitySnapshot()
	if math.Abs(snap["a"]-125) > 1e-6 {
		t.Fatalf("a 无新样本时必须保留上一次有效值 125，实际 %v（若回退到集群平均值会出现这个偏差）",
			snap["a"])
	}
}

// TestCapacityKVPressureIsHardFilterWithHysteresis 验证 KV 压力到临界值时
// **硬过滤剔除**（而不是在评分里轻微扣分），以及恢复阈值的迟滞。
func TestCapacityKVPressureIsHardFilterWithHysteresis(t *testing.T) {
	reg := buildRegistry(t, 32768, "hot", "cold")
	// hot 的吞吐是 cold 的两倍：它本来会被评分**优先**选中，
	// 因此"KV 到阈值后被剔除"这件事只能由硬过滤解释，不可能由评分解释。
	seedThroughput(reg, "hot", 4)
	seedThroughput(reg, "cold", 8)
	// work 必须非零且相等，否则两台分数严格相等、落到 tie 路径上。
	reg.Get("hot").SetTokensInflightForTest(4000)
	reg.Get("cold").SetTokensInflightForTest(4000)

	sc := capacityCfg(func(c *Config) {
		c.Capacity.KVPressureThreshold = 0.90
		c.Capacity.KVPressureExitThreshold = 0.80
	})
	s := newSchedulerFromConfig(t, sc, reg, 100)

	// 未到阈值：hot 仍参与竞争。
	setKVUsage(reg, "hot", 0.50, true)
	view, _, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("KV 未到阈值时选点失败: %v", err)
	}
	if view.ID != "hot" {
		t.Fatalf("KV 未到阈值时 hot 应被选中，实际 %s", view.ID)
	}

	// 越过进入阈值：hot 被硬过滤剔除。
	setKVUsage(reg, "hot", 0.95, true)
	view, dec, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("KV 过阈值时应能选中 cold: %v", err)
	}
	if view.ID != "cold" {
		t.Fatalf("KV 达临界值时 hot 必须被剔除，实际选中 %s", view.ID)
	}
	if len(dec.Rejected) != 1 || dec.Rejected[0].Reason != ReasonKVPressure {
		t.Fatalf("剔除原因应为 KV 压力，实际 %+v", dec.Rejected)
	}
	if dec.Rejected[0].StageOrDefault() != RejectStageFilter {
		t.Errorf("KV 压力属于硬过滤阶段，实际 %q", dec.Rejected[0].Stage)
	}

	// 回落到进入阈值以下但**仍在恢复阈值以上**：迟滞生效，hot 继续被剔除。
	setKVUsage(reg, "hot", 0.85, true)
	if _, dec, _, err := s.Pick("m1", nil); err != nil {
		t.Fatalf("迟滞区间内选点失败: %v", err)
	} else if dec.Chosen != "cold" {
		t.Fatalf("迟滞区间内 hot 不应被放行（0.85 尚未回落到 %v 以下），实际选中 %s",
			sc.Capacity.KVPressureExitThreshold, dec.Chosen)
	}

	// 回落到恢复阈值以下：解除。
	setKVUsage(reg, "hot", 0.70, true)
	if _, dec, _, err := s.Pick("m1", nil); err != nil {
		t.Fatalf("回落后选点失败: %v", err)
	} else if dec.Chosen != "hot" {
		t.Fatalf("回落到恢复阈值以下后 hot 应重新参与竞争，实际选中 %s（剔除：%+v）",
			dec.Chosen, dec.Rejected)
	}
}

// TestCapacityKVWithoutSignalIsSkipped 验证"无 KV 信号时整条跳过"。
//
// 本机 Mock 正是这种情况：既不能当成 0（那会让硬过滤永不触发，
// 也会把软惩罚恒定为 1），也不能当成"满足"（那会让所有实例恒被剔除）。
func TestCapacityKVWithoutSignalIsSkipped(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	seedThroughput(reg, "e1", 8)
	// KV 有效位为 false，值故意给一个越界的巨大数：
	// 如果代码读了"值"而不看"有效位"，这里必然剔除。
	setKVUsage(reg, "e1", 9.9, false)

	s := newSchedulerFromConfig(t, capacityCfg(nil), reg, 100)
	view, dec, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("无 KV 信号时不应剔除任何实例: %v", err)
	}
	if view.ID != "e1" {
		t.Fatalf("应选中 e1，实际 %s", view.ID)
	}
	if dec.Candidates[0].KVPressurePenalty != 1.0 {
		t.Errorf("无 KV 信号时软惩罚必须**精确等于** 1.0，实际 %v", dec.Candidates[0].KVPressurePenalty)
	}
	if dec.Candidates[0].KVPressureValid {
		t.Error("无 KV 信号时 KVPressureValid 必须为 false")
	}
}

// TestCapacityTieEpsilonNarrowsSpread 验证容量模式下的 tie 阈值被收窄。
//
// 构造一个"两个候选分差极小"的局面：关掉 tie 覆盖时应当发生打散
// （策略标签变成 tie 路径），收窄到极小时应当始终选严格最优者。
func TestCapacityTieEpsilonNarrowsSpread(t *testing.T) {
	build := func(tieOverride float64) (*Scheduler, *registry.Registry) {
		reg := buildRegistry(t, 32768, "a", "b")
		// 125 与 123.46 Token/s：分差很小（约 1.3%）但远大于收窄后的阈值。
		seedThroughput(reg, "a", 8)
		seedThroughput(reg, "b", 8.1)
		// work 非零，否则分数严格相等、永远走 tie（测不出"收窄"的效果）。
		reg.Get("a").SetTokensInflightForTest(4000)
		reg.Get("b").SetTokensInflightForTest(4000)
		sc := capacityCfg(func(c *Config) {
			c.TieEpsilon = 0.1 // 基础阈值故意放大，默认会触发打散
			c.Capacity.TieEpsilon = tieOverride
		})
		return newSchedulerFromConfig(t, sc, reg, 100), reg
	}

	// 覆盖值为 0（沿用基础值 0.1）→ 分差在阈值内 → 走 tie 路径。
	wide, _ := build(0)
	_, decWide, _, err := wide.Pick("m1", nil)
	if err != nil {
		t.Fatalf("选点失败: %v", err)
	}
	if decWide.Strategy != strategyCapacityTie {
		t.Fatalf("基础 tie 阈值下应走 tie 路径，实际 %q", decWide.Strategy)
	}

	// 收窄到 1e-5（远小于两候选约 2e-4 的分差）→ 不再落在阈值内 →
	// 始终选严格最优者。
	narrow, _ := build(1e-5)
	_, decNarrow, _, err := narrow.Pick("m1", nil)
	if err != nil {
		t.Fatalf("选点失败: %v", err)
	}
	if decNarrow.Strategy != strategyLowestCapacity {
		t.Fatalf("收窄后不应再走 tie 路径，实际 %q", decNarrow.Strategy)
	}
	if decNarrow.Chosen != "a" {
		t.Fatalf("收窄后应选中严格最优者 a，实际 %s", decNarrow.Chosen)
	}
}

// ------------------------------------------------------------------
// 三、改造 2：queue gate 与 capacity gate 分开
// ------------------------------------------------------------------

// TestAdmissionQueueGateAndCapacityGateAreDistinct 验证两道门给出
// **两个不同的原因**，且各自带上正确的门名与预算维度。
func TestAdmissionQueueGateAndCapacityGateAreDistinct(t *testing.T) {
	t.Run("queue gate", func(t *testing.T) {
		reg := buildRegistry(t, 32768, "e1")
		// 3 条已发出但还没开始解码的请求 ⇒ waiting = 3。
		for i := 0; i < 3; i++ {
			reg.Get("e1").OnRequestStart()
		}
		sc := admissionCfg(AdmissionBudget{MaxWaitingRequests: 3}, nil)
		s := newSchedulerFromConfig(t, sc, reg, 100)

		_, dec, _, err := s.Pick("m1", nil)
		if !errors.Is(err, ErrAllAtCapacity) {
			t.Fatalf("等待队列超预算应返回 ErrAllAtCapacity（可重试），实际 %v", err)
		}
		if len(dec.Rejected) != 1 {
			t.Fatalf("应记录 1 个剔除，实际 %+v", dec.Rejected)
		}
		r := dec.Rejected[0]
		if r.Reason != ReasonQueueGate {
			t.Errorf("原因应为 queue gate，实际 %q", r.Reason)
		}
		if r.Gate != GateQueue || r.Dimension != DimensionWaitingRequests {
			t.Errorf("门与维度应为 %s/%s，实际 %s/%s",
				GateQueue, DimensionWaitingRequests, r.Gate, r.Dimension)
		}
	})

	t.Run("capacity gate: streams", func(t *testing.T) {
		reg := buildRegistry(t, 32768, "e1")
		setActiveDecode(t, reg, "e1", 3)
		sc := admissionCfg(AdmissionBudget{MaxDecodeStreams: 3}, nil)
		s := newSchedulerFromConfig(t, sc, reg, 100)

		_, dec, _, err := s.Pick("m1", nil)
		if !errors.Is(err, ErrAllAtCapacity) {
			t.Fatalf("解码流超预算应返回 ErrAllAtCapacity，实际 %v", err)
		}
		r := dec.Rejected[0]
		if r.Reason != ReasonCapacityGate {
			t.Errorf("原因应为 capacity gate，实际 %q", r.Reason)
		}
		if r.Gate != GateCapacity || r.Dimension != DimensionDecodeStreams {
			t.Errorf("门与维度应为 %s/%s，实际 %s/%s",
				GateCapacity, DimensionDecodeStreams, r.Gate, r.Dimension)
		}
		if r.Reason == ReasonQueueGate {
			t.Error("capacity gate 与 queue gate 必须是两个不同的原因")
		}
	})

	t.Run("capacity gate: tokens", func(t *testing.T) {
		reg := buildRegistry(t, 32768, "e1")
		// 登记一份在途 Token 工作量，让它超过预算。
		reg.Get("e1").BeginWork(5000)
		sc := admissionCfg(AdmissionBudget{MaxInflightTokens: 1000}, nil)
		s := newSchedulerFromConfig(t, sc, reg, 100)

		_, dec, _, err := s.Pick("m1", nil)
		if !errors.Is(err, ErrAllAtCapacity) {
			t.Fatalf("在途 Token 超预算应返回 ErrAllAtCapacity，实际 %v", err)
		}
		r := dec.Rejected[0]
		if r.Reason != ReasonCapacityGate || r.Dimension != DimensionInflightTokens {
			t.Errorf("应为 capacity/%s，实际 %s/%s", DimensionInflightTokens, r.Reason, r.Dimension)
		}
	})
}

// TestAdmissionOverridesArePerInstance 验证按实例覆盖的三项预算只对该实例生效。
func TestAdmissionOverridesArePerInstance(t *testing.T) {
	reg := buildRegistry(t, 32768, "tight", "loose")
	for i := 0; i < 4; i++ {
		reg.Get("tight").OnRequestStart()
		reg.Get("loose").OnRequestStart()
	}
	sc := admissionCfg(AdmissionBudget{}, func(c *Config) {
		// 只给 tight 配预算：loose 不应受到影响。
		c.Admission.Overrides = map[string]AdmissionBudget{
			"tight": {MaxWaitingRequests: 4},
		}
	})
	s := newSchedulerFromConfig(t, sc, reg, 100)

	view, dec, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("应能选中 loose（它没有预算约束）: %v", err)
	}
	if view.ID != "loose" {
		t.Fatalf("应选中 loose，实际 %s", view.ID)
	}
	if len(dec.Rejected) != 1 || dec.Rejected[0].InstanceID != "tight" {
		t.Fatalf("应只剔除 tight，实际 %+v", dec.Rejected)
	}
	// 逐字段覆盖：tight 只写了 waiting 预算，Token/流预算必须仍是 Default（0=不限制）。
	if b := sc.Admission.BudgetFor("tight"); b.MaxInflightTokens != 0 || b.MaxDecodeStreams != 0 {
		t.Fatalf("未列出的字段必须沿用 Default（0=不限制），实际 %+v", b)
	}
}

// TestAdmissionGatesAreAtomic 验证准入门预算在 tryReserve 里**原子预留**。
//
// 只做硬过滤里的读检查会超卖：读检查与预留之间隔着打分与排序，
// 一批并发决策会同时读到"还没到预算"然后一起涌进去。
// 这里用"手工先占住一个名额，再直接走预留路径"复现那个时间窗。
func TestAdmissionGatesAreAtomic(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	sc := admissionCfg(AdmissionBudget{MaxDecodeStreams: 2}, nil)
	s := newSchedulerFromConfig(t, sc, reg, 100)

	budget := sc.Admission.BudgetFor("e1")
	// 第一次：流数 0 < 2，必须成功。
	if out := s.tryReserve(reserveRequest{
		InstanceID: "e1", Admission: budget, AdmissionOn: true,
	}); !out.OK {
		t.Fatalf("第一次预留应成功，实际 %+v", out)
	}
	// 第二次：预留计数 1 < 2，仍应成功。
	if out := s.tryReserve(reserveRequest{
		InstanceID: "e1", Admission: budget, AdmissionOn: true,
	}); !out.OK {
		t.Fatalf("第二次预留应成功，实际 %+v", out)
	}
	// 第三次：未提交预留已达 2 ⇒ 必须被 capacity gate 拒绝。
	out := s.tryReserve(reserveRequest{InstanceID: "e1", Admission: budget, AdmissionOn: true})
	if out.OK {
		t.Fatal("未提交预留已达上限时必须拒绝：只在硬过滤里做读检查会超卖")
	}
	if out.Reason != ReasonCapacityGate || out.Dimension != DimensionDecodeStreams {
		t.Fatalf("应为 capacity/%s，实际 %s/%s", DimensionDecodeStreams, out.Reason, out.Dimension)
	}
	// 原子拒绝也必须有**门与维度**，否则 M2 无法把两者分开计量。
	if out.Gate == "" || out.Dimension == "" {
		t.Fatal("原子预留失败必须带上门名与维度")
	}
}

// TestAdmissionFallbackLeastPressureBypassesGates 验证回退策略：
// 全部候选都被门挡住时，least_pressure 放行压力最小者且标记为绕过了门。
func TestAdmissionFallbackLeastPressureBypassesGates(t *testing.T) {
	reg := buildRegistry(t, 32768, "fast", "slow")
	seedThroughput(reg, "fast", 8)
	seedThroughput(reg, "slow", 32)
	// 两台都被 waiting 预算挡住。
	for i := 0; i < 2; i++ {
		reg.Get("fast").OnRequestStart()
		reg.Get("slow").OnRequestStart()
	}
	sc := admissionCfg(AdmissionBudget{MaxWaitingRequests: 2}, func(c *Config) {
		c.Admission.Fallback = AdmissionFallbackLeastPressure
		c.TieEpsilon = 0
	})
	s := newSchedulerFromConfig(t, sc, reg, 100)

	view, dec, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("回退策略下应能派发出去，实际 %v", err)
	}
	if !dec.FallbackBypassedGates {
		t.Error("回退派发必须被标记，否则超预算的派发与正常派发无法区分")
	}
	if view.ID != "fast" {
		t.Errorf("least_pressure 应放行压力最小的 fast，实际 %s", view.ID)
	}
	if dec.Strategy != strategyFallbackLeastPressure {
		t.Errorf("策略标签应为 %q，实际 %q", strategyFallbackLeastPressure, dec.Strategy)
	}
	// 两台都被门挡过，决策里应当留下记录。
	if dec.FallbackGatedInstances != 2 {
		t.Errorf("被门挡住的实例数应为 2，实际 %d", dec.FallbackGatedInstances)
	}
}

// TestAdmissionFallbackOffKeepsBusySemantics 验证默认回退 off 时行为不变：
// 不派发、返回 ErrAllAtCapacity（可重试），而不是 502 族错误。
func TestAdmissionFallbackOffKeepsBusySemantics(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	for i := 0; i < 2; i++ {
		reg.Get("e1").OnRequestStart()
	}
	sc := admissionCfg(AdmissionBudget{MaxWaitingRequests: 2}, nil)
	if sc.Admission.Fallback != AdmissionFallbackOff {
		t.Fatalf("默认回退必须是 off，实际 %q", sc.Admission.Fallback)
	}
	s := newSchedulerFromConfig(t, sc, reg, 100)

	_, dec, _, err := s.Pick("m1", nil)
	if !errors.Is(err, ErrAllAtCapacity) {
		t.Fatalf("应返回 ErrAllAtCapacity，实际 %v", err)
	}
	if dec.FallbackBypassedGates {
		t.Error("off 回退不得派发任何请求")
	}
	if !blockedByCapacity(dec.Rejected) {
		t.Error("两道准入门的剔除必须计入 blockedByCapacity 的『忙』族（→503 而不是 502）")
	}
}

// TestAdmissionPerInstanceInflightCap 验证**按实例的在途请求并发上限**。
//
// 这是本轮最关键的一处：反事实实测表明把快节点的生命周期并发压回 ≤6
// 就能让逐后端 P99 降幅从 −0.9%~+9.2% 跳到 +25% 以上，而在此之前网关侧
// 唯一的并发约束是全局的 max_concurrency_per_instance = 32，把 Mock 的
// 放大区间 [7, 32] 整个放开。本用例锁定"按实例设这个键确实生效、
// 且只对配了它的实例生效"。
func TestAdmissionPerInstanceInflightCap(t *testing.T) {
	reg := buildRegistry(t, 32768, "mock-a", "mock-b")
	// 两台各有 6 条在途请求。
	for i := 0; i < 6; i++ {
		reg.Get("mock-a").OnRequestStart()
		reg.Get("mock-b").OnRequestStart()
	}
	sc := admissionCfg(AdmissionBudget{}, func(c *Config) {
		// 只给 mock-a 设 6；mock-b 不设（0 = 不限制）。
		c.Admission.Overrides = map[string]AdmissionBudget{
			"mock-a": {MaxInflightRequests: 6},
		}
	})
	s := newSchedulerFromConfig(t, sc, reg, 100)

	// mock-a 被挡（6 >= 6），请求落到 mock-b。
	view, dec, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("mock-b 未受限，应能承接请求: %v", err)
	}
	if view.ID != "mock-b" {
		t.Fatalf("应选中未受限的 mock-b，实际 %s", view.ID)
	}
	if len(dec.Rejected) != 1 {
		t.Fatalf("应只剔除 mock-a，实际 %+v", dec.Rejected)
	}
	r := dec.Rejected[0]
	if r.InstanceID != "mock-a" {
		t.Fatalf("被剔除的应是 mock-a，实际 %s", r.InstanceID)
	}
	if r.Reason != ReasonConcurrency {
		t.Errorf("原因应为并发上限，实际 %q", r.Reason)
	}
	if r.Gate != GateCapacity || r.Dimension != DimensionInflightRequests {
		t.Errorf("门与维度应为 %s/%s，实际 %s/%s",
			GateCapacity, DimensionInflightRequests, r.Gate, r.Dimension)
	}
	// mock-b 的预算必须仍是"不限制"（逐字段覆盖，不误伤别的实例）。
	if b := sc.Admission.BudgetFor("mock-b"); b.MaxInflightRequests != 0 {
		t.Errorf("mock-b 未被覆盖，其并发上限应保持 0（不限制），实际 %d", b.MaxInflightRequests)
	}
}

// TestAdmissionPerInstanceInflightCapIsAtomic 验证按实例并发上限在
// **原子预留**阶段同样生效。
//
// 只做硬过滤的读检查会超卖：读检查与预留之间隔着打分与排序，
// 一批并发决策会同时读到"还没到上限"然后一起涌进去。
func TestAdmissionPerInstanceInflightCapIsAtomic(t *testing.T) {
	reg := buildRegistry(t, 32768, "mock-a")
	sc := admissionCfg(AdmissionBudget{}, func(c *Config) {
		c.Admission.Overrides = map[string]AdmissionBudget{
			"mock-a": {MaxInflightRequests: 2},
		}
	})
	s := newSchedulerFromConfig(t, sc, reg, 100)
	budget := sc.Admission.BudgetFor("mock-a")

	// 前两次预留成功（0→1、1→2）。
	for i := 0; i < 2; i++ {
		if out := s.tryReserve(reserveRequest{
			InstanceID: "mock-a", Admission: budget, AdmissionOn: true,
		}); !out.OK {
			t.Fatalf("第 %d 次预留应成功，实际 %+v", i+1, out)
		}
	}
	// 第三次：未提交预留已达 2 ⇒ 必须被挡。
	out := s.tryReserve(reserveRequest{InstanceID: "mock-a", Admission: budget, AdmissionOn: true})
	if out.OK {
		t.Fatal("未提交预留达上限时必须拒绝：只在硬过滤里做读检查会超卖")
	}
	if out.Reason != ReasonConcurrency || out.Dimension != DimensionInflightRequests {
		t.Fatalf("应为 并发上限/%s，实际 %s/%s", DimensionInflightRequests, out.Reason, out.Dimension)
	}
}

// TestAdmissionTokenBudgetAllowsExactFit 验证 Token 维度的**边界口径**：
// 「恰好用满」是允许的，只有**超出**才拒绝。
//
// 它与流数 / 等待数两个维度刻意不同：后两者是"个数"（再多一个就超了，
// 判据 `当前 >= 上限`），Token 是"总量"（判据 `当前 + 本次 > 上限`，
// 与既有的 tokenBudget 判据一致）。搞反会让一条恰好填满预算的请求
// 被无理由拒绝——而它在容量上本来是装得下的。
func TestAdmissionTokenBudgetAllowsExactFit(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	sc := admissionCfg(AdmissionBudget{MaxInflightTokens: 1000}, nil)
	s := newSchedulerFromConfig(t, sc, reg, 100)
	budget := sc.Admission.BudgetFor("e1")

	// 恰好用满：0 + 0 + 1000 = 1000，**不得**拒绝。
	if out := s.tryReserve(reserveRequest{
		InstanceID: "e1", RequiredTokens: 1000, Admission: budget, AdmissionOn: true,
	}); !out.OK {
		t.Fatalf("恰好用满预算必须被允许，实际 %+v", out)
	}
	// 再要 1 个 Token 就超了：1000 + 0 + 1 > 1000，必须拒绝。
	out := s.tryReserve(reserveRequest{
		InstanceID: "e1", RequiredTokens: 1, Admission: budget, AdmissionOn: true,
	})
	if out.OK {
		t.Fatal("超出预算必须被拒绝")
	}
	if out.Reason != ReasonCapacityGate || out.Dimension != DimensionInflightTokens {
		t.Fatalf("应为 capacity/%s，实际 %s/%s", DimensionInflightTokens, out.Reason, out.Dimension)
	}
}

// TestReserveRejectionsCarryReserveStage 验证 tryReserve 的失败被标成
// reserve 阶段——这是"整类拒绝在指标上不可见"那个缺陷的修复落点：
// 没有 Stage，M11 无法把它与硬过滤的剔除分派到不同的指标。
//
// 用**每实例 Token 速率限制**作为触发条件，因为它是三种预留失败里
// 唯一**没有硬过滤读检查**的一条（并发与 Token 预算在硬过滤里都读一遍）。
// 也就是说：速率拒绝被剔除时，调用方拿到的唯一线索就是这条预留失败记录——
// 它在修复前不计入任何指标。
func TestReserveRejectionsCarryReserveStage(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	sc := DefaultConfig()
	sc.MaxConcurrencyPerInstance = 100
	sc.Queue.Enabled = true
	sc.Queue.TokenRatePerInstance = 1
	sc.Queue.TokenBurstPerInstance = 1

	s := newSchedulerFromConfig(t, sc, reg, 100)

	// 第一次：新建的桶从满开始，按桶容量消耗（大请求也放行）。
	_, _, lease, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("第一次应被放行（新桶从满开始）: %v", err)
	}
	if lease != nil {
		lease.Cancel()
	}

	// 第二次：桶已空且速率只有 1 Token/s ⇒ 预留失败。
	_, dec, _, err := s.Pick("m1", nil)
	if !errors.Is(err, ErrAllAtCapacity) {
		t.Fatalf("应因速率预留失败返回 ErrAllAtCapacity，实际 %v", err)
	}
	if len(dec.Rejected) == 0 {
		t.Fatal("预留失败必须留下剔除记录（修复前它不计入任何指标）")
	}
	if dec.Rejected[0].Reason != ReasonTokenRate {
		t.Fatalf("原因应为 Token 速率，实际 %q", dec.Rejected[0].Reason)
	}
	if dec.Rejected[0].StageOrDefault() != RejectStageReserve {
		t.Fatalf("预留失败必须标成 reserve 阶段，实际 %q", dec.Rejected[0].Stage)
	}
}

// TestRejectedStageDefaultsToFilter 验证 Rejected.Stage 的零值语义。
//
// 既有构造点不写 Stage 时必须等价于"硬过滤"，否则"新增字段"会变成
// "改变既有语义"。
func TestRejectedStageDefaultsToFilter(t *testing.T) {
	var r Rejected
	if r.StageOrDefault() != RejectStageFilter {
		t.Fatalf("零值必须等价于硬过滤，实际 %q", r.StageOrDefault())
	}
	r.Stage = RejectStageReserve
	if r.StageOrDefault() != RejectStageReserve {
		t.Fatalf("显式 reserve 必须被保留，实际 %q", r.StageOrDefault())
	}
}

// ------------------------------------------------------------------
// 四、改造 3：按「后端 × 输出档位」公平调度
// ------------------------------------------------------------------

// TestFairShareDRRBalancesClassComposition 验证 DRR 把同一档位的放行机会
// 在实例之间等分，即使评分始终偏好其中一台。
//
// 这正是"ON 面与 OFF 面的请求构成一致"的机制：每个档位都被等分，
// 因此每台实例收到的各档构成都等于整体到达构成。
func TestFairShareDRRBalancesClassComposition(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b")
	// 让 a 在评分上**始终**明显更优（TTFT 差 10 倍）。
	reg.Get("a").OnRequestEnd(1.0, 50, false)
	reg.Get("b").OnRequestEnd(1.0, 500, false)

	s := newSchedulerFromConfig(t, fairShareCfg(nil), reg, 100)

	const rounds = 40
	// 每一轮都释放上一轮占用的名额，避免撞上并发上限。
	counts := map[string]int{}
	for i := 0; i < rounds; i++ {
		view, dec, lease, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
		if err != nil {
			t.Fatalf("第 %d 次选点失败: %v", i, err)
		}
		counts[view.ID]++
		if lease != nil {
			lease.Cancel()
		}
		if dec.OutputClass != "short" {
			t.Fatalf("max_tokens=64 应落在 short 档，实际 %q", dec.OutputClass)
		}
		if dec.FairShareBucket == "" {
			t.Fatal("公平调度启用时必须记录所属的桶")
		}
	}
	if counts["a"] != counts["b"] {
		t.Fatalf("DRR 应把短档的放行机会在实例间等分，实际 a=%d b=%d（评分偏好 a，若无 DRR 会全部落在 a）",
			counts["a"], counts["b"])
	}

	// 构成证据：每台实例的各档占比必须一致（这里只有 short，故都应为 1.0）。
	compA := s.FairShareClassComposition("a")
	compB := s.FairShareClassComposition("b")
	if compA["short"] != 1.0 || compB["short"] != 1.0 {
		t.Fatalf("短档占比应为 1.0，实际 a=%v b=%v", compA, compB)
	}
	granted := s.FairShareGranted()
	if granted["a|short"] != int64(rounds/2) || granted["b|short"] != int64(rounds/2) {
		t.Fatalf("桶的派发计数应为 %d/%d，实际 %v", rounds/2, rounds/2, granted)
	}
}

// TestFairShareRedirectIsRecorded 验证 DRR 改写首选时留下可解释的证据。
func TestFairShareRedirectIsRecorded(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b")
	reg.Get("a").OnRequestEnd(1.0, 50, false)
	reg.Get("b").OnRequestEnd(1.0, 500, false)

	s := newSchedulerFromConfig(t, fairShareCfg(nil), reg, 100)

	// 第一次：首选 a，无改写。
	_, dec1, l1, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("第一次选点失败: %v", err)
	}
	if dec1.FairShareRedirected {
		t.Fatalf("第一次不应发生改写，实际 from=%s", dec1.FairShareFrom)
	}
	l1.Cancel()

	// 第二次：a 的额度已用完 ⇒ 必须改到 b，且记录原首选。
	_, dec2, l2, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("第二次选点失败: %v", err)
	}
	defer l2.Cancel()
	if !dec2.FairShareRedirected {
		t.Fatal("a 的额度用完后必须改到 b")
	}
	if dec2.FairShareFrom != "a" {
		t.Errorf("应记录被改掉的原首选 a，实际 %q", dec2.FairShareFrom)
	}
	if dec2.Chosen != "b" {
		t.Errorf("应改到 b，实际 %s", dec2.Chosen)
	}
	if dec2.Strategy != "fair_share_redirect" {
		t.Errorf("策略标签应为 fair_share_redirect，实际 %q", dec2.Strategy)
	}
}

// TestFairShareInstanceWeightsSkewVolumeNotComposition 验证按实例权重
// 只改变**总量**比例，不改变各档的构成比例。
//
// 这是"权重只能按实例给、不能按档位给"这条设计约束的行为证据。
func TestFairShareInstanceWeightsSkewVolumeNotComposition(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b")
	reg.Get("a").OnRequestEnd(1.0, 50, false)
	reg.Get("b").OnRequestEnd(1.0, 500, false)

	s := newSchedulerFromConfig(t, fairShareCfg(func(c *Config) {
		c.FairShare.InstanceWeights = map[string]float64{"b": 3.0}
	}), reg, 100)

	const rounds = 80
	counts := map[string]int{}
	for i := 0; i < rounds; i++ {
		view, _, lease, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
		if err != nil {
			t.Fatalf("第 %d 次选点失败: %v", i, err)
		}
		counts[view.ID]++
		if lease != nil {
			lease.Cancel()
		}
	}
	// b 的权重是 a 的 3 倍 ⇒ b 应当拿到约 3/4 的份额。
	if !(counts["b"] > counts["a"]) {
		t.Fatalf("b 的权重是 a 的 3 倍，它必须拿到更多放行机会，实际 a=%d b=%d",
			counts["a"], counts["b"])
	}
	// 份额比例只能在窗口边界上有 ±1 次放行的偏差：DRR 的一轮以
	// "全部候选的赤字都转负"为界，因此有限窗口内不会正好整除。
	ratio := float64(counts["b"]) / float64(counts["a"])
	if ratio < 2.5 || ratio > 3.6 {
		t.Fatalf("b 的份额应接近 a 的 3 倍（1:3），实际 a=%d b=%d（比值 %.2f）",
			counts["a"], counts["b"], ratio)
	}
	// 构成仍然一致：两个实例的 short 占比都应为 1.0（本用例只有短档）。
	if s.FairShareClassComposition("a")["short"] != 1.0 ||
		s.FairShareClassComposition("b")["short"] != 1.0 {
		t.Fatal("按实例加权不得改变各档构成占比")
	}
}

// TestFairSharePerClassBucketsAreIndependent 验证四个档位的赤字互相独立。
//
// 若四个档位共用一份赤字，"长档拿够了"会连带把短档的机会也让出去——
// 那会让按档统计的构成再次失真。
func TestFairSharePerClassBucketsAreIndependent(t *testing.T) {
	reg := buildRegistry(t, 32768, "a", "b")
	reg.Get("a").OnRequestEnd(1.0, 50, false)
	reg.Get("b").OnRequestEnd(1.0, 500, false)

	s := newSchedulerFromConfig(t, fairShareCfg(nil), reg, 100)

	// 只发短档请求，把短档的赤字消耗掉。
	for i := 0; i < 4; i++ {
		_, _, l, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
		if err != nil {
			t.Fatalf("短档选点失败: %v", err)
		}
		if l != nil {
			l.Cancel()
		}
	}
	// 长档（max_tokens=384 → long）的桶应当是干净的：首选 a 直接放行、
	// 不发生改写。
	_, dec, l, err := s.Pick("m1", []byte(`{"max_tokens":384}`))
	if err != nil {
		t.Fatalf("长档选点失败: %v", err)
	}
	if l != nil {
		l.Cancel()
	}
	if dec.OutputClass != "long" {
		t.Fatalf("max_tokens=384 应落在 long 档，实际 %q", dec.OutputClass)
	}
	if dec.FairShareRedirected {
		t.Fatalf("长档的赤字必须是独立的（不应被短档的消耗影响），实际改写了 from=%s",
			dec.FairShareFrom)
	}
	if dec.FairShareBucket != "a|long" {
		t.Errorf("桶名应为 a|long，实际 %q", dec.FairShareBucket)
	}
}
