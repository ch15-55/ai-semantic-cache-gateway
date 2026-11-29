package routing

import (
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

// ---- 测试辅助 ----

// newSchedWith 用自定义的 Config 构造调度器。
func newSchedWith(t *testing.T, reg *registry.Registry, tokens int, mutate func(*Config)) *Scheduler {
	t.Helper()
	sc := DefaultConfig()
	sc.MaxConcurrencyPerInstance = 100
	if mutate != nil {
		mutate(&sc)
	}
	s, err := NewScheduler(sc, reg, fakeEstimator{tokens: tokens})
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}
	return s
}

// seedDecodeSignals 给实例填上"新鲜"的 TPOT 与 prefill 样本，
// 让预计完成时间可以直接算出来（而不是回退集群中位数或被判为不确定）。
func seedDecodeSignals(reg *registry.Registry, id string, tpotMS, prefillMSPerToken float64) {
	inst := reg.Get(id)
	// alpha 传 1 表示直接采用该值，避免测试里再算一遍平滑。
	inst.OnRequestDecode(1.0, tpotMS, 64)
	inst.OnPrefillSample(1.0, prefillMSPerToken*100, 100)
}

// setGPU 通过真实实例写入显存水位。
//
// 必须用实例方法而不是改快照：reg.Instances() 返回的是**快照**，
// 改它不会影响注册中心里的实例，Pick 路径看到的仍是原值。
// 这个坑值得在测试里留一行注释——它会让"我明明设了信号，怎么没生效"
// 变成一个查很久的问题。
func setGPU(reg *registry.Registry, id string, v float64) {
	reg.Get(id).UpdateMetrics(registry.BackendMetrics{GPUUsage: registry.Some(v)})
}

// overloadCfg 返回一份启用了过载门的配置。
func overloadCfg(budget int64, mutate func(*OverloadConfig)) OverloadConfig {
	oc := DefaultOverloadConfig()
	oc.Enabled = true
	oc.TokenBudgetPerInstance = budget
	if mutate != nil {
		mutate(&oc)
	}
	return oc
}

// ------------------------------------------------------------------
// 一、向后兼容：新增机制全部关闭时，路由决策必须与改动前一致
// ------------------------------------------------------------------

// TestDefaultStrategyIsWeightedCostAndOverloadDisabled 锁定默认值。
//
// 这是"新调度模式默认关闭"这条兼容性承诺的配置层证据：
// 默认配置下策略是既有的加权成本评分，三级过载门是关闭的。
func TestDefaultStrategyIsWeightedCostAndOverloadDisabled(t *testing.T) {
	sc := DefaultConfig()
	if sc.Strategy != StrategyWeightedCost {
		t.Errorf("默认策略必须是 %s，实际 %s", StrategyWeightedCost, sc.Strategy)
	}
	if sc.Overload.Enabled {
		t.Error("三级过载门默认必须关闭：开启它会改变路由行为")
	}
	// 空字符串也必须等价于加权成本模式——否则一个没写 routing.strategy
	// 的配置会走进新路径，兼容性保证就不成立了。
	reg := buildRegistry(t, 32768, "e1", "e2")
	s := newSchedWith(t, reg, 100, func(c *Config) { c.Strategy = "" })
	if got := s.cfg.Strategy; got != StrategyWeightedCost {
		t.Errorf("空策略名必须归一化为 %s，实际 %s", StrategyWeightedCost, got)
	}
}

// TestNewSignalsDoNotAffectPickWhenStrategyOff 是向后兼容的核心断言。
//
// 构造两份**完全相同**的实例状态，唯一差别是 e1 上压着巨量的
// Token 工作量（tokens_inflight 与活跃解码数都很高），并且两者都在
// 加权成本模式下调度。此时：
//
//	选中的实例必须相同，成本分必须**逐位相等**。
//
// 这比"新增字段默认值为 0"更强：它证明新增的信号读取路径
// （effectiveTokensInflight、瞬时 TPOT、prefill 样本）在策略关闭时
// 对加权打分的产物完全不可观测。
func TestNewSignalsDoNotAffectPickWhenStrategyOff(t *testing.T) {
	pick := func(withWorkload bool) (string, float64, []ScoreBreakdown) {
		reg := buildRegistry(t, 32768, "e1", "e2")
		for _, v := range reg.Instances("m1") {
			inst := reg.Get(v.ID)
			inst.OnRequestEnd(0.5, 200, false) // 填充 EWMA TTFT 与在途计数的初值
			gpu := 0.9
			if v.ID == "e2" {
				gpu = 0.1
			}
			// 同次写入 GPU 与 Waiting；缺省 GPU 的 UpdateMetrics 会使其失效，
			// 两个成本退回相同的不确定值，意外进入加权随机 tie-break。
			inst.UpdateMetrics(registry.BackendMetrics{
				GPUUsage: registry.Some(gpu),
				Waiting:  registry.Some(int64(1)),
			})
		}
		if withWorkload {
			// 极端值：若这些信号参与了调度，必然把 e1 推到最差。
			reg.Get("e1").SetTokensInflightForTest(500000)
			seedDecodeSignals(reg, "e1", 500, 50)
			seedDecodeSignals(reg, "e2", 1, 0.1)
		}
		s := newSchedWith(t, reg, 100, nil)
		_, dec, _, err := s.Pick("m1", nil)
		if err != nil {
			t.Fatalf("Pick 失败: %v", err)
		}
		if dec.Chosen != "e2" || dec.Strategy != "lowest_cost" {
			t.Fatalf("夹具必须保留明确 GPU 成本差而不进入平局：chosen=%s strategy=%s", dec.Chosen, dec.Strategy)
		}
		return dec.Chosen, dec.Cost, dec.Candidates
	}

	plainChosen, plainCost, plainCands := pick(false)
	workChosen, workCost, workCands := pick(true)

	if plainChosen != workChosen {
		t.Fatalf("加权成本模式下新增信号不得改变选点：前 %s，后 %s",
			plainChosen, workChosen)
	}
	if math.Float64bits(plainCost) != math.Float64bits(workCost) {
		t.Fatalf("加权成本模式下成本分必须逐位一致：前 %v，后 %v", plainCost, workCost)
	}
	if len(plainCands) != len(workCands) {
		t.Fatalf("候选数应一致：前 %d，后 %d", len(plainCands), len(workCands))
	}
	for i := range plainCands {
		if math.Float64bits(plainCands[i].Cost) != math.Float64bits(workCands[i].Cost) {
			t.Errorf("候选 %s 的成本分必须逐位一致：前 %v，后 %v",
				plainCands[i].InstanceID, plainCands[i].Cost, workCands[i].Cost)
		}
	}
	// 代价说明：即使策略关闭，决策明细里也会记录新增的两项工作量口径，
	// 它们是**只读的记录**，不参与任何计算。
	for _, c := range workCands {
		if c.InstanceID == "e1" && c.RawTokensInflight != 500000 {
			t.Errorf("决策明细应如实记录实时 Token 工作量，实际 %d", c.RawTokensInflight)
		}
	}
}

// TestOverloadGateOffKeepsInstanceSelectable 是过载门层面的兼容性断言：
// 门关闭时，一个 Token 工作量远超预算的实例**仍然**可以被选中。
func TestOverloadGateOffKeepsInstanceSelectable(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	setGPU(reg, "e1", 0.1)
	setGPU(reg, "e2", 0.9)
	reg.Get("e1").SetTokensInflightForTest(1 << 20)

	s := newSchedWith(t, reg, 100, func(c *Config) {
		// 保留默认（关闭），但配一份预算，证明"有预算也不生效"。
		c.Overload = overloadCfg(1000, nil)
		c.Overload.Enabled = false
	})
	view, dec, _, err := s.Pick("m1", []byte(`{"max_tokens":1024}`))
	if err != nil {
		t.Fatalf("过载门关闭时不应因 Token 工作量剔除实例，实际报错: %v", err)
	}
	if view.ID != "e1" {
		t.Fatalf("成本更低的 e1 应被选中，实际 %s", view.ID)
	}
	for _, r := range dec.Rejected {
		if r.Reason == ReasonOverloaded || r.Reason == ReasonCongested {
			t.Fatalf("过载门关闭时不得产生过载类剔除，实际 %+v", r)
		}
	}
}

// ------------------------------------------------------------------
// 二、预计完成时间调度
// ------------------------------------------------------------------

// TestEtaModeAvoidsTokenBacklogForLongRequest 是第二项功能的核心断言。
//
// 两个实例的"速度"完全相同（同一份 TPOT / prefill 样本），唯一差别是
// e1 上压着 20000 Token 的积压。对**长输出**请求：
//
//	预计排队时间 = tokens_inflight × EWMA_TPOT / decode_capacity
//
// 会让 e1 的预计完成时间明显更长，于是请求转向空闲的 e2。
// 这正是"长输出请求主动避开 Token 积压严重的节点"这一目标，
// 而且不需要为它猜任何权重。
func TestEtaModeAvoidsTokenBacklogForLongRequest(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	seedDecodeSignals(reg, "e1", 10, 3)
	seedDecodeSignals(reg, "e2", 10, 3)
	// e1 在**加权成本**上更优，确保"选中 e2"确实来自 ETA 而不是旧因子。
	setGPU(reg, "e1", 0.05)
	setGPU(reg, "e2", 0.95)
	reg.Get("e1").SetTokensInflightForTest(20000)

	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Strategy = StrategyEstimatedCompletion
		c.DecodeCapacity = 4
	})

	_, dec, _, err := s.Pick("m1", []byte(`{"max_tokens":1024}`))
	if err != nil {
		t.Fatalf("Pick 失败: %v", err)
	}
	if dec.Chosen != "e2" {
		t.Fatalf("长请求应避开 Token 积压严重的 e1，实际选中 %s", dec.Chosen)
	}
	if dec.CostUnit != "ms" {
		t.Errorf("ETA 模式下 Cost 的单位应为 ms，实际 %q", dec.CostUnit)
	}
	if dec.Strategy != "lowest_eta" && dec.Strategy != "eta_tie_break_weighted_random" {
		t.Errorf("策略名应体现预计完成时间，实际 %q", dec.Strategy)
	}

	// 逐项核对公式：queue = 20000 × 10 / 4 = 50000ms。
	var e1 ScoreBreakdown
	for _, c := range dec.Candidates {
		if c.InstanceID == "e1" {
			e1 = c
		}
	}
	if math.Abs(e1.EtaQueueMS-50000) > 1e-6 {
		t.Errorf("e1 的预计排队时间应为 20000×10/4=50000ms，实际 %v", e1.EtaQueueMS)
	}
	if math.Abs(e1.EtaDecodeMS-1024*10) > 1e-6 {
		t.Errorf("e1 的预计 decode 时间应为 1024×10=10240ms，实际 %v", e1.EtaDecodeMS)
	}
	if math.Abs(e1.EtaPrefillMS-100*3) > 1e-6 {
		t.Errorf("e1 的预计 prefill 时间应为 100×3=300ms，实际 %v", e1.EtaPrefillMS)
	}
	want := e1.EtaQueueMS + e1.EtaPrefillMS + e1.EtaDecodeMS
	if math.Abs(e1.EtaMS-want) > 1e-6 {
		t.Errorf("预计完成时间必须等于三项之和：%v vs %v", e1.EtaMS, want)
	}
	if e1.EtaSource != "ewma" {
		t.Errorf("TPOT 来源应为请求路径样本，实际 %q", e1.EtaSource)
	}
}

// TestEtaModeUsesInstantTPOTWhenAvailable 验证瞬时 TPOT 被优先采用。
//
// 瞬时值回答的是"现在把请求发给它大概多久"，而 EWMA 是请求结束后的观测。
// 用一个"EWMA 很慢、瞬时很快"的实例构造：若实现优先用瞬时值，
// 它就会成为更优选择。
func TestEtaModeUsesInstantTPOTWhenAvailable(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	// 两者 EWMA 相同（都慢）。
	seedDecodeSignals(reg, "e1", 50, 3)
	seedDecodeSignals(reg, "e2", 50, 3)
	// e1 的**瞬时** TPOT 很快。
	inst := reg.Get("e1")
	ticket := inst.BeginWork(1024)
	ticket.StartDecode()
	time.Sleep(10 * time.Millisecond)
	ticket.Advance(10) // raw ≈ 1ms/块
	ticket.Finish()

	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Strategy = StrategyEstimatedCompletion
	})
	_, dec, _, err := s.Pick("m1", []byte(`{"max_tokens":512}`))
	if err != nil {
		t.Fatalf("Pick 失败: %v", err)
	}
	var e1 ScoreBreakdown
	for _, c := range dec.Candidates {
		if c.InstanceID == "e1" {
			e1 = c
		}
	}
	if e1.EtaSource != "instant" {
		t.Errorf("存在新鲜瞬时 TPOT 时应优先采用它，实际来源 %q", e1.EtaSource)
	}
	if e1.InstantTPOTMS <= 0 || e1.InstantTPOTMS >= 50 {
		t.Errorf("e1 的瞬时 TPOT 应明显低于 EWMA 的 50ms，实际 %v", e1.InstantTPOTMS)
	}
	if dec.Chosen != "e1" {
		t.Errorf("瞬时解码更快的 e1 应被选中，实际 %s", dec.Chosen)
	}
}

// TestEtaMissingSignalsFallBackToClusterNotZero 是"信号缺失"类测试。
//
// 一个自己没有 TPOT 样本的实例，必须用**集群中位数**参与竞争
// （EtaSource = "cluster"），而不是用 0。用 0 等于"每 Token 零耗时"
// = 无限快，会把全部长请求吸过去——这正是本仓库反复强调的"未知 ≠ 0"。
func TestEtaMissingSignalsFallBackToClusterNotZero(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	// 只有 e2 有完整的 TPOT + prefill 样本；e1 完全没有观测
	// （例如网关刚启动，它还没被服务过）。
	seedDecodeSignals(reg, "e2", 10, 3)

	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Strategy = StrategyEstimatedCompletion
	})

	cands, _, _, err := s.Explain("m1", []byte(`{"max_tokens":512}`))
	if err != nil {
		t.Fatalf("Explain 失败: %v", err)
	}
	var e1, e2 ScoreBreakdown
	for _, c := range cands {
		switch c.InstanceID {
		case "e1":
			e1 = c
		case "e2":
			e2 = c
		}
	}
	if e1.EtaSource != "cluster" {
		t.Fatalf("无样本实例的 ETA 应回退集群基准，实际来源 %q", e1.EtaSource)
	}
	if e1.EtaMS <= 0 {
		t.Fatalf("回退得到的预计完成时间绝不能是 0——那等于'瞬间完成'，实际 %v", e1.EtaMS)
	}
	if e1.EtaMS != e2.EtaMS {
		t.Errorf("回退应使用集群基准，两者应相等：e1=%v，e2=%v", e1.EtaMS, e2.EtaMS)
	}
	if e1.EtaImputed {
		t.Error("有集群基准可用时不该走中位数回填")
	}
	// TPOT 取值同样来自集群中位数而不是 0。
	if e1.RawTPOTMS != 10 {
		t.Errorf("回退的 TPOT 应为集群中位数 10，实际 %v", e1.RawTPOTMS)
	}
	if e2.EtaSource != "ewma" {
		t.Errorf("e2 应使用请求路径的 TPOT 样本，实际来源 %q", e2.EtaSource)
	}
}

// TestEstimateEtaReportsInvalidWhenNothingUsable 直接锁定 etaResult.Valid 的语义。
//
// 当集群里连一个 TPOT 样本都没有（例如网关刚启动、第一个流式请求还在跑）
// 时，预计完成时间**无法计算**。此时 M7 标记 Valid=false，
// 由调用方用可算候选的中位数回填，而不是把这一项当成 0。
func TestEstimateEtaReportsInvalidWhenNothingUsable(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Strategy = StrategyEstimatedCompletion
	})

	views := reg.Instances("m1")
	stats := reg.Stats("m1") // 没有任何 TPOT 样本 → MedianTPOTMS == 0
	if stats.MedianTPOTMS != 0 {
		t.Fatalf("本测试的前提是集群没有 TPOT 样本，实际中位数 %v", stats.MedianTPOTMS)
	}
	res := s.estimateEta(views[0], 100, 256, stats, 0, s.cfg)
	if res.Valid {
		t.Fatal("既无 TPOT 又无 prefill 基准时必须标记为无法计算")
	}
	if res.Source != "none" {
		t.Errorf("无法计算时来源应为 none，实际 %q", res.Source)
	}

	// 反向：补上请求路径样本之后必须可算。
	seedDecodeSignals(reg, "e1", 10, 3)
	views = reg.Instances("m1")
	stats = reg.Stats("m1")
	res = s.estimateEta(views[0], 100, 256, stats, 3, s.cfg)
	if !res.Valid {
		t.Fatal("有请求路径样本时应能算出预计完成时间")
	}
	want := 100*3.0 + 256*10.0 // 排队项为 0（无积压）
	if math.Abs(res.EtaMS-want) > 1e-6 {
		t.Errorf("预计完成时间应为 %v，实际 %v", want, res.EtaMS)
	}
}

// TestEtaClusterFallbackIsNotZero 直接锁定回退值不是 0。
//
// 一个没有自身 TPOT 样本的实例，在集群里有样本时应当拿到**中位数水平**
// 的预计完成时间；若是 0，它会成为全场最优并吸走全部流量。
func TestEtaClusterFallbackIsNotZero(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	// 只有 e2 有 TPOT 样本，但它同时有 prefill 样本 → 集群 prefill 基准存在。
	seedDecodeSignals(reg, "e2", 10, 3)

	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Strategy = StrategyEstimatedCompletion
	})
	cands, _, _, err := s.Explain("m1", []byte(`{"max_tokens":512}`))
	if err != nil {
		t.Fatalf("Explain 失败: %v", err)
	}
	for _, c := range cands {
		if c.InstanceID != "e1" {
			continue
		}
		if c.EtaSource != "cluster" {
			t.Fatalf("e1 无自身样本时应回退集群基准，实际来源 %q", c.EtaSource)
		}
		if c.EtaMS <= 0 {
			t.Fatalf("回退得到的预计完成时间必须为正，实际 %v", c.EtaMS)
		}
		if c.RawTPOTMS != 10 {
			t.Fatalf("回退的 TPOT 应为集群中位数 10，实际 %v", c.RawTPOTMS)
		}
		return
	}
	t.Fatal("未找到 e1 的打分明细")
}

// TestEtaBacklogStillCountedWithoutOwnSpeedSamples 是"信号缺失不得被当成空闲"
// 的正面证据：一个没有自身速度样本的实例，只要压着 Token 积压，
// 依然会在预计完成时间上被计价（因为它用的是集群速度 + 自己的积压量）。
func TestEtaBacklogStillCountedWithoutOwnSpeedSamples(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	seedDecodeSignals(reg, "e2", 10, 3) // 集群有速度基准
	reg.Get("e1").SetTokensInflightForTest(20000)

	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Strategy = StrategyEstimatedCompletion
	})
	_, dec, _, err := s.Pick("m1", []byte(`{"max_tokens":512}`))
	if err != nil {
		t.Fatalf("Pick 失败: %v", err)
	}
	if dec.Chosen != "e2" {
		t.Fatalf("后端的指标缺失不该让积压实例显得空闲：应选 e2，实际 %s", dec.Chosen)
	}
	var e1 ScoreBreakdown
	for _, c := range dec.Candidates {
		if c.InstanceID == "e1" {
			e1 = c
		}
	}
	// 20000 × 10 / 4 = 50000ms 的排队项必须被计入。
	if math.Abs(e1.EtaQueueMS-50000) > 1e-6 {
		t.Errorf("集群速度基准下的排队时间应为 50000ms，实际 %v", e1.EtaQueueMS)
	}
}

// TestEtaModeFallsBackToWeightedCostWhenNoSignalsAtAll 覆盖"一个都算不出来"。
//
// 此时不能把所有 ETA 都当成 0 然后随机选：退回加权成本评分更可解释，
// 也不会因为"没有任何信号"而退化成纯随机。
func TestEtaModeFallsBackToWeightedCostWhenNoSignalsAtAll(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	setGPU(reg, "e1", 0.1)
	setGPU(reg, "e2", 0.9)
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Strategy = StrategyEstimatedCompletion
	})
	_, dec, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("Pick 失败: %v", err)
	}
	if dec.CostUnit != "cost" {
		t.Errorf("没有任何 ETA 信号时应退回加权成本评分（单位 cost），实际 %q", dec.CostUnit)
	}
	if dec.Chosen != "e1" {
		t.Errorf("退回加权成本后应选中成本更低的 e1，实际 %s", dec.Chosen)
	}
}

// TestParseExpectedOutputTokens 锁定 max_tokens 的取值口径。
func TestParseExpectedOutputTokens(t *testing.T) {
	cfg := DefaultConfig()
	cases := []struct {
		name string
		body string
		want int
	}{
		{"max_tokens 生效", `{"model":"m1","max_tokens":1024}`, 1024},
		{"max_completion_tokens 优先", `{"max_tokens":1024,"max_completion_tokens":64}`, 64},
		{"未指定回落默认", `{"model":"m1"}`, cfg.DefaultOutputTokens},
		{"0 表示未指定", `{"max_tokens":0}`, cfg.DefaultOutputTokens},
		{"负数表示未指定", `{"max_tokens":-5}`, cfg.DefaultOutputTokens},
		{"畸形 JSON 回落默认", `{not json`, cfg.DefaultOutputTokens},
		{"空 body 回落默认", ``, cfg.DefaultOutputTokens},
	}
	for _, tc := range cases {
		if got := parseExpectedOutputTokens([]byte(tc.body), cfg); got != tc.want {
			t.Errorf("%s: 期望 %d，实际 %d", tc.name, tc.want, got)
		}
	}

	// 超大请求体不做解析：解析开销会与网关自身的开销预算同量级。
	cfg.MaxTokensScanBytes = 32
	big := `{"max_tokens":1024,"pad":"` + string(make([]byte, 200)) + `"}`
	if got := parseExpectedOutputTokens([]byte(big), cfg); got != cfg.DefaultOutputTokens {
		t.Errorf("超过扫描上限的请求体应回落默认输出长度，实际 %d", got)
	}
}

// ------------------------------------------------------------------
// 三、三级过载门
// ------------------------------------------------------------------

// TestOverloadGateRejectsOverloadedInstance 验证"过载：暂时不接收新请求"。
//
// e1 在 Token 工作量上超过进入阈值（80%），于是被硬性剔除；
// 即使它在加权成本上更优，也不再接收请求——这正是"加权评分只能少选、
// 不能禁止选"这条缺陷的修复。
func TestOverloadGateRejectsOverloadedInstance(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	views := reg.Instances("m1")
	for i := range views {
		if views[i].ID == "e1" {
			views[i].Signals.GPUUsage = 0.05
		} else {
			views[i].Signals.GPUUsage = 0.95
		}
		views[i].Signals.GPUValid = true
	}
	reg.Get("e1").SetTokensInflightForTest(900) // 900/1000 = 90% ≥ 80%

	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Overload = overloadCfg(1000, nil)
	})
	view, dec, _, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("e2 仍可用，Pick 不应失败: %v", err)
	}
	if view.ID != "e2" {
		t.Fatalf("过载的 e1 必须被剔除，实际选中 %s", view.ID)
	}
	found := false
	for _, r := range dec.Rejected {
		if r.InstanceID == "e1" && r.Reason == ReasonOverloaded {
			found = true
		}
	}
	if !found {
		t.Fatalf("应记录 e1 因过载被剔除，实际 %+v", dec.Rejected)
	}
	if got := s.OverloadSnapshot()["e1"]; got != "overloaded" {
		t.Errorf("e1 的过载状态应为 overloaded，实际 %q", got)
	}
	// 全部候选都过载时必须返回"忙"（503）而不是"坏"（502）。
	reg.Get("e2").SetTokensInflightForTest(900)
	_, _, _, err = s.Pick("m1", []byte(`{"max_tokens":64}`))
	if !errors.Is(err, ErrAllAtCapacity) {
		t.Fatalf("全部实例过载时应返回 ErrAllAtCapacity，实际 %v", err)
	}
}

// TestCongestedGateAcceptsShortRejectsLong 验证"拥塞：只接短请求"。
func TestCongestedGateAcceptsShortRejectsLong(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	setGPU(reg, "e1", 0.05)
	setGPU(reg, "e2", 0.95)
	// 6000/10000 = 60%：落在拥塞区间 [50%, 80%) 内。
	//
	// 预算取 10000 而不是 1000，是为了让"长请求"（max_tokens=1024，
	// 工作量 100+1024+128=1252）本身仍能被 e2 接纳——否则两个实例
	// 都会因为工作量超出预算而被剔除，测试就变成了在验证预算而不是拥塞门。
	reg.Get("e1").SetTokensInflightForTest(6000)

	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Overload = overloadCfg(10000, nil)
	})

	// 长请求：被拥塞门挡住。
	view, dec, lease, err := s.Pick("m1", []byte(`{"max_tokens":1024}`))
	if err != nil {
		t.Fatalf("Pick 失败: %v", err)
	}
	if lease != nil {
		lease.Cancel()
	}
	if view.ID != "e2" {
		t.Fatalf("拥塞态下长请求必须转到 e2，实际 %s", view.ID)
	}
	found := false
	for _, r := range dec.Rejected {
		if r.InstanceID == "e1" && r.Reason == ReasonCongested {
			found = true
		}
	}
	if !found {
		t.Fatalf("应记录 e1 因拥塞拒绝长请求，实际 %+v", dec.Rejected)
	}
	if got := s.OverloadSnapshot()["e1"]; got != "congested" {
		t.Fatalf("e1 的状态应为 congested，实际 %q", got)
	}

	// 短请求：拥塞态下允许进入，且 e1 成本更优 → 应选中 e1。
	view2, _, _, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("短请求不应被拥塞门拒绝: %v", err)
	}
	if view2.ID != "e1" {
		t.Fatalf("拥塞态下短请求应能进入成本更优的 e1，实际 %s", view2.ID)
	}
}

// TestOverloadHysteresisDoesNotFlap 是"迟滞"的核心断言。
//
// 让 Token 工作量在进入阈值（80%）与恢复阈值（60%）之间反复摆动，
// 状态必须保持稳定：只有真正回落到 60% 以下才离开过载态。
//
// 判据用状态切换次数而不是采样到的状态值——抖动在状态值上可能看不出来
// （两次采样恰好都在同一状态），但在切换次数上一定看得见。
func TestOverloadHysteresisDoesNotFlap(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	reg.Get("e2").SetTokensInflightForTest(0)

	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Overload = overloadCfg(1000, nil)
	})
	inst := reg.Get("e1")
	body := []byte(`{"max_tokens":64}`)

	pick := func() {
		t.Helper()
		_, _, lease, err := s.Pick("m1", body)
		if err != nil {
			t.Fatalf("e2 始终可用，Pick 不应失败: %v", err)
		}
		// 立即归还租约，模拟"请求马上结束"。
		//
		// 不归还的话，每次 Pick 都会在 e2 上累加 292 的 Token 预留，
		// 第四轮就会把 1000 的预算占满——那时测试失败的原因会是
		// "预算被自己的测试占满"，与迟滞毫无关系。
		if lease != nil {
			lease.Cancel()
		}
	}
	state := func() string { return s.OverloadSnapshot()["e1"] }

	// 1) 90% → 进入过载。
	inst.SetTokensInflightForTest(900)
	pick()
	if got := state(); got != "overloaded" {
		t.Fatalf("90%% 应进入过载，实际 %q", got)
	}
	if n := s.OverloadTransitionCount("e1"); n != 1 {
		t.Fatalf("首次进入应记 1 次切换，实际 %d", n)
	}

	// 2) 在 [60%, 80%) 区间反复摆动：必须**一直**停留在过载态。
	for i := 0; i < 12; i++ {
		ratio := 620 + i*15 // 620ms..785ms，全部落在 60%~80% 之间
		inst.SetTokensInflightForTest(int64(ratio))
		pick()
		if got := state(); got != "overloaded" {
			t.Fatalf("回落到 %d‰ 时不得离开过载态（迟滞失效），实际状态 %q", ratio, got)
		}
	}
	if n := s.OverloadTransitionCount("e1"); n != 1 {
		t.Fatalf("阈值之间摆动不得产生额外状态切换，实际切换 %d 次", n)
	}

	// 3) 回落到 50%（低于恢复阈值 60%）→ 降为拥塞（**不直接回正常**）。
	inst.SetTokensInflightForTest(500)
	pick()
	if got := state(); got != "congested" {
		t.Fatalf("回落到 50%% 应降为拥塞，实际 %q", got)
	}
	if n := s.OverloadTransitionCount("e1"); n != 2 {
		t.Fatalf("过载→拥塞应记一次切换，实际共 %d 次", n)
	}

	// 4) 重新升到 70%：仍在拥塞态（拥塞的恢复阈值是 35%）。
	inst.SetTokensInflightForTest(700)
	pick()
	if got := state(); got != "congested" {
		t.Fatalf("70%% 仍在拥塞区间，实际 %q", got)
	}
	if n := s.OverloadTransitionCount("e1"); n != 2 {
		t.Fatalf("拥塞区间内摆动不得产生额外切换，实际共 %d 次", n)
	}

	// 5) 回落到 30%（低于拥塞恢复阈值 35%）→ 恢复正常。
	inst.SetTokensInflightForTest(300)
	pick()
	if got := state(); got != "normal" {
		t.Fatalf("回落到 30%% 应恢复正常，实际 %q", got)
	}
	if n := s.OverloadTransitionCount("e1"); n != 3 {
		t.Fatalf("拥塞→正常应记一次切换，实际共 %d 次", n)
	}
}

// TestOverloadGateIgnoresMissingBackendSignals 是"信号缺失"类测试的
// 过载门版本。
//
// 本机 Mock 环境下后端的 decode 队列与 KV Cache 指标一个都采不到。
// 缺失的信号必须**跳过判定**，既不能当成"满足"（那会让实例恒为过载），
// 也不能当成 0 参与（那会让门永不触发）。
func TestOverloadGateIgnoresMissingBackendSignals(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	inst := reg.Get("e1")
	// 后端信号明确缺失。
	sig := inst.Snapshot().Signals
	if sig.DecodeQueueDepthVal || sig.KVCacheUsageVal {
		t.Fatal("本测试的前提是后端 decode 信号缺失")
	}

	s := newSchedWith(t, reg, 100, func(c *Config) {
		// 把后端信号的阈值配得极低：只要实现把它们当成 0 参与判定，
		// 结果就会出错；跳过判定则不受影响。
		c.Overload = overloadCfg(1000, nil)
	})

	// Token 工作量为 0、后端信号缺失 → 必须是正常，而不是过载。
	view, dec, _, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("Pick 失败: %v", err)
	}
	if got := s.OverloadSnapshot()[view.ID]; got != "normal" {
		t.Fatalf("没有任何拥塞信号时应为正常，实际 %q", got)
	}
	for _, r := range dec.Rejected {
		if r.Reason == ReasonOverloaded || r.Reason == ReasonCongested {
			t.Fatalf("缺失的后端信号不得导致过载剔除，实际 %+v", r)
		}
	}

	// 反向：把后端信号置为有效且极高 → 必须触发过载。
	inst.UpdateMetrics(registry.BackendMetrics{
		KVCacheUsage: registry.Some(0.99),
	})
	s2 := newSchedWith(t, reg, 100, func(c *Config) {
		c.Overload = overloadCfg(1000, nil)
	})
	_, dec2, _, err := s2.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("e2 可用，Pick 不应失败: %v", err)
	}
	if dec2.Chosen == "e1" {
		t.Fatal("KV Cache 使用率 99% 超过阈值时必须剔除 e1")
	}
	found := false
	for _, r := range dec2.Rejected {
		if r.InstanceID == "e1" && r.Reason == ReasonOverloaded {
			found = true
		}
	}
	if !found {
		t.Fatalf("应记录 e1 因 KV Cache 过高被剔除，实际 %+v", dec2.Rejected)
	}
}

// TestOverloadGateConsecutiveTPOTWorsening 验证"连续多个窗口 TPOT 恶化"判据。
//
// 单次抖动不该触发；连续 N 个窗口全部高于中位数的一定倍数才进入拥塞。
func TestOverloadGateConsecutiveTPOTWorsening(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	// 两个实例的 EWMA 相同，保证集群中位数稳定。
	seedDecodeSignals(reg, "e1", 10, 3)
	seedDecodeSignals(reg, "e2", 10, 3)

	// e1 连续 5 个窗口的 TPOT 都是中位数的 2 倍以上。
	inst := reg.Get("e1")
	ticket := inst.BeginWork(4096)
	ticket.StartDecode()
	for i := 0; i < 5; i++ {
		time.Sleep(20 * time.Millisecond)
		ticket.Advance(int64((i + 1) * 10)) // 每 10 块约 20ms → 2ms/块
	}
	ticket.Finish()
	// 把窗口内容显式置为"明显恶化"，避免依赖 sleep 的精度。
	inst.SetRecentTPOTForTest([]float64{25, 26, 27, 28})

	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Overload = overloadCfg(100000, func(oc *OverloadConfig) {
			oc.TPOTWorsenWindows = 3
		})
	})
	views := reg.Instances("m1")
	var e1 registry.InstanceView
	for _, v := range views {
		if v.ID == "e1" {
			e1 = v
		}
	}
	eval := s.evaluateOverload(e1, reg.Stats("m1"), s.cfg)
	if eval.WorsenStreak < 3 {
		t.Fatalf("连续恶化窗口数应至少为 3，实际 %d", eval.WorsenStreak)
	}
	if !eval.CongestOver {
		t.Fatal("连续 3 个窗口 TPOT 恶化应触发拥塞条件")
	}
}

// TestAllAtCapacityTreatsGateAsBusy 锁定错误码语义。
//
// 过载与拥塞都是"忙"，必须映射到 503（可重试）而不是 502（故障）——
// 这正是"不得把 ErrNoEndpoint 与 ErrAllAtCapacity 合并"这条红线的延续。
func TestAllAtCapacityTreatsGateAsBusy(t *testing.T) {
	cases := []struct {
		name     string
		rejected []Rejected
		want     bool
	}{
		{"并发上限", []Rejected{{Reason: ReasonConcurrency}}, true},
		{"过载", []Rejected{{Reason: ReasonOverloaded}}, true},
		{"拥塞", []Rejected{{Reason: ReasonCongested}}, true},
		{"混合的忙", []Rejected{{Reason: ReasonOverloaded}, {Reason: ReasonCongested}}, true},
		{"健康副本过载且同组有故障", []Rejected{{Reason: ReasonOverloaded}, {Reason: ReasonNotHealthy}}, true},
		{"熔断", []Rejected{{Reason: ReasonBreakerOpen}}, false},
		{"空", nil, false},
	}
	for _, tc := range cases {
		if got := blockedByCapacity(tc.rejected); got != tc.want {
			t.Errorf("%s: blockedByCapacity 期望 %v，实际 %v", tc.name, tc.want, got)
		}
	}
}

// ------------------------------------------------------------------
// 四、并发预占
// ------------------------------------------------------------------

// TestTokenBudgetReservationIsAtomicUnderConcurrency 是"并发预占"的核心断言。
//
// 预算 1000，每个请求要 400：最多只能接纳 2 个。让 16 个 goroutine
// **同时**发起决策，必须恰好只有 2 个成功。
//
// 若 Token 预算只在硬过滤里做"读检查"而没有原子预留，这批请求会
// 同时读到"预算还剩一点"而一起涌入——这正是用户特别提到的
// "防止并发请求同时看到实例空闲后一起涌入"在 Token 维度上的形态。
func TestTokenBudgetReservationIsAtomicUnderConcurrency(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Overload = overloadCfg(1000, nil)
		c.MaxConcurrencyPerInstance = 1000 // 排除并发上限的干扰
	})

	// requiredWork = 估算输入 100 + max_tokens 172 + 安全余量 128 = 400。
	body := []byte(`{"max_tokens":172}`)

	const goroutines = 16
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		succeeded int
		leases    []*Lease
	)
	wg.Add(goroutines)
	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			<-start
			_, _, lease, err := s.Pick("m1", body)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				succeeded++
				leases = append(leases, lease)
				return
			}
			if !errors.Is(err, ErrAllAtCapacity) {
				t.Errorf("预算不足时应返回 ErrAllAtCapacity，实际 %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()

	if succeeded != 2 {
		t.Fatalf("预算 1000、单请求 400 时并发下必须恰好接纳 2 个，实际 %d", succeeded)
	}
	if got := s.ReservedTokens(); got != 800 {
		t.Fatalf("预留的 Token 工作量应为 800，实际 %d", got)
	}
	// 释放全部预留后应重新可用。
	for _, l := range leases {
		l.Cancel()
	}
	if got := s.ReservedTokens(); got != 0 {
		t.Fatalf("释放后预留应归零，实际 %d", got)
	}
	if _, _, _, err := s.Pick("m1", body); err != nil {
		t.Fatalf("释放后应能再次接纳请求，实际 %v", err)
	}
}

// TestLeaseCommitHandsOverTokenReservation 验证"预占 → 真实登记"的交接。
//
// 与在途计数的处理同构：Commit 释放预留，M11 用同一个 RequiredTokens
// 调 BeginWork 登记真实值。两步之间宁可多算一份（保守），
// 也不能出现"预留已释放、真实值还没加上"的空窗。
func TestLeaseCommitHandsOverTokenReservation(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Overload = overloadCfg(1000, nil)
	})
	body := []byte(`{"max_tokens":172}`)

	view, dec, lease, err := s.Pick("m1", body)
	if err != nil {
		t.Fatalf("Pick 失败: %v", err)
	}
	if dec.RequiredTokens != 400 {
		t.Fatalf("工作量交接值应为 400，实际 %d", dec.RequiredTokens)
	}
	if lease.RequiredTokens() != dec.RequiredTokens {
		t.Fatalf("租约与决策的工作量必须一致：租约 %d，决策 %d",
			lease.RequiredTokens(), dec.RequiredTokens)
	}
	if got := s.ReservedTokens(); got != 400 {
		t.Fatalf("选出后应持有 400 的 Token 预留，实际 %d", got)
	}

	// 模拟 M11 的交接顺序：OnRequestStart → BeginWork → lease.Commit。
	inst := reg.Get(view.ID)
	inst.OnRequestStart()
	ticket := inst.BeginWork(dec.RequiredTokens)
	lease.Commit()

	if got := s.ReservedTokens(); got != 0 {
		t.Fatalf("Commit 后预留应释放，实际 %d", got)
	}
	if got := inst.TokensInflight(); got != 400 {
		t.Fatalf("真实工作量应为 400，实际 %d", got)
	}
	ticket.Finish()
	inst.OnRequestEnd(0.2, 100, false)
	if got := inst.TokensInflight(); got != 0 {
		t.Fatalf("请求结束后工作量必须归零，实际 %d", got)
	}
}

// TestDecodeCapacityCalibratedByBackendThroughput 验证 decode_capacity
// 的两个来源：配置基准，以及后端吞吐校准（取较大者）。
func TestDecodeCapacityCalibratedByBackendThroughput(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	inst := reg.Get("e1")
	s := newSchedWith(t, reg, 100, nil)

	views := reg.Instances("m1")
	base := s.decodeCapacity(views[0], 4, 10)
	if base != 4 {
		t.Fatalf("无后端吞吐信号时应使用配置基准 4，实际 %v", base)
	}

	// 后端自报 2000 tokens/s，TPOT 10ms/token → 观测并行度 20。
	inst.UpdateMetrics(registry.BackendMetrics{
		DecodeTokensPS: registry.Some(2000.0),
	})
	views = reg.Instances("m1")
	if got := s.decodeCapacity(views[0], 4, 10); math.Abs(got-20) > 1e-9 {
		t.Fatalf("应按后端吞吐校准为 20，实际 %v", got)
	}
	// 校准值低于基准时取基准（配置是"至少能并行这么多"的表达）。
	inst.UpdateMetrics(registry.BackendMetrics{
		DecodeTokensPS: registry.Some(10.0),
	})
	views = reg.Instances("m1")
	if got := s.decodeCapacity(views[0], 4, 10); got != 4 {
		t.Fatalf("校准值低于基准时应保留基准 4，实际 %v", got)
	}
}

// TestOverloadDetailIsActionable 确保剔除原因里带上可核对的数值。
//
// 只看"实例过载"四个字无法判断该扩容量还是该削峰，
// 因此 detail 必须给出 Token 工作量、预算与 TPOT 的实际值。
func TestOverloadDetailIsActionable(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	reg.Get("e1").SetTokensInflightForTest(950)
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Overload = overloadCfg(1000, nil)
	})
	_, dec, _, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("Pick 失败: %v", err)
	}
	for _, r := range dec.Rejected {
		if r.InstanceID != "e1" {
			continue
		}
		if r.Detail == "" {
			t.Fatal("过载剔除必须带可核对的原因说明")
		}
		if !contains(r.Detail, "950") || !contains(r.Detail, "1000") {
			t.Errorf("原因说明应包含实际工作量与预算，实际 %q", r.Detail)
		}
		return
	}
	t.Fatalf("应记录 e1 的剔除原因，实际 %+v", dec.Rejected)
}

// TestExplainIsReadOnlyForOverloadState 锁定诊断接口的只读契约。
//
// Explain 会计算过载判定所需的全部信号，但**不得推进状态机**：
// 让诊断行为改变被诊断的系统，会让"看一眼"本身成为一次扰动。
func TestExplainIsReadOnlyForOverloadState(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	reg.Get("e1").SetTokensInflightForTest(950)
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Overload = overloadCfg(1000, nil)
	})
	for i := 0; i < 5; i++ {
		if _, _, _, err := s.Explain("m1", []byte(`{"max_tokens":64}`)); err != nil {
			t.Fatalf("Explain 失败: %v", err)
		}
	}
	// 状态机从未被推进过：Explain 不写状态，因此切换次数必须是 0，
	// 快照里也不该出现 e1（它只在 Pick 路径上被登记）。
	if n := s.OverloadTransitionCount("e1"); n != 0 {
		t.Fatalf("Explain 不得推进过载状态机，实际切换 %d 次", n)
	}
	if _, ok := s.OverloadSnapshot()["e1"]; ok {
		t.Fatal("Explain 不得把实例登记进过载状态表")
	}
}
