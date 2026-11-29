package routing

import (
	"math"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/estimate"
	"maas-smart-gateway/internal/registry"
)

// fakeEstimator 返回固定的上下文长度估计，便于精确控制测试条件。
type fakeEstimator struct{ tokens int }

func (f fakeEstimator) EstimateContextTokens(model string, body []byte) int { return f.tokens }

// buildRegistry 构造带指定实例的注册中心，并可注入状态。
func buildRegistry(t *testing.T, maxCtx int, ids ...string) *registry.Registry {
	t.Helper()
	eps := make([]config.EndpointConfig, 0, len(ids))
	for _, id := range ids {
		eps = append(eps, config.EndpointConfig{ID: id, URL: "http://" + id, Weight: 1})
	}
	cfg := &config.Config{
		Models: []config.ModelConfig{{
			Name: "m1", BackendModel: "m1", MaxContext: maxCtx, Endpoints: eps,
		}},
	}
	return registry.New(cfg, registry.Options{EWMAAlpha: 0.5})
}

func TestPPUContextHardRatioWithChinesePrompt(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ratio float64
		size  int
		allow bool
	}{
		{"default", DefaultConfig().ContextHardRatio, 30000, false},
		{"ppu_32k", 1.25, 30000, true},
		{"well_over_limit", 1.25, 43000, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.ContextHardRatio = tc.ratio
			s, err := NewScheduler(cfg, buildRegistry(t, 32768, "origin"), estimate.New())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(s.Close)
			body := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("档", tc.size) + `"}],"max_tokens":128}`)
			view, decision, lease, err := s.Pick("m1", body)
			if tc.allow {
				if err != nil || view.ID != "origin" || len(decision.Rejected) != 0 {
					t.Fatalf("eligible prompt rejected: %v %+v", err, decision)
				}
				lease.Cancel()
				return
			}
			if err != ErrContextLengthExceeded || len(decision.Rejected) != 1 || decision.Rejected[0].Reason != ReasonContextFull {
				t.Fatalf("expected a context rejection: %v %+v", err, decision)
			}
		})
	}
}

func newTestScheduler(t *testing.T, reg *registry.Registry, tokens int) *Scheduler {
	t.Helper()
	sc := DefaultConfig()
	sc.MaxConcurrencyPerInstance = 100
	s, err := NewScheduler(sc, reg, fakeEstimator{tokens: tokens})
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}
	return s
}

// TestHardFilterUnhealthy 验证不健康实例被硬过滤剔除。
func TestHardFilterUnhealthy(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	bc := registry.BreakerConfig{FailureThreshold: 1, SuccessThreshold: 1, Cooldown: time.Hour}
	reg.Get("e1").MarkProbeFailure(bc, "宕机")

	s := newTestScheduler(t, reg, 100)
	view, dec, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("应能选中 e2，实际报错: %v", err)
	}
	if view.ID != "e2" {
		t.Errorf("应选中 e2，实际 %s", view.ID)
	}
	if len(dec.Rejected) != 1 || dec.Rejected[0].InstanceID != "e1" {
		t.Errorf("应记录 e1 被剔除，实际 %+v", dec.Rejected)
	}
}

// TestHardFilterBreakerOpen 验证熔断打开的实例被剔除。
func TestHardFilterBreakerOpen(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	reg.Get("e1").ForceOpen()

	s := newTestScheduler(t, reg, 100)
	view, _, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("应能选中 e2: %v", err)
	}
	if view.ID != "e2" {
		t.Errorf("应选中 e2，实际 %s", view.ID)
	}
}

// TestHardFilterContextOverflow 验证超出实例上下文容量的请求被剔除。
//
// 这是防"送错门"的关键：把小模型实例留给 32K 请求必然 OOM 或报错，
// 必须靠硬过滤在调度前拦住，而不是指望后端返回错误后再重试。
func TestHardFilterContextOverflow(t *testing.T) {
	reg := buildRegistry(t, 8192, "small")
	s := newTestScheduler(t, reg, 20000) // 请求需要 20K，实例只有 8K

	_, dec, _, err := s.Pick("m1", nil)
	if err == nil {
		t.Fatal("上下文超限时应返回无可用实例")
	}
	if len(dec.Rejected) != 1 {
		t.Fatalf("应记录 1 个剔除，实际 %d", len(dec.Rejected))
	}
	if dec.Rejected[0].Reason != ReasonContextFull {
		t.Errorf("剔除原因应为上下文容量不足，实际 %s", dec.Rejected[0].Reason)
	}
}

// TestHardFilterConcurrencyLimit 验证达到并发上限的实例被剔除。
func TestHardFilterConcurrencyLimit(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")

	// 把 e1 的在途数顶到上限。
	for i := 0; i < 100; i++ {
		reg.Get("e1").OnRequestStart()
	}

	s := newTestScheduler(t, reg, 100)
	view, _, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("应能选中 e2: %v", err)
	}
	if view.ID != "e2" {
		t.Errorf("e1 已达并发上限，应选中 e2，实际 %s", view.ID)
	}
}

// TestAllRejectedReturnsError 验证全部被剔除时返回错误而不是 panic。
func TestAllRejectedReturnsError(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	reg.Get("e1").ForceOpen()
	reg.Get("e2").ForceOpen()

	s := newTestScheduler(t, reg, 100)
	_, dec, _, err := s.Pick("m1", nil)
	if err == nil {
		t.Fatal("全部不可用时应返回错误")
	}
	if dec == nil || len(dec.Rejected) != 2 {
		t.Errorf("应记录 2 个剔除，实际 %+v", dec)
	}
}

// TestSlowNodeGetsLowerPriority 是本次改动最核心的一条测试：
// 更慢的节点必须得到更高的成本分（即更低的优先级）。
//
// 这条测试直接对应任务书验收项「慢节点自动降权」，是 P1 的主要成果。
func TestSlowNodeGetsLowerPriority(t *testing.T) {
	reg := buildRegistry(t, 32768, "fast", "slow")

	// fast 的 EWMA TTFT 为 200ms，slow 为 2000ms，其他条件完全一致。
	reg.Get("fast").OnRequestEnd(0.5, 200, false)
	reg.Get("slow").OnRequestEnd(0.5, 2000, false)

	s := newTestScheduler(t, reg, 100)

	// 取多次决策，统计流量分布。由于存在 tie-break 随机化，
	// 单次决策不足以说明问题，必须看分布。
	//
	// 每次决策都按生产路径走完整生命周期（Pick → OnRequestStart → Commit →
	// OnRequestEnd）：只 Pick 不提交会让预留一直挂着，
	// 200 次之后两个实例都会被判成"已达并发上限"，
	// 于是测出来的分布反映的是预留泄漏，而不是调度倾向。
	counts := map[string]int{}
	for i := 0; i < 200; i++ {
		view, _, lease, err := s.Pick("m1", nil)
		if err != nil {
			t.Fatalf("调度失败: %v", err)
		}
		counts[view.ID]++
		inst := reg.Get(view.ID)
		inst.OnRequestStart()
		lease.Commit()
		inst.OnRequestEnd(0.5, 0, false) // 0 = 只释放在途、不计延迟样本；false = 不算失败（算失败会把错误率惩罚拉满，反而压掉亲和）
	}

	// 期望 fast 占绝大多数。留出余量是因为 tie_epsilon 会造成少量随机分配，
	// 但 200 次里 fast 明显占优是必须成立的。
	if counts["fast"] <= counts["slow"] {
		t.Errorf("快节点应获得更多流量，实际 fast=%d slow=%d", counts["fast"], counts["slow"])
	}
	if float64(counts["fast"])/200.0 < 0.7 {
		t.Errorf("快节点占比应超过 70%%，实际 %d/200", counts["fast"])
	}
}

// TestErrorRatePenaltyIsMultiplicative 验证错误率是乘性惩罚。
//
// 关键性质：一个"很空闲但错误率高"的节点，不应因为空闲而被优先选择。
// 加性因子会被空闲度抵消，乘性惩罚才能保证它始终排在后面。
func TestErrorRatePenaltyIsMultiplicative(t *testing.T) {
	reg := buildRegistry(t, 32768, "healthy", "broken")

	// broken 完全没有负载（看起来最优），但错误率很高。
	reg.Get("healthy").OnRequestEnd(0.5, 500, false)
	for i := 0; i < 10; i++ {
		reg.Get("broken").OnRequestEnd(0.5, 500, true) // 全部失败
	}

	s := newTestScheduler(t, reg, 100)

	counts := map[string]int{}
	for i := 0; i < 100; i++ {
		view, _, _, err := s.Pick("m1", nil)
		if err != nil {
			t.Fatalf("调度失败: %v", err)
		}
		counts[view.ID]++
	}

	if counts["healthy"] <= counts["broken"] {
		t.Errorf("错误率高的节点不应因空闲而获得更多流量，实际 healthy=%d broken=%d",
			counts["healthy"], counts["broken"])
	}
}

// TestColdStartUsesClusterMedian 验证新节点不因 EWMA 为 0 而被误判为最快。
//
// 若新节点被当作 0 延迟，它会瞬间吸走全部流量（冷启动偏置），
// 而真实延迟未知，属于典型的"监控盲区导致流量雪崩"。
func TestColdStartUsesClusterMedian(t *testing.T) {
	reg := buildRegistry(t, 32768, "warm", "newbie")

	// warm 有 1000ms 的历史；newbie 没有任何样本。
	for i := 0; i < 5; i++ {
		reg.Get("warm").OnRequestEnd(0.5, 1000, false)
	}

	s := newTestScheduler(t, reg, 100)

	// 直接检查打分：newbie 的 TTFT 应取集群中位数（1000ms）而不是 0。
	views := reg.Instances("m1")
	stats := reg.Stats("m1")
	if stats.MedianTTFTMS != 1000 {
		t.Fatalf("集群中位数应为 1000，实际 %v", stats.MedianTTFTMS)
	}

	var newbieView registry.InstanceView
	for _, v := range views {
		if v.ID == "newbie" {
			newbieView = v
		}
	}
	sc := s.score(newbieView, 100, stats, s.Weights(), nil)
	if sc.RawTTFTMS != 1000 {
		t.Errorf("新节点的 TTFT 应取中位数 1000，实际 %v（若为 0 则存在冷启动偏置）", sc.RawTTFTMS)
	}
}

// TestGPUInvalidUsesNeutralValue 验证显存信号缺失时取中间值而非 0。
//
// 取 0 会让"监控失效"的忙碌节点看起来完全空闲而被灌流量。
// 取 0.5 表示"不确定"，既不给它优势也不给它惩罚。
func TestGPUInvalidUsesNeutralValue(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	inst := reg.Get("e1")
	inst.UpdateMetrics(registry.BackendMetrics{
		GPUUsage: registry.Some(0.9),
		Running:  registry.Some(int64(5)),
		Waiting:  registry.Some(int64(0)),
	})
	inst.MarkMetricsStale("test: 模拟采集失败")

	s := newTestScheduler(t, reg, 100)
	stats := reg.Stats("m1")
	sc := s.score(inst.Snapshot(), 100, stats, s.Weights(), nil)

	if sc.GPUNorm != 0.5 {
		t.Errorf("显存信号无效时应取 0.5，实际 %v", sc.GPUNorm)
	}
	if sc.GPUDataValid {
		t.Error("应标记显存数据无效")
	}
}

// TestCostIsLowerForIdleNode 验证负载更低的节点成本更低。
func TestCostIsLowerForIdleNode(t *testing.T) {
	reg := buildRegistry(t, 32768, "busy", "idle")

	for i := 0; i < 20; i++ {
		reg.Get("busy").OnRequestStart()
	}
	reg.Get("busy").OnRequestEnd(0.5, 500, false)
	reg.Get("idle").OnRequestEnd(0.5, 500, false)

	s := newTestScheduler(t, reg, 100)
	stats := reg.Stats("m1")

	busyCost := s.score(reg.Get("busy").Snapshot(), 100, stats, s.Weights(), nil)
	idleCost := s.score(reg.Get("idle").Snapshot(), 100, stats, s.Weights(), nil)

	if idleCost.Cost >= busyCost.Cost {
		t.Errorf("空闲节点成本应更低，实际 idle=%v busy=%v", idleCost.Cost, busyCost.Cost)
	}
}

// TestWeightChangeTakesEffect 验证热更新权重立即生效。
func TestWeightChangeTakesEffect(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newTestScheduler(t, reg, 100)

	// 把所有权重设为 0，成本应恒为 0。
	if err := s.SetWeights(Weights{}); err != nil {
		t.Fatalf("设置权重失败: %v", err)
	}
	stats := reg.Stats("m1")
	sc := s.score(reg.Get("e1").Snapshot(), 100, stats, s.Weights(), nil)
	if sc.Cost != 0 {
		t.Errorf("权重全为 0 时成本应为 0，实际 %v", sc.Cost)
	}

	// 恢复默认权重后成本应大于 0（实例有并发或默认的 0.5 中性值）。
	if err := s.SetWeights(DefaultWeights()); err != nil {
		t.Fatalf("恢复权重失败: %v", err)
	}
	sc = s.score(reg.Get("e1").Snapshot(), 100, stats, s.Weights(), nil)
	if sc.Cost <= 0 {
		t.Errorf("恢复权重后成本应大于 0，实际 %v", sc.Cost)
	}
}

// TestWeightsValidation 验证非法权重被拒绝。
//
// 负权重会让某个因子变成"越大越好"，与成本函数语义相反，
// 几乎必然是配置笔误，必须直接拒绝而不是默默生效。
func TestWeightsValidation(t *testing.T) {
	bad := DefaultWeights()
	bad.GPU = -0.1
	if err := bad.Validate(); err == nil {
		t.Error("负权重应被拒绝")
	}

	nan := DefaultWeights()
	nan.GPU = math.NaN()
	if err := nan.Validate(); err == nil {
		t.Error("NaN 权重应被拒绝")
	}

	if err := DefaultWeights().Validate(); err != nil {
		t.Errorf("默认权重应合法: %v", err)
	}
}

// TestSetWeightsRejectsInvalid 验证通过调度器接口设置非法权重也会被拒绝。
func TestSetWeightsRejectsInvalid(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newTestScheduler(t, reg, 100)

	bad := Weights{GPU: -1}
	if err := s.SetWeights(bad); err == nil {
		t.Error("非法权重应被拒绝")
	}
	// 拒绝后原权重应保持不变。
	if s.Weights().GPU == -1 {
		t.Error("非法权重不应被应用")
	}
}

// TestDecisionExplainability 验证决策记录包含可解释信息。
//
// 对应任务书验收项「决策日志可解释选中原因」：
// 报告与答辩需要能解释"为什么选它、为什么不选别人"。
func TestDecisionExplainability(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1", "e2")
	reg.Get("e2").ForceOpen()

	s := newTestScheduler(t, reg, 100)
	view, dec, _, err := s.Pick("m1", nil)
	if err != nil {
		t.Fatalf("调度失败: %v", err)
	}

	if dec.Chosen != view.ID {
		t.Errorf("决策记录的选中项应与返回一致：%s vs %s", dec.Chosen, view.ID)
	}
	if len(dec.Candidates) == 0 {
		t.Error("应记录候选集的评分明细")
	}
	if len(dec.Rejected) == 0 {
		t.Error("应记录被剔除的实例与原因")
	}
	if dec.Strategy == "" {
		t.Error("应记录选点策略名称")
	}

	explain := dec.Explain()
	if explain == "" {
		t.Fatal("Explain 不应为空")
	}
	// 说明文本中应同时出现选中项与剔除原因，才具备可解释性。
	if !contains(explain, view.ID) || !contains(explain, "剔除") {
		t.Errorf("说明文本不完整: %s", explain)
	}

	// 评分明细应含各因子贡献，供消融实验使用。
	if len(dec.Candidates[0].Contribution) == 0 {
		t.Error("评分明细应含各因子贡献")
	}
}

// TestSingleInstanceAlwaysChosen 验证只有一个实例时必定选中它。
func TestSingleInstanceAlwaysChosen(t *testing.T) {
	reg := buildRegistry(t, 32768, "only")
	s := newTestScheduler(t, reg, 100)

	for i := 0; i < 20; i++ {
		view, _, _, err := s.Pick("m1", nil)
		if err != nil {
			t.Fatalf("调度失败: %v", err)
		}
		if view.ID != "only" {
			t.Fatalf("应选中 only，实际 %s", view.ID)
		}
	}
}

// TestUnknownModelReturnsNoEndpoint 验证未注册模型返回 ErrNoEndpoint。
func TestUnknownModelReturnsNoEndpoint(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newTestScheduler(t, reg, 100)

	if _, _, _, err := s.Pick("does-not-exist", nil); err != ErrNoEndpoint {
		t.Errorf("期望 ErrNoEndpoint，实际 %v", err)
	}
}

// TestClamp01 覆盖归一化边界。
func TestClamp01(t *testing.T) {
	cases := []struct{ in, want float64 }{
		{-1, 0}, {0, 0}, {0.5, 0.5}, {1, 1}, {2, 1}, {math.NaN(), 0},
	}
	for _, c := range cases {
		if got := clamp01(c.in); got != c.want {
			t.Errorf("clamp01(%v) = %v，期望 %v", c.in, got, c.want)
		}
	}
}

// contains 是 strings.Contains 的本地包装，避免为一条断言引入额外 import。
func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
