package routing

import (
	"math"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/registry"
)

// ------------------------------------------------------------------
// 放大守卫（inflight > knee 且尾延迟连续恶化 ⇒ 把放行速率压回拐点）
// ------------------------------------------------------------------

// cfgSnapshotForTest 返回调度器当前的配置快照（测试用）。
//
// controlObserve 收的是 Config 值而不是从 s.cfg 里读，因此测试也必须
// 用调度器**实际生效**（已规范化）的那一份——自己另建一份 DefaultConfig
// 会绕开 NewScheduler 的逐字段兜底，测出来的就不是生产路径的配置了。
func (s *Scheduler) cfgSnapshotForTest() Config {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg
}

// ampGuardCfg 返回一份启用了放大守卫、且把 tie 打散关掉的配置。
//
// 关掉 tie（TieEpsilon = 0）是为了让"谁被选中"是确定性的：
// 本组用例断言的是**槽位与守卫状态**，不是选点随机性。
func ampGuardCfg(mutate func(*Config)) Config {
	sc := DefaultConfig()
	sc.MaxConcurrencyPerInstance = 100
	sc.TieEpsilon = 0
	sc.AmplificationGuard.Enabled = true
	sc.AmplificationGuard.KneeInflight = 6
	sc.AmplificationGuard.TriggerRatio = 0.85
	sc.AmplificationGuard.RecoveryRatio = 0.70
	sc.AmplificationGuard.WorsenWindows = 2
	sc.AmplificationGuard.HoldMS = 60_000
	if mutate != nil {
		mutate(&sc)
	}
	return sc
}

// seedTailWindow 保留真实工作量推进，再返回带确定性块 TPOT 窗口的测试快照。
//
// BeginWork → StartDecode → Advance 仍走生产接口并校验工作量副作用。
// Advance 的墙钟采样不保证 Sleep(1ms) 就得到 1ms；本组只验证控制器的
// 低/高尾延迟判据，因此仅对传给 controlObserve 的局部视图新分配窗口。
// 不写实例 Signals，不把构造值声称为真实时钟 TPOT 采样。
func seedTailWindow(t *testing.T, reg *registry.Registry, id string, blockTPOTMS float64, n int) registry.InstanceView {
	t.Helper()
	inst := reg.Get(id)
	before := inst.LiveWorkSnapshot()
	ticket := inst.BeginWork(4096)
	t.Cleanup(ticket.Finish)
	ticket.StartDecode()
	for i := 0; i < n; i++ {
		ticket.Advance(int64(i + 1))
	}
	after := inst.LiveWorkSnapshot()
	if after.TokensInflight != before.TokensInflight+4096-int64(n) || after.ActiveDecode != before.ActiveDecode+1 || after.Concurrency != before.Concurrency {
		t.Fatalf("真实 WorkTicket 推进不符: before=%+v after=%+v n=%d", before, after, n)
	}
	v := inst.Snapshot()
	v.Signals.RecentTPOTMS = make([]float64, n)
	for i := range v.Signals.RecentTPOTMS {
		v.Signals.RecentTPOTMS[i] = blockTPOTMS
	}
	return v
}

func assertAmplificationTailReading(t *testing.T, cv controlVerdict, want float64) {
	t.Helper()
	if math.IsNaN(cv.TailMS) || math.IsInf(cv.TailMS, 0) || math.Abs(cv.TailMS-want) > 1e-9 || cv.BaselineMS != 10 {
		t.Fatalf("控制器实际输入读数不符: tail=%.9f want=%.9f baseline=%.9f", cv.TailMS, want, cv.BaselineMS)
	}
}

// TestAmplificationGuardEntersAndPinsSlotsToKnee 是放大守卫的核心断言。
//
// 三个条件必须同时成立才收紧，缺一不可：
//
//	① 守卫开启
//	② 在途请求数 > 拐点（"已经站在放大区里"）
//	③ 尾延迟代理信号连续 WorsenWindows 个窗口高于基线 × trigger_ratio
//
// 触发后的动作是把生效槽位压到**拐点**（不是 0、也不是当前在途），
// 因为守卫的语义是"降放行速率到后端不再被放大的那一档"，
// 而规范要求"保留已有请求，不立即丢弃"——本层不碰任何在途计数。
func TestAmplificationGuardEntersAndPinsSlotsToKnee(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	seedTTFTAndTPOT(reg, "e1", 100, 10)
	// 明确的基线：守卫比较的就是它。
	sc := ampGuardCfg(func(c *Config) {
		c.Adaptive.BaselineTailMS = 10
	})
	s := newSchedulerFromConfig(t, sc, reg, 100)

	// 在途 8 > 拐点 6：条件 ②。
	inst := reg.Get("e1")
	for i := 0; i < 8; i++ {
		inst.OnRequestStart()
	}
	// 尾延迟：窗口里放明显高于基线 × 0.85 的值（条件 ③）。
	v := seedTailWindow(t, reg, "e1", 12, 4)
	now := time.Now()
	// 连续推进若干个窗口：worsenStreak 需要累积到 WorsenWindows(2)。
	var cv controlVerdict
	for i := 0; i < 4; i++ {
		cv = s.controlObserve(v, s.cfgSnapshotForTest(), now.Add(time.Duration(i)*time.Second), true, 0)
		assertAmplificationTailReading(t, cv, 12)
	}
	if !cv.InAmpGuard {
		t.Fatalf("在途 8 > 拐点 6 且尾延迟连续高于基线应进入放大守卫，实际 Slots=%d InAmpGuard=%v reason=%q tail=%.3f base=%.3f",
			cv.Slots, cv.InAmpGuard, cv.AmpReason, cv.TailMS, cv.BaselineMS)
	}
	if cv.Slots != 6 {
		t.Fatalf("守卫态槽位必须被压到拐点 6，实际 %d", cv.Slots)
	}
	if !strings.Contains(cv.AmpReason, "拐点") {
		t.Fatalf("进入原因必须写明是越过了拐点，实际 %q", cv.AmpReason)
	}
	// 生效预算 = min(配置预算, 控制器槽位)：配置不限制时就是 6。
	if got := cv.effectiveStreamBudget(0); got != 6 {
		t.Fatalf("守卫态生效槽位应为 6，实际 %d", got)
	}
	// 已有请求（8 条在途）一条都不许被丢弃。
	if in := reg.Get("e1").InFlight(); in != 8 {
		t.Fatalf("守卫不得丢弃已有请求：在途应仍为 8，实际 %d", in)
	}
}

// TestAmplificationGuardRequiresBothConditions 锁定"两个条件缺一不可"。
//
// 只看尾延迟会在后端真的变慢（并发没变）时误收；
// 只看并发会在拐点判断错的时候无理由削并发。两者都是错的。
func TestAmplificationGuardRequiresBothConditions(t *testing.T) {
	cases := []struct {
		name     string
		inflight int
		block    float64
	}{
		{"并发未越拐点（尾延迟恶化）", 4, 12},
		{"并发越拐点但尾延迟正常", 8, 1},
		{"并发未越拐点且尾延迟正常", 4, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reg := buildRegistry(t, 32768, "e1")
			seedTTFTAndTPOT(reg, "e1", 100, 10)
			sc := ampGuardCfg(func(c *Config) { c.Adaptive.BaselineTailMS = 10 })
			s := newSchedulerFromConfig(t, sc, reg, 100)

			inst := reg.Get("e1")
			for i := 0; i < tc.inflight; i++ {
				inst.OnRequestStart()
			}
			v := seedTailWindow(t, reg, "e1", tc.block, 4)
			now := time.Now()
			var cv controlVerdict
			for i := 0; i < 4; i++ {
				cv = s.controlObserve(v, s.cfgSnapshotForTest(), now.Add(time.Duration(i)*time.Second), true, 0)
				assertAmplificationTailReading(t, cv, tc.block)
			}
			if cv.InAmpGuard {
				t.Fatalf("两个条件未同时成立时不得进入守卫，实际 InAmpGuard=true reason=%q tail=%.3f base=%.3f",
					cv.AmpReason, cv.TailMS, cv.BaselineMS)
			}
		})
	}
}

// TestAmplificationGuardOffLeavesSlotsUntouched 锁定"默认关闭 ⇒ 行为不变"。
//
// 关闭时整层一次都不参与判定：即使把"一旦被读到就必然改变结果"的参数
// （拐点 1、触发比 0.01）塞进去，槽位也必须保持配置预算。
func TestAmplificationGuardOffLeavesSlotsUntouched(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	seedTTFTAndTPOT(reg, "e1", 100, 10)
	sc := DefaultConfig()
	sc.MaxConcurrencyPerInstance = 100
	sc.AmplificationGuard.Enabled = false
	sc.AmplificationGuard.KneeInflight = 1
	sc.AmplificationGuard.TriggerRatio = 0.01
	sc.Adaptive.BaselineTailMS = 10
	s := newSchedulerFromConfig(t, sc, reg, 100)

	inst := reg.Get("e1")
	for i := 0; i < 8; i++ {
		inst.OnRequestStart()
	}
	v := seedTailWindow(t, reg, "e1", 12, 4)

	cv := s.controlObserve(v, s.cfgSnapshotForTest(), time.Now(), true, 0)
	if cv.InAmpGuard {
		t.Fatal("守卫关闭时不得进入守卫态")
	}
	if cv.Enabled {
		t.Fatal("守卫与控制器全关时 Enabled 必须为 false（整层跳过）")
	}
	if cv.Slots != 0 {
		t.Fatalf("全关时不得给出槽位约束，实际 Slots=%d", cv.Slots)
	}
	// 生效预算必须恒等于配置值（此处配置为不限制）。
	if got := cv.effectiveStreamBudget(0); got != 0 {
		t.Fatalf("全关时生效预算应为配置原值 0，实际 %d", got)
	}
}

// TestAmplificationKneeIsReportedEvenWhenGuardOff 锁定拐点读数的可用性。
//
// M2 的 `instance_inflight_above_knee_ratio` 与守卫**必须共用同一个拐点**；
// 守卫关闭时它仍要返回默认值，因为拐点是后端的物理属性。
func TestAmplificationKneeIsReportedEvenWhenGuardOff(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newTestScheduler(t, reg, 100)
	if got := s.AmplificationKnee(); got != DefaultAmplificationKneeInflight {
		t.Fatalf("守卫关闭时拐点应为默认值 %d，实际 %d", DefaultAmplificationKneeInflight, got)
	}
}
