package routing

import (
	"errors"
	"testing"
)

// TestAllAtCapacityDistinguishesOverloadFromFailure 是本项修复的核心回归测试。
//
// 复现的实测缺陷：50 req/s 且缓存关闭时，两个实例各自达到并发上限，
// 网关返回 502「没有可用后端实例」。而两个后端的健康状态完全正常——
// 它只是**忙**，不是**坏**。
//
// 这个区分不是措辞问题：
//
//	502 → 客户端认为服务坏了，不再重试；运维去排查一个没坏的实例
//	503 → 客户端按 Retry-After 退避重试即可成功；运维知道要扩容或降载
func TestAllAtCapacityDistinguishesOverloadFromFailure(t *testing.T) {
	cases := []struct {
		name     string
		rejected []Rejected
		want     bool
	}{
		{
			name: "全部因并发上限被剔除 = 过载",
			rejected: []Rejected{
				{InstanceID: "a", Reason: ReasonConcurrency},
				{InstanceID: "b", Reason: ReasonConcurrency},
			},
			want: true,
		},
		{
			name: "健康副本满且同组有熔断",
			rejected: []Rejected{
				{InstanceID: "a", Reason: ReasonConcurrency},
				{InstanceID: "b", Reason: ReasonBreakerOpen},
			},
			want: true,
		},
		{
			name: "健康副本满且同组有小上下文副本",
			rejected: []Rejected{
				{InstanceID: "a", Reason: ReasonConcurrency},
				{InstanceID: "b", Reason: ReasonContextFull},
			},
			want: true,
		},
		{
			name: "健康副本满且同组有不健康副本",
			rejected: []Rejected{
				{InstanceID: "a", Reason: ReasonNotHealthy},
				{InstanceID: "b", Reason: ReasonConcurrency},
			},
			want: true,
		},
		{
			name:     "没有剔除记录 = 不算过载",
			rejected: nil,
			want:     false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := blockedByCapacity(tc.rejected); got != tc.want {
				t.Errorf("blockedByCapacity = %v，期望 %v（剔除原因 %+v）", got, tc.want, tc.rejected)
			}
		})
	}
}

// TestPickReturnsCapacityErrorWhenAllBusy 验证 Pick 真的返回了容量错误。
//
// 上一个测试只覆盖了判定函数；这一个走完整的 Pick 路径，
// 确保错误确实被传出来——否则判定对了但没接线，等于没修。
func TestPickReturnsCapacityErrorWhenAllBusy(t *testing.T) {
	cfg := DefaultConfig()
	// 把并发上限压到极低，使两个实例都立刻"满"。
	cfg.MaxConcurrencyPerInstance = 1

	reg := buildRegistryWithSignals(t, map[string]signalSpec{
		"a": {gpu: 0.1, gpuValid: true},
		"b": {gpu: 0.1, gpuValid: true},
	}, "a", "b")

	sc, err := NewScheduler(cfg, reg, nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	// 两个实例各占满一个并发（上限为 1）。
	reg.Get("a").OnRequestStart()
	reg.Get("b").OnRequestStart()

	stats := reg.Stats("m1")
	if stats.TotalConcurrency != 2 {
		t.Fatalf("前置条件不成立：在途应为 2，实际 %d", stats.TotalConcurrency)
	}

	_, dec, _, err := sc.Pick("m1", nil)
	if !errors.Is(err, ErrAllAtCapacity) {
		t.Fatalf("全部实例并发打满时应返回 ErrAllAtCapacity，实际 %v", err)
	}
	if dec == nil || len(dec.Rejected) != 2 {
		t.Fatalf("应记录 2 条剔除原因，实际 %+v", dec)
	}
	for _, r := range dec.Rejected {
		if r.Reason != ReasonConcurrency {
			t.Errorf("剔除原因应为并发上限，实际 %v", r.Reason)
		}
	}
}

// TestPickStillReturnsNoEndpointWhenUnhealthy 保证新逻辑没有把"后端坏了"也报成过载。
//
// 这是上一条的边界约束：如果为了修过载而让所有"无候选"情形都返回容量错误，
// 那真正需要告警的后端故障就会被伪装成一次普通的过载。
func TestPickStillReturnsNoEndpointWhenUnhealthy(t *testing.T) {
	reg := buildRegistryWithSignals(t, map[string]signalSpec{
		"a": {gpu: 0.1, gpuValid: true},
		"b": {gpu: 0.1, gpuValid: true},
	}, "a", "b")

	sc, err := NewScheduler(DefaultConfig(), reg, nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}

	// 手动摘除两个实例（模拟健康探测失败）。
	for _, id := range []string{"a", "b"} {
		reg.Get(id).ForceOpen()
	}

	_, _, _, err = sc.Pick("m1", nil)
	if errors.Is(err, ErrAllAtCapacity) {
		t.Error("实例不健康时不应报成过载，否则真实故障会被过载掩盖")
	}
	if !errors.Is(err, ErrNoEndpoint) {
		t.Errorf("实例不健康时应返回 ErrNoEndpoint，实际 %v", err)
	}
}
