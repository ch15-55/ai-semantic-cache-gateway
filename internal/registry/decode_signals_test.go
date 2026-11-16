package registry

import (
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
)

// ---- decode 负载信号：取值与 EWMA ----

// TestOnRequestDecodeTpotEwmaMatchesTTFTConvention 锁定 TPOT 的平滑口径。
//
// 用户明确要求"沿用既有 EWMA-TTFT 的平滑口径与参数风格"，因此本测试逐条
// 对照 OnRequestEnd 的行为：
//
//  1. 首个样本直接作为初值（不是从 0 做 EWMA，否则要很久才收敛到真实量级）；
//  2. 之后按 alpha 加权：v = alpha*新 + (1-alpha)*旧；
//  3. 样本数递增，样本数为 0 时上层不得把值当 0 用；
//  4. 非正样本不产生观测（tpotMS <= 0 时 EWMA 与样本数都不动）。
func TestOnRequestDecodeTpotEwmaMatchesTTFTConvention(t *testing.T) {
	inst := &Instance{ID: "e1", Model: "m1", URL: "http://x", MaxCtx: 4096}

	if s := inst.Snapshot().Signals; s.EWMATPOTSamples != 0 {
		t.Fatalf("初始不应有样本，实际 %d", s.EWMATPOTSamples)
	}

	// 首个样本：直接作为初值。
	inst.OnRequestDecode(0.5, 10, 40)
	s := inst.Snapshot().Signals
	if s.EWMATPOTSamples != 1 {
		t.Fatalf("首个样本后样本数应为 1，实际 %d", s.EWMATPOTSamples)
	}
	if s.EWMATPOTMS != 10 {
		t.Fatalf("首个样本应直接作为初值 10，实际 %v", s.EWMATPOTMS)
	}
	if s.LastDecodeSampleAt.IsZero() {
		t.Error("应记录 decode 样本时刻：TPOT 的新鲜度必须与 TTFT 分开判断")
	}

	// 第二个样本：alpha=0.5 → (10+20)/2 = 15。
	inst.OnRequestDecode(0.5, 20, 40)
	s = inst.Snapshot().Signals
	if s.EWMATPOTMS != 15 {
		t.Fatalf("alpha=0.5 时第二个样本应为 15，实际 %v", s.EWMATPOTMS)
	}
	if s.EWMATPOTSamples != 2 {
		t.Fatalf("样本数应为 2，实际 %d", s.EWMATPOTSamples)
	}

	// 非法 alpha 与 OnRequestEnd / Registry.New 使用同一个兜底值 0.2。
	inst2 := &Instance{ID: "e2"}
	inst2.OnRequestDecode(0, 100, 10) // 初值 100
	inst2.OnRequestDecode(0, 200, 10) // 兜底 alpha=0.2 → 100*0.8+200*0.2 = 120
	if got := inst2.Snapshot().Signals.EWMATPOTMS; got != 120 {
		t.Errorf("非法 alpha 应兜底为 0.2，期望 120，实际 %v", got)
	}

	// 无样本：不产生观测。
	inst.OnRequestDecode(0.5, 0, 40)
	if s := inst.Snapshot().Signals; s.EWMATPOTSamples != 2 || s.EWMATPOTMS != 15 {
		t.Errorf("tpotMS<=0 不应改变 TPOT EWMA，实际 %+v", s)
	}
}

// TestOnRequestDecodeTracksLongRequestRatio 验证长请求占比的判定与平滑。
//
// 阈值来自实例的 longOutputTokens（配置 collector.long_output_tokens），
// 而不是写死的常量——阈值改动会改变信号含义，必须可配置。
func TestOnRequestDecodeTracksLongRequestRatio(t *testing.T) {
	inst := &Instance{ID: "e1", longOutputTokens: 256}

	// 第一个短请求：占比 0。
	inst.OnRequestDecode(0.5, 0, 100)
	s := inst.Snapshot().Signals
	if s.LongRequestSamples != 1 || s.LongRequestRatio != 0 {
		t.Fatalf("首个短请求后占比应为 0，实际 %+v", s)
	}

	// 一个恰好达到阈值的长请求：占比 (0+1)/2 = 0.5。
	inst.OnRequestDecode(0.5, 0, 256)
	s = inst.Snapshot().Signals
	if s.LongRequestSamples != 2 || s.LongRequestRatio != 0.5 {
		t.Fatalf("阈值边界应按长请求计入，期望 0.5，实际 %+v", s)
	}

	// 再来一个短请求：0.5*0.5 + 0.5*0 = 0.25。
	inst.OnRequestDecode(0.5, 0, 255)
	s = inst.Snapshot().Signals
	if s.LongRequestRatio != 0.25 {
		t.Fatalf("期望 0.25，实际 %v", s.LongRequestRatio)
	}

	// 阈值缺省（0）时回落到 DefaultLongOutputTokens。
	def := &Instance{ID: "e2"}
	def.OnRequestDecode(0.5, 0, DefaultLongOutputTokens)
	if got := def.Snapshot().Signals.LongRequestRatio; got != 1 {
		t.Errorf("阈值缺省时应回落到 %d，期望占比 1，实际 %v", DefaultLongOutputTokens, got)
	}
}

// TestOnRequestDecodeDoesNotTouchTTFTSignals 验证两条观测链路互不干扰。
//
// TPOT 与长请求占比走请求路径，TTFT 走 OnRequestEnd；后者不应被前者影响，
// 否则一次 decode 观测会把 TTFT 的 EWMA 或样本数改掉，两个信号就混了。
func TestOnRequestDecodeDoesNotTouchTTFTSignals(t *testing.T) {
	inst := &Instance{ID: "e1"}
	inst.OnRequestEnd(0.5, 120, false)
	inst.SetLastSampleAtForTest(time.Now().Add(-time.Hour))

	before := inst.Snapshot().Signals
	inst.OnRequestDecode(0.5, 9, 300)
	after := inst.Snapshot().Signals

	if after.EWMATTFTMS != before.EWMATTFTMS || after.EWMASamples != before.EWMASamples {
		t.Errorf("decode 观测不得改动 TTFT 的 EWMA：before=%+v after=%+v", before, after)
	}
	if after.EWMAErrorRate != before.EWMAErrorRate {
		t.Errorf("decode 观测不得改动错误率：before=%v after=%v", before.EWMAErrorRate, after.EWMAErrorRate)
	}
	if !after.LastSampleAt.Equal(before.LastSampleAt) {
		t.Errorf("decode 观测不得把过期 TTFT 刷新：before=%v after=%v", before.LastSampleAt, after.LastSampleAt)
	}
}

func TestRequestFeedbackFreshnessTracksOnlyObservedPhase(t *testing.T) {
	for _, tc := range []struct {
		name       string
		tpot       float64
		completion int
		canceled   bool
	}{
		{name: "decode_and_length", tpot: 9, completion: 300},
		{name: "decode_only", tpot: 9},
		{name: "length_only", completion: 300},
		{name: "no_phase_sample"},
		{name: "canceled", canceled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst := &Instance{ID: "e1"}
			inst.OnRequestEnd(0.5, 120, false)
			old := time.Now().Add(-time.Hour)
			inst.SetLastSampleAtForTest(old)
			inst.SetLastDecodeSampleAtForTest(old)
			inst.OnRequestStart()
			if tc.canceled {
				inst.OnRequestEndCanceled()
			} else {
				// Successful completion alone does not observe first content.
				inst.OnRequestEnd(0.5, 0, false)
				inst.OnRequestDecode(0.5, tc.tpot, tc.completion)
			}
			after := inst.Snapshot().Signals
			if !after.LastSampleAt.Equal(old) || after.EWMATTFTMS != 120 || after.EWMASamples != 1 {
				t.Fatalf("unobserved TTFT became fresh: %+v", after)
			}
			if got := after.LastDecodeSampleAt.After(old); got != (tc.tpot > 0) {
				t.Fatalf("decode freshness changed without its phase sample: %+v", after)
			}
			if after.Concurrency != 0 {
				t.Fatalf("request completion leaked local inflight: %+v", after)
			}
		})
	}
	inst := &Instance{ID: "cold"}
	inst.OnRequestDecodeUnit(0.5, 9, 300, 1, 0)
	if !inst.Snapshot().Signals.LastSampleAt.IsZero() {
		t.Fatal("decode feedback cannot invent a first TTFT observation")
	}
}

// ---- decode 负载信号：后端采集与区间增量 ----

// TestUpdateMetricsDecodeSignalsAreOptional 锁定 decode 字段的"未知 ≠ 0"语义。
//
// 这是本项目最容易误改的一条：把没采到的 decode 队列写成 0 且标记有效，
// 会让一个忙碌实例在调度器眼里变成"decode 最空闲"，立刻吸走全部流量。
func TestUpdateMetricsDecodeSignalsAreOptional(t *testing.T) {
	inst := &Instance{ID: "e1", Model: "m1", URL: "http://x", MaxCtx: 4096}

	// 第一次：decode 三路都有值。
	inst.UpdateMetrics(BackendMetrics{
		DecodeQueue:    Some(int64(5)),
		DecodingTokens: Some(int64(900)),
		KVCacheUsage:   Some(0.62),
	})
	s := inst.Snapshot().Signals
	if !s.DecodeQueueDepthVal || s.DecodeQueueDepth != 5 {
		t.Errorf("decode 队列未写入: %+v", s)
	}
	if !s.DecodingTokensVal || s.DecodingTokens != 900 {
		t.Errorf("当前生成 Token 数未写入: %+v", s)
	}
	if !s.KVCacheUsageVal || s.KVCacheUsage != 0.62 {
		t.Errorf("KV Cache 使用率未写入: %+v", s)
	}

	// 第二次：只采到 GPU（模拟引擎不暴露 decode 指标）。
	inst.UpdateMetrics(BackendMetrics{GPUUsage: Some(0.3)})
	s = inst.Snapshot().Signals
	if s.DecodeQueueDepthVal || s.DecodingTokensVal || s.KVCacheUsageVal {
		t.Errorf("未采集到的 decode 字段必须保持无效（未知 ≠ 0）: %+v", s)
	}
	if s.DecodeQueueDepth != 5 || s.DecodingTokens != 900 || s.KVCacheUsage != 0.62 {
		t.Errorf("未采集到的 decode 字段应保留旧值、不得清零: %+v", s)
	}

	// 一个 decode 字段都没采到，但采到了队列：置信度仍应回升。
	inst2 := &Instance{ID: "e2"}
	inst2.MarkMetricsStale("down")
	low := inst2.Snapshot().Signals.MetricsConfidence
	inst2.UpdateMetrics(BackendMetrics{DecodeQueue: Some(int64(1))})
	if got := inst2.Snapshot().Signals.MetricsConfidence; got <= low {
		t.Errorf("只采到 decode 字段也应算一次有效采集：before=%v after=%v", low, got)
	}
}

// TestUpdateMetricsBackendTpotFromCounterDelta 验证后端 TPOT 由区间增量得到。
//
// 累计计数器本身没有时间维度：必须两次采样相减才能得到"每输出 Token 耗时"。
// 换算关系：Δ耗时(秒) / ΔToken 数 = 秒/token，乘以 1000 得到毫秒。
func TestUpdateMetricsBackendTpotFromCounterDelta(t *testing.T) {
	inst := &Instance{ID: "e1"}

	// 首次采样只建立基线，不产生 TPOT。
	inst.UpdateMetrics(BackendMetrics{
		TPOTSecondsSum:  Some(10.0),
		TPOTSampleCount: Some(int64(1000)),
	})
	if s := inst.Snapshot().Signals; s.BackendTPOTMSVal {
		t.Fatalf("首次采样只应建立基线，实际 TPOT 有效: %+v", s)
	}

	// 第二次：Δ耗时 4 秒 / ΔToken 400 = 0.01 秒/token = 10ms。
	inst.UpdateMetrics(BackendMetrics{
		TPOTSecondsSum:  Some(14.0),
		TPOTSampleCount: Some(int64(1400)),
	})
	s := inst.Snapshot().Signals
	if !s.BackendTPOTMSVal {
		t.Fatalf("第二次采样应产生区间 TPOT: %+v", s)
	}
	if s.BackendTPOTMS != 10 {
		t.Fatalf("区间 TPOT 应为 10ms，实际 %v", s.BackendTPOTMS)
	}
}

// TestUpdateMetricsBackendTpotHandlesCounterReset 验证引擎重启不会产生负 TPOT。
//
// 计数器回退时若直接相减会得到负增量，换算出的负 TPOT 会被读成
// "该实例解码最快"，于是它被优先选中——一个由监控断链引发的错误决策。
func TestUpdateMetricsBackendTpotHandlesCounterReset(t *testing.T) {
	inst := &Instance{ID: "e1"}
	inst.UpdateMetrics(BackendMetrics{
		TPOTSecondsSum:  Some(100.0),
		TPOTSampleCount: Some(int64(5000)),
	})
	inst.UpdateMetrics(BackendMetrics{
		TPOTSecondsSum:  Some(102.0),
		TPOTSampleCount: Some(int64(5200)),
	})
	if s := inst.Snapshot().Signals; !s.BackendTPOTMSVal || s.BackendTPOTMS != 10 {
		t.Fatalf("期望区间 TPOT 10ms，实际 %+v", s)
	}

	// 引擎重启：计数器归零。
	inst.UpdateMetrics(BackendMetrics{
		TPOTSecondsSum:  Some(0.2),
		TPOTSampleCount: Some(int64(30)),
	})
	if s := inst.Snapshot().Signals; s.BackendTPOTMSVal {
		t.Fatalf("计数器重置轮必须无效，实际 %+v", s)
	}

	// 重置后的下一轮恢复正常。
	inst.UpdateMetrics(BackendMetrics{
		TPOTSecondsSum:  Some(0.5),
		TPOTSampleCount: Some(int64(60)),
	})
	if s := inst.Snapshot().Signals; !s.BackendTPOTMSVal || s.BackendTPOTMS != 10 {
		t.Fatalf("重置后应恢复为 10ms，实际 %+v", s)
	}

	// 区间内没有新的输出 Token：不产生观测，且不得产生负值或 +Inf。
	inst.UpdateMetrics(BackendMetrics{
		TPOTSecondsSum:  Some(0.5),
		TPOTSampleCount: Some(int64(60)),
	})
	if s := inst.Snapshot().Signals; s.BackendTPOTMSVal {
		t.Fatalf("Δcount 为 0 时不得产生 TPOT，实际 %+v", s)
	}
}

// TestMarkMetricsStaleKeepsDecodeSignalsAndRequestPathSignals 是本轮的核心语义测试。
//
// 采集失败（典型场景：Mock 不暴露 vLLM 指标、llama.cpp 未加 --metrics）
// 必须做到两件事：
//
//  1. 由**后端采集**的 decode 字段转无效位、值保留、绝不清零；
//  2. 由**网关请求路径**得到的 TPOT 与长请求占比**完全不受影响**——
//     它们是两条互不相干的链路，让 exporter 挂掉顺带废掉 TPOT 感知路由
//     是明显的过度反应。
func TestMarkMetricsStaleKeepsDecodeSignalsAndRequestPathSignals(t *testing.T) {
	inst := &Instance{ID: "e1", longOutputTokens: 256}

	inst.UpdateMetrics(BackendMetrics{
		DecodeQueue:    Some(int64(7)),
		DecodingTokens: Some(int64(1200)),
		KVCacheUsage:   Some(0.8),
	})
	inst.OnRequestDecode(0.5, 12, 300)
	inst.OnRequestDecode(0.5, 12, 300)

	before := inst.Snapshot().Signals
	if before.EWMATPOTSamples == 0 || before.LongRequestSamples == 0 {
		t.Fatalf("前置条件不成立：请求路径样本缺失: %+v", before)
	}

	inst.MarkMetricsStale("未解析到任何 vLLM 指标")

	after := inst.Snapshot().Signals

	// 1) 后端采集的四路转无效位，值保留。
	if after.DecodeQueueDepthVal || after.DecodingTokensVal || after.KVCacheUsageVal || after.BackendTPOTMSVal {
		t.Errorf("采集失败后由后端采集的 decode 信号都应转无效位: %+v", after)
	}
	if after.DecodeQueueDepth != 7 || after.DecodingTokens != 1200 || after.KVCacheUsage != 0.8 {
		t.Errorf("采集失败不得清零 decode 信号: %+v", after)
	}

	// 2) 请求路径的信号不受影响。
	if after.EWMATPOTMS != before.EWMATPOTMS || after.EWMATPOTSamples != before.EWMATPOTSamples {
		t.Errorf("请求路径的 TPOT EWMA 不应被采集失败影响: before=%+v after=%+v", before, after)
	}
	if after.LongRequestRatio != before.LongRequestRatio || after.LongRequestSamples != before.LongRequestSamples {
		t.Errorf("长请求占比不应被采集失败影响: before=%+v after=%+v", before, after)
	}
}

// EWMATPOTMSValidForTest 是本测试文件用的可读断言辅助：
// "请求路径的 TPOT 是否已有样本"。
func (s Signals) EWMATPOTMSValidForTest() bool { return s.EWMATPOTSamples > 0 }

// TestDecodeFieldStatsDoNotAffectCoreFieldCount 锁定有效率口径不被 decode 字段污染。
//
// "预热后真实后端指标有效率 > 99%"这条验收标准用的是核心字段口径。
// 若把"引擎不暴露的 decode 信号"计进去，验收口径会整体失真，
// 把一个引擎能力问题伪装成采集器缺陷。
func TestDecodeFieldStatsDoNotAffectCoreFieldCount(t *testing.T) {
	m := BackendMetrics{
		GPUUsage:       Some(0.5),
		Running:        Some(int64(1)),
		DecodeQueue:    Some(int64(2)),
		KVCacheUsage:   Some(0.4),
		TPOTSecondsSum: Some(1.0),
	}

	valid, total := m.ValidFields()
	if total != BackendMetricsFieldCount {
		t.Fatalf("核心字段总数应保持 %d，实际 %d", BackendMetricsFieldCount, total)
	}
	if valid != 2 {
		t.Fatalf("decode 字段不得计入核心有效率：期望 2，实际 %d", valid)
	}

	dValid, dTotal := m.ValidDecodeFields()
	if dTotal != BackendMetricsDecodeFieldCount {
		t.Fatalf("decode 字段总数应为 %d，实际 %d", BackendMetricsDecodeFieldCount, dTotal)
	}
	if dValid != 3 {
		t.Fatalf("decode 字段有效数应为 3，实际 %d", dValid)
	}
}

// TestInstanceLongOutputTokensComesFromRegistryOptions 验证阈值随实例构造传入。
//
// 阈值的两条构造路径（启动加载与运行时 /admin/models 新增）必须一致，
// 否则同一个信号在不同实例上含义不同——这是本项目反复踩过的
// "两条构造路径悄悄分叉"问题。
func TestInstanceLongOutputTokensComesFromRegistryOptions(t *testing.T) {
	cfg := &config.Config{
		Models: []config.ModelConfig{{
			Name:         "m1",
			BackendModel: "b1",
			MaxContext:   32768,
			Endpoints:    []config.EndpointConfig{{ID: "e1", URL: "http://127.0.0.1:9001", Weight: 1}},
		}},
	}
	reg := New(cfg, Options{EWMAAlpha: 0.5, LongOutputTokens: 512})
	if got := reg.Get("e1").longOutputTokens; got != 512 {
		t.Errorf("启动加载路径的阈值应为 512，实际 %d", got)
	}

	// 运行时新增（/admin/models 走的同一条路径）必须取到同一个阈值。
	reg.UpsertModel(mkModel("m2", mkEP("e9", "http://127.0.0.1:9009")))
	if got := reg.Get("e9").longOutputTokens; got != 512 {
		t.Errorf("运行时新增路径的阈值应为 512，实际 %d", got)
	}

	// 非法值回落默认。
	reg2 := New(cfg, Options{LongOutputTokens: -3})
	if got := reg2.Get("e1").longOutputTokens; got != DefaultLongOutputTokens {
		t.Errorf("非法阈值应回落 %d，实际 %d", DefaultLongOutputTokens, got)
	}
}
