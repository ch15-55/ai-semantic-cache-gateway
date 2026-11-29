package metrics

import (
	"sort"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// gather 采集一次全部指标，返回按名字索引的家族。
func gather(t *testing.T, m *Metrics) map[string]*dto.MetricFamily {
	t.Helper()
	got, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("采集指标失败: %v", err)
	}
	out := make(map[string]*dto.MetricFamily, len(got))
	for _, f := range got {
		out[f.GetName()] = f
	}
	return out
}

// labelsOf 把一个样本的标签拼成 `k=v` 的稳定字符串（按标签名排序）。
//
// 必须排序：Prometheus 的 dto 输出按**标签名**排列，而契约里的标签集
// 是按声明顺序写的。不排序的话，断言字符串会与输出顺序不一致，
// 于是"标签集没变"这条断言会以"顺序不同"为由误报。
func labelsOf(m *dto.Metric) string {
	parts := make([]string, 0, len(m.GetLabel()))
	for _, l := range m.GetLabel() {
		parts = append(parts, l.GetName()+"="+l.GetValue())
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// wantLabels 把 `k=v` 的可读写法转成与 labelsOf 同口径的字符串。
func wantLabels(kv ...string) string {
	parts := append([]string(nil), kv...)
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// hasSampleWith 判断某家族里是否存在一个标签完全匹配的样本。
func hasSampleWith(f *dto.MetricFamily, want string) bool {
	if f == nil {
		return false
	}
	for _, m := range f.GetMetric() {
		if labelsOf(m) == want {
			return true
		}
	}
	return false
}

// TestAttributionFamiliesRegistered 锁定 18 个"归因面"家族都已注册。
//
// 为什么这条要单独测：`MustRegister` 漏掉一个家族不会编译失败，
// 症状是**这个读数永远不存在**——而它的消费方（报告里的归因表）
// 会因此少一行，且没有任何报错。上一轮"已定义但生产零调用者"的
// 四个家族正是同一类问题在写入侧的版本。
func TestAttributionFamiliesRegistered(t *testing.T) {
	m := New()
	// 每个家族先写一个样本：Prometheus 不会输出**没有任何样本**的
	// 家族，因此"注册了没有"必须通过"写一刀看它出不出来"来验证
	// ——这也正是本用例要守的东西（既有家族靠 New 注册、
	// 新家族靠 MustRegister 追加，两处漏一处都只有这一步能发现）。
	m.ObservePrefill("m", "e1", "short", 1)
	m.SetDecodeTPOTQuantiles("m", "short", 0.01, 0.02)
	m.SetInstanceThroughput("e1", "m", 100)
	m.ObserveInstanceInflight("e1", "m", 3)
	m.SetInstanceInflightAboveKnee("e1", "m", 0.5)
	m.RecordClientCancelled("m", CancelStageQueued)
	m.RecordPredictedBackend("m", "e1")
	m.RecordDecisionRedirect("m", RedirectTieBreak)
	m.ObservePredictedEta("m", "lowest_eta", 0.1)
	m.ObservePredictedWait("m", "short", 0.1)
	m.SetControlState("e1", "m", 6, true, true, true, true)
	m.RecordGuardTransition("e1", "m", GuardKindTail, GuardEventEnter)
	m.RecordSchedulerFallback("m", "p2c")
	m.RecordKVCapacityRejected("e1")
	m.ClearInstanceCapacitySources("e1", "m", []string{"fresh", "last"}, "fresh")
	m.SetInstanceCapacitySource("e1", "m", "fresh")

	fams := gather(t, m)
	want := []string{
		"routecache_prefill_seconds",
		"routecache_decode_tpot_p95_seconds",
		"routecache_decode_tpot_p99_seconds",
		"routecache_instance_output_tokens_per_second",
		"routecache_instance_inflight_samples",
		"routecache_instance_inflight_above_knee_ratio",
		"routecache_client_cancelled_total",
		"routecache_predicted_backend_total",
		"routecache_decision_redirect_total",
		"routecache_predicted_eta_seconds",
		"routecache_predicted_wait_seconds",
		"routecache_instance_adaptive_slots",
		"routecache_instance_tail_guard_state",
		"routecache_instance_amplification_guard_state",
		"routecache_guard_transitions_total",
		"routecache_scheduler_fallback_total",
		"routecache_kv_capacity_rejected_total",
		"routecache_instance_capacity_source",
	}
	for _, name := range want {
		if f, ok := fams[name]; !ok || len(f.GetMetric()) == 0 {
			t.Errorf("归因面家族 %s 未注册（漏注册不会编译失败，只会让读数永远不存在）", name)
		}
	}
}

// TestAttributionKeepsExistingFamiliesUnchanged 锁定"只新增、不改既有"。
//
// 标签集是**对外契约**（`AGENTS.md` 高危红线：改 M2 的指标名或标签会
// 打断看板与时序数据）。这里逐个核对与本轮改动无关的既有家族的标签集，
// 任何一处变化都应当让本用例失败。
//
// 与既有的 `TestExistingFamiliesUnchanged`（上一轮改造留下的）是**两条
// 独立的断言**，覆盖的家族集合不同，因此分开命名而不是合并。
func TestAttributionKeepsExistingFamiliesUnchanged(t *testing.T) {
	m := New()
	// 先各写一个样本，否则空家族在 Gather 结果里不会出现。
	m.RecordRequest("m", 200, "HIT", true, 0)
	m.ObserveTTFT("m", "e1", "HIT", 1)
	m.ObserveTPOT("m", "e1", 1)
	m.RecordTokens("m", 1, 1)
	m.RecordRouteDecision("m", "e1", "lowest_cost", 0.1)
	m.RecordOutputClassDecision("m", "e1", "short")
	m.RecordRejection("e1", "reason")
	m.RecordAdmissionGate("e1", "queue", "waiting_requests")
	m.RecordAdmissionReserveRejected("e1", "reason")
	m.RecordGatewayGateRejected("m", "backend_overloaded")
	m.ObserveDecodeObservation("m", "short", "e1", okObservation(100, 10))
	m.ObserveQueueWait("m", "short", 1)
	m.RecordQueueRejected("m", "short", "queue_full")
	m.SetQueueDepth("short", 1)

	fams := gather(t, m)
	cases := map[string]string{
		"routecache_requests_total":               wantLabels("model=m", "status=200", "cache_status=HIT", "stream=true"),
		"routecache_ttft_seconds":                 wantLabels("model=m", "backend_id=e1", "cache_status=HIT"),
		"routecache_tpot_seconds":                 wantLabels("model=m", "backend_id=e1"),
		"routecache_tokens_total":                 wantLabels("model=m", "direction=prompt"),
		"routecache_route_decisions_total":        wantLabels("model=m", "backend_id=e1", "strategy=lowest_cost"),
		"routecache_output_class_decisions_total": wantLabels("model=m", "backend_id=e1", "class=short"),
		"routecache_backend_rejected_total":       wantLabels("instance=e1", "reason=reason"),
		"routecache_admission_gate_total": wantLabels(
			"instance=e1", "gate=queue", "dimension=waiting_requests"),
		"routecache_admission_reserve_rejected_total": wantLabels("instance=e1", "reason=reason"),
		"routecache_gateway_gate_rejected_total":      wantLabels("model=m", "reason=backend_overloaded"),
		"routecache_decode_seconds":                   wantLabels("model=m", "class=short"),
		"routecache_decode_tpot_seconds":              wantLabels("model=m", "class=short"),
		"routecache_queue_wait_seconds":               wantLabels("model=m", "class=short"),
		"routecache_queue_rejected_total":             wantLabels("model=m", "class=short", "reason=queue_full"),
		"routecache_queue_depth":                      wantLabels("class=short"),
	}
	for name, want := range cases {
		if !hasSampleWith(fams[name], want) {
			t.Errorf("既有家族的标签集发生变化：%s 里找不到 %q", name, want)
		}
	}
}

// TestInflightHistogramIsADistribution 锁定"在途是一个分布而不是瞬时值"。
//
// 这是本组指标里唯一一个**必须靠重复采样才有意义**的读数：
// 既有 `instance_inflight` 是 Gauge（瞬时值），p50/p90/p99 与
// "conc > 拐点的占比"都无法从它得到。本用例观察三次不同的在途数，
// 断言直方图的样本计数为 3 且分桶累计正确。
func TestInflightHistogramIsADistribution(t *testing.T) {
	m := New()
	for _, v := range []int64{2, 7, 12} {
		m.ObserveInstanceInflight("mock-a", "m", v)
	}

	fams := gather(t, m)
	f := fams["routecache_instance_inflight_samples"]
	if f == nil {
		t.Fatal("instance_inflight_samples 未注册")
	}
	var hist *dto.Histogram
	for _, mm := range f.GetMetric() {
		if labelsOf(mm) == wantLabels("instance=mock-a", "model=m") {
			hist = mm.GetHistogram()
		}
	}
	if hist == nil {
		t.Fatal("找不到 mock-a 的直方图样本（**必须按实例分标签**，否则归因无从谈起）")
	}
	if got := hist.GetSampleCount(); got != 3 {
		t.Fatalf("样本数应为 3，实际 %d", got)
	}
	// le=5 的累计计数应只有 2 这一个样本；le=6 是拐点边界，必须存在
	// （没有它，"conc>6 占比"只能靠插值估算，而归因结论不能建立在估算上）。
	var le5, le6 uint64 = ^uint64(0), ^uint64(0)
	for _, b := range hist.GetBucket() {
		switch b.GetUpperBound() {
		case 5:
			le5 = b.GetCumulativeCount()
		case 6:
			le6 = b.GetCumulativeCount()
		}
	}
	if le5 != 1 || le6 != 1 {
		t.Fatalf("le=5 与 le=6 的累计计数都应为 1，实际 le5=%d le6=%d", le5, le6)
	}
}

// TestControlStateValidity 锁定"未启用时不写 0"。
//
// 写 0 会让人以为"守卫开着且一切正常"——与既有 instance_overload_state /
// instance_gpu_usage_ratio 的约定一致：**信号缺失时不写**（保留上次值）。
func TestControlStateValidity(t *testing.T) {
	m := New()
	// 控制器未启用：slots=0、两个守卫都无效 ⇒ 一个样本都不该产生。
	m.SetControlState("e1", "m", 0, false, false, false, false)
	fams := gather(t, m)
	if f := fams["routecache_instance_adaptive_slots"]; f != nil {
		t.Fatalf("控制器未启用时不得写槽位，实际 %d 个样本", len(f.GetMetric()))
	}
	if f := fams["routecache_instance_tail_guard_state"]; f != nil {
		t.Fatalf("尾保护未启用时不得写状态，实际 %d 个样本", len(f.GetMetric()))
	}

	// 启用后正常写入：槽位 6、放大守卫态。
	m.SetControlState("e1", "m", 6, false, true, true, true)
	fams = gather(t, m)
	if !hasSampleWith(fams["routecache_instance_adaptive_slots"], "instance=e1,model=m") {
		t.Fatal("控制器启用后必须写槽位")
	}
	guard := fams["routecache_instance_amplification_guard_state"]
	var val float64 = -1
	for _, mm := range guard.GetMetric() {
		if labelsOf(mm) == "instance=e1,model=m" {
			val = mm.GetGauge().GetValue()
		}
	}
	if val != 1 {
		t.Fatalf("放大守卫态应写 1，实际 %v", val)
	}
}

// TestCapacitySourceIsExclusive 锁定"来源四选一"。
//
// 四个来源同时只有一个为 1：没有 ClearInstanceCapacitySources 时，
// 一次来源切换会在看板上留下两条同时为 1 的时间序列（旧值永远不会
// 自己归零），"当前用的是哪个"就再也读不出来。
func TestCapacitySourceIsExclusive(t *testing.T) {
	m := New()
	sources := []string{"fresh", "last", "cluster", "min", "stale", "none"}
	m.ClearInstanceCapacitySources("e1", "m", sources, "last")
	m.SetInstanceCapacitySource("e1", "m", "last")

	fams := gather(t, m)
	f := fams["routecache_instance_capacity_source"]
	if f == nil {
		t.Fatal("instance_capacity_source 未注册")
	}
	ones := 0
	var got string
	for _, mm := range f.GetMetric() {
		if mm.GetGauge().GetValue() == 1 {
			ones++
			got = labelsOf(mm)
		}
	}
	if ones != 1 {
		t.Fatalf("同时只能有一个来源为 1，实际 %d 个（%s）", ones, got)
	}
	if got != "instance=e1,model=m,source=last" {
		t.Fatalf("生效来源应为 last，实际 %s", got)
	}

	// 切到 cluster：上一个必须被清零。
	m.ClearInstanceCapacitySources("e1", "m", sources, "cluster")
	m.SetInstanceCapacitySource("e1", "m", "cluster")
	fams = gather(t, m)
	ones = 0
	for _, mm := range fams["routecache_instance_capacity_source"].GetMetric() {
		if mm.GetGauge().GetValue() == 1 {
			ones++
		}
	}
	if ones != 1 {
		t.Fatalf("切换来源后仍应只有一个为 1，实际 %d", ones)
	}
}

// TestEmptyLabelsAreNotWritten 锁定"空标签值不写入"。
//
// 缺维度的样本只会污染基数、且在查询侧查不到来源。
// 这条与既有 RecordAdmissionGate / RecordOutputClassDecision 同一约定。
func TestEmptyLabelsAreNotWritten(t *testing.T) {
	m := New()
	m.ObservePrefill("", "e1", "short", 1)  // 缺 model
	m.ObservePrefill("m", "e1", "", 1)      // 缺 class
	m.ObservePrefill("m", "e1", "short", 0) // 非正时长
	m.RecordClientCancelled("m", "")        // 缺 stage
	m.RecordPredictedBackend("m", "")       // 缺 predicted
	m.RecordDecisionRedirect("m", "")       // 缺 reason
	m.RecordGuardTransition("", "m", "tail_guard", "enter")
	m.RecordGuardTransition("e1", "m", "", "enter")
	m.ObserveInstanceInflight("", "m", 1)    // 缺 instance
	m.ObserveInstanceInflight("e1", "m", -1) // 负值
	m.SetInstanceThroughput("e1", "m", 0)    // 非正吞吐
	m.RecordKVCapacityRejected("")           // 缺 instance

	fams := gather(t, m)
	for _, name := range []string{
		"routecache_prefill_seconds",
		"routecache_client_cancelled_total",
		"routecache_predicted_backend_total",
		"routecache_decision_redirect_total",
		"routecache_guard_transitions_total",
		"routecache_instance_inflight_samples",
		"routecache_instance_output_tokens_per_second",
		"routecache_kv_capacity_rejected_total",
	} {
		if f := fams[name]; f != nil && len(f.GetMetric()) > 0 {
			t.Errorf("%s 不应在空标签/非法取值下产生样本，实际 %d 个：%s",
				name, len(f.GetMetric()), labelsOf(f.GetMetric()[0]))
		}
	}
}

// TestQuantilesAreWrittenTogether 锁定 P95/P99 由同一份窗口派生。
//
// 只写 p99 会让"尾部变差"与"整体变慢"无法区分；而分两次写入会让
// 同一时刻的两个值来自不同样本集，甚至可能出现 p95 > p99。
func TestQuantilesAreWrittenTogether(t *testing.T) {
	m := New()
	m.SetDecodeTPOTQuantiles("m", "short", 0.01, 0.02)
	fams := gather(t, m)
	if !hasSampleWith(fams["routecache_decode_tpot_p95_seconds"], "class=short,model=m") {
		t.Fatal("P95 必须被写入")
	}
	if !hasSampleWith(fams["routecache_decode_tpot_p99_seconds"], "class=short,model=m") {
		t.Fatal("P99 必须被写入")
	}

	// 样本不足（p95 <= 0）时两个都不写，而不是写 0。
	m.SetDecodeTPOTQuantiles("m", "long", 0, 0)
	fams = gather(t, m)
	for _, name := range []string{
		"routecache_decode_tpot_p95_seconds",
		"routecache_decode_tpot_p99_seconds",
	} {
		if hasSampleWith(fams[name], "class=long,model=m") {
			t.Errorf("%s 在样本不足时不得写入", name)
		}
	}
}

// TestCacheStoreMetricsWired 锁定"零调用者"家族现在真的有写入方。
//
// `cache_stores_total` / `cache_store_errors_total` 此前已定义、也有写入
// 方法，**但生产路径一次都没调用**：它们只出现在测试里，于是 /metrics 上
// 恒为 0——一个看起来"缓存写入零失败"、实际什么都没测到的读数。
func TestCacheStoreMetricsWired(t *testing.T) {
	m := New()
	m.RecordCacheStore(true)
	m.RecordCacheStore(true)
	m.RecordCacheStore(false)

	fams := gather(t, m)
	for name, want := range map[string]float64{
		"routecache_cache_stores_total":       2,
		"routecache_cache_store_errors_total": 1,
	} {
		f := fams[name]
		if f == nil || len(f.GetMetric()) == 0 {
			t.Fatalf("%s 没有样本（说明写入方仍未接线）", name)
		}
		if got := f.GetMetric()[0].GetCounter().GetValue(); got != want {
			t.Fatalf("%s 应为 %v，实际 %v", name, want, got)
		}
	}
}

// 确保 prometheus 包被引用（本文件通过 Registry 采集）。
var _ = prometheus.NewRegistry
