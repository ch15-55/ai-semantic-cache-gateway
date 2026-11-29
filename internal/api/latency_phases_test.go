package api

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

func TestPhasePrometheusDedupAndRingEviction(t *testing.T) {
	s := &Server{phaseStats: newPhaseStats(1, 0.01), metrics: metrics.New()}
	for i := 0; i < 2; i++ {
		p, _ := testTimeline()
		p.instance = "node-1"
		s.observePhases(p, map[string]any{})
		s.observePhases(p, map[string]any{})
	}
	families, err := s.metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, family := range families {
		if family.GetName() != "routecache_latency_phase_duration_seconds" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() != "phase" {
					continue
				}
				if label.GetValue() == phasePrefill {
					t.Fatal("unobserved upstream prefill must not become a zero sample")
				}
				if label.GetValue() == phaseGatewayAuth {
					found = true
					if got := metric.GetHistogram().GetSampleCount(); got != 2 {
						t.Fatalf("deduplication or ring independence failed: count=%d", got)
					}
				}
			}
		}
	}
	if !found {
		t.Fatal("missing observed auth phase")
	}
}

// 构造一条可控的时间线：所有事件都用相对 origin 的毫秒偏移表示。
func testTimeline() (*phaseTimeline, time.Time) {
	origin := time.Now()
	p := newPhaseTimeline(origin)
	p.markAuthDone(origin.Add(2 * time.Millisecond))
	p.markParseDone(origin.Add(5 * time.Millisecond))
	p.markCacheExactDone(origin.Add(6 * time.Millisecond))
	p.markCacheSemanticDone(origin.Add(21 * time.Millisecond))
	p.markDecisionDone(origin.Add(25 * time.Millisecond))
	p.markDispatched(origin.Add(30 * time.Millisecond))
	p.markHeadersReceived(origin.Add(120 * time.Millisecond))
	p.markVisible(origin.Add(150 * time.Millisecond))
	return p, origin
}

func phaseByName(values []phaseValue, name string) (phaseValue, bool) {
	for _, v := range values {
		if v.name == name {
			return v, true
		}
	}
	return phaseValue{}, false
}

// TestPhaseValuesSplitTTFT 锁定分段口径：每一段都是相邻两个事件之差。
func TestPhaseValuesSplitTTFT(t *testing.T) {
	p, _ := testTimeline()
	values := p.phaseValues()

	cases := []struct {
		name string
		want float64
	}{
		{phaseGatewayAuth, 2},
		{phaseGatewayParse, 3},
		{phaseCacheExact, 1},
		{phaseCacheSemantic, 15},
		{phaseDispatch, 5},
		{phaseUpstreamHeader, 90},
		{phaseFirstToken, 30},
	}
	for _, c := range cases {
		got, ok := phaseByName(values, c.name)
		if !ok {
			t.Fatalf("缺少分段 %s", c.name)
		}
		if got.ms < c.want-0.5 || got.ms > c.want+0.5 {
			t.Errorf("分段 %s = %.3fms，期望约 %.3fms", c.name, got.ms, c.want)
		}
	}
}

// TestPhaseValuesSkipUnobserved 是本层最重要的一条约定：
// 没有观测到的段必须**缺席**，不能以 0 充数。
//
// 填 0 会让"prefill 占 TTFT 多少"永远得到"占 0%"，
// 在真实上游不回传阶段计时的情况下，这个 0 是彻头彻尾的假答案。
func TestPhaseValuesSkipUnobserved(t *testing.T) {
	p, _ := testTimeline()
	values := p.phaseValues()

	for _, name := range []string{phaseQueueWait, phaseBackendQueue, phasePrefill, phaseRetry, phaseConnWait, phaseDecode} {
		if _, ok := phaseByName(values, name); ok {
			t.Errorf("未观测的分段 %s 不应出现在取值里", name)
		}
	}
}

// TestPhaseValuesObserveExternalStages 覆盖上游自报阶段：只有真的收到才计入。
func TestPhaseValuesObserveExternalStages(t *testing.T) {
	p, _ := testTimeline()
	p.setUpstreamStages(40, 55)
	values := p.phaseValues()

	queue, ok := phaseByName(values, phaseBackendQueue)
	if !ok || queue.ms != 40 {
		t.Fatalf("backend_queue = %+v，期望 40", queue)
	}
	prefill, ok := phaseByName(values, phasePrefill)
	if !ok || prefill.ms != 55 {
		t.Fatalf("prefill = %+v，期望 55", prefill)
	}
}

// TestPhaseRetryAccumulates 覆盖重试段：多次失败要累加，且计入尝试次数。
func TestPhaseRetryAccumulates(t *testing.T) {
	p, _ := testTimeline()
	p.addRetryMS(120)
	p.addRetryMS(80)
	values := p.phaseValues()

	retry, ok := phaseByName(values, phaseRetry)
	if !ok {
		t.Fatal("重试段应出现")
	}
	if retry.ms != 200 {
		t.Errorf("重试段 = %.1fms，期望 200", retry.ms)
	}
	if p.retryAttempts != 2 {
		t.Errorf("重试尝试次数 = %d，期望 2", p.retryAttempts)
	}
}

// TestPhaseNilSafety 覆盖"分段诊断未启用"这条路径：所有方法都必须能安全地
// 在 nil 接收者上调用，否则关闭开关会改变请求路径。
func TestPhaseNilSafety(t *testing.T) {
	var p *phaseTimeline
	p.markAuthDone(time.Now())
	p.markParseDone(time.Now())
	p.markCacheExactDone(time.Now())
	p.markCacheSemanticDone(time.Now())
	p.markDecisionDone(time.Now())
	p.markQueueStart(time.Now())
	p.markQueueFinished(time.Now())
	p.markDispatched(time.Now())
	p.markHeadersReceived(time.Now())
	p.markVisible(time.Now())
	p.setConnWait(1)
	p.setUpstreamStages(1, 1)
	p.addRetryMS(1)
	p.setInstance("x")
	p.setInstanceEWMATPOT(1)

	if values := p.phaseValues(); values != nil {
		t.Errorf("nil 时间线不应产出分段，actual %v", values)
	}
	if p.batchWaitMS() != 0 {
		t.Error("nil 时间线不应产出 batch 等待")
	}
}

// TestPhaseBatchWaitDetectsGap 覆盖 batch 轮转的识别：
// 自身中位间隔之外的明显间隙才算等待。
func TestPhaseBatchWaitDetectsGap(t *testing.T) {
	p := newPhaseTimeline(time.Now())
	base := time.Now()
	p.markVisible(base)
	for i := 1; i <= 5; i++ {
		p.markVisible(base.Add(time.Duration(i) * 10 * time.Millisecond))
	}
	// 一个 100ms 的巨大间隙：其余间隙都是 10ms，中位数 10ms。
	p.markVisible(base.Add(150 * time.Millisecond))

	wait := p.batchWaitMS()
	if wait < 85 || wait > 95 {
		t.Errorf("batch 等待 = %.1fms，期望约 90ms（100ms 间隙减去 10ms 基线）", wait)
	}
}

// TestPhaseBatchWaitIgnoresUniformGaps 覆盖反向：均匀解码不该被算成等待。
func TestPhaseBatchWaitIgnoresUniformGaps(t *testing.T) {
	p := newPhaseTimeline(time.Now())
	base := time.Now()
	p.markVisible(base)
	for i := 1; i <= 5; i++ {
		p.markVisible(base.Add(time.Duration(i) * 10 * time.Millisecond))
	}
	if wait := p.batchWaitMS(); wait != 0 {
		t.Errorf("均匀间隔不应产生 batch 等待，actual %.2f", wait)
	}
}

// TestPhaseOverlapCountsInterference 覆盖 prefill 插队代理量：
// 解码窗口与同实例其它请求 TTFT 窗口的重叠要被算出来。
func TestPhaseOverlapCountsInterference(t *testing.T) {
	stats := newPhaseStats(16, 0.25)
	base := time.Now()
	// 另一条请求在 [100,200] 处于 TTFT 窗口。
	stats.noteWindow("mock-a", base.Add(100*time.Millisecond), base.Add(200*time.Millisecond))

	// 本请求的解码窗口 [150,250]：重叠 50ms。
	got := stats.overlapWithOtherRequests("mock-a", base.Add(150*time.Millisecond), base.Add(250*time.Millisecond))
	if got < 49 || got > 51 {
		t.Errorf("重叠 = %.1fms，期望 50", got)
	}
	// 不重叠的窗口。
	got = stats.overlapWithOtherRequests("mock-a", base.Add(300*time.Millisecond), base.Add(400*time.Millisecond))
	if got != 0 {
		t.Errorf("无交集的重叠应为 0，actual %.1f", got)
	}
	// 不同实例不参与。
	got = stats.overlapWithOtherRequests("mock-b", base.Add(150*time.Millisecond), base.Add(250*time.Millisecond))
	if got != 0 {
		t.Errorf("其它实例的窗口不应计入，actual %.1f", got)
	}
}

// TestPhaseSnapshotSlowTailComposition 覆盖慢尾构成：
// 顶层段是可加的；upstream_headers 的子段必须单独列，不得与顶层重复计入。
func TestPhaseSnapshotSlowTailComposition(t *testing.T) {
	stats := newPhaseStats(64, 0.5)

	// 两条慢请求：TTFT 全部花在 upstream_headers 上，
	// 其中 prefill 60ms、上游排队 20ms、连接池等待 10ms，剩 10ms 未解释。
	for i := 0; i < 2; i++ {
		stats.add(phaseSample{
			ttftMS:    100,
			ttftValid: true,
			instance:  "mock-slow",
			values: []phaseValue{
				{name: phaseUpstreamHeader, ms: 100, observed: true},
				{name: phasePrefill, ms: 60, observed: true},
				{name: phaseBackendQueue, ms: 20, observed: true},
				{name: phaseConnWait, ms: 10, observed: true},
			},
		})
	}
	// 两条快请求：只有很少的排队。
	for i := 0; i < 2; i++ {
		stats.add(phaseSample{
			ttftMS:    2,
			ttftValid: true,
			instance:  "mock-fast",
			values: []phaseValue{
				{name: phaseQueueWait, ms: 1, observed: true},
			},
		})
	}

	snapshot := stats.snapshot()
	ttft, ok := snapshot["ttft"].(map[string]any)
	if !ok {
		t.Fatal("快照缺少 ttft 段")
	}
	if ttft["observed"].(int) != 4 {
		t.Fatalf("观测数 = %v，期望 4", ttft["observed"])
	}
	slow, ok := ttft["slow_tail"].(map[string]any)
	if !ok {
		t.Fatal("快照缺少 slow_tail 段")
	}
	share := slow["phase_share"].(map[string]float64)
	// 顶层只含可加段：prefill 等子段不得混进来，否则会与 upstream_headers 重复计入。
	if got := share[phaseUpstreamHeader]; got < 0.99 || got > 1.01 {
		t.Errorf("upstream_headers 占比 = %.4f，期望 1.0", got)
	}
	for _, name := range []string{phasePrefill, phaseBackendQueue, phaseConnWait} {
		if _, ok := share[name]; ok {
			t.Errorf("子段 %s 不得出现在顶层可加构成里", name)
		}
	}
	// upstream_headers 的内部构成。
	breakdown := slow["upstream_breakdown"].(map[string]float64)
	if got := breakdown[phasePrefill]; got < 0.59 || got > 0.61 {
		t.Errorf("prefill 占上游窗口 = %.4f，期望 0.6", got)
	}
	if got := breakdown[phaseBackendQueue]; got < 0.19 || got > 0.21 {
		t.Errorf("上游排队占上游窗口 = %.4f，期望 0.2", got)
	}
	if got := breakdown[phaseConnWait]; got < 0.09 || got > 0.11 {
		t.Errorf("连接池等待占上游窗口 = %.4f，期望 0.1", got)
	}
	if got := breakdown[phaseUpstreamOther]; got < 0.09 || got > 0.11 {
		t.Errorf("未解释部分 = %.4f，期望 0.1", got)
	}
	// 覆盖率：已计入 100ms / 总 100ms = 1.0
	if got := slow["coverage_ratio"].(float64); got < 0.99 || got > 1.01 {
		t.Errorf("覆盖率 = %.4f，期望 1.0", got)
	}
	// 实例集中度：慢尾应全部落在 mock-slow。
	byInstance := slow["by_instance"].(map[string]int)
	if byInstance["mock-slow"] != 2 {
		t.Errorf("慢尾实例分布 = %v，期望 mock-slow=2", byInstance)
	}
}

// TestPhaseSnapshotTPOTUsesDecodeWindow 覆盖 TPOT 口径：
// TPOT 的分位数必须来自解码窗口，不能错用 TTFT 的取值。
func TestPhaseSnapshotTPOTUsesDecodeWindow(t *testing.T) {
	stats := newPhaseStats(64, 0.5)
	stats.add(phaseSample{ttftMS: 100, ttftValid: true, tpotMS: 900, tpotValid: true})
	stats.add(phaseSample{ttftMS: 200, ttftValid: true, tpotMS: 800, tpotValid: true})

	snapshot := stats.snapshot()
	ttft := snapshot["ttft"].(map[string]any)
	tpot := snapshot["tpot"].(map[string]any)
	// 最近秩法：两个样本时 P50 取较小者。关键是这个值来自各自的取值集合，
	// 而不是"TTFT 的排序结果被拿去当 TPOT 用"。
	if got := ttft["p50_ms"].(float64); got != 100 {
		t.Errorf("TTFT P50 = %.1f，期望 100", got)
	}
	if got := tpot["p50_ms"].(float64); got != 800 {
		t.Errorf("TPOT P50 = %.1f，期望 800（解码窗口，与 TTFT 无关）", got)
	}
}

// TestPhaseSnapshotEmpty 覆盖"还没有样本"时的快照：不能 panic，也不能返回垃圾。
func TestPhaseSnapshotEmpty(t *testing.T) {
	stats := newPhaseStats(8, 0.01)
	snapshot := stats.snapshot()
	if snapshot["enabled"] != true {
		t.Error("空快照仍应标记 enabled")
	}
	ttft := snapshot["ttft"].(map[string]any)
	if ttft["observed"].(int) != 0 {
		t.Errorf("空快照的观测数应为 0，actual %v", ttft["observed"])
	}
}

// ---------------------------------------------------------------------------
// 端到端接线验证
// ---------------------------------------------------------------------------

// phaseStreamAdapter 按固定节奏吐 SSE 分片，用来制造可区分的阶段。
type phaseStreamAdapter struct {
	gap time.Duration
}

func (a *phaseStreamAdapter) Do(ctx context.Context, endpointID, _ string, _ []byte, _ bool) (*backend.Response, error) {
	pr, pw := io.Pipe()
	go func() {
		defer pw.Close()
		for _, content := range []string{"a", "b", "c"} {
			select {
			case <-time.After(a.gap):
			case <-ctx.Done():
				return
			}
			if _, err := fmt.Fprintf(pw, "data: {\"choices\":[{\"delta\":{\"content\":%q}}]}\n\n", content); err != nil {
				return
			}
		}
		_, _ = fmt.Fprint(pw, "data: [DONE]\n\n")
	}()
	return &backend.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		EndpointID: endpointID,
		Stream:     pr,
	}, nil
}

func (a *phaseStreamAdapter) Health(context.Context, string, string) error { return nil }

// phaseTestServer 构造一个开启分段归因的接入层。
func phaseTestServer(t *testing.T, ad backend.Adapter, enabled bool) *Server {
	t.Helper()
	cfg := &config.Config{}
	cfg.Auth.APIKeys = []string{"sk-test"}
	cfg.Metrics.LatencyPhases.Enabled = enabled
	cfg.Metrics.LatencyPhases.Capacity = 64
	cfg.Metrics.LatencyPhases.SlowFraction = 0.5
	cfg.Models = []config.ModelConfig{{
		Name: "m1", BackendModel: "b1", MaxContext: 32768,
		Endpoints: []config.EndpointConfig{{ID: "a", URL: "http://a", Weight: 1}},
	}}
	reg := registry.New(cfg, registry.Options{EWMAAlpha: 0.5})
	schedCfg := routing.DefaultConfig()
	schedCfg.MaxConcurrencyPerInstance = 4
	sched, err := routing.NewScheduler(schedCfg, reg, nil)
	if err != nil {
		t.Fatalf("创建调度器失败: %v", err)
	}
	t.Cleanup(sched.Close)

	s := New(cfg, nil, ad, routing.NewWeightedRoundRobin())
	s.EnableScheduler(reg, sched, registry.BreakerConfig{FailureThreshold: 3, SuccessThreshold: 2})
	return s
}

// TestLatencyPhasesEndToEnd 验证接线：真实走一次流式请求后，
// 分段缓冲里必须有 TTFT 样本，且各段都由同一个请求的事件算出。
func TestLatencyPhasesEndToEnd(t *testing.T) {
	s := phaseTestServer(t, &phaseStreamAdapter{gap: 5 * time.Millisecond}, true)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(streamChatBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer sk-test")
	rec := httptest.NewRecorder()
	s.handleChatCompletions(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	if s.phaseStats == nil {
		t.Fatal("分段缓冲未创建")
	}
	snapshot := s.phaseStats.snapshot()
	ttft, ok := snapshot["ttft"].(map[string]any)
	if !ok || ttft["observed"].(int) < 1 {
		t.Fatalf("TTFT 观测数应至少为 1，actual %v", snapshot["ttft"])
	}
	slow := ttft["slow_tail"].(map[string]any)
	share := slow["phase_share"].(map[string]float64)
	// 上游首帧之前的分段必须出现：网关鉴权、发出上游、收到响应头、首字。
	for _, name := range []string{phaseGatewayAuth, phaseUpstreamHeader, phaseFirstToken} {
		if _, ok := share[name]; !ok {
			t.Errorf("慢尾分段里缺少 %s，actual %v", name, share)
		}
	}
	// 解码窗口必须为正：三个分片之间有 5ms 间隔。
	tpot, ok := snapshot["tpot"].(map[string]any)
	if !ok || tpot["observed"].(int) < 1 {
		t.Fatalf("TPOT 观测数应至少为 1，actual %v", snapshot["tpot"])
	}
}

// TestLatencyPhasesDisabledKeepsPathClean 验证关闭时不影响请求路径：
// 不分配样本缓冲，也不会往访问日志字段里塞分段。
func TestLatencyPhasesDisabledKeepsPathClean(t *testing.T) {
	s := phaseTestServer(t, &phaseStreamAdapter{gap: time.Millisecond}, false)
	if s.phaseStats != nil {
		t.Fatal("关闭时不应创建分段缓冲")
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(streamChatBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer sk-test")
	rec := httptest.NewRecorder()
	s.handleChatCompletions(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("状态码 = %d，期望 200", rec.Code)
	}
	snapshot := s.phaseStats.snapshot()
	if snapshot["enabled"] != false {
		t.Errorf("关闭时快照应标记 enabled=false，actual %v", snapshot)
	}
}
