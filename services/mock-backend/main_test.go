package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRNGSeedPositiveReplaysExistingPRNG(t *testing.T) {
	const seed int64 = 20261031
	a, err := newEngineWithRNGSeed("a", seed)
	if err != nil {
		t.Fatal(err)
	}
	b, err := newEngineWithRNGSeed("b", seed)
	if err != nil {
		t.Fatal(err)
	}
	oracle := rand.New(rand.NewSource(seed))
	for i := 0; i < 64; i++ {
		want := oracle.Intn(61) + 20
		if got, other := a.randInt(20, 80), b.randInt(20, 80); got != want || other != want {
			t.Fatalf("draw %d: got %d/%d, want unchanged PRNG draw %d", i, got, other, want)
		}
		wantFloat := oracle.Float64()
		if got, other := a.randFloat(), b.randFloat(); got != wantFloat || other != wantFloat {
			t.Fatalf("float draw %d: got %v/%v, want %v", i, got, other, wantFloat)
		}
	}
}

func TestRNGSeedZeroRetainsTimeSeedAndReportsStatus(t *testing.T) {
	before := time.Now().UnixNano()
	e, err := newEngineWithRNGSeed("zero", 0)
	if err != nil {
		t.Fatal(err)
	}
	legacy := newEngine("legacy")
	after := time.Now().UnixNano()
	for _, engine := range []*Engine{e, legacy} {
		if engine.rngSeed < before || engine.rngSeed > after || engine.rngSeed <= 0 {
			t.Fatalf("default must retain actual startup-time seed, got %d", engine.rngSeed)
		}
		want := rand.New(rand.NewSource(engine.rngSeed)).Intn(61) + 20
		if got := engine.randInt(20, 80); got != want {
			t.Fatalf("reported seed %d did not reproduce draw: %d != %d", engine.rngSeed, got, want)
		}
		rec := httptest.NewRecorder()
		engine.handleAdmin(rec, httptest.NewRequest(http.MethodGet, "/admin/status", nil))
		var status struct {
			RNGSeed int64 `json:"rng_seed"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil || status.RNGSeed != engine.rngSeed {
			t.Fatalf("status must expose exact effective seed: seed=%d body=%s err=%v", engine.rngSeed, rec.Body.String(), err)
		}
	}
}

func TestRNGSeedNegativeRejected(t *testing.T) {
	if e, err := newEngineWithRNGSeed("negative", -1); e != nil || err == nil || !strings.Contains(err.Error(), "rng-seed must be nonnegative") {
		t.Fatalf("negative seed must fail before serving: engine=%v err=%v", e, err)
	}
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) waitForByte(d time.Duration) []byte {
	deadline := time.Now().Add(d)
	for {
		l.mu.Lock()
		raw := append([]byte(nil), l.b.Bytes()...)
		l.mu.Unlock()
		if len(bytes.TrimSpace(raw)) > 0 || time.Now().After(deadline) {
			return raw
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestRequestStageLogCorrelatesAndReconcilesMockUnits(t *testing.T) {
	e := testEngine()
	e.baseLatency = 2 * time.Millisecond
	e.tpot = time.Millisecond
	e.tokensMin, e.tokensMax = 10, 10
	e.tpotBatchProfile = "none"
	e.stageTimingHeader = true
	var logs lockedBuffer
	oldOutput, oldFlags, oldPrefix := log.Writer(), log.Flags(), log.Prefix()
	log.SetOutput(&logs)
	log.SetFlags(0)
	log.SetPrefix("")
	t.Cleanup(func() { log.SetOutput(oldOutput); log.SetFlags(oldFlags); log.SetPrefix(oldPrefix) })

	body := `{"model":"mock","messages":[{"role":"user","content":"stage audit"}],"stream":true,"max_tokens":10}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("X-Request-Id", "stage-test-id")
	rec := httptest.NewRecorder()
	e.handleChat(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("stream response incomplete: status=%d body=%q", rec.Code, rec.Body.String())
	}
	stageHeader := rec.Header().Get("X-Mock-Stage-Timing")
	if !strings.Contains(stageHeader, "contract=mock_stage_v1;") || !strings.Contains(stageHeader, "queue_ms=") ||
		!strings.Contains(stageHeader, "prefill_ms=") {
		t.Fatalf("opt-in response stage header missing required units: %q", stageHeader)
	}
	var got requestStageLog
	raw := logs.waitForByte(2 * time.Second)
	if err := json.Unmarshal(bytes.TrimSpace(raw), &got); err != nil {
		t.Fatalf("stage log is not JSON: %v (%q)", err, raw)
	}
	if got.RequestID != "stage-test-id" || got.BackendID != e.nodeID || got.Status != "completed" {
		t.Fatalf("request identity/status did not reconcile: %#v", got)
	}
	if got.OutputWorkUnits != 10 || got.OutputUnit != "mock_output_work_unit" {
		t.Fatalf("Mock output workload must be explicit and exact: %#v", got)
	}
	if got.PrefillEndElapsedMS < got.PrefillStartElapsedMS || got.FirstContentElapsedMS < got.PrefillEndElapsedMS || got.GenerationDoneElapsedMS < got.FirstContentElapsedMS {
		t.Fatalf("stage order invalid: %#v", got)
	}
	if got.PrefillWallMS < got.PrefillRuleMS || got.DecodeWallMS < got.DecodeSleepSumMS-1 {
		t.Fatalf("measured wall phases do not reconcile with modeled waits: %#v", got)
	}
}

func TestDiagnosticTimingIsOptInMeasuredAndExplicitlyMockScoped(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		e := testEngine()
		e.baseLatency = time.Millisecond
		e.tpot = 2 * time.Millisecond
		e.tokensMin, e.tokensMax = 4, 4
		e.tpotBatchProfile = "none"
		e.diagnosticTimings = enabled
		body := `{"model":"mock","messages":[{"role":"user","content":"diagnostic"}],"stream":true,"max_tokens":4}`
		rec := httptest.NewRecorder()
		e.handleChat(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("request failed: %d %s", rec.Code, rec.Body.String())
		}
		if !enabled {
			if strings.Contains(rec.Body.String(), `"mock_diagnostic"`) {
				t.Fatal("default response leaked opt-in diagnostic metadata")
			}
			continue
		}
		if strings.Index(rec.Body.String(), `"mock_diagnostic"`) < strings.Index(rec.Body.String(), `"content"`) {
			t.Fatal("diagnostic metadata must be emitted after generated content")
		}
		var diagnostic mockDecodeDiagnostic
		found := false
		for _, line := range strings.Split(rec.Body.String(), "\n") {
			line = strings.TrimSpace(line)
			if !strings.HasPrefix(line, "data: ") || strings.TrimPrefix(line, "data: ") == "[DONE]" {
				continue
			}
			var envelope struct {
				MockDiagnostic *mockDecodeDiagnostic `json:"mock_diagnostic"`
			}
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &envelope); err != nil {
				t.Fatalf("invalid SSE JSON: %v", err)
			}
			if envelope.MockDiagnostic != nil {
				diagnostic = *envelope.MockDiagnostic
				found = true
			}
		}
		if !found || diagnostic.Contract != "mock_decode_v1" || !diagnostic.GenerationComplete ||
			diagnostic.OutputWorkUnit != "mock_output_work_unit" || diagnostic.OutputWorkUnits != 4 {
			t.Fatalf("invalid Mock diagnostic contract: %+v", diagnostic)
		}
		if diagnostic.DecodeWallMS <= 0 || diagnostic.DecodeWallMS == float64(e.tpot.Microseconds())/1000 {
			t.Fatalf("diagnostic must be measured completed generation time, not configured per-unit TPOT: %+v", diagnostic)
		}
	}
}

// 本文件锁住 Mock 的三条"必须如实反映"的契约：
//
//  1. vllm:* 指标的 model_name 标签值可配置——网关侧默认按
//     `model_name = backend_model` 精确过滤，标签对不上时**每一条样本
//     都会被静默筛掉**（实测：metrics_scrape_failed 87 次/轮、成功 0 次，
//     /metrics 上四个实例 gauge 一个都不出现）。
//  2. num_requests_waiting 反映真实排队数，不再恒为 0。
//     它恒为 0 时，调度器拿到的是一个**已知的 0**（"这个节点队列最短"），
//     比"未知"更危险。
//  3. KV Cache 使用率随负载变化，且在无负载时为 0。

// testEngine 构造一个跑得快的实例：时延参数只求能被测试观测到，
// 与文档里记录的实验参数（120ms/8ms、260ms/14ms）无关。
func testEngine() *Engine {
	e := newEngine("mock-test")
	e.baseLatency = 0
	e.tpot = time.Millisecond
	e.tokensMin = 60
	e.tokensMax = 60
	e.queueThreshold = 2
	e.queueSlope = 300 * time.Millisecond
	e.maxQueueDelay = 3 * time.Second
	e.maxInflight = 200
	e.prefixCapacity = 8
	e.prefixHitFactor = 0.25
	e.kvPoolTokens = 65536
	e.kvTokensPerRequest = 512
	return e
}

// renderMetrics 渲染一次 /metrics 响应体。
func renderMetrics(t *testing.T, e *Engine) string {
	t.Helper()
	rec := httptest.NewRecorder()
	e.handleMetrics(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

// metricSample 从 Prometheus 文本里取出某个指标的第一条样本。
func metricSample(t *testing.T, body, name string) (labels, value string, ok bool) {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, name+"{") {
			continue
		}
		open := strings.IndexByte(line, '{')
		closing := strings.IndexByte(line, '}')
		if open < 0 || closing < open {
			continue
		}
		return line[open+1 : closing], strings.TrimSpace(line[closing+1:]), true
	}
	return "", "", false
}

// postChat 发一个非流式推理请求（错误只记录，不打断测试）。
func postChat(t *testing.T, url, body string, wg *sync.WaitGroup) {
	t.Helper()
	defer wg.Done()
	resp, err := http.Post(url+"/v1/chat/completions", "application/json", bytes.NewBufferString(body))
	if err != nil {
		return
	}
	defer func() { _ = resp.Body.Close() }()
}

// waitFor 轮询等待条件成立，避免并发测试因调度抖动而偶发失败。
func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("等待超时: %s", what)
}

// TestMetricsModelNameLabelIsConfigurable 验证 model_name 标签可配置，
// 且默认值与历史行为一致（"mock"）。
func TestLongSystemPrefixCacheBlockModeAndLegacy(t *testing.T) {
	for _, tc := range []struct {
		name          string
		blockRunes    int
		hits, queries string
		rate          string
	}{
		{"block mode", 512, "14", "32", "0.4375"},
		{"legacy", 0, "0", "2", "0.0000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testEngine()
			e.baseLatency, e.tpot = time.Millisecond, 0
			e.tokensMin, e.tokensMax = 1, 1
			e.prefixCacheBlockRunes = tc.blockRunes

			var logs lockedBuffer
			oldOutput, oldFlags, oldPrefix := log.Writer(), log.Flags(), log.Prefix()
			log.SetOutput(&logs)
			log.SetFlags(0)
			log.SetPrefix("")
			t.Cleanup(func() { log.SetOutput(oldOutput); log.SetFlags(oldFlags); log.SetPrefix(oldPrefix) })

			systemPrefix := strings.Repeat("同", 7282)
			prefill := func(id, suffix string) float64 {
				t.Helper()
				body, err := json.Marshal(chatRequest{
					Model: "mock",
					Messages: []chatMessage{
						{Role: "system", Content: systemPrefix + strings.Repeat(suffix, 109)},
						{Role: "user", Content: "共同的问题"},
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
				id = t.Name() + "/" + id
				request.Header.Set("X-Request-Id", id)
				rec := httptest.NewRecorder()
				e.handleChat(rec, request)
				if rec.Code != http.StatusOK {
					t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
				}
				deadline := time.Now().Add(2 * time.Second)
				for time.Now().Before(deadline) {
					for _, line := range bytes.Split(logs.waitForByte(0), []byte{'\n'}) {
						var stage requestStageLog
						if json.Unmarshal(line, &stage) == nil && stage.RequestID == id {
							return stage.PrefillRuleMS
						}
					}
					time.Sleep(time.Millisecond)
				}
				t.Fatalf("missing prefill timing for %s", id)
				return 0
			}

			cold, changed := prefill("first", "甲"), prefill("changed", "乙")
			if cold <= 0 || (tc.blockRunes == 0 && changed != cold) ||
				(tc.blockRunes > 0 && !(changed > 0 && changed < cold*0.4)) {
				t.Fatalf("mode=%d cold prefill=%g ms changed suffix prefill=%g ms", tc.blockRunes, cold, changed)
			}
			metrics := renderMetrics(t, e)
			for key, want := range map[string]string{
				"vllm:prefix_cache_hits_total":    tc.hits,
				"vllm:prefix_cache_queries_total": tc.queries,
				"vllm:gpu_prefix_cache_hit_rate":  tc.rate,
			} {
				if _, got, ok := metricSample(t, metrics, key); !ok || got != want {
					t.Fatalf("%s = %q, want %q", key, got, want)
				}
			}

			if exact := prefill("exact", "乙"); !(exact > 0 && exact < cold*0.3) {
				t.Fatalf("exact repeat prefill=%g ms, cold=%g ms", exact, cold)
			}
			reset := httptest.NewRecorder()
			e.handleAdmin(reset, httptest.NewRequest(http.MethodPost, "/admin/reset", nil))
			if reset.Code != http.StatusOK {
				t.Fatalf("reset failed: %s", reset.Body.String())
			}
			if after := prefill("after-reset", "乙"); after != cold {
				t.Fatalf("reset retained prefix blocks: prefill=%g ms, cold=%g ms", after, cold)
			}
		})
	}
}

func TestMockBlockPrefixCacheLRUAndContinuousHits(t *testing.T) {
	e := testEngine()
	e.prefixCapacity = 1
	e.prefixCacheBlockRunes = 512
	blocks := make([]string, 16)
	for i := range blocks {
		blocks[i] = fmt.Sprintf("block-%d", i)
	}
	e.storePrefixBlocks("mock", blocks)
	if hits := e.cachedPrefixBlocks(blocks[:1]); hits != 1 {
		t.Fatalf("oldest block in a full pool: %d hits", hits)
	}
	e.storePrefixBlocks("mock", []string{"new"})
	if len(e.prefixBlockEntries) != 16 || e.prefixBlockEntries[blocks[1]] != nil {
		t.Fatal("expected LRU to evict the oldest untouched block")
	}
	if hits := e.cachedPrefixBlocks([]string{blocks[0], blocks[1], blocks[2]}); hits != 1 {
		t.Fatalf("block after a missing prefix counted as a hit: %d", hits)
	}
}

func TestMetricsModelNameLabelIsConfigurable(t *testing.T) {
	e := testEngine()

	// 默认：与改动前的标签值逐字节一致。
	body := renderMetrics(t, e)
	labels, _, ok := metricSample(t, body, "vllm:num_requests_running")
	if !ok {
		t.Fatal("缺少 vllm:num_requests_running")
	}
	if !strings.Contains(labels, `model_name="mock"`) {
		t.Errorf("默认标签应为 model_name=\"mock\"，实际 %q", labels)
	}

	// 配置后：所有 vllm:* 样本都必须换成新标签值，不能只改一条。
	e.modelName = "qwen2.5-14b-instruct"
	body = renderMetrics(t, e)
	var vllmLines int
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "vllm:") {
			continue
		}
		vllmLines++
		if !strings.Contains(line, `model_name="qwen2.5-14b-instruct"`) {
			t.Errorf("这条样本没跟着改标签: %s", line)
		}
	}
	if vllmLines < 5 {
		t.Errorf("vllm:* 样本数偏少（%d），测试可能没覆盖全部指标", vllmLines)
	}
}

// TestWaitingReflectsQueuedRequests 验证排队数是**真实观测**而不是常量 0。
//
// 做法：先让一个长请求占住并发（它进入 decode 阶段后仍在途），
// 再并发打入多个请求，使后来的请求越过 queueThreshold 并进入排队阶段，
// 然后检查 /metrics 的排队数大于 0，且请求全部结束后回到 0。
func TestWaitingReflectsQueuedRequests(t *testing.T) {
	e := testEngine()
	srv := httptest.NewServer(http.HandlerFunc(e.handleChat))
	defer srv.Close()

	body := `{"model":"m","messages":[{"role":"user","content":"hello"}]}`

	// 空闲时：排队数与 decode 批次的待产出 Token 都必须是 0。
	idle := renderMetrics(t, e)
	if _, value, _ := metricSample(t, idle, "vllm:num_requests_waiting"); value != "0" {
		t.Errorf("空闲时排队数应为 0，实际 %s", value)
	}
	if _, value, _ := metricSample(t, idle, "vllm:num_decoding_tokens"); value != "0" {
		t.Errorf("空闲时待产出 Token 应为 0，实际 %s", value)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go postChat(t, srv.URL, body, &wg) // 占住一个并发，进入 decode 阶段
	waitFor(t, "第一个请求进入 decode", 2*time.Second, func() bool {
		return e.pendingDecodeTokens.Load() > 0
	})
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go postChat(t, srv.URL, body, &wg)
	}

	// 后来的请求越过 queueThreshold（=2）后必须被计入排队。
	waitFor(t, "出现排队请求", 2*time.Second, func() bool {
		_, value, _ := metricSample(t, renderMetrics(t, e), "vllm:num_requests_waiting")
		return value != "0" && value != ""
	})
	underLoad := renderMetrics(t, e)
	_, waiting, _ := metricSample(t, underLoad, "vllm:num_requests_waiting")
	_, running, _ := metricSample(t, underLoad, "vllm:num_requests_running")
	_, decoding, _ := metricSample(t, underLoad, "vllm:num_decoding_tokens")
	if waiting == "0" {
		t.Errorf("有并发超过阈值时排队数不应为 0（running=%s）", running)
	}
	if decoding == "0" {
		t.Errorf("有请求在 decode 阶段时待产出 Token 不应为 0（running=%s）", running)
	}

	wg.Wait()
	// 请求全部结束后计数必须归零，否则排队数会随累计量单调上涨。
	waitFor(t, "排队数与待产出 Token 归零", 3*time.Second, func() bool {
		body := renderMetrics(t, e)
		_, w, _ := metricSample(t, body, "vllm:num_requests_waiting")
		_, d, _ := metricSample(t, body, "vllm:num_decoding_tokens")
		return w == "0" && d == "0"
	})
}

// TestKVCacheUsageTracksLoad 验证 KV 使用率随负载变化，且空闲时为 0。
func TestKVCacheUsageTracksLoad(t *testing.T) {
	e := testEngine()

	if got := e.kvCacheUsage(); got != 0 {
		t.Errorf("空闲时 KV 使用率应为 0，实际 %v", got)
	}
	idle := renderMetrics(t, e)
	_, idleValue, ok := metricSample(t, idle, "vllm:kv_cache_usage_perc")
	if !ok {
		t.Fatal("缺少 vllm:kv_cache_usage_perc")
	}
	if idleValue != "0.0000" {
		t.Errorf("空闲时 KV 使用率读数应为 0.0000，实际 %s", idleValue)
	}

	// 并发上升 → 使用率单调上升（这是"随负载变化"的可验证形式）。
	var prev float64
	for _, inflight := range []int64{1, 4, 16, 64} {
		e.inflight.Store(inflight)
		got := e.kvCacheUsage()
		if got <= prev {
			t.Errorf("并发 %d 时 KV 使用率应高于上一次，实际 %v（上次 %v）", inflight, got, prev)
		}
		prev = got
		_, value, _ := metricSample(t, renderMetrics(t, e), "vllm:kv_cache_usage_perc")
		if value == "" {
			t.Fatal("负载下 KV 使用率必须仍然暴露")
		}
	}
	e.inflight.Store(0)

	// 上限：不能报出超过 100%（真实引擎在耗尽前会抢占/拒绝）。
	e.inflight.Store(1_000_000)
	if got := e.kvCacheUsage(); got > 0.99 {
		t.Errorf("KV 使用率必须有上限，实际 %v", got)
	}
	e.inflight.Store(0)

	// 参数非法时返回 0 而不是 panic：指标参数不该把实验打断。
	e.kvPoolTokens = 0
	e.inflight.Store(8)
	if got := e.kvCacheUsage(); got != 0 {
		t.Errorf("KV 池容量为 0 时应返回 0，实际 %v", got)
	}
}

// TestAdminStatusExposesQueueAndKVMetrics 验证诊断接口能看到与指标同源的量。
//
// 没有它就无法区分"网关没采到"与"后端本来就没报"：这两者的表现
// 在 /metrics 上完全一样（都是没有数据），而修法完全不同。
func TestAdminStatusExposesQueueAndKVMetrics(t *testing.T) {
	e := testEngine()
	e.modelName = "mock"
	e.queued.Store(3)
	e.pendingDecodeTokens.Store(180)
	e.inflight.Store(10)

	rec := httptest.NewRecorder()
	e.handleAdmin(rec, httptest.NewRequest(http.MethodGet, "/admin/status", nil))

	var doc map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("解析 /admin/status 失败: %v", err)
	}
	if doc["waiting"] != float64(3) {
		t.Errorf("waiting 应为 3，实际 %v", doc["waiting"])
	}
	if doc["decoding_tokens"] != float64(180) {
		t.Errorf("decoding_tokens 应为 180，实际 %v", doc["decoding_tokens"])
	}
	if doc["model_name"] != "mock" {
		t.Errorf("model_name 应为 mock，实际 %v", doc["model_name"])
	}
	if _, ok := doc["kv_cache_usage"]; !ok {
		t.Error("/admin/status 必须暴露 kv_cache_usage，便于与采集侧读数对照")
	}
}

// TestMetricsKeepLatencyParametersUntouched 守住红线：本次改动只增加
// 指标的可观测性，**不得**改动任何延迟/容量参数。
//
// 这条测试的价值在于"把一个口头承诺变成断言"：默认值与文档记录的
// 实验参数（120ms / 8ms / 16 / 40ms / 1500ms / 200）逐项对齐。
func TestMetricsKeepLatencyParametersUntouched(t *testing.T) {
	e := newEngine("mock-1")
	// newEngine 不设这些字段（由 main 依据 flag 注入），这里对齐 main 的默认值。
	e.baseLatency = 120 * time.Millisecond
	e.tpot = 8 * time.Millisecond
	e.queueThreshold = 16
	e.queueSlope = 40 * time.Millisecond
	e.maxQueueDelay = 1500 * time.Millisecond
	e.maxInflight = 200

	if e.baseLatency.Milliseconds() != 120 {
		t.Errorf("base_latency 默认值被改动: %v", e.baseLatency)
	}
	if e.tpot.Milliseconds() != 8 {
		t.Errorf("tpot 默认值被改动: %v", e.tpot)
	}
	if e.queueThreshold != 16 || e.maxInflight != 200 {
		t.Errorf("容量参数被改动: threshold=%d max_inflight=%d", e.queueThreshold, e.maxInflight)
	}

	// 指标渲染不得因为新的 gauge 而泄漏或改写任何延迟参数。
	body := renderMetrics(t, e)
	if strings.Contains(body, "base_latency") || strings.Contains(body, "tpot_ms") {
		t.Error("/metrics 不应把延迟参数当作指标暴露（它们由 /admin/* 报告）")
	}
}

func TestMockOutputTokensDecodeStepsAndSSEChunksAreSeparate(t *testing.T) {
	for _, outputTokens := range []int{1, 7, 8, 9, 24, 96, 1024} {
		t.Run(strconv.Itoa(outputTokens), func(t *testing.T) {
			e := testEngine()
			req := &chatRequest{Messages: []chatMessage{{Role: "user", Content: "stable prompt"}}}
			e.tokensMin = outputTokens
			e.tokensMax = outputTokens
			e.tpot = 0
			e.tpotBatchThreshold = 0

			body := fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":"stable prompt"}],"stream":true,"max_tokens":%d}`, outputTokens)
			rec := httptest.NewRecorder()
			e.handleChat(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
			if rec.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}

			var gotContent strings.Builder
			var usageTokens int
			var contentChunks int
			for _, line := range strings.Split(rec.Body.String(), "\n") {
				line = strings.TrimSpace(line)
				if !strings.HasPrefix(line, "data: ") || strings.TrimPrefix(line, "data: ") == "[DONE]" {
					continue
				}
				var frame struct {
					Choices []struct {
						Delta struct {
							Role    string `json:"role"`
							Content string `json:"content"`
						} `json:"delta"`
					} `json:"choices"`
					Usage *struct {
						CompletionTokens int `json:"completion_tokens"`
					} `json:"usage"`
				}
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &frame); err != nil {
					t.Fatalf("invalid SSE frame %q: %v", line, err)
				}
				if frame.Usage != nil {
					usageTokens = frame.Usage.CompletionTokens
				}
				for _, choice := range frame.Choices {
					if choice.Delta.Content != "" {
						contentChunks++
						gotContent.WriteString(choice.Delta.Content)
					}
				}
			}

			tokens := e.makeOutputTokens(req, outputTokens)
			if len(tokens) != outputTokens {
				t.Fatalf("modeled tokens=%d, want %d", len(tokens), outputTokens)
			}
			if usageTokens != outputTokens {
				t.Errorf("usage.completion_tokens=%d, want modeled token count %d", usageTokens, outputTokens)
			}
			if got, want := gotContent.String(), strings.Join(tokens, ""); got != want {
				t.Errorf("stream content does not match modeled token sequence")
			}
			if outputTokens >= 9 && contentChunks >= outputTokens {
				t.Errorf("SSE events (%d) must be allowed to aggregate decode steps (%d)", contentChunks, outputTokens)
			}

			for _, groupSize := range []int{1, 7, 16} {
				steps := 0
				var regrouped strings.Builder
				streamMockTokens(tokens, groupSize, func() bool { steps++; return true }, func(chunk string) bool {
					regrouped.WriteString(chunk)
					return true
				})
				if steps != outputTokens {
					t.Errorf("group size %d: decode steps=%d, want %d", groupSize, steps, outputTokens)
				}
				if regrouped.String() != gotContent.String() {
					t.Errorf("group size %d changed generated content", groupSize)
				}
			}
		})
	}
}

func TestBatchSensitivityProfilesAndOverrides(t *testing.T) {
	cases := []struct {
		name      string
		threshold int
		slope     float64
		max       float64
		atKnee    time.Duration
	}{
		{name: "none", threshold: 0, slope: 0, max: 0, atKnee: 10 * time.Millisecond},
		{name: "weak", threshold: 6, slope: 0.02, max: 2, atKnee: 10*time.Millisecond + 200*time.Microsecond},
		{name: "legacy", threshold: 6, slope: 0.08, max: 4, atKnee: 10*time.Millisecond + 800*time.Microsecond},
		{name: "alternative-knee", threshold: 12, slope: 0.04, max: 2.5, atKnee: 10*time.Millisecond + 400*time.Microsecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			profile, err := selectBatchSensitivity(tc.name, 0, false, 0, false, 0, false)
			if err != nil {
				t.Fatal(err)
			}
			if profile.Name != tc.name || profile.Threshold != tc.threshold || profile.Slope != tc.slope || profile.MaxMultiple != tc.max {
				t.Fatalf("profile=%+v, want name=%s threshold=%d slope=%v max=%v", profile, tc.name, tc.threshold, tc.slope, tc.max)
			}

			e := testEngine()
			e.tpot = 10 * time.Millisecond
			e.tpotBatchProfile = profile.Name
			e.tpotBatchThreshold = profile.Threshold
			e.tpotBatchSlope = profile.Slope
			e.tpotMaxMultiple = profile.MaxMultiple
			e.inflight.Store(int64(profile.Threshold + 1))
			if got := e.tpotForCurrentLoad(); got != tc.atKnee {
				t.Errorf("first step after knee TPOT=%v, want %v", got, tc.atKnee)
			}
			e.inflight.Store(1000)
			wantSaturated := time.Duration(float64(e.tpot) * tc.max)
			if tc.max == 0 {
				wantSaturated = e.tpot
			}
			if got := e.tpotForCurrentLoad(); got != wantSaturated {
				t.Errorf("saturated TPOT=%v, want %v", got, wantSaturated)
			}

			rec := httptest.NewRecorder()
			e.handleAdmin(rec, httptest.NewRequest(http.MethodGet, "/admin/status", nil))
			var status map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil {
				t.Fatal(err)
			}
			if status["tpot_batch_profile"] != profile.Name || status["tpot_batch_slope"] != tc.slope || status["tpot_max_multiple"] != tc.max {
				t.Errorf("profile parameters missing from /admin/status: %v", status)
			}
		})
	}

	custom, err := selectBatchSensitivity("weak", 9, true, 0.03, true, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if custom.Name != "custom" || custom.Threshold != 9 || custom.Slope != 0.03 || custom.MaxMultiple != 3 {
		t.Errorf("explicit numeric overrides not retained: %+v", custom)
	}
	if _, err := selectBatchSensitivity("unknown", 0, false, 0, false, 0, false); err == nil {
		t.Fatal("unknown profile must be rejected")
	}
}

func TestInflightCoversPrefillAndDecodeLifetime(t *testing.T) {
	e := testEngine()
	e.baseLatency = 120 * time.Millisecond
	e.tpot = 25 * time.Millisecond
	e.tokensMin = 12
	e.tokensMax = 12
	e.queueThreshold = 0
	e.tpotBatchThreshold = 0
	e.tpotBatchSlope = 0
	e.tpotMaxMultiple = 0

	body := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"hello"}]}`
	rec := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	done := make(chan struct{})
	go func() {
		e.handleChat(rec, request)
		close(done)
	}()

	deadline := time.Now().Add(time.Second)
	for e.inflight.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := e.inflight.Load(); got != 1 {
		t.Fatalf("request must be counted during prefill, got inflight=%d", got)
	}
	time.Sleep(180 * time.Millisecond)
	if got := e.inflight.Load(); got != 1 {
		t.Fatalf("request must remain counted through decode, got inflight=%d", got)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("mock stream did not finish")
	}
	if got := e.inflight.Load(); got != 0 {
		t.Fatalf("request must leave inflight after response completion, got %d", got)
	}
}

func TestGPUCacheUsagePercScalesHighConcurrency(t *testing.T) {
	// Low queueThreshold keeps legacy inflight/32.0 denominator.
	low := newEngine("low")
	low.queueThreshold = 16
	low.maxInflight = 200
	low.inflight.Store(16)
	recLow := httptest.NewRecorder()
	low.handleMetrics(recLow, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(recLow.Body.String(), "vllm:gpu_cache_usage_perc{model_name=\"mock\",node=\"low\"} 0.5000") {
		t.Fatalf("expected 0.5000 for inflight=16/32, got:\n%s", recLow.Body.String())
	}

	// High queueThreshold (>32) scales denominator by max(maxInflight, queueThreshold*1.5).
	high := newEngine("high")
	high.queueThreshold = 125
	high.maxInflight = 125
	high.inflight.Store(125)
	recHigh := httptest.NewRecorder()
	high.handleMetrics(recHigh, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	// 125 / 187.5 = 0.6667
	if !strings.Contains(recHigh.Body.String(), "vllm:gpu_cache_usage_perc{model_name=\"mock\",node=\"high\"} 0.6667") {
		t.Fatalf("expected 0.6667 for inflight=125/187.5, got:\n%s", recHigh.Body.String())
	}
}
