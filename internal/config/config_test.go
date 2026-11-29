package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writeTemp 在临时目录写入配置文件并返回路径。
func writeTemp(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("写入临时配置失败: %v", err)
	}
	return path
}

const validConfig = `
server:
  listen: "127.0.0.1:8080"
auth:
  api_keys: ["sk-test"]
models:
  - name: "m1"
    endpoints:
      - id: "a"
        url: "http://127.0.0.1:9001"
`

func TestPrefixAffinityDefaultsAndExplicitOverrides(t *testing.T) {
	for _, tc := range []struct {
		name, config string
		enabled      bool
		block, max   int
		ttl          time.Duration
	}{
		{"omitted", "", true, 512, 2, 300 * time.Second},
		{"empty block", "prefix: {}\n", true, 512, 2, 300 * time.Second},
		{"explicit false", "prefix: {enabled: false}\n", false, 512, 2, 300 * time.Second},
		{"explicit whole-prefix mode", "prefix: {block_runes: 0}\n", true, 0, 2, 300 * time.Second},
		{"custom", "prefix: {enabled: true, block_runes: 256, max_instances_per_prefix: 4, ttl_seconds: 90}\n",
			true, 256, 4, 90 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeTemp(t, validConfig+tc.config))
			if err != nil {
				t.Fatal(err)
			}
			enabled, ttl, maxInstances := cfg.PrefixOptions()
			if enabled != tc.enabled || cfg.PrefixEnabled() != tc.enabled || cfg.Prefix.BlockRunes != tc.block ||
				maxInstances != tc.max || ttl != tc.ttl {
				t.Fatalf("enabled=%t block=%d maxInstances=%d TTL=%v", enabled, cfg.Prefix.BlockRunes, maxInstances, ttl)
			}
		})
	}
}

func TestPrefixLargeDirectoryAndTTL(t *testing.T) {
	cfg, err := Load(writeTemp(t, validConfig+"prefix: {max_entries: 262144, ttl_seconds: 3600}\n"))
	if err != nil {
		t.Fatal(err)
	}
	_, ttl, _ := cfg.PrefixOptions()
	if cfg.Prefix.MaxEntries != 262144 || ttl != time.Hour {
		t.Fatalf("prefix entries=%d TTL=%v", cfg.Prefix.MaxEntries, ttl)
	}
}

func TestPPU32KTemplates(t *testing.T) {
	t.Setenv("ROUTECACHE_GATEWAY_KEY", "template-test")
	t.Setenv("ROUTECACHE_PPU_ORIGIN_3", "http://127.0.0.1:18003")
	t.Setenv("ROUTECACHE_DIRECT_KEY", "example-origin-key")
	for _, tc := range []struct {
		name                                          string
		slots, query, sync, probe, longTokens, longMS int
		minRPC, queueWait, rerank, rerankTimeout      int
		l3Enabled                                     bool
	}{
		{"example", 4, 820, 880, 200, 0, 0, 80, 60, 2, 400, true},
		{"compat.example", 4, 820, 880, 200, 0, 0, 80, 60, 2, 400, true},
		{"cpu-fallback", 1, 620, 650, 450, 0, 0, 450, 2, 1, 500, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, err := filepath.Abs("../../config/config.ppu32k." + tc.name + ".yaml")
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
			enabled, ttl, maxInstances := cfg.PrefixOptions()
			routing := cfg.Routing
			if !enabled || cfg.Prefix.Enabled == nil || cfg.Prefix.BlockRunes != 512 ||
				maxInstances != 4 || routing.MaxConcurrencyPerInstance != 32 || cfg.Prefix.AdaptiveTTL || cfg.Prefix.MaxEntries != 131072 ||
				ttl != 600*time.Second || routing.KVCapacityTokens != 1048576 || !routing.AffinityOverride.Enabled {
				t.Fatal("invalid PPU prefix capacity settings")
			}
			weights, spill := routing.Weights, routing.AffinityQueueSpill
			if weights.GPU != 0.10 || weights.Concurrency != 0.55 || weights.Queue != 0.30 ||
				weights.EWMATTFT != 0.05 || weights.ContextMismatch != 0 || weights.PrefixAffinity != 4.25 ||
				routing.AffinityQueueSoftRatio != 0.85 || spill.StickySecondary || spill.MinReusedTokens != 192 ||
				spill.MaxInflightRatio != 0.97 || spill.MaxWaitingRatio != 0.10 || routing.Queue.ReleaseAffinityScan != 32 {
				t.Fatal("invalid PPU prefix routing settings")
			}
			model := cfg.Models[0]
			strictPreflight := tc.name != "compat.example"
			if model.MaxContext != 32768 || len(model.Endpoints) != 4 || model.Endpoints[3].URL != "http://127.0.0.1:18003" ||
				cfg.Collector.RequireBackendPreflight != strictPreflight || cfg.Collector.RequirePrefixCacheMetrics != strictPreflight ||
				cfg.Cache.Policy.RequireExplicitTemperature || !cfg.Cache.Policy.AllowNonZeroTemperature ||
				!cfg.Cache.AllowLengthFinishReason || cfg.Breaker.Outlier.MinSlowTTFTMS != 2500 ||
				cfg.Breaker.Outlier.SlowConfirmTicks != 2 || cfg.Routing.ContextHardRatio != 1.25 {
				t.Fatal("invalid site template")
			}
			for _, endpoint := range model.Endpoints {
				if endpoint.APIKey != "example-origin-key" {
					t.Fatalf("%s did not load its optional origin key", endpoint.ID)
				}
			}
			l3 := cfg.Cache.L3
			if l3.Enabled != tc.l3Enabled || l3.MaxPromptTokens != 32768 || l3.MaxQuestionBytes != 2800 || l3.TaskASTActive() || l3.GuardMode != "generic_only" ||
				l3.SingleTurnOnly || cfg.Cache.SingleflightSettings().DeliveryMode != "live_fanout" || l3.OverlapUpstream || l3.ExecutionCore != "staged" ||
				!l3.SuppressAmbiguousWriteback || !l3.Reranker.Equivalence ||
				l3.FastAcceptCosine != 0 || l3.Reranker.TimeoutMS != tc.rerankTimeout || l3.MinCosine != 0.66 ||
				l3.RerankCandidates != tc.rerank || l3.Score.Threshold != 0.657 || l3.Score.Margin != 0.30 ||
				l3.QueryBudgetMS != tc.query || l3.OverloadQueryBudgetMS != tc.query ||
				l3.SyncBudgetMS != tc.sync || l3.OverloadSyncBudgetMS != tc.sync ||
				l3.LongPromptTokens != tc.longTokens || l3.LongPromptQueryBudgetMS != tc.longMS ||
				l3.Reranker.MaxConcurrentDocuments != tc.slots || l3.Reranker.MinRPCBudgetMS != tc.minRPC ||
				l3.Reranker.MaxQueueWaitMS != tc.queueWait || l3.Reranker.MaxProbeLatencyMS != tc.probe {
				t.Fatalf("invalid L3 calibration: %+v", l3)
			}
		})
	}
}

func TestSemanticProductionGateConfig(t *testing.T) {
	for _, tc := range []struct{ name, yaml, wantError string }{
		{"zero defaults", "", ""},
		{"prompt length unlimited", "    max_prompt_tokens: 0\n", ""},
		{"prompt length negative", "    max_prompt_tokens: -1\n", "max_prompt_tokens"},
		{"question bytes beyond the sidecar", "    max_question_bytes: 3001\n", "max_question_bytes"},
		{"equivalence needs final model check", "    fast_accept_cosine: 0.95\n    reranker: {equivalence: true}\n", "fast_accept_cosine"},
		{"queue without explicit query", "    reranker: {max_queue_wait_ms: 35}\n", ""},
		{"queue boundary", "    query_budget_ms: 340\n    reranker: {timeout_ms: 260, min_rpc_budget_ms: 260, max_queue_wait_ms: 80}\n", ""},
		{"queue negative", "    reranker: {max_queue_wait_ms: -1}\n", "max_queue_wait_ms"},
		{"queue equals query", "    query_budget_ms: 35\n    reranker: {max_queue_wait_ms: 35}\n", "max_queue_wait_ms"},
		{"queue consumes rpc reserve", "    query_budget_ms: 340\n    reranker: {timeout_ms: 260, min_rpc_budget_ms: 260, max_queue_wait_ms: 81}\n", "max_queue_wait_ms"},
		{"long boundary", "    query_budget_ms: 80\n    long_prompt_tokens: 2048\n    long_prompt_query_budget_ms: 80\n", ""},
		{"long no budget", "    long_prompt_tokens: 2048\n", "long_prompt_tokens"},
		{"long no threshold", "    long_prompt_query_budget_ms: 80\n", "long_prompt_tokens"},
		{"long negative", "    long_prompt_tokens: -1\n    long_prompt_query_budget_ms: -1\n", "long_prompt_tokens"},
		{"long exceeds base", "    query_budget_ms: 80\n    long_prompt_tokens: 2048\n    long_prompt_query_budget_ms: 81\n", "long_prompt_query_budget_ms"},
		{"long below RPC reserve", "    query_budget_ms: 360\n    long_prompt_tokens: 2048\n    long_prompt_query_budget_ms: 79\n    reranker: {timeout_ms: 300, min_rpc_budget_ms: 80}\n", "long_prompt_query_budget_ms"},
		{"long equals RPC reserve", "    query_budget_ms: 360\n    long_prompt_tokens: 2048\n    long_prompt_query_budget_ms: 80\n    reranker: {timeout_ms: 300, min_rpc_budget_ms: 80}\n", "long_prompt_query_budget_ms"},
		{"long leaves no work before queue", "    query_budget_ms: 360\n    long_prompt_tokens: 2048\n    long_prompt_query_budget_ms: 140\n    reranker: {timeout_ms: 300, min_rpc_budget_ms: 80, max_queue_wait_ms: 60}\n", "long_prompt_query_budget_ms"},
		{"long fits queue and RPC", "    query_budget_ms: 360\n    long_prompt_tokens: 2048\n    long_prompt_query_budget_ms: 200\n    reranker: {timeout_ms: 300, min_rpc_budget_ms: 80, max_queue_wait_ms: 60}\n", ""},
		{"probe boundary", "    startup_probe_ms: 80\n    embedding: {max_probe_latency_ms: 80}\n    reranker: {max_probe_latency_ms: 80}\n", ""},
		{"probe defaults startup", "    reranker: {max_probe_latency_ms: 80}\n", ""},
		{"probe negative", "    embedding: {max_probe_latency_ms: -1}\n", "embedding.max_probe_latency_ms"},
		{"probe exceeds startup", "    startup_probe_ms: 80\n    reranker: {max_probe_latency_ms: 81}\n", "reranker.max_probe_latency_ms"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := Load(writeTemp(t, validConfig+"\ncache:\n  l3:\n    enabled: false\n"+tc.yaml))
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected %s error, got %v", tc.wantError, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.yaml == "" {
				l3 := cfg.Cache.L3
				if l3.LongPromptTokens != 0 || l3.LongPromptQueryBudgetMS != 0 || l3.Reranker.MaxQueueWaitMS != 0 ||
					l3.Reranker.MaxProbeLatencyMS != 0 || l3.Embedding.MaxProbeLatencyMS != 0 ||
					cfg.Collector.RequireBackendPreflight || cfg.Collector.RequirePrefixCacheMetrics || cfg.Cache.AllowLengthFinishReason {
					t.Fatal("gates must be disabled by default")
				}
			}
		})
	}
}

func TestContextHardRatioConfig(t *testing.T) {
	for _, tc := range []struct {
		value string
		valid bool
	}{{"0", true}, {"0.00001", true}, {"1.25", true}, {"1.5", true}, {"1.50001", false}, {"-0.1", false}, {".nan", false}, {".inf", false}} {
		t.Run(tc.value, func(t *testing.T) {
			_, err := Load(writeTemp(t, validConfig+"\nrouting:\n  context_hard_ratio: "+tc.value+"\n"))
			if tc.valid && err != nil || !tc.valid && (err == nil || !strings.Contains(err.Error(), "context_hard_ratio")) {
				t.Fatalf("valid=%t, error=%v", tc.valid, err)
			}
		})
	}
}

func TestEndpointAPIKeyFromEnvironmentAndPrivateJSON(t *testing.T) {
	t.Setenv("TEST_ENDPOINT_AUTH", "fixture-backend-credential")
	cfg, err := Load(writeTemp(t, validConfig+"        api_key: ${TEST_ENDPOINT_AUTH}\n"))
	if err != nil {
		t.Fatal(err)
	}
	endpoint := cfg.Models[0].Endpoints[0]
	if endpoint.APIKey != "fixture-backend-credential" {
		t.Fatal("endpoint did not load its environment key")
	}
	data, err := json.Marshal(endpoint)
	if err != nil || strings.Contains(string(data), endpoint.APIKey) {
		t.Fatal("endpoint credential appeared in JSON")
	}
}

func TestAffinityQueueSoftLimitValidation(t *testing.T) {
	base := validConfig + "\nrouting:\n  max_concurrency_per_instance: 132\n"
	cfg, err := Load(writeTemp(t, base+"  affinity_queue_soft_limit: 125\n"))
	if err != nil || cfg.Routing.AffinityQueueSoftLimit != 125 {
		t.Fatalf("expected explicit upstream queue knee: %v", err)
	}
	for _, invalid := range []string{
		"  affinity_queue_soft_limit: -1\n",
		"  affinity_queue_soft_limit: 133\n",
		"  affinity_queue_soft_limit: 125\n  strategy: first_token\n",
	} {
		if _, err := Load(writeTemp(t, base+invalid)); err == nil || !strings.Contains(err.Error(), "affinity_queue_soft_limit") {
			t.Fatalf("accepted invalid affinity queue soft limit: %q (%v)", invalid, err)
		}
	}
}

func TestAffinityQueueSpillValidation(t *testing.T) {
	base := validConfig + "\nrouting:\n  max_concurrency_per_instance: 140\n  affinity_queue_soft_limit: 125\n"
	prefix := "\nprefix: {enabled: true, block_runes: 512}\n"
	valid := "  affinity_queue_spill: {min_reused_tokens: 192, max_inflight: 134, max_waiting: 7}\n"
	for _, configured := range []string{base + valid, base + valid + prefix} {
		cfg, err := Load(writeTemp(t, configured))
		if err != nil || cfg.Routing.AffinityQueueSpill.MaxInflight != 134 {
			t.Fatalf("expected a bounded spill policy: %v", err)
		}
	}
	for _, invalid := range []string{
		base + valid + "\nprefix: {enabled: false}\n",
		base + valid + "\nprefix: {block_runes: 0}\n",
		strings.Replace(base, "125", "0", 1) + valid + prefix,
		base + strings.Replace(valid, "134", "125", 1) + prefix,
		base + strings.Replace(valid, "134", "141", 1) + prefix,
		base + strings.Replace(valid, "192", "0", 1) + prefix,
		base + strings.Replace(valid, "max_waiting: 7", "max_waiting: -1", 1) + prefix,
	} {
		if _, err := Load(writeTemp(t, invalid)); err == nil || !strings.Contains(err.Error(), "affinity_queue_spill") {
			t.Fatalf("accepted invalid affinity queue spill (%v)", err)
		}
	}
}

func TestLoadValid(t *testing.T) {
	cfg, err := Load(writeTemp(t, validConfig))
	if err != nil {
		t.Fatalf("期望加载成功，实际失败: %v", err)
	}
	if len(cfg.Models) != 1 {
		t.Fatalf("期望 1 个模型，实际 %d", len(cfg.Models))
	}
	// backend_model 未显式配置时应沿用对外模型名，保证业务无感。
	if cfg.Models[0].BackendModel != "m1" {
		t.Errorf("backend_model 应默认为 m1，实际 %q", cfg.Models[0].BackendModel)
	}
	if cfg.Models[0].CacheRevision != "m1" {
		t.Errorf("未配置 cache_revision 时应兼容性回落 backend_model，实际 %q", cfg.Models[0].CacheRevision)
	}
	// 实例权重缺省应为 1。
	if cfg.Models[0].Endpoints[0].Weight != 1 {
		t.Errorf("权重应默认为 1，实际 %d", cfg.Models[0].Endpoints[0].Weight)
	}
}

func TestSingleflightDefaultsAndValidation(t *testing.T) {
	cfg, err := Load(writeTemp(t, validConfig+"\ncache:\n  enabled: true\n"))
	if err != nil {
		t.Fatal(err)
	}
	got := cfg.Cache.SingleflightSettings()
	if got.DeliveryMode != "complete_replay" || got.MaxJournalBytes != 1<<20 || got.MaxSubscribers != 64 || got.MaxSubscriberQueueBytes != 64<<10 || got.MaxTotalQueueBytes != 64<<20 || got.MaxActiveFlights != 64 || got.SubscriberWriteTimeoutMS != 5000 {
		t.Fatalf("unexpected singleflight defaults: %+v", got)
	}
	if _, err := Load(writeTemp(t, validConfig+"\ncache:\n  singleflight:\n    delivery_mode: surprise\n")); err == nil {
		t.Fatal("invalid singleflight delivery mode must fail config validation")
	}
}

func TestLoadExplicitCacheRevision(t *testing.T) {
	cfg, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
auth:
  api_keys: ["sk-test"]
models:
  - name: "m1"
    backend_model: "deployment-name"
    cache_revision: "weights-2026-09-23"
    endpoints:
      - id: "a"
        url: "http://127.0.0.1:9001"
`))
	if err != nil {
		t.Fatalf("加载显式缓存版本失败: %v", err)
	}
	if got := cfg.Models[0].CacheRevision; got != "weights-2026-09-23" {
		t.Errorf("cache_revision 应保持配置原值，实际 %q", got)
	}
}

func TestLoadL1AdmissionConfig(t *testing.T) {
	cfg, err := Load(writeTemp(t, validConfig+`
cache:
  l1:
    admission:
      enabled: false
      min_frequency: 3
      counters: 2048
      reset_after: 50000
`))
	if err != nil {
		t.Fatalf("加载 L1 准入配置失败: %v", err)
	}
	a := cfg.Cache.L1.Admission
	if a == nil || a.Enabled == nil || *a.Enabled || a.MinFrequency != 3 || a.Counters != 2048 || a.ResetAfter != 50000 {
		t.Fatalf("L1 准入配置未按预期加载: %+v", a)
	}
}

func TestRejectsNegativeL1AdmissionConfig(t *testing.T) {
	_, err := Load(writeTemp(t, validConfig+`
cache:
  l1:
    admission:
      min_frequency: -1
`))
	if err == nil || !strings.Contains(err.Error(), "min_frequency") {
		t.Fatalf("负准入频率应被拒绝，实际错误: %v", err)
	}
}

func TestLoadSemanticCacheConfig(t *testing.T) {
	cfg, err := Load(writeTemp(t, validConfig+`
cache:
  enabled: true
  l3:
    enabled: true
    mode: "shadow"
    knowledge_revision: "kb-2026-09-23-r1"
    context_window_tokens: 32768
    chunk_tokens: 2048
    chunk_overlap_tokens: 256
    dense_candidates: 20
    sparse_candidates: 20
    fused_candidates: 10
    rerank_candidates: 5
    query_budget_ms: 80
    profile_queue_capacity: 1024
    max_entries: 10000
    ttl_seconds: 86400
    shadow_sample_ratio: 1
    score:
      question: 0.35
      evidence: 0.35
      session: 0.15
      slots: 0.15
      threshold: 0.92
      margin: 0.08
    embedding:
      endpoint: "http://127.0.0.1:8100"
      model: "bge-m3"
      timeout_ms: 50
    vector_store:
      driver: "memory"
    reranker:
      endpoint: "http://127.0.0.1:8101"
      model: "bge-reranker-v2-m3"
      timeout_ms: 50
`))
	if err != nil {
		t.Fatalf("加载 L3 语义缓存配置失败: %v", err)
	}
	if cfg.Cache.L3 == nil || !cfg.Cache.L3.Enabled || cfg.Cache.L3.Mode != "shadow" || cfg.Cache.L3.RerankCandidates != 5 {
		t.Fatalf("L3 语义缓存配置未按预期加载: %+v", cfg.Cache.L3)
	}
}

func TestRejectsUnsafeSemanticCacheConfig(t *testing.T) {
	_, err := Load(writeTemp(t, validConfig+`
cache:
  enabled: true
  l3:
    enabled: true
    mode: "enforce"
    knowledge_revision: "kb-r1"
    context_window_tokens: 32768
    chunk_tokens: 2048
    chunk_overlap_tokens: 256
    dense_candidates: 20
    sparse_candidates: 20
    fused_candidates: 10
    rerank_candidates: 5
    query_budget_ms: 80
    profile_queue_capacity: 1024
    max_entries: 10000
    ttl_seconds: 86400
    score:
      question: 0.35
      evidence: 0.35
      session: 0.15
      slots: 0.15
      threshold: 0.92
      margin: 0.08
    embedding:
      endpoint: "http://127.0.0.1:8100"
      model: "bge-m3"
      timeout_ms: 50
    vector_store:
      driver: "memory"
    reranker:
      endpoint: "http://127.0.0.1:8101"
      model: "bge-reranker-v2-m3"
      timeout_ms: 50
`))
	if err == nil || !strings.Contains(err.Error(), "memory vector_store") {
		t.Fatalf("enforce + memory vector store 应被拒绝，实际错误: %v", err)
	}
}

func TestRejectsInvalidSemanticServiceEndpoint(t *testing.T) {
	_, err := Load(writeTemp(t, validConfig+`
cache:
  enabled: true
  l3:
    enabled: true
    mode: "shadow"
    knowledge_revision: "kb-r1"
    context_window_tokens: 32768
    chunk_tokens: 2048
    chunk_overlap_tokens: 256
    dense_candidates: 20
    sparse_candidates: 20
    fused_candidates: 10
    rerank_candidates: 5
    query_budget_ms: 80
    profile_queue_capacity: 1024
    max_entries: 10000
    ttl_seconds: 86400
    score: {question: 0.35, evidence: 0.35, session: 0.15, slots: 0.15, threshold: 0.92, margin: 0.08}
    embedding: {endpoint: "localhost:8100", model: "bge-m3", timeout_ms: 50}
    vector_store: {driver: "memory"}
    reranker: {endpoint: "http://127.0.0.1:8101", model: "bge-reranker-v2-m3", timeout_ms: 50}
`))
	if err == nil || !strings.Contains(err.Error(), "embedding.endpoint") {
		t.Fatalf("非法 L3 服务地址应被拒绝，实际错误: %v", err)
	}
}

// TestUnknownFieldRejected 保证拼错的配置项会立即报错。
// 静默忽略拼写错误是运维事故的常见来源：配置看起来改了，实际没生效。
// TestLoadDecodeLoadConfig 验证 decode 负载感知（TPOT 感知路由）的配置字段。
//
// 这些字段的默认值语义是"0 = 关闭 / 未配置"，因此本测试同时锁定两件事：
// 缺省时不报错、不留垃圾值；非法值（负数、NaN、Inf）必须被拒绝。
func TestLoadDecodeLoadConfig(t *testing.T) {
	cfg, err := Load(writeTemp(t, validConfig+`
routing:
  weights:
    gpu: 0.25
    concurrency: 0.25
    ewma_ttft: 0.20
    queue: 0.10
    context_mismatch: 0.15
    prefix_affinity: 0.20
    tpot: 0.20
    decode_queue: 0.05
    decode_tokens: 0.05
    long_request: 0.05
  tpot_normalize_ms: 50
  decode_queue_normalize: 16
  decode_tokens_normalize: 2048
collector:
  long_output_tokens: 256
`))
	if err != nil {
		t.Fatalf("期望加载成功，实际失败: %v", err)
	}

	w := cfg.Routing.Weights
	if w.TPOT != 0.20 || w.DecodeQueue != 0.05 || w.DecodeTokens != 0.05 || w.LongRequest != 0.05 {
		t.Errorf("decode 负载权重未正确解析: %+v", w)
	}
	if cfg.Routing.TPOTNormalizeMS != 50 || cfg.Routing.DecodeQueueNormalize != 16 || cfg.Routing.DecodeTokensNormalize != 2048 {
		t.Errorf("decode 负载归一化上界未正确解析: %+v", cfg.Routing)
	}
	if cfg.Collector.LongOutputTokens != 256 {
		t.Errorf("长请求阈值未正确解析，实际 %d", cfg.Collector.LongOutputTokens)
	}
}

// TestDecodeLoadConfigDefaultsAreZero 锁定"缺省即关闭"。
//
// 这直接支撑 M7 的向后兼容性质：配置里没写这些字段时，
// 权重必须是 0（关闭），归一化上界必须是 0（= 未配置，由模块默认接管），
// 而不是被 YAML 解析成别的值。
func TestDecodeLoadConfigDefaultsAreZero(t *testing.T) {
	cfg, err := Load(writeTemp(t, validConfig))
	if err != nil {
		t.Fatalf("期望加载成功，实际失败: %v", err)
	}
	w := cfg.Routing.Weights
	if w.TPOT != 0 || w.DecodeQueue != 0 || w.DecodeTokens != 0 || w.LongRequest != 0 {
		t.Errorf("未配置时 decode 负载权重必须为 0（关闭），实际 %+v", w)
	}
	if cfg.Routing.TPOTNormalizeMS != 0 || cfg.Routing.DecodeQueueNormalize != 0 || cfg.Routing.DecodeTokensNormalize != 0 {
		t.Errorf("未配置时归一化上界必须为 0（未配置），实际 %+v", cfg.Routing)
	}
	if cfg.Collector.LongOutputTokens != 0 {
		t.Errorf("未配置时长请求阈值必须为 0，实际 %d", cfg.Collector.LongOutputTokens)
	}
}

// TestRejectsIllegalDecodeLoadConfig 验证非法值在加载阶段被拒绝。
//
// 负权重会让某个因子变成"越大越好"，语义与成本函数相反，几乎必然是笔误；
// NaN/Inf 会让归一化与排序结果不可预测。这类值不能带病运行。
func TestRejectsIllegalDecodeLoadConfig(t *testing.T) {
	cases := map[string]string{
		"routing.weights.tpot":            "tpot: -0.1",
		"routing.weights.decode_queue":    "decode_queue: -1",
		"routing.weights.decode_tokens":   "decode_tokens: -0.01",
		"routing.weights.long_request":    "long_request: -2",
		"routing.tpot_normalize_ms":       "tpot_normalize_ms: -1",
		"routing.decode_queue_normalize":  "decode_queue_normalize: -1",
		"routing.decode_tokens_normalize": "decode_tokens_normalize: -1",
	}
	for name, snippet := range cases {
		t.Run(name, func(t *testing.T) {
			var section string
			if strings.HasPrefix(name, "routing.weights.") {
				section = "routing:\n  weights:\n    " + snippet + "\n"
			} else {
				section = "routing:\n  " + snippet + "\n"
			}
			_, err := Load(writeTemp(t, validConfig+section))
			if err == nil {
				t.Fatalf("%s 取负值时必须被拒绝", name)
			}
			if !strings.Contains(err.Error(), name) {
				t.Errorf("错误信息应包含字段名 %q，实际: %v", name, err)
			}
		})
	}

	// 长请求阈值同样受非负校验保护。
	if _, err := Load(writeTemp(t, validConfig+"collector:\n  long_output_tokens: -5\n")); err == nil {
		t.Error("collector.long_output_tokens 取负值时必须被拒绝")
	}
}

// TestUnknownFieldRejected 验证未知字段仍被严格拒绝（不受新字段影响）。
func TestUnknownFieldRejected(t *testing.T) {
	_, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
auth:
  allow_anonymous: true
models:
  - name: "m1"
    typo_field: "x"
    endpoints:
      - id: "a"
        url: "http://127.0.0.1:9001"
`))
	if err == nil {
		t.Fatal("期望因未知字段而失败，实际成功了")
	}
	if !strings.Contains(err.Error(), "typo_field") {
		t.Errorf("错误信息应指出字段名，实际: %v", err)
	}
}

func TestRejectsInvalidEndpointURL(t *testing.T) {
	_, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
auth:
  allow_anonymous: true
models:
  - name: "m1"
    endpoints:
      - id: "a"
        url: "127.0.0.1:9001"
`))
	if err == nil {
		t.Fatal("期望因非法 URL 失败，实际成功了")
	}
	if !strings.Contains(err.Error(), "http") {
		t.Errorf("错误信息应说明 URL 格式要求，实际: %v", err)
	}
}

func TestRejectsDuplicateEndpointID(t *testing.T) {
	_, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
auth:
  allow_anonymous: true
models:
  - name: "m1"
    endpoints:
      - id: "same"
        url: "http://127.0.0.1:9001"
      - id: "same"
        url: "http://127.0.0.1:9002"
`))
	if err == nil {
		t.Fatal("期望因实例 ID 重复失败，实际成功了")
	}
}

func TestRejectsDuplicateEndpointIDAcrossModels(t *testing.T) {
	_, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
auth:
  allow_anonymous: true
models:
  - name: "m1"
    endpoints:
      - id: "shared"
        url: "http://127.0.0.1:9001"
  - name: "m2"
    endpoints:
      - id: "shared"
        url: "http://127.0.0.1:9002"
`))
	if err == nil || !strings.Contains(err.Error(), "全局重复") {
		t.Fatalf("跨模型重复实例 ID 应被拒绝，实际错误: %v", err)
	}
}

// TestRequiresAuthConfiguration 保证"既没配密钥又没显式允许匿名"不会静默放行。
// 这是安全底线：配置遗漏不应导致网关变成无鉴权的公开代理。
func TestRequiresAuthConfiguration(t *testing.T) {
	_, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
models:
  - name: "m1"
    endpoints:
      - id: "a"
        url: "http://127.0.0.1:9001"
`))
	if err == nil {
		t.Fatal("期望因缺少鉴权配置失败，实际成功了")
	}
}

func TestEnvExpansion(t *testing.T) {
	t.Setenv("ROUTECACHE_TEST_KEY", "sk-from-env")
	cfg, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
auth:
  api_keys: ["${ROUTECACHE_TEST_KEY}"]
models:
  - name: "m1"
    endpoints:
      - id: "a"
        url: "http://127.0.0.1:9001"
`))
	if err != nil {
		t.Fatalf("加载失败: %v", err)
	}
	if got := cfg.Auth.APIKeys[0]; got != "sk-from-env" {
		t.Errorf("环境变量应被展开为 sk-from-env，实际 %q", got)
	}
}

func TestEnvExpansionDefault(t *testing.T) {
	os.Unsetenv("ROUTECACHE_ABSENT_KEY")
	cfg, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
auth:
  api_keys: ["${ROUTECACHE_ABSENT_KEY:-sk-fallback}"]
models:
  - name: "m1"
    endpoints:
      - id: "a"
        url: "http://127.0.0.1:9001"
`))
	if err != nil {
		t.Fatalf("加载失败: %v", err)
	}
	if got := cfg.Auth.APIKeys[0]; got != "sk-fallback" {
		t.Errorf("应使用默认值 sk-fallback，实际 %q", got)
	}
}

func TestRequiredEnvExpansion(t *testing.T) {
	const name, message = "ROUTECACHE_TEST_REQUIRED", "必须设置凭据: use a non-empty key"
	path := writeTemp(t, strings.Replace(validConfig, `["sk-test"]`, "\n  - ${"+name+":?"+message+"}", 1))
	for _, tc := range []struct {
		name  string
		value string
		unset bool
	}{
		{name: "unset", unset: true},
		{name: "empty"},
		{name: "set", value: "sk-test-$value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(name, tc.value)
			if tc.unset {
				if err := os.Unsetenv(name); err != nil {
					t.Fatal(err)
				}
			}
			cfg, err := Load(path)
			if tc.value == "" {
				if err == nil || !strings.Contains(err.Error(), message) || cfg != nil {
					t.Fatalf("required env: config=%v err=%v", cfg, err)
				}
				return
			}
			if err != nil || len(cfg.Auth.APIKeys) != 1 || cfg.Auth.APIKeys[0] != tc.value {
				t.Fatalf("required env did not expand: %v", err)
			}
		})
	}
}

func TestEnvExpansionEmptyDefault(t *testing.T) {
	os.Unsetenv("ROUTECACHE_ABSENT_OPTIONAL")
	cfg, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
auth:
  api_keys: ["${ROUTECACHE_ABSENT_OPTIONAL:-}"]
  allow_anonymous: true
models:
  - name: "m1"
    endpoints:
      - id: "a"
        url: "http://127.0.0.1:9001"
`))
	if err != nil {
		t.Fatalf("空默认值应允许加载，实际失败: %v", err)
	}
	if got := cfg.Auth.APIKeys[0]; got != "" {
		t.Errorf("空默认值应展开为空字符串，实际 %q", got)
	}
}

func TestEnvExpansionWindowsPathInSingleQuotedScalar(t *testing.T) {
	t.Setenv("ROUTECACHE_TEST_MODEL_PATH", `C:\models\qwen.gguf`)
	cfg, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
auth:
  api_keys: ["sk-test"]
models:
  - name: "m1"
    backend_model: '${ROUTECACHE_TEST_MODEL_PATH}'
    endpoints:
      - id: "a"
        url: "http://127.0.0.1:9001"
`))
	if err != nil {
		t.Fatalf("带 Windows 路径的环境变量展开后应能加载: %v", err)
	}
	if got := cfg.Models[0].BackendModel; got != `C:\models\qwen.gguf` {
		t.Errorf("Windows 路径应原样保留，实际 %q", got)
	}
}

// TestMissingEnvWithoutDefaultFails 保证未设置的占位符不会被当成字面量密钥。
// 否则网关会以 "${SECRET}" 这个字符串作为有效密钥启动，安全上完全失效。
func TestMissingEnvWithoutDefaultFails(t *testing.T) {
	os.Unsetenv("ROUTECACHE_ABSENT_KEY")
	_, err := Load(writeTemp(t, `
server:
  listen: "127.0.0.1:8080"
auth:
  api_keys: ["${ROUTECACHE_ABSENT_KEY}"]
models:
  - name: "m1"
    endpoints:
      - id: "a"
        url: "http://127.0.0.1:9001"
`))
	if err == nil {
		t.Fatal("期望因未设置的环境变量失败，实际成功了")
	}
}

func TestAPIKeySet(t *testing.T) {
	cfg := &Config{Auth: AuthConfig{APIKeys: []string{"a", "", "b"}}}
	set := cfg.APIKeySet()
	if len(set) != 2 {
		t.Fatalf("期望 2 个非空密钥，实际 %d", len(set))
	}
	if _, ok := set["a"]; !ok {
		t.Error("缺少密钥 a")
	}
}

func TestPredictionGuardShadowConfigValidation(t *testing.T) {
	base := validConfig + "\nrouting:\n  strategy: service_curve\n  prediction_guard:\n    enabled: true\n    mode: shadow\n    window_samples: 64\n    window_ttl_ms: 900000\n    min_samples: 8\n    underestimate_quantile: 0.9\n    fallback_underestimate_ms: 100\n    stale_after_ms: 5000\n    stale_penalty_ms: 50\n    uncertainty_ms: 25\n"
	if _, err := Load(writeTemp(t, base)); err != nil {
		t.Fatalf("valid shadow config rejected: %v", err)
	}
	cases := []struct {
		name, old, replacement string
	}{
		{"requires TTFT predictor", "  strategy: service_curve", "  strategy: estimated_completion"},
		{"unknown mode", "    mode: shadow", "    mode: reject"},
		{"quantile bounded", "    underestimate_quantile: 0.9", "    underestimate_quantile: 1"},
		{"minimum within window", "    min_samples: 8", "    min_samples: 65"},
		{"negative cost delta", "    uncertainty_ms: 25", "    uncertainty_ms: 25\n    weighted_cost_max_delta: -0.1"},
		{"nonfinite cost delta", "    uncertainty_ms: 25", "    uncertainty_ms: 25\n    weighted_cost_max_delta: .inf"},
		{"TPOT ratio below one", "    uncertainty_ms: 25", "    uncertainty_ms: 25\n    weighted_tpot_max_ratio: 0.9"},
		{"negative TPOT ratio", "    uncertainty_ms: 25", "    uncertainty_ms: 25\n    weighted_tpot_max_ratio: -1"},
		{"nonfinite TPOT ratio", "    uncertainty_ms: 25", "    uncertainty_ms: 25\n    weighted_tpot_max_ratio: .inf"},
		{"negative inflight bound", "    uncertainty_ms: 25", "    uncertainty_ms: 25\n    weighted_inflight_max: -1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.Replace(base, tc.old, tc.replacement, 1)
			if _, err := Load(writeTemp(t, input)); err == nil {
				t.Fatal("expected config validation failure")
			}
		})
	}
}

func TestPredictionGuardEnforceSupportsWeightedCostAndServiceCurve(t *testing.T) {
	valid := strings.Replace(validConfig+"\nrouting:\n  strategy: service_curve\n  prediction_guard:\n    enabled: true\n    mode: shadow\n", "    mode: shadow", "    mode: enforce", 1)
	if _, err := Load(writeTemp(t, valid)); err != nil {
		t.Fatalf("explicit service_curve enforce config rejected: %v", err)
	}
	for _, strategy := range []string{"  strategy: weighted_cost", ""} {
		if _, err := Load(writeTemp(t, strings.Replace(valid, "  strategy: service_curve", strategy, 1))); err != nil {
			t.Fatalf("weighted_cost enforce config rejected: %v", err)
		}
	}
	invalid := strings.Replace(valid, "  strategy: service_curve", "  strategy: capacity_aware", 1)
	if _, err := Load(writeTemp(t, invalid)); err == nil {
		t.Fatal("enforce must require a supported TTFT predictor")
	}
}

func TestOutlierSlowSettingsDefaultsAndValidation(t *testing.T) {
	base := validConfig + "breaker:\n  outlier:\n    window_seconds: 30\n    min_requests: 20\n" +
		"    error_rate: 0.15\n    slow_ratio: 2.5\n    max_cooldown_ms: 60000\n"
	for _, tc := range []struct {
		yaml         string
		floor, ticks int
	}{
		{floor: 800, ticks: 2},
		{yaml: "    min_slow_ttft_ms: 900\n    slow_confirm_ticks: 3\n", floor: 900, ticks: 3},
		{yaml: "    min_slow_ttft_ms: 2500\n    slow_confirm_ticks: 5\n", floor: 2500, ticks: 5},
		{yaml: "    min_slow_ttft_ms: -1\n"},
		{yaml: "    slow_confirm_ticks: 1\n"},
		{yaml: "    slow_confirm_ticks: 6\n"},
	} {
		cfg, err := Load(writeTemp(t, base+tc.yaml))
		if tc.floor == 0 {
			if err == nil || !strings.Contains(err.Error(), "breaker.outlier") {
				t.Fatalf("invalid outlier configuration accepted: %q (%v)", tc.yaml, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if floor, ticks := cfg.OutlierSlowSettings(); floor != tc.floor || ticks != tc.ticks {
			t.Fatalf("slow settings = %d/%d, want %d/%d", floor, ticks, tc.floor, tc.ticks)
		}
	}
}

func TestBlueprintKVLimitsRequireTokenCapacity(t *testing.T) {
	for _, capacity := range []string{"", "    kv_capacity_tokens: 0\n", "    kv_capacity_tokens: -1\n"} {
		p := writeTemp(t, validConfig+"routing:\n    kv_soft_limit: 0.75\n    kv_hard_limit: 0.92\n"+capacity)
		if _, err := Load(p); err == nil || !strings.Contains(err.Error(), "routing.kv_capacity_tokens") {
			t.Fatalf("capacity %q was not rejected: %v", capacity, err)
		}
	}
	path, err := filepath.Abs(filepath.Join("testdata", "blueprint.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Routing.KVCapacityTokens != 131072 || cfg.Routing.KVSoftLimit != 0.75 || cfg.Routing.KVHardLimit != 0.92 {
		t.Fatalf("unexpected blueprint KV configuration: %+v", cfg.Routing)
	}
}

func TestBlueprintSemanticCPUControls(t *testing.T) {
	source, err := os.ReadFile(filepath.Join("testdata", "blueprint.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(writeTemp(t, string(source)))
	if err != nil {
		t.Fatal(err)
	}
	l3 := cfg.Cache.L3
	if l3.Reranker.MaxConcurrentDocuments != 8 || !l3.Reranker.DeduplicateEquivalentAnswers ||
		l3.ProfileEmbeddingBatchSize != 4 || l3.FastAcceptCosine != .95 ||
		cfg.Routing.LogDecisions == nil || *cfg.Routing.LogDecisions {
		t.Fatal("unexpected blueprint semantic CPU controls")
	}
	wide := strings.NewReplacer("min_length_ratio: 0.80", "min_length_ratio: 0.55",
		"max_length_ratio: 1.25", "max_length_ratio: 1.65").Replace(string(source))
	if cfg, err := Load(writeTemp(t, wide)); err != nil || cfg.Cache.L3.FastAcceptCosine != .95 ||
		cfg.Cache.L3.MinLengthRatio != .55 || cfg.Cache.L3.MaxLengthRatio != 1.65 {
		t.Fatalf("wider rerank lengths should coexist with fast acceptance: %v", err)
	}
	if _, err := Load(writeTemp(t, strings.Replace(wide, "single_turn_only: true", "single_turn_only: false", 1))); err == nil {
		t.Fatal("wide rerank lengths must not bypass request eligibility")
	}
	for _, tt := range []struct{ from, to, field string }{
		{"max_concurrent_documents: 8", "max_concurrent_documents: 2", "max_concurrent_documents"},
		{"profile_embedding_batch_size: 4", "profile_embedding_batch_size: 5", "profile_embedding_batch_size"},
		{"fence_only: true", "fence_only: false", "profile_embedding_batch_size"},
	} {
		path := writeTemp(t, strings.Replace(string(source), tt.from, tt.to, 1))
		if _, err := Load(path); err == nil || !strings.Contains(err.Error(), tt.field) {
			t.Fatalf("setting %q should fail validation: %v", tt.to, err)
		}
	}
}

func TestPrefillBurstCostConfig(t *testing.T) {
	for _, tc := range []struct {
		yaml string
		want float64
	}{
		{"", 0},
		{"routing:\n  prefill_burst_cost: 0.16\n", .16},
		{"routing:\n  prefill_burst_cost: -0.16\n", -1},
		{"routing:\n  prefill_burst_cost: .inf\n", -1},
		{"routing:\n  prefill_burst_cost: .nan\n", -1},
		{"routing:\n  strategy: first_token\n  prefill_burst_cost: 0.16\n", -1},
	} {
		cfg, err := Load(writeTemp(t, validConfig+tc.yaml))
		if tc.want < 0 {
			if err == nil || !strings.Contains(err.Error(), "routing.prefill_burst_cost") {
				t.Fatalf("invalid setting accepted: %q (%v)", tc.yaml, err)
			}
		} else if err != nil || cfg.Routing.PrefillBurstCost != tc.want {
			t.Fatalf("setting %q: got %+v, error %v", tc.yaml, cfg, err)
		}
	}
}

func TestAffinityQueueRatioValidation(t *testing.T) {
	base := validConfig + "\nrouting:\n  max_concurrency_per_instance: 256\n"
	prefix := "\nprefix: {enabled: true, block_runes: 512}\n"
	soft := "  affinity_queue_soft_ratio: 0.88\n"
	spill := "  affinity_queue_spill: {min_reused_tokens: 192, max_inflight_ratio: 0.96, max_waiting_ratio: 0.07}\n"
	cfg, err := Load(writeTemp(t, base+soft+spill+prefix))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Routing.AffinityQueueSoftRatio != .88 || cfg.Routing.AffinityQueueSpill.MaxInflightRatio != .96 ||
		cfg.Routing.AffinityQueueSpill.MaxWaitingRatio != .07 {
		t.Fatalf("ratios did not reach config: %+v", cfg.Routing.AffinityQueueSpill)
	}
	for _, tc := range []struct {
		name, suffix, errorField string
	}{
		{"two soft lines", soft + "  affinity_queue_soft_limit: 200\n", "affinity_queue_soft_ratio"},
		{"soft out of range", "  affinity_queue_soft_ratio: 1.01\n", "affinity_queue_soft_ratio"},
		{"not finite", "  affinity_queue_soft_ratio: .nan\n", "affinity_queue_soft_ratio"},
		{"weighted only", soft + "  strategy: first_token\n", "affinity_queue_soft_ratio"},
		{"two inflight lines", soft + strings.Replace(spill, "max_inflight_ratio: 0.96", "max_inflight: 250, max_inflight_ratio: 0.96", 1), "max_inflight_ratio"},
		{"two waiting lines", soft + strings.Replace(spill, "max_waiting_ratio: 0.07", "max_waiting: 8, max_waiting_ratio: 0.07", 1), "max_waiting_ratio"},
		{"missing spill margin", soft + strings.Replace(spill, "0.96", "0.88", 1), "affinity_queue_spill"},
		{"invalid waiting ratio", soft + strings.Replace(spill, "0.07", "-0.2", 1), "max_waiting_ratio"},
		{"waiting above inflight", soft + strings.Replace(spill, "0.07", "1.0", 1), "affinity_queue_spill"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeTemp(t, base+tc.suffix+prefix))
			if err == nil || !strings.Contains(err.Error(), tc.errorField) {
				t.Fatalf("want %s, got %v", tc.errorField, err)
			}
		})
	}
}
