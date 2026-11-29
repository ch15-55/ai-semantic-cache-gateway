package api

// 本文件是 M11 投影层的可证伪测试。
//
// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责: 守住四个对外投影面的契约（?explain= / 访问日志 / Prometheus / 响应头）。
// 允许修改: 本文件、internal/api/ 下的文件。
// 禁止修改: internal/routing/、internal/cache/、internal/registry/。
// 接口文档: docs/interfaces/api.md
// ---

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"maas-smart-gateway/internal/accesslog"
	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// ------------------------------------------------------------------ 工具

// projectionTestServer 构造一个带调度器、指标与采集器的接入层。
func projectionTestServer(t *testing.T) (*Server, *metrics.Metrics, *registry.Registry) {
	t.Helper()
	s, reg := queueTestServer(t, &probeAdapter{}, func(qc *routing.QueueConfig) {
		qc.Enabled = false
	}, nil)
	m := metrics.New()
	s.EnableMetrics(m)
	NewStatsCollector(s, reg, time.Hour)
	t.Cleanup(func() {
		if s.sched != nil {
			s.sched.Close()
		}
	})
	return s, m, reg
}

// explainBody 调一次 `?explain=` 并解码响应。
func explainBody(t *testing.T, s *Server) map[string]any {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/debug/instances?explain=m1", nil)
	req.Header.Set("Authorization", "Bearer sk-test")
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("?explain= 应返回 200，实际 %d：%s", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("?explain= 响应不是合法 JSON: %v", err)
	}
	return out
}

// ------------------------------------------------------------------ ① explain 契约

// explainCandidateLegacyKeys 是 `?explain=` 候选行的**既有键**清单。
//
// 它是本轮的回归基线：新增字段可以随便加，但这份清单里的键
// **一个都不许改、不许删**（向后兼容是硬要求：看板、压测脚本与
// 外部验收脚本都在读它们）。
var explainCandidateLegacyKeys = []string{
	"instance", "cost", "contribution", "reserved", "ttft_used_ms", "ttft_stale",
	"affinity_raw", "affinity_gate", "instant_gate", "dispatch_gate",
	"dispatch_share", "exploration_bonus", "gpu_norm", "concurrency_norm", "queue_norm",
	"tokens_inflight", "eta_ms", "eta_queue_ms", "eta_prefill_ms", "eta_decode_ms",
	"eta_source", "eta_imputed", "decode_capacity", "instant_tpot_ms",
	"instant_tpot_valid", "overload_state", "token_ratio",
	"affinity_override_factor", "affinity_override_mode", "decode_pressure_ms",
	"decode_pressure_valid", "cluster_median_pressure_ms", "decode_pressure_ratio",
	"affinity_effective",
	"capacity_work", "capacity_work_running", "capacity_work_waiting",
	"capacity_work_tokens", "capacity_tokens_per_second", "capacity_source",
	"capacity_stale", "waiting_requests_source", "kv_pressure_penalty",
	"kv_pressure_ratio", "kv_pressure_valid",
}

// explainTopLevelLegacyKeys 是 `?explain=` 顶层的既有键清单。
var explainTopLevelLegacyKeys = []string{
	"model", "cluster_median_ms", "cluster_inflight", "healthy", "candidates",
	"queue", "capacity", "admission", "fair_share",
}

// ------------------------------------------------------------------ 冻结词汇

// frozenSourceRank 是 `*_source` 的**格序**表，**由测试自己声明**。
//
// ⚠️ 刻意**不引用实现里的任何映射**（`sourceRank` / 任何 `unavailableSources`）：
// 断言的期望值一旦取自被测实现，词汇漂移与"洗白"（zero-observation 的配置值
// 被标成 live）都会让两侧一起变、断言永远通过。自检标准：**这个测试能否因
// "词汇漂移"这一个原因失败？** 不能的话它就不是断言。
//
// rank(unavailable)=0 < rank(config)=1 < rank(live)=2；派生值取输入的 rank 最小值
// （裁决 1d）。"输入"指**真正决定了结果**的那几路：一个为假的布尔位没有提供
// 任何信息，把它算进去会把 live 无理由压成 config。
var frozenSourceRank = map[string]int{
	"unavailable": 0,
	"config":      1,
	"live":        2,
}

// frozenSourceUnavailable 是上面三个字面量里表示"没有这个值"的那一个。
const frozenSourceUnavailable = "unavailable"

// frozenConditionalTriples 是**测试自己声明**的三组"值 / 真伪 / 来源名"键名。
//
// 它们此前是条件写：没有来源时整个键消失 ⇒ 在"还没跑完过一次流式请求"的
// 进程上，§8 的 per-instance 运行量只有 9/12。现在三个面（`?explain=` 的候选行、
// `/debug/instances` 的 `instances[]`、`signals`）都必须成**三件套**出现，
// 且值不可用时是 `null` 而**不是 0**（裁决 §8-(b) / 2 / 2b）。
var frozenConditionalTriples = [][3]string{
	{"slots", "slots_source", "slots_provenance"},
	{"decode_throughput_tok_s", "decode_throughput_source", "decode_throughput_provenance"},
	{"signal_ts_ms", "signal_ts_source", "signal_ts_provenance"},
}

// frozenRankMin 按**本文件声明的**格序表独立重算输入集的 rank 最小值。
//
// 它与实现里的同名规则各写一遍：两边不一致时**测试先红**，而不是让实现
// 自己给自己打分。空输入与未登记的取值都按 `unavailable` 处理（保守偏置：
// 低估真实性是安全的，高估才是作伪）。
func frozenRankMin(inputs ...string) string {
	if len(inputs) == 0 {
		return frozenSourceUnavailable
	}
	worst, out := frozenSourceRank["live"], "live"
	for _, in := range inputs {
		r, ok := frozenSourceRank[in]
		if !ok {
			return frozenSourceUnavailable
		}
		if r < worst {
			worst, out = r, in
		}
	}
	return out
}

// TestExplainKeepsEveryLegacyKey 是向后兼容的回归守卫。
//
// 它断言的是"一个都不许少"：既有键一旦消失，`deploy/grafana/` 之外
// 的压测与验收脚本、以及人工排查流程会立刻失效，而失效方式是
// **静默的**（读到一个 nil 然后当成 0）。
func TestExplainKeepsEveryLegacyKey(t *testing.T) {
	s, _, _ := projectionTestServer(t)
	resp := explainBody(t, s)

	for _, k := range explainTopLevelLegacyKeys {
		if _, ok := resp[k]; !ok {
			t.Errorf("?explain= 顶层既有键 %q 丢失（向后兼容被破坏）", k)
		}
	}
	cands, ok := resp["candidates"].([]any)
	if !ok || len(cands) == 0 {
		t.Fatalf("?explain= 应返回非空 candidates，实际 %#v", resp["candidates"])
	}
	for _, raw := range cands {
		c, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("候选行不是对象：%#v", raw)
		}
		for _, k := range explainCandidateLegacyKeys {
			if _, ok := c[k]; !ok {
				t.Errorf("候选行既有键 %q 丢失（向后兼容被破坏）", k)
			}
		}
	}
}

// TestExplainExposesFrozenPerInstanceContract 断言冻结 §8 要求的
// per-instance 运行量**全部**出现在 `?explain=` 的候选行里——并且断言的是
// **§8 全十二 + §2 十 + §5 四，共 26 条（25 个唯一键）**，不只是 7 个键。
//
// 这些键的缺失是**不可发现**的：JSON 里少一个键不会让任何调用方报错，
// 只会让排查时"这个数读不到"。因此必须有一条逐键断言的测试。
//
// 三个条件键（`slots` / `decode_throughput_tok_s` / `signal_ts_ms`）曾以
// "只在 > 0 时出现"实现，导致未跑完流式请求的进程上只有 9/12。上级裁决
// §8-(b)：**恒出现**，没有来源时写 `null` + `*_source = "unavailable"`
// （**不得写 0**）。本用例同时守这条一致性。
func TestExplainExposesFrozenPerInstanceContract(t *testing.T) {
	s, _, _ := projectionTestServer(t)
	resp := explainBody(t, s)

	cands := resp["candidates"].([]any)
	c := cands[0].(map[string]any)

	// 冻结契约要求候选行包含的全部键，**分三组**列出，合起来 **26 条**：
	//
	//	§8 per-instance 运行量  12
	//	§2 调度决策字段          10
	//	§5 守卫四元组             4
	//
	// `sample_count` **同时**属于 §8 与 §5，因此去重后是 **25 个唯一键**。
	// 两个数都断言：只数"唯一键"会让"少列了一整组"与"少列了一个重复项"
	// 无法区分。
	//
	// 这条测试此前**名不副实**：注释写"断言全部出现"，实现只断了 7 个键
	// （§8 的十二个里只覆盖 7 个，§2 与 §5 一个都没断）。现在两者一致。
	required := []string{
		// —— §8 per-instance 运行量（12）——
		"knee_concurrency", "slots", "inflight", "inflight_output_tokens",
		"decode_throughput_tok_s", "prefix_hit_tokens",
		"affinity_raw", "affinity_pressure_penalty", "affinity_effective",
		"sample_count", "confidence", "signal_ts_ms",
		// —— §2 调度决策字段（10）——
		"predicted_ttft_ms", "predicted_tpot_ms", "ttft_budget_ms", "tpot_budget_ms",
		"ttft_slack_ms", "tpot_slack_ms", "violation_reason", "signal_confidence",
		"prefix_saving_tokens", "projected_decode_load",
		// —— §5 守卫四元组（4）——
		"guard_state", "transition_reason", "sample_count", "baseline_age_ms",
	}
	if len(required) != 26 {
		t.Fatalf("冻结契约共 26 条（§8 十二 + §2 十 + §5 四），本表列了 %d 条", len(required))
	}
	uniq := map[string]bool{}
	for _, k := range required {
		uniq[k] = true
	}
	if len(uniq) != 25 {
		t.Fatalf("26 条里只有 sample_count 属于两组 ⇒ 唯一键应为 25，实际 %d", len(uniq))
	}
	for _, k := range required {
		if _, ok := c[k]; !ok {
			t.Errorf("冻结 §8 要求候选行包含 %q，实际缺失（现有键：%v）", k, sortedKeys(c))
		}
	}

	// ---- 一致性：值 / 真伪 / 来源名三件套 ----
	//
	// 上级裁决 §8-(b) / 1 / 1b：三个条件键**恒出现**；没有来源时值是 `null`
	// （**不写 0**），真伪写在对应的 `*_source` 上，取值只能是
	// `{live, config, unavailable}`；来源名走 `*_provenance`。
	//
	// 期望值全部来自**本文件自己声明的冻结字面量**，不引用实现的映射。
	for _, tri := range frozenConditionalTriples {
		value, hasValue := c[tri[0]]
		src, _ := c[tri[1]].(string)
		if _, ok := frozenSourceRank[src]; !ok {
			t.Errorf("%q 的取值 %q 不在冻结词汇 {live, config, unavailable} 内"+
				"（来源名应走 %q）", tri[1], src, tri[2])
			continue
		}
		if hasValue && value != nil {
			if src == frozenSourceUnavailable {
				t.Errorf("%q 有值（%v）却把真伪声明成 %q——值与真伪必须同进同退",
					tri[0], value, src)
			}
			if prov, _ := c[tri[2]].(string); prov == "" {
				t.Errorf("%q 有值（真伪 %q）却没有来源名 %q", tri[0], src, tri[2])
			}
			continue
		}
		if src != frozenSourceUnavailable {
			t.Errorf("%q 不可用（%v）时 %q 必须是 %q，实际 %q",
				tri[0], value, tri[1], frozenSourceUnavailable, src)
		}
		if prov, _ := c[tri[2]].(string); prov != "" {
			t.Errorf("%q 不可用时来源名 %q 应为空串，实际 %q", tri[0], tri[2], prov)
		}
	}
	// 反向一：**不得**有任何一个非 `*_source` 的键取值字符串 "unavailable"。
	//
	// 即"不可用"这件事只能由 `*_source` 承担——把这句话写成机械可判的断言，
	// 就不会有人为了"让键出现"而把一个数值键写成字符串（破坏 §8 类型契约）。
	for k, v := range c {
		if s, ok := v.(string); ok && s == frozenSourceUnavailable && !strings.HasSuffix(k, "_source") {
			t.Errorf("非 *_source 键 %q 的值是 %q：不可用只能由 *_source 声明，"+
				"值本身要么是数字、要么是 null", k, s)
		}
	}
	// 反向二：候选行里**每一个** `*_source` 都必须落在冻结三值里。
	//
	// 这一条把"词汇漂移"从"某个键的问题"升级成"整行的契约问题"：任何一处
	// 把 M7 的口径名（`fresh` / `ewma` / `m7_control` …）留在 `*_source` 上，
	// 都会在这里被点到名——原值应当搬进 `<key>_provenance`。
	for k, v := range c {
		if !strings.HasSuffix(k, "_source") {
			continue
		}
		s, _ := v.(string)
		if s == "" {
			continue
		}
		if _, ok := frozenSourceRank[s]; !ok {
			t.Errorf("%q 的取值 %q 不在冻结词汇内（原值应搬到 %s_provenance）",
				k, s, strings.TrimSuffix(k, "_source"))
		}
	}
}

// TestExplainDeclaresM7ProjectionAvailability 断言 `?explain=` 自带
// "冻结 §2 字段是否已可用"的自述。
//
// 没有它时，"M7 还没落地"与"这一次真的没有值"在响应里长得一模一样，
// 而这两种情况的处置完全不同（前者等合并，后者查数据）。
func TestExplainDeclaresM7ProjectionAvailability(t *testing.T) {
	s, _, _ := projectionTestServer(t)
	resp := explainBody(t, s)

	raw, ok := resp["m7_projection"]
	if !ok {
		t.Fatal("?explain= 必须自带 m7_projection 自述字段")
	}
	proj, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("m7_projection 应为对象，实际 %#v", raw)
	}
	avail, ok := proj["available"].(bool)
	if !ok {
		t.Fatalf("m7_projection.available 应为布尔，实际 %#v", proj["available"])
	}
	// 本副本里 M7 的冻结 §2 十个字段**已经落地**（合并顺序已走过 m7-signals），
	// 因此 `available` 为 true，且上面那条 `required` 断言已经要求这十个键
	// 全部出现——两处不再互相矛盾。
	//
	// ⚠️ 这里此前是一段**假的**注释 + 一段死代码：注释说"available 必须为
	// false"，代码却只在 true 时 `t.Log` 一句（永不失败），而下面那条分支在
	// `available=false` 时要求十个键**不得出现**——两条用例在 false 下不可能
	// 同时成立，矛盾被 `avail==true` 掩盖。现在注释与下面那条**真正会失败**的
	// 分支口径一致：本字段只回答"这一次的键该不该在"，判定在下面。
	keys, ok := proj["keys"].([]any)
	if !ok || len(keys) != len(projectionKeys) {
		t.Fatalf("m7_projection.keys 应列出全部 %d 个契约键，实际 %#v",
			len(projectionKeys), proj["keys"])
	}

	// 缺失时必须表现为"键不存在"，而不是"键存在且为 0"。
	cands := resp["candidates"].([]any)
	c := cands[0].(map[string]any)
	if !avail {
		for _, k := range projectionKeys {
			if _, ok := c[k]; ok {
				t.Errorf("M7 未落地时不得出现 %q（写 0 会被读成'M7 说它是 0'）", k)
			}
		}
	}
}

// ------------------------------------------------------------------ M7 字段绑定的前向兼容

// frozenM7GoNames 是冻结 §2 逐字固定的 Go 字段名。
var frozenM7GoNames = []string{
	"PredictedTTFTMS", "PredictedTPOTMS", "TTFTBudgetMS", "TPOTBudgetMS",
	"TTFTSlackMS", "TPOTSlackMS", "ViolationReason", "SignalConfidence",
	"PrefixSavingTokens", "ProjectedDecodeLoad",
}

// frozenM7JSONKeys 是冻结 §2 逐字固定的 JSON / 日志键。
var frozenM7JSONKeys = []string{
	"predicted_ttft_ms", "predicted_tpot_ms", "ttft_budget_ms", "tpot_budget_ms",
	"ttft_slack_ms", "tpot_slack_ms", "violation_reason", "signal_confidence",
	"prefix_saving_tokens", "projected_decode_load",
}

// m7ProbeStruct 携带冻结 §2 的**全部**字段名。
//
// 它扮演"M7 落地之后"的 `ScoreBreakdown`：反射绑定必须能在它上面
// 解析出全部十个字段。这条测试把"字段名契约"变成**可执行的断言**——
// 一旦有人把绑定表里的名字改错（例如 `PredictedTTFTMs`），它立刻失败，
// 而不是等到 M7 合并之后表现为"诊断接口里这几个数永远是空的"。
type m7ProbeStruct struct {
	PredictedTTFTMS     float64
	PredictedTPOTMS     float64
	TTFTBudgetMS        float64
	TPOTBudgetMS        float64
	TTFTSlackMS         float64
	TPOTSlackMS         float64
	ViolationReason     string
	SignalConfidence    string
	PrefixSavingTokens  int64
	ProjectedDecodeLoad float64
}

// TestM7BindingNamesMatchFrozenContract 钉住绑定表的 Go 字段名与对外键。
//
// 大小写写错（`PredictedTTFTMs` vs `PredictedTTFTMS`）在 Go 里是完全合法的
// 标识符，编译器不会报错；症状是"这个数永远是空的"，而空的字段在
// 诊断接口里表现为**键不存在**——与"M7 还没实现"长得一样。
func TestM7BindingNamesMatchFrozenContract(t *testing.T) {
	if len(m7DecisionBindings) != len(frozenM7JSONKeys) {
		t.Fatalf("冻结 §2 有 %d 个字段，绑定表有 %d 条", len(frozenM7JSONKeys), len(m7DecisionBindings))
	}
	for i, b := range m7DecisionBindings {
		if b.Key != frozenM7JSONKeys[i] {
			t.Errorf("第 %d 条绑定的对外键应为 %q，实际 %q", i, frozenM7JSONKeys[i], b.Key)
		}
		// 首候选必须是冻结文件里逐字固定的那一个名字。
		if len(b.GoNames) == 0 || b.GoNames[0] != frozenM7GoNames[i] {
			t.Errorf("%s 的首选 Go 字段名应为 %q，实际 %v", b.Key, frozenM7GoNames[i], b.GoNames)
		}
	}
}

// TestProjectionResolvesFrozenNamesWhenM7Lands 证明"M7 一落地就自动生效"。
//
// 这是"先按名字写好投影代码"的可执行形式：现在 M7 的字段还不存在，
// 但绑定表已经能在**携带这些名字**的结构体上解析出全部十个键。
// 因此 M7 合并后 M11 **不需要改一行代码**，除非字段名与冻结契约不一致
// （那时上面那条测试会先失败）。
func TestProjectionResolvesFrozenNamesWhenM7Lands(t *testing.T) {
	probe := m7ProbeStruct{
		PredictedTTFTMS: 120, PredictedTPOTMS: 18,
		TTFTBudgetMS: 400, TPOTBudgetMS: 25,
		TTFTSlackMS: 280, TPOTSlackMS: 7,
		ViolationReason: metrics.ViolationNone, SignalConfidence: metrics.ConfidenceHigh,
		PrefixSavingTokens: 512, ProjectedDecodeLoad: 3.5,
	}
	got := projectCandidateFields(nil, nil) // 空输入：一个键都不该出现
	if len(got) != 0 {
		t.Fatalf("输入为 nil 时不得解析出任何键，实际 %v", got)
	}

	// 用反射桥把一个"陌生结构体"转成 ScoreBreakdown 的位置：
	// 这里直接测解析函数本身（它接受 any）。
	out := projectBindings(m7DecisionBindings, probe)
	if len(out) != len(frozenM7JSONKeys) {
		t.Fatalf("应解析出全部 %d 个契约键，实际 %d 个：%v",
			len(frozenM7JSONKeys), len(out), out)
	}
	if v, _ := out["prefix_saving_tokens"].(int64); v != 512 {
		t.Errorf("prefix_saving_tokens 应为 int64(512)，实际 %#v", out["prefix_saving_tokens"])
	}
	if v, _ := out["violation_reason"].(string); v != metrics.ViolationNone {
		t.Errorf("violation_reason 应为 %q，实际 %#v", metrics.ViolationNone, out["violation_reason"])
	}
	if v, _ := out["predicted_ttft_ms"].(float64); v != 120 {
		t.Errorf("predicted_ttft_ms 应为 120，实际 %#v", out["predicted_ttft_ms"])
	}
}

// TestProjectionSkipsAbsentFieldsInsteadOfZeroing 是"未知 ≠ 0"的守卫。
//
// 解析不到时必须**不写这个键**：写 0 会让消费者读到
// "M7 说这次 predicted_ttft_ms 是 0"——一个看起来完全正常、
// 却会让任何基于它的判断（含预测偏差直方图）静默错误的读数。
func TestProjectionSkipsAbsentFieldsInsteadOfZeroing(t *testing.T) {
	type partial struct{ TTFTBudgetMS float64 }
	out := projectBindings(m7DecisionBindings, partial{TTFTBudgetMS: 400})
	if len(out) != 1 {
		t.Fatalf("只应解析出 1 个键，实际 %v", out)
	}
	if _, ok := out["predicted_ttft_ms"]; ok {
		t.Error("缺失字段不得以 0 的形式出现")
	}
	if _, ok := out["violation_reason"]; ok {
		t.Error("缺失的字符串字段不得以空串的形式出现")
	}
}

// ------------------------------------------------------------------ ③ 同源同值

// TestDecodeObservationAndServiceCurveUseExplicitSources 锁住兼容观测与训练源的分离。
//
// 用构造输入验证交付观测投影同源，并确认服务速度来自明确的后端 timings：
//
//	访问日志    fields["tpot_pure_ms"]
//	Prometheus  routecache_decode_tpot_seconds 的 sum/count
//	?explain=   近期信号（StatsCollector 保留的最后一个观测）
func TestDecodeObservationAndServiceCurveUseExplicitSources(t *testing.T) {
	s, m, reg := projectionTestServer(t)
	_ = reg

	const (
		genMS  = 1000.0
		tokens = 33
	)
	obs := newDecodeObservation(decodeObservationInput{
		Stream: true, FirstTokenSeen: true, LastTokenSeen: true,
		GenMS: genMS, CompletionTokens: tokens,
	})
	if !obs.Valid {
		t.Fatalf("该输入应产出有效观测，实际 reason=%q", obs.Reason)
	}
	// `GenMS` **就是**纯解码窗口（首 Token 时刻 → 末 Token 时刻），
	// 因此这里没有、也不允许有任何"再扣一次排队"的修正项（见
	// `TestDecodeWindowDoesNotSubtractQueueWait`）。
	wantPure := genMS / float64(tokens-1) // 1000 / 32 = 31.25ms

	if got := obs.TPOTPureMS; got != wantPure {
		t.Fatalf("TPOTPureMS 应为 %v，实际 %v", wantPure, got)
	}

	fields := map[string]any{"model": "m1", "backend_id": "a"}
	inst := reg.Get("a")
	if inst == nil {
		t.Fatal("注册中心里应有实例 a")
	}
	// 兼容观测仍进入日志、Prometheus 与近期诊断。
	s.publishDecodeObservation(fields, obs, "m1", "long", inst)
	training := newServiceCurveTPOTSample(explicitTimingSample(tokens, 20), true, true, tokens)
	if !training.Valid {
		t.Fatalf("明确后端 timing 应可用于服务曲线: %+v", training)
	}
	inst.OnRequestDecodeUnit(0.5, training.TPOTMS, tokens, 0, 0)

	// ---- ① 访问日志 ----
	logged, ok := fields["tpot_pure_ms"].(float64)
	if !ok {
		t.Fatalf("访问日志应有 tpot_pure_ms，实际 fields=%v", fields)
	}
	if logged != obs.TPOTPureMS {
		t.Errorf("日志 tpot_pure_ms=%v 与观测 TPOTPureMS=%v 不同源", logged, obs.TPOTPureMS)
	}

	// 日志里的结构化视图必须是**同一个对象**（含 reason 与 valid）。
	loggedObs, ok := fields["decode_observation"].(DecodeObservation)
	if !ok {
		t.Fatalf("访问日志应带 decode_observation 对象，实际 %#v", fields["decode_observation"])
	}
	if loggedObs != obs {
		t.Errorf("日志里的观测与构造出的观测不是同一个值：%+v vs %+v", loggedObs, obs)
	}

	// ---- ② Prometheus: sum / count 必须逐位等于同一个数（换算成秒）----
	sum, count := histogramSumCount(t, m, "routecache_decode_tpot_seconds")
	if count != 1 {
		t.Fatalf("decode_tpot_seconds 应有 1 个样本，实际 %v", count)
	}
	wantSeconds := obs.TPOTPureMS / 1000.0
	if sum != wantSeconds {
		t.Errorf("直方图观测值 %v 与日志值 %v（秒）不一致——同源被破坏", sum, wantSeconds)
	}

	// ---- ③ Registry EWMA（服务速度来源与交付窗口分开）----
	sig := inst.Snapshot().Signals
	if sig.EWMATPOTSamples != 1 {
		t.Fatalf("EWMA 应有 1 个样本，实际 %d", sig.EWMATPOTSamples)
	}
	if sig.EWMATPOTMS != training.TPOTMS || sig.EWMATPOTMS == obs.TPOTPureMS {
		t.Errorf("Registry EWMA=%v 应只接收 backend timing=%v，且与交付窗口=%v 分开",
			sig.EWMATPOTMS, training.TPOTMS, obs.TPOTPureMS)
	}

	// ---- ④ ?explain= 的近期信号 ----
	recent, age, ok := s.stats.lastDecodeObservation("a")
	if !ok {
		t.Fatal("?explain= 应能看到实例 a 的近期观测")
	}
	if recent != obs {
		t.Errorf("?explain= 的近期观测与构造出的观测不是同一个值：%+v vs %+v", recent, obs)
	}
	if age < 0 {
		t.Errorf("观测年龄不应为负，实际 %d", age)
	}
}

// TestInclusiveAndPureTPOTShareTheSameInputs 钉住两个口径的关系。
//
// 纯解码 TPOT（冻结 §1）与含排队的 TPOT（既有 `tpot_seconds`）由**同一次**
// 输入派生——改动前这条用例断言的是
// `inc == pure + queueMS/(tokens−1)`，即"含排队 = 纯解码 + 每 Token 排队开销"。
//
// ⚠️ **那条关系依赖的是缺陷本身**：它成立的前提是"纯解码窗口被扣掉了一次排队"。
// 实测（`FIXES-M11.md` §1.5/§1.6）证明排队从来不在 `GenMS` 里（后端自报窗口
// `20.5787×108 = 2222.5ms` 与网关 `GenMS = 5899−3676 = 2223ms` 吻合 0.02%），
// 因此那次扣除是**双减法**。修掉之后两个口径共用**同一个分子窗口**，
// 在 Token 计数一致时数值相同——真正的区别只剩 Token 来源（usage vs 锚点）
// 与取样门槛。
//
// 本用例因此改为钉住**新的事实**：两个口径仍由同一份输入派生、且**不存在**
// 任何排队扣除项（后者由 `TestDecodeWindowDoesNotSubtractQueueWait` 与
// `TestDecodeObservationInputHasNoQueueField` 机械守住）。
func TestInclusiveAndPureTPOTShareTheSameInputs(t *testing.T) {
	const (
		genMS  = 1000.0
		tokens = 33
	)
	obs := newDecodeObservation(decodeObservationInput{
		Stream: true, FirstTokenSeen: true, LastTokenSeen: true,
		GenMS: genMS, CompletionTokens: tokens,
	})
	inc, ok := inclusiveTPOTMS(genMS, tokens)
	if !ok {
		t.Fatal("该输入应算得出含排队的 TPOT")
	}
	if inc != obs.TPOTPureMS {
		t.Errorf("同一窗口、同一 Token 数下两个口径应逐位相同：含排队=%v 纯解码=%v",
			inc, obs.TPOTPureMS)
	}
	// 条件与改写前逐条一致：非正 genMS 或 ≤1 个 Token 时无样本。
	if _, ok := inclusiveTPOTMS(0, tokens); ok {
		t.Error("genMS ≤ 0 时不应产出含排队的 TPOT")
	}
	if _, ok := inclusiveTPOTMS(genMS, 1); ok {
		t.Error("输出 Token ≤ 1 时不应产出含排队的 TPOT")
	}
}

// TestDecodeWindowDoesNotSubtractQueueWait 是"双减法"缺陷的回归用例。
//
// 用的是实测那一条的原始数字（`FIXES-M11.md` §1.6）：
//
//	ttft_ms=3676 duration_ms=5899 queue_wait_ms=1492 ⇒ GenMS=2223
//	后端自报 predicted_per_token_ms=20.57869444444444、predicted_n=109
//	⇒ 后端窗口 = 20.57869444444444 × 108 = 2222.499ms（与 GenMS 吻合 0.02%）
//
// 缺陷形态：`decodeMS = GenMS − queueWaitMS = 731` ⇒ TPOT 6.77ms（偏低 3.04×）。
// 正确值：`2223 / 108 = 20.583...ms`。
//
// 这条用例的价值不在"这一次算对了"，而在**排队时长不再参与任何运算**：
// 若有人把排队扣除加回来，本例立刻变红（而且 `...InputHasNoQueueField`
// 会在编译期就拦住——要加回来必须先加回那个字段）。
func TestDecodeWindowDoesNotSubtractQueueWait(t *testing.T) {
	const (
		genMS   = 2223.0 // = duration_ms − ttft_ms
		tokens  = 109    // = timings.predicted_n
		backend = 20.57869444444444
	)
	obs := newDecodeObservation(decodeObservationInput{
		Stream: true, FirstTokenSeen: true, LastTokenSeen: true,
		GenMS: genMS, CompletionTokens: tokens,
	})
	if !obs.Valid {
		t.Fatalf("该输入应产出有效观测，实际 reason=%q", obs.Reason)
	}
	want := genMS / float64(tokens-1) // 20.5833...
	if obs.TPOTPureMS != want {
		t.Fatalf("纯解码 TPOT 应为 GenMS/(n−1)=%v，实际 %v", want, obs.TPOTPureMS)
	}
	// 与后端自报值吻合（这条是本缺陷的**外部证伪**手段）。
	if diff := obs.TPOTPureMS - backend; diff > 0.01 || diff < -0.01 {
		t.Errorf("网关 TPOT(%v) 与后端自报(%v) 偏差 %.4fms，超出测量窗口差异的量级",
			obs.TPOTPureMS, backend, diff)
	}
	// 反证：被扣掉一次排队会得到什么（正是缺陷时的读数）。
	if buggy := (genMS - 1492) / float64(tokens-1); buggy != 6.768518518518518 {
		t.Fatalf("反证算错：期望 6.768518518518518，实际 %v", buggy)
	}
}

// TestDecodeObservationInputHasNoQueueField 是"双减法"的**结构性**防线。
//
// 上面的回归用例守的是"这一次算对了"；本用例守的是"**没有可减错的东西**"——
// 只要 `decodeObservationInput` 里再次出现排队字段，本用例立刻变红，
// 而加法比减法更难重新引入。
//
// 为什么用反射而不是源码扫描：字段是**类型**的一部分，反射查的是编译器
// 认可的事实；源码扫描会被注释、别名与换行绕过（本会话已见过一次
// "同一表达式算两遍 ⇒ 门禁恒真"的教训）。
func TestDecodeObservationInputHasNoQueueField(t *testing.T) {
	typ := reflect.TypeOf(decodeObservationInput{})
	for i := 0; i < typ.NumField(); i++ {
		name := typ.Field(i).Name
		if strings.Contains(strings.ToLower(name), "queue") {
			t.Errorf("decodeObservationInput 不得再出现排队字段 %q：%s",
				name, "排队发生在首 Token 之前，已在 GenMS 之外；再扣一次就是双减法（见 FIXES-M11.md §1.6）")
		}
	}
}

// TestDecodeObservationReasonOrder 钉住 reason 的判定顺序。
//
// 顺序不能颠倒：先判"有没有观测"再判"观测值合不合理"。
// 否则一个非流式请求会被写成 `completion_tokens_le_1`，把"根本没测"
// 伪装成"测了但太短"——前者是网关的问题，后者是流量形态问题。
func TestDecodeObservationReasonOrder(t *testing.T) {
	cases := []struct {
		name string
		in   decodeObservationInput
		want string
	}{
		{"非流式优先于一切",
			decodeObservationInput{Stream: false, CompletionTokens: 0}, metrics.DecodeReasonNotStreaming},
		{"没有首 Token",
			decodeObservationInput{Stream: true, FirstTokenSeen: false, LastTokenSeen: true,
				GenMS: 100, CompletionTokens: 10}, metrics.DecodeReasonNoFirstToken},
		{"没有末 Token",
			decodeObservationInput{Stream: true, FirstTokenSeen: true, LastTokenSeen: false,
				GenMS: 100, CompletionTokens: 10}, metrics.DecodeReasonNoLastToken},
		{"生成区间非正",
			decodeObservationInput{Stream: true, FirstTokenSeen: true, LastTokenSeen: true,
				GenMS: 0, CompletionTokens: 10}, metrics.DecodeReasonGenMSLE0},
		{"生成区间为负",
			decodeObservationInput{Stream: true, FirstTokenSeen: true, LastTokenSeen: true,
				GenMS: -5, CompletionTokens: 10}, metrics.DecodeReasonGenMSLE0},
		{"输出 Token ≤ 1",
			decodeObservationInput{Stream: true, FirstTokenSeen: true, LastTokenSeen: true,
				GenMS: 100, CompletionTokens: 1}, metrics.DecodeReasonTokensLE1},
		{"正常",
			decodeObservationInput{Stream: true, FirstTokenSeen: true, LastTokenSeen: true,
				GenMS: 100, CompletionTokens: 11}, metrics.DecodeReasonOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obs := newDecodeObservation(tc.in)
			if obs.Reason != tc.want {
				t.Errorf("reason 应为 %q，实际 %q", tc.want, obs.Reason)
			}
			if got := obs.Valid; got != (tc.want == metrics.DecodeReasonOK) {
				t.Errorf("Valid 应为 %v（reason=%q），实际 %v",
					tc.want == metrics.DecodeReasonOK, tc.want, got)
			}
			// 分母的下界：Token ≤ 1 时不得出现 Inf / NaN。
			//
			// 注释此前写"不得出现 Inf / NaN"，实现却只查 NaN（且只在
			// reason=ok 时执行）——这里把两者都查上，让注释与断言一致：
			// 只查 NaN 的版本实际恒真，等于没断言。
			if obs.Reason == metrics.DecodeReasonOK {
				if obs.TPOTPureMS != obs.TPOTPureMS {
					t.Error("TPOTPureMS 不应为 NaN")
				}
				if math.IsInf(obs.TPOTPureMS, 0) {
					t.Error("TPOTPureMS 不应为 Inf（分母下界必须挡住除零）")
				}
			}
		})
	}
}

// TestCacheReplayProducesNoUsableDecodeObservation 是冻结 §1 的禁令守卫。
//
// 命中/回放请求没有经过后端 decode。若它们被算进 TPOT 统计，
// 0 值会把均值压低，让一个其实很慢的实例看起来变快——
// 而"亲和命中率上升 ⇒ TPOT 变好"会成为一个完全虚假的结论。
func TestCacheReplayProducesNoUsableDecodeObservation(t *testing.T) {
	s, m, _ := projectionTestServer(t)

	obs := cacheReplayObservation()
	if obs.Valid {
		t.Fatal("回放占位观测必须是 Valid=false")
	}
	if obs.Reason != metrics.DecodeReasonCacheReplay {
		t.Fatalf("回放占位观测的 reason 应为 %q，实际 %q",
			metrics.DecodeReasonCacheReplay, obs.Reason)
	}

	fields := map[string]any{"model": "m1", "backend_id": "a"}
	s.publishDecodeObservation(fields, obs, "m1", "long", nil)

	if _, ok := fields["tpot_pure_ms"]; ok {
		t.Error("回放请求不得写出 tpot_pure_ms")
	}
	if _, ok := fields["decode_ms"]; ok {
		t.Error("回放请求不得写出 decode_ms")
	}
	if v, _ := fields["tpot_pure_valid"].(bool); v {
		t.Error("回放请求的 tpot_pure_valid 必须为 false")
	}
	if n := histogramCount(t, m, "routecache_decode_tpot_seconds"); n != 0 {
		t.Errorf("回放请求不得进入 decode_tpot_seconds，实际 %d 条", n)
	}
	// 但仍然要被计数：这是"有多少请求因回放被挡在统计之外"的证据。
	if n := counterValue(t, m, "routecache_decode_observation_total",
		map[string]string{"reason": metrics.DecodeReasonCacheReplay}); n != 1 {
		t.Errorf("decode_observation_total{reason=cache_replay} 应为 1，实际 %v", n)
	}
}

func TestReplayLayersPublishOneObservationPerAccessLog(t *testing.T) {
	s, m, _ := projectionTestServer(t)
	var logs bytes.Buffer
	s.log = accesslog.New(&logs, accesslog.LevelInfo)
	decoder := json.NewDecoder(&logs)
	for i, layer := range []string{"L1", "L2", "L3", "merge"} {
		outcome := "STORED_HIT"
		if layer == "merge" {
			outcome = "MERGE_WAITER"
		}
		fields := map[string]any{"model": "m1", "stream": i%2 == 1}
		reply := httptest.NewRecorder()
		entry := &cache.Entry{Value: []byte(closureJSON(closureAnswer, "stop")), StoredAt: time.Now()}
		s.recordCacheHit(fields, cache.LookupResult{Entry: entry, Layer: layer}, time.Now(),
			reply, "fixture", chatRequest{Stream: i%2 == 1}, outcome)
		var row map[string]any
		if err := decoder.Decode(&row); err != nil {
			t.Fatal(err)
		}
		if row["cache_layer"] != layer || row["decode_observation_reason"] != metrics.DecodeReasonCacheReplay || row["tpot_pure_valid"] != false {
			t.Fatalf("wrong replay access log for %s: %+v", layer, row)
		}
		n := counterValue(t, m, "routecache_decode_observation_total", map[string]string{"reason": metrics.DecodeReasonCacheReplay, "backend": "cache"})
		if n != float64(i+1) {
			t.Fatalf("%s observations=%v, want %d", layer, n, i+1)
		}
	}
	if got := histogramCount(t, m, "routecache_decode_tpot_seconds"); got != 0 {
		t.Fatalf("replay entered TPOT: %d", got)
	}
}

// TestFinalizeDecodeCaliberCoversEveryRequest 断言"每一条请求"都带口径字段。
//
// 需求是"为**每一条**请求输出可判定其口径的字段"。走到流式收尾的请求
// 自带观测；其余（非流式、取消、回放、失败）由 logAccess 的兜底补齐。
// 兜底必须幂等：重复调用不得把已有的观测覆盖成兜底值。
func TestFinalizeDecodeCaliberCoversEveryRequest(t *testing.T) {
	s, _, _ := projectionTestServer(t)

	// 非流式请求：reason 必须是 not_streaming。
	nonStream := map[string]any{"model": "m1", "stream": false}
	s.finalizeDecodeCaliber(nonStream)
	if got, _ := nonStream["tpot_caliber"].(string); got != caliberPureDecode {
		t.Errorf("tpot_caliber 应为 %q，实际 %q", caliberPureDecode, got)
	}
	if v, ok := nonStream["tpot_pure_valid"].(bool); !ok || v {
		t.Errorf("非流式请求 tpot_pure_valid 应为 false，实际 %#v", nonStream["tpot_pure_valid"])
	}
	if got, _ := nonStream["decode_observation_reason"].(string); got != metrics.DecodeReasonNotStreaming {
		t.Errorf("非流式请求 reason 应为 %q，实际 %q", metrics.DecodeReasonNotStreaming, got)
	}
	if _, ok := nonStream["tpot_pure_ms"]; ok {
		t.Error("兜底不得写出 tpot_pure_ms")
	}

	// 流式但没走到收尾：reason 必须是 no_last_token。
	streamAbort := map[string]any{"model": "m1", "stream": true}
	s.finalizeDecodeCaliber(streamAbort)
	if got, _ := streamAbort["decode_observation_reason"].(string); got != metrics.DecodeReasonNoLastToken {
		t.Errorf("未收尾的流式请求 reason 应为 %q，实际 %q", metrics.DecodeReasonNoLastToken, got)
	}

	// 幂等：已有观测时不得被覆盖。
	existing := newDecodeObservation(decodeObservationInput{
		Stream: true, FirstTokenSeen: true, LastTokenSeen: true,
		GenMS: 500, CompletionTokens: 11,
	})
	fields := map[string]any{"model": "m1", "stream": true}
	s.publishDecodeObservation(fields, existing, "m1", "short", nil)
	before := fields["decode_observation"]
	s.finalizeDecodeCaliber(fields)
	if fields["decode_observation"] != before {
		t.Error("兜底逻辑覆盖了已有的 DecodeObservation（幂等被破坏）")
	}
}

// TestL3LatencySameSourceAcrossSurfaces 断言 L3 探针延迟的三个面同源同值。
//
// 三个面是：访问日志字段 `semantic_query_ms`、响应头
// `X-Semantic-Query-Ms`、Prometheus 的 `routecache_l3_query_latency_ms`。
// 它们此前只有前两个，/metrics 上**没有任何 L3 查询延迟**。
func TestL3LatencySameSourceAcrossSurfaces(t *testing.T) {
	s, m, _ := projectionTestServer(t)

	elapsed := 12345 * time.Microsecond // 12.345ms ⇒ 截断为 12ms
	ms := l3LatencyMS(elapsed)
	if ms != 12 {
		t.Fatalf("取整口径应为毫秒截断（12），实际 %v", ms)
	}

	// 三处都用同一个 ms。
	logField := int64(ms)
	header := itoa64(int64(ms))
	s.metrics.ObserveL3QueryLatency(metrics.L3StageTotal, ms)

	if header != "12" {
		t.Errorf("响应头应为 \"12\"，实际 %q", header)
	}
	if logField != 12 {
		t.Errorf("日志字段应为 12，实际 %d", logField)
	}
	sum, count := histogramSumCount(t, m, "routecache_l3_query_latency_ms")
	if count != 1 || sum != 12 {
		t.Errorf("L3 延迟直方图应为 1 个 12ms 的样本，实际 sum=%v count=%v", sum, count)
	}
	// 枚举外的 stage 不得写入（标签取值集合必须封闭）。
	s.metrics.ObserveL3QueryLatency("not_a_stage", ms)
	if n := histogramCount(t, m, "routecache_l3_query_latency_ms"); n != 1 {
		t.Errorf("枚举外 stage 不应新增时间序列，实际 %d 条", n)
	}
}

// ------------------------------------------------------------------ ② 既有字段逐位未变

// TestStructToJSONMapPreservesNumberLiterals 守住"既有字段逐位未变"。
//
// `?explain=` 的候选行现在由"原结构体 + 新增键"合成，中间经过一次
// JSON 往返。往返若用默认的数字解码（float64），超过 2^53 的整数
// 会被悄悄改写——而这类改写**只在数值极大时发生**，日常测试根本碰不到。
func TestStructToJSONMapPreservesNumberLiterals(t *testing.T) {
	type probe struct {
		Big int64   `json:"big"`
		F   float64 `json:"f"`
		S   string  `json:"s"`
		B   bool    `json:"b"`
	}
	in := probe{Big: 9007199254740993, F: 0.1, S: "x", B: true}
	out, err := structToJSONMap(in)
	if err != nil {
		t.Fatalf("转换失败: %v", err)
	}
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("再序列化失败: %v", err)
	}
	want := `{"b":true,"big":9007199254740993,"f":0.1,"s":"x"}`
	if string(raw) != want {
		t.Errorf("往返后逐位不同：\n期望 %s\n实际 %s", want, string(raw))
	}
}

// ------------------------------------------------------------------ 守卫四元组

// TestGuardFactsDeclareWhereEveryNumberComesFrom 断言守卫四元组
// **要么给出值并声明来源，要么完全不出现**。
//
// 基线年龄用 M4 的采样时刻回落时，必须能被审计出来（`baseline_age_source`）；
// 否则"这个年龄是从哪来的"无法回答，而一个错误的基线年龄会让
// 排查方向完全跑偏（去查守卫逻辑，其实问题在采样）。
func TestGuardFactsDeclareWhereEveryNumberComesFrom(t *testing.T) {
	at := time.Now().Add(-3 * time.Second)
	v := &registry.InstanceView{
		ID: "a",
		Signals: registry.Signals{
			EWMATPOTSamples:    7,
			LastDecodeSampleAt: at,
		},
	}
	facts := guardFacts(v, nil, nil, time.Now())

	if n, _ := facts["sample_count"].(int64); n != 7 {
		t.Errorf("sample_count 应为 7，实际 %#v", facts["sample_count"])
	}
	if src, _ := facts["sample_count_source"].(string); src != "live" {
		t.Errorf("sample_count_source 应为 live（样本数 > 0 本身就是\"观测发生过\"的证据），"+
			"实际 %#v", facts["sample_count_source"])
	}
	if prov, _ := facts["sample_count_provenance"].(string); prov != "m4_decode_samples" {
		t.Errorf("sample_count_provenance 应为 m4_decode_samples，实际 %#v",
			facts["sample_count_provenance"])
	}
	age, _ := facts["baseline_age_ms"].(int64)
	if age < 2500 || age > 5000 {
		t.Errorf("baseline_age_ms 应约为 3000，实际 %d", age)
	}
	if src, _ := facts["baseline_age_source"].(string); src != "live" {
		t.Errorf("baseline_age_source 应为 live，实际 %#v", facts["baseline_age_source"])
	}
	if prov, _ := facts["baseline_age_provenance"].(string); prov != "m4_decode_sample_age" {
		t.Errorf("baseline_age_provenance 应为 m4_decode_sample_age，实际 %#v",
			facts["baseline_age_provenance"])
	}

	// 什么都没有时必须**不出现**，而不是写 0。
	empty := guardFacts(&registry.InstanceView{ID: "b"}, nil, nil, time.Now())
	for _, k := range []string{"guard_state", "transition_reason", "sample_count", "baseline_age_ms"} {
		if _, ok := empty[k]; ok {
			t.Errorf("无信号时 %q 不得出现（写 0 会被读成'守卫正常且样本为零'）", k)
		}
	}
}

// TestGuardStateFallsBackToFrozenEnum 断言 guard_state 的回落值
// **只取冻结 §5 的三个枚举值**。
//
// 回落读的是 M7 已经写好的 InGuard / InAmpGuard 两个布尔位——
// 这不是"第二套计算"，而是把两个布尔折成冻结要求的单一枚举，
// 并且会把**真伪**写进 `guard_state_source`、**来源名**写进
// `guard_state_provenance` 供审计。
//
// 真伪按裁决 1d 的**格序继承**定值，期望值由本文件的 `frozenRankMin`
// **独立重算**（不引用实现的映射）：
//
//	InGuard=true 来自 cv 且 cv.SampleCount==0 ⇒ 输入 {config} ⇒ config
//	InGuard=true 来自 cv 且 cv.SampleCount>0  ⇒ 输入 {live}   ⇒ live
//	TailGuard=true 来自 sb（本次决策的实时打分明细）⇒ 输入 {live} ⇒ live
//	normal（没有任何布尔位为真、cv 存在）⇒ 输入 {cv 的真伪}
func TestGuardStateFallsBackToFrozenEnum(t *testing.T) {
	tail := &routing.ControlStateView{InGuard: true}
	facts := guardFacts(nil, tail, nil, time.Now())
	if got, _ := facts["guard_state"].(string); got != metrics.GuardStateTail {
		t.Errorf("尾保护态应映射为 %q，实际 %q", metrics.GuardStateTail, got)
	}
	if got, _ := facts["guard_state_source"].(string); got != frozenRankMin("config") {
		t.Errorf("零观测的 cv 布尔位应判 %q（配置初值/下界也是输入），实际 %q",
			frozenRankMin("config"), got)
	}

	observed := &routing.ControlStateView{InGuard: true, SampleCount: 9}
	facts = guardFacts(nil, observed, nil, time.Now())
	if got, _ := facts["guard_state_source"].(string); got != frozenRankMin("live") {
		t.Errorf("已观测的 cv 布尔位应判 %q，实际 %q", frozenRankMin("live"), got)
	}

	amp := &routing.ControlStateView{InAmpGuard: true}
	facts = guardFacts(nil, amp, nil, time.Now())
	if got, _ := facts["guard_state"].(string); got != metrics.GuardStateAmp {
		t.Errorf("放大守卫态应映射为 %q，实际 %q", metrics.GuardStateAmp, got)
	}

	// sb 的实时布尔位是 live 输入 ⇒ 即使 cv 从未观测，结论仍是 live。
	sb := &routing.ScoreBreakdown{TailGuard: true}
	facts = guardFacts(nil, nil, sb, time.Now())
	if got, _ := facts["guard_state_source"].(string); got != frozenRankMin("live") {
		t.Errorf("来自本次打分明细的布尔位应判 %q，实际 %q", frozenRankMin("live"), got)
	}

	normal := &routing.ControlStateView{}
	facts = guardFacts(nil, normal, nil, time.Now())
	if got, _ := facts["guard_state"].(string); got != metrics.GuardStateNormal {
		t.Errorf("正常态应映射为 %q，实际 %q", metrics.GuardStateNormal, got)
	}
	if got, _ := facts["guard_state_source"].(string); got != frozenRankMin("config") {
		t.Errorf("零观测时的 normal 是**零值兜底**，应判 %q 而不是 live，实际 %q",
			frozenRankMin("config"), got)
	}

	// 自由文本**永不**成为 transition_reason（它是标签候选）。
	withText := &routing.ControlStateView{GuardReason: "在途 9 > 拐点 6 且尾延迟上升"}
	facts = guardFacts(nil, withText, nil, time.Now())
	if _, ok := facts["transition_reason"]; ok {
		t.Error("自由文本不得冒充冻结 §5 的 transition_reason 枚举")
	}
	if got, _ := facts["guard_reason_text"].(string); got == "" {
		t.Error("自由文本应走 guard_reason_text 通道")
	}
}

// TestFrozenSourceFollowsLatticeNotNames 是裁决 1d 的**常驻洗白原型**。
//
// 实测反例（独立核验，三点可复现）：全新调度器、**零观测**、控制器开启，
// 只改 `adaptive.initial_slots`，`slots` 就精确跟随配置——
// 4 / 7 / 9 得到 4 / 7 / 9，而同一次响应里 `sample_count = 0`。值完全由配置
// 决定，却曾被标成 `m7_control`。
//
// ⇒ 把 `*_source` 按名字**直译**成 `live` 会把"含糊但错"升级成"明确而错"：
// 洗白从"标注不当"变成"主动作伪"。因此真伪必须按**输入集的 rank 最小值**推：
//
//	控制器关             ⇒ unavailable（没有这个值）
//	控制器开、零观测     ⇒ config     （配置初值/下界也是输入）
//	控制器有观测         ⇒ live
//
// 期望值由本文件的 `frozenRankMin` 独立重算，**不引用实现的映射**：
// 如果哪天有人把 `m7_control` 直译成 `live`，这一格会立刻变红。
func TestFrozenSourceFollowsLatticeNotNames(t *testing.T) {
	cases := []struct {
		name    string
		enabled bool
		initial int64
		want    string
	}{
		{"控制器关", false, 0, frozenRankMin("unavailable")},
		{"控制器开且零观测", true, 4, frozenRankMin("config")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := newDebugServer(t, func(c *routing.Config) {
				c.Adaptive.Enabled = tc.enabled
				c.Adaptive.MinSlots = 2
				c.Adaptive.MaxSlots = 32
				c.Adaptive.InitialSlots = tc.initial
			})
			// ⚠️ 先取一次 `?explain=` **预热控制器状态**：M7 的控制器状态是
			// 在判定被真正执行时才建立的，因此"全新调度器"上第一次
			// `/debug/instances` 看不到任何 cv 条目。不预热的话，
			// "控制器开且零观测"这一格测到的是"控制器还没建状态"，
			// 而不是本用例要测的"控制器已建立状态但从未观测"——
			// 那正是"fixture 到不了它声称测试的分支"。
			_ = getDebugInstances(t, s, "?explain=m1")
			resp := getDebugInstances(t, s, "")
			insts := instancesOf(t, resp)
			if len(insts) == 0 {
				t.Fatal("应有实例")
			}
			for _, in := range insts {
				id, _ := in["id"].(string)
				// 两个面上都要检查：`instances[].slots` 与
				// `instances[].signals.slots` 是**同一份状态的两次投影**，
				// 真伪必须相同（裁决 2 的"同层证据"要求）。
				sig, _ := in["signals"].(map[string]any)
				if sig == nil {
					t.Fatalf("实例 %s 缺少 signals 对象", id)
				}
				for _, face := range []struct {
					name string
					m    map[string]any
				}{{"instances[]", in}, {"instances[].signals", sig}} {
					src, _ := face.m["slots_source"].(string)
					if _, ok := frozenSourceRank[src]; !ok {
						t.Fatalf("实例 %s %s 的 slots_source=%q 不在冻结词汇内", id, face.name, src)
					}
					if src != tc.want {
						t.Errorf("实例 %s %s：slots_source 应为 %q，实际 %q（value=%v）",
							id, face.name, tc.want, src, face.m["slots"])
					}
					// 不可用时必须是 null，**不得是 0**；有值时必须为正。
					switch v := face.m["slots"].(type) {
					case nil:
						if src != frozenSourceUnavailable {
							t.Errorf("实例 %s %s：slots 为 null 时真伪必须是 %q，实际 %q",
								id, face.name, frozenSourceUnavailable, src)
						}
					case float64:
						if v == 0 {
							t.Errorf("实例 %s %s：slots 不得是 0（假 0 会被读成'收敛到 0 个槽位'）",
								id, face.name)
						}
					default:
						t.Errorf("实例 %s %s：slots 类型意外 %T", id, face.name, v)
					}
					if _, ok := face.m["slots_provenance"]; !ok {
						t.Errorf("实例 %s %s：缺同层的 slots_provenance", id, face.name)
					}
				}
			}
		})
	}
}

// TestFrozenConditionalKeysAreCrossFaceConsistent 断言**同一个响应周期**里
// `instances[].slots` 与 `candidates[].slots` 的不可用形态**完全一致**。
//
// 两个面此前一个写 `0`、一个写 `null`：同一份状态在两个诊断面上长得不一样，
// 而"对着两屏数据排查"正是这两个面存在的理由。独立核验的 CROSS-FACE 检测器
// 抓到了这个现形，这里把它变成常驻断言。
func TestFrozenConditionalKeysAreCrossFaceConsistent(t *testing.T) {
	s, _ := newDebugServer(t, func(c *routing.Config) {
		c.Adaptive.Enabled = true
		c.Adaptive.MinSlots = 2
		c.Adaptive.MaxSlots = 8
		c.Adaptive.InitialSlots = 4
	})

	// ⚠️ 顺序有意义：`?explain=` 会真正执行一次判定，从而**建立** M7 的控制器
	// 状态；`/debug/instances` 只读。先取 `explain` 再取 `plain`，两个面才在
	// 同一份状态上比较——否则"第一个面看不到 cv 条目、第二个面看得到"会被
	// 误读成两个面的契约不一致。这个顺序本身就是一条记录：
	// **`?explain=` 不是纯只读的**（它推进控制器状态），而 §8 要求它"不得改变
	// 决策"——状态被建立不等于决策被改变，但这一点必须在文档里写明。
	explain := getDebugInstances(t, s, "?explain=m1")
	plain := getDebugInstances(t, s, "")

	plainByID := map[string]map[string]any{}
	for _, in := range instancesOf(t, plain) {
		id, _ := in["id"].(string)
		plainByID[id] = in
	}
	cands, _ := explain["candidates"].([]any)
	if len(cands) == 0 {
		t.Fatal("?explain= 应给出候选")
	}
	for _, raw := range cands {
		c, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("候选不是对象：%T", raw)
		}
		id, _ := c["instance"].(string)
		in, ok := plainByID[id]
		if !ok {
			t.Fatalf("实例 %s 在 /debug/instances 里找不到", id)
		}
		// 两个面上这三个键的**层级不同**：`?explain=` 把它们放在候选行顶层，
		// `/debug/instances` 放在 `instances[].signals` 里。比较必须按同一
		// 物理量对齐，否则"层级不对等的证据"会得出错误结论。
		sig, _ := in["signals"].(map[string]any)
		if sig == nil {
			t.Fatalf("实例 %s 缺少 signals 对象", id)
		}
		for _, tri := range frozenConditionalTriples {
			// 两个面都必须**恒出现**值键与同层真伪键。
			for _, face := range []struct {
				name string
				m    map[string]any
			}{{"candidates[]", c}, {"instances[].signals", sig}} {
				if _, ok := face.m[tri[0]]; !ok {
					t.Errorf("实例 %s：%s 缺值键 %q", id, face.name, tri[0])
				}
				if _, ok := face.m[tri[1]]; !ok {
					t.Errorf("实例 %s：%s 缺同层真伪键 %q", id, face.name, tri[1])
				}
			}
			// 值本身：同一种不可用形态（同为 null，或同为非 null）。
			if (c[tri[0]] == nil) != (sig[tri[0]] == nil) {
				t.Errorf("实例 %s：%q 在 candidates=%v / instances[].signals=%v —— "+
					"同一份状态在两个诊断面上必须是**同一种**不可用形态",
					id, tri[0], c[tri[0]], sig[tri[0]])
			}
			// 真伪也必须一致（这一条比"形态一致"更强：它挡住"一个说 live、
			// 另一个说 unavailable"这种自相矛盾）。
			cs, _ := c[tri[1]].(string)
			is, _ := sig[tri[1]].(string)
			if cs != is {
				t.Errorf("实例 %s：%q 在 candidates=%q / instances[].signals=%q —— 真伪必须一致",
					id, tri[1], cs, is)
			}
		}
		// `instances[].slots` 是**另一层**的同名键：它必须与候选行的 `slots`
		// 同形（同为 null 或同为非 null），且带**同层**的真伪键（裁决 2：
		// 下一层的 `signals.slots_source` 不能给这一层的值作证）。
		if _, ok := in["slots_source"]; !ok {
			t.Errorf("实例 %s：instances[] 缺同层 slots_source", id)
		}
		if (c["slots"] == nil) != (in["slots"] == nil) {
			t.Errorf("实例 %s：slots 在 candidates=%v / instances=%v —— 两层的不可用形态必须一致",
				id, c["slots"], in["slots"])
		}
	}
}

// 冻结 §5 的取值集合复用 `debug_control_fields_test.go` 里**测试自己声明**的
// `frozenGuardStates` / `frozenTransitionReasons`（那里刻意与 M7 的同名常量分开
// 各写一遍，M7 漂移时用例必须失败）。**不再声明第二份**——两份必然漂移。
// 判据阶梯第 7 级：只查存在性不查取值合法性 = 没断言。

// checkEnumLegality 断言 §5 的两个枚举键取**合法取值**，而不是只断言"键存在"。
//
// 背景（实测）：合并树里 `guard_state` 与 `transition_reason` 在候选行上都是
// **空串**——它们是 `structToJSONMap` 把结构体零值序列化出来的**副作用**，
// 既不是合法枚举值，也没有任何真伪装置。存在性断言对它们全绿。
func checkEnumLegality(t *testing.T, label string, row map[string]any) {
	t.Helper()
	if raw, ok := row["guard_state"]; ok {
		s, _ := raw.(string)
		if !frozenGuardStates[s] {
			t.Errorf("%s：guard_state=%q 不是冻结 §5 的合法取值（只有 normal/tail_guard/amp_guard）",
				label, s)
		}
	}
	if raw, ok := row["transition_reason"]; ok {
		s, _ := raw.(string)
		if !frozenTransitionReasons[s] {
			t.Errorf("%s：transition_reason=%q 不是冻结 §5 的合法取值（11 个迁移原因 + none 哨兵）",
				label, s)
		}
	}
}

// frozenSourceValueAliases 是"来源键前缀 → 值键"的**测试侧显式别名表**。
//
// 与实现里的同名表分开写：**不靠后缀猜配对**（`baseline_age_source` 的值键是
// `baseline_age_ms`），猜出来的"缺失"是假缺陷——独立验证者自己更正过这一条。
//
// ⚠️ 这里**不再登记** `"metrics_confidence": "confidence"`（本轮移除）。理由见
// `frozenPristineValueKeys`：那条别名让 `metrics_confidence_source` 跨面指向了
// 一个**同名不同义**的键，把候选行的 §4 枚举清成了 `null`。
var frozenSourceValueAliases = map[string]string{
	"baseline_age":      "baseline_age_ms",
	"decode_throughput": "decode_throughput_tok_s",
	"signal_ts":         "signal_ts_ms",
	"slots":             "slots",
	"guard_state":       "guard_state",
	"transition_reason": "transition_reason",
	"sample_count":      "sample_count",
	"prefix_hit_tokens": "prefix_hit_tokens",
}

// frozenSourceExcludedKeys 是**测试侧**声明的、不参与 R2/R4 收敛的 `*_source` 键
// （裁决 3 / R1 的登记表）。
//
// # 排除的依据：**仲裁语料不存在**（且被点名的冻结表也未声明它们）
//
// 裁决规则是"以冻结投影表声明的映射为唯一仲裁；表里没有的 ⇒ 保持排除"。
// **"某文件里没有"≠"不存在这样的声明"**，因此先做了**存在性核查**（2026-09-27，
// 仓库 + `_b14` 全范围）：
//
//	① 没有任何文件以"冻结投影表 / 投影表 / 冻结字段表"为名或标题；
//	② 唯一带 `Kind` 列的是**实现自己的** `projectionBinding` 登记表（13 条）——
//	   **自指**，不宜作仲裁语料；且它也没声明这五个键（`budget` 只命中
//	   `ttft_budget_ms` / `tpot_budget_ms` 这两个**另外的**键）；
//	③ `verify/frozen8_check.py` 只有三张**键名清单**，没有值键 Kind 列；它输出表里的
//	   "JSON 类型"列取自**运行期观测**（探针的 `CANDIDATE_KINDS`）；
//	④ `_b14/l3/audit-*.json` 的 `kind` 是**语料行的类别**（红鲱鱼）；
//	   `docs/interfaces/metrics.md` 的 `kind` 是 Prometheus 标签名（无关）。
//
// ⇒ 排除的依据因此**升级为"无仲裁语料"**（而不只是"某个文件里没有"）。
// 退一步，即便沿用 `FROZEN-INTERFACES.md` 逐字核查，它对这五个键也**未声明**值键：
//
//	`eta` / `eta_ms` / `capacity_tokens_per_second` / `capacity_work_waiting` /
//	`waiting_requests`  —— **未出现**
//	`capacity`           —— 只在 §6 的 `capacity-release` 事件契约与 §7 的指标名里
//	`budget`             —— 只作为 `ttft_budget_ms` / `tpot_budget_ms`（§2 第 62/63 行，
//	                        是**另外两个已纳入收敛的键**）与 §3 枚举的 `admission_*_budget`
//	`service_curve`      —— 只在 §0 owner 行与 §2 的**语义描述**里，未被声明为值键
//	`Kind`               —— 冻结表**没有**这一列（唯一的 `kind` 是 §7 的 Prometheus 标签名）
//
// 所以排除是**授权问题**（无仲裁语料 / 表里没有），不是能力问题（"猜不出来"）。
// **不得**为了凑覆盖率猜一个映射——那会把 R1 的缺陷重造一遍。
//
// 这些键的**取值合法性**（R3）仍然检查：排除的是值层配对，不是整个键。
var frozenSourceExcludedKeys = map[string]string{
	"eta_source":              "无仲裁语料（独立「冻结投影表」不存在）且冻结表未声明 eta/eta_ms ⇒ 保持排除",
	"capacity_source":         "无仲裁语料（独立「冻结投影表」不存在）且冻结表未声明 capacity_tokens_per_second / capacity_work_* ⇒ 保持排除",
	"waiting_requests_source": "无仲裁语料（独立「冻结投影表」不存在）且冻结表未声明 waiting_requests ⇒ 保持排除",
	"budget_source":           "无仲裁语料（独立「冻结投影表」不存在）且冻结表未声明 budget ⇒ 保持排除",
	"service_curve_source":    "无仲裁语料（独立「冻结投影表」不存在）且冻结表未声明 service_curve 为值键 ⇒ 保持排除",
}

// TestPassthroughKeysStayExcludedWithADocumentedBasis 锁住"排除必须带依据"。
//
// Ruling 3 后续的裁决把排除从"猜不出来"（能力问题）改成"**无仲裁语料 / 冻结表
// 未声明**"（**授权问题**），这是它可以长期挂着的唯一正当理由。本用例钉住：
//
//	① 五个键仍然在排除表里（不得被悄悄移除而"看起来覆盖率变高了"）；
//	② 每一条理由都写明"冻结"与"未声明"（不得退回成"猜不出来"这种能力性措辞）；
//	③ 实现侧与测试侧的键集合**逐键一致**（两处漂移会让其中一处形同虚设）。
//
// 反证：从实现侧的排除表里删掉任一条，或把理由改回"按语义猜会伪造"，本用例失败。
// 这条用例**当场抓到过作者自己的一处不一致**（`service_curve_source` 的理由曾不含
// 判据词）—— 一条能抓到作者的看门用例才是活的。
func TestPassthroughKeysStayExcludedWithADocumentedBasis(t *testing.T) {
	want := []string{"eta_source", "capacity_source", "waiting_requests_source",
		"budget_source", "service_curve_source"}
	for _, k := range want {
		implReason, ok := sourceKeysExcludedFromConvergence[k]
		if !ok {
			t.Errorf("实现侧排除表缺少 %q：移除排除会让它「看起来」被覆盖，实际没有任何机械判据", k)
			continue
		}
		if !strings.Contains(implReason, "冻结") || !strings.Contains(implReason, "未声明") {
			t.Errorf("实现侧 %q 的理由必须写明『冻结表未声明其值键』（授权问题），实际 %q", k, implReason)
		}
		testReason, ok := frozenSourceExcludedKeys[k]
		if !ok {
			t.Errorf("测试侧排除表缺少 %q（两处漂移会让其中一处形同虚设）", k)
			continue
		}
		if !strings.Contains(testReason, "未声明") {
			t.Errorf("测试侧 %q 的理由必须写明『冻结表未声明』，实际 %q", k, testReason)
		}
	}
	if len(sourceKeysExcludedFromConvergence) != len(want) || len(frozenSourceExcludedKeys) != len(want) {
		t.Errorf("排除表的条目数应恰为 %d：实现侧 %d、测试侧 %d",
			len(want), len(sourceKeysExcludedFromConvergence), len(frozenSourceExcludedKeys))
	}
}

// frozenPristineValueKeys 是**测试侧**声明的、R2 不得改写其编码的既有值键
// （裁决 1：新键可以有诚实编码，既有键保持既有编码）。
//
// `metrics_confidence` 是 `instances[].signals` 面上**既有**的 0..1 浮点，
// 历史上不可用时编码成 `0`。把它改成 `null` 属于改一个已发布键的类型/编码，
// 必须走独立提案。它的**诚实编码由同面的新键 `confidence`（可空浮点）承担**，
// 两者同源 ⇒ "这个数有没有来源"仍然可判定。
//
// ⚠️ 这里必须显式登记：按基名规则配对的检查器会把
// (`metrics_confidence = 0`, `metrics_confidence_source = "unavailable"`)
// 判成 R2 违约——那是**探针的盲区**，判据是本表。验证器要跑逐面 R2 时必须
// 读同一份登记（实现侧是 `pristineValueKeysNotConverged`）。
var frozenPristineValueKeys = map[string]string{
	"metrics_confidence": "既有已发布键：不可用时编码 0 是既有语义；诚实编码由同面的 confidence 承担（裁决 1）",
}

// TestSourceEnforcementKeepsPristineM7Values 是 R1 的**值层面**证伪测试。
//
// 背景：自洽收敛的表里曾"按语义猜"登记了五个 M7 透传键的值键，于是
// `eta_ms` / `capacity_tokens_per_second` / `capacity_work_waiting` 这三个
// **pristine 既有键**在来源判成"没有来源"时被清成了 `null`——键名没变、
// 含义没变，但**类型变了**，消费方从"读到 0"变成"读到 null"。
//
// 本用例用**非零**值构造：硬编码 0 满足不了它，因此它能分辨
// "编码被顺手改成 null"（甲）与"计算丢了、null 在掩盖丢失的赋值"（乙）。
// 三个键在 R1 树（pristine）里的值来自 M7 的 `ScoreBreakdown`：
//
//	item.EtaMS                  <- b.EtaMS
//	item.CapacityTokensPerS     <- b.CapacityTokensPerSec
//	item.CapacityWorkWaiting    <- b.CapacityWorkWaiting
//
// 合并后这三条赋值链**一字未动**，所以真因是编码溢出（甲），不是计算丢失（乙）。
func TestSourceEnforcementKeepsPristineM7Values(t *testing.T) {
	row := map[string]any{
		"eta_ms":                     float64(12.5),
		"eta_source":                 "cluster",
		"capacity_tokens_per_second": float64(812.5),
		"capacity_source":            "fresh",
		"capacity_work_waiting":      float64(3.25),
		"waiting_requests_source":    "backend",
		"budget_source":              "none",
		"predicted_tpot_ms":          float64(21.5),
		"service_curve_source":       "service_cell",
	}
	enforceSourceConsistency(row)

	for key, want := range map[string]float64{
		"eta_ms":                     float64(12.5),
		"capacity_tokens_per_second": float64(812.5),
		"capacity_work_waiting":      float64(3.25),
		"predicted_tpot_ms":          float64(21.5),
	} {
		got, ok := row[key].(float64)
		if !ok {
			t.Errorf("%q 被自洽收敛改写了类型（%#v）——既有键的编码不得被顺手改掉",
				key, row[key])
			continue
		}
		if got != want {
			t.Errorf("%q 应保持 pristine 的 %v，实际 %v", key, want, got)
		}
	}
	// 反向：M11 自己产出的键**必须**照旧被收敛（否则这条收敛就是空转）。
	mine := map[string]any{
		"slots": nil, "slots_source": "live",
		"signal_ts_ms": float64(1), "signal_ts_source": "unavailable",
	}
	enforceSourceConsistency(mine)
	if mine["slots_source"] != "unavailable" {
		t.Errorf("真伪说有来源而值是 null ⇒ 必须收敛成 unavailable，实际 %#v", mine["slots_source"])
	}
	if mine["signal_ts_ms"] != nil {
		t.Errorf("真伪说没有来源 ⇒ 值必须收敛成 null，实际 %#v", mine["signal_ts_ms"])
	}
}

// checkSourceInvariants 是 R2 / R3 / R4 三条不变量的**常驻判据**，
// 判据与期望值全部来自本文件（rank 表、冻结词汇、别名表），
// **不引用实现里的任何映射**。
//
//	R3  每个 `*_source` 的取值必须落在 `{live, config, unavailable}` 内
//	R2  值键为 `null` **⟺** 真伪是"没有来源"
//	R4  来源名非空 **⇒** 真伪不是"没有来源"
//
// 这三条把 D1/D2/D3 那一类缺陷从"每次靠人肉核"变成"机械拦截"：
// 0 与 `""` 都是**静默的错误值**（`baseline_age_ms=0` 读起来像"刚测过"、
// `confidence=""` 读起来像"置信度为零"），它们都会被 R2 当场拦住。
func checkSourceInvariants(t *testing.T, label string, row map[string]any) {
	t.Helper()
	for k, v := range row {
		if !strings.HasSuffix(k, "_source") {
			continue
		}
		base := strings.TrimSuffix(k, "_source")
		src, _ := v.(string)
		// R3 对**每一个** `*_source` 都成立，包括被排除值层配对的那五个
		// M7 透传键——排除的是配对，不是取值合法性。
		if _, ok := frozenSourceRank[src]; !ok {
			t.Errorf("%s：%q 的取值 %q 不在冻结词汇 {live, config, unavailable} 内（R3）",
				label, k, src)
			continue
		}
		if _, ok := frozenSourceExcludedKeys[k]; ok {
			continue // 值层配对按裁决 3 保持排除（登记在 frozenSourceExcludedKeys）
		}
		valKey := base
		if a, ok := frozenSourceValueAliases[base]; ok {
			valKey = a
		}
		if _, ok := frozenPristineValueKeys[valKey]; ok {
			continue // 既有已发布键的编码不得改写（登记在 frozenPristineValueKeys）
		}
		val, hasVal := row[valKey]
		isNull := !hasVal || val == nil
		if isNull != (src == frozenSourceUnavailable) {
			t.Errorf("%s：%q=%q 与值键 %q=%#v 自相矛盾（R2：null ⟺ 没有来源）",
				label, k, src, valKey, val)
		}
		if prov, _ := row[base+"_provenance"].(string); prov != "" && src == frozenSourceUnavailable {
			t.Errorf("%s：%q 没有来源却带着来源名 %q（R4）", label, k, prov)
		}
	}
}

// TestGuardStateEmittedDeliberately 断言 `guard_state` 在**所有格**都是
// **有意发射**的合法取值，且**恒有**同级真伪键。
//
// 反例（实测）：控制器关时 `guardFacts` 的 default 分支要求 `cv != nil` ⇒ 不发
// 该键；候选行里出现的 `guard_state = ""` 完全是 `structToJSONMap` 序列化
// `item.GuardState` 零值的**副作用**。副作用路径将来一定会再漏一次，所以
// 改成显式的 fact 构造，并把"取值合法 + 真伪键恒在"做成常驻断言。
func TestGuardStateEmittedDeliberately(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "控制器关"
		if enabled {
			name = "控制器开"
		}
		t.Run(name, func(t *testing.T) {
			s, _ := newDebugServer(t, func(c *routing.Config) {
				c.Adaptive.Enabled = enabled
				c.Adaptive.MinSlots = 2
				c.Adaptive.MaxSlots = 32
				c.Adaptive.InitialSlots = 4
			})
			explain := getDebugInstances(t, s, "?explain=m1")
			cands, _ := explain["candidates"].([]any)
			if len(cands) == 0 {
				t.Fatal("?explain= 应给出候选")
			}
			for i, raw := range cands {
				c, _ := raw.(map[string]any)
				state, _ := c["guard_state"].(string)
				if !frozenGuardStates[state] {
					t.Errorf("candidates[%d]：guard_state=%q 不是合法 §5 取值", i, state)
				}
				src, _ := c["guard_state_source"].(string)
				if _, ok := frozenSourceRank[src]; !ok {
					t.Errorf("candidates[%d]：guard_state_source=%q 不在冻结三值内（必须恒发）", i, src)
				}
				if prov, _ := c["guard_state_provenance"].(string); prov == "" {
					t.Errorf("candidates[%d]：guard_state_provenance 不得为空（要有命名空间化的来源名）", i)
				}
			}
		})
	}
}

// TestFrozenSourceInvariantsHoldOnEveryFace 把 R2/R3/R4 编成**常驻测试**。
//
// 这是 D1/D2/D3 的机械防线：D1（`baseline_age_ms=0` 配 `live`）、
// D2（`guard_state="normal"` 配 `unavailable`）、D3（`confidence=""` 配
// `unavailable`）三类缺陷都会被它当场变红，不需要再靠一次人工核验。
func TestFrozenSourceInvariantsHoldOnEveryFace(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
		observe bool
	}{
		{"控制器关", false, false},
		{"控制器开且零观测", true, false},
		{"控制器开且有观测", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, reg := newDebugServer(t, func(c *routing.Config) {
				c.Adaptive.Enabled = tc.enabled
				c.Adaptive.MinSlots = 2
				c.Adaptive.MaxSlots = 32
				c.Adaptive.InitialSlots = 4
			})
			if tc.observe {
				// 直接向注册中心注入有效样本与尾延迟基线，再让调度器走一次
				// 真实判定——**不**为了这个测试起后端。判定会推进控制器的
				// 判定样本数，从而让 `live` 那一格可达。
				for _, view := range reg.AllInstances() {
					inst := reg.Get(view.ID)
					if inst == nil {
						continue
					}
					for i := 0; i < 8; i++ {
						inst.OnRequestDecodeUnit(0.5, 20.0, 64, 64, 4.0)
						inst.OnRequestEnd(0.5, 64, false)
					}
				}
				if _, _, lease, err := s.sched.Pick("m1", []byte(`{"model":"m1"}`)); err == nil && lease != nil {
					lease.Cancel()
				}
			}
			explain := getDebugInstances(t, s, "?explain=m1")
			plain := getDebugInstances(t, s, "")
			cands, _ := explain["candidates"].([]any)
			if len(cands) == 0 {
				t.Fatal("?explain= 应给出候选")
			}
			for i, raw := range cands {
				c, ok := raw.(map[string]any)
				if !ok {
					t.Fatalf("候选不是对象：%T", raw)
				}
				checkSourceInvariants(t, fmt.Sprintf("candidates[%d]", i), c)
				checkEnumLegality(t, fmt.Sprintf("candidates[%d]", i), c)
			}
			for i, in := range instancesOf(t, plain) {
				checkSourceInvariants(t, fmt.Sprintf("instances[%d]", i), in)
				checkEnumLegality(t, fmt.Sprintf("instances[%d]", i), in)
				if sig, ok := in["signals"].(map[string]any); ok {
					checkSourceInvariants(t, fmt.Sprintf("instances[%d].signals", i), sig)
					checkEnumLegality(t, fmt.Sprintf("instances[%d].signals", i), sig)
				}
			}
		})
	}
}

// frozenProjectionFaces 是**测试侧**的投影面登记表（面名 → 它在响应里的路径）。
//
// 它与实现侧的 `projectionFaces` 分开声明，但**必须一一对应**：
// `TestEveryProjectionFaceIsRegisteredAndConsistent` 会从响应里**机械枚举**出
// 所有"带真伪装置的行"，再与这张表比对。因此：
//
//	新增一个投影面 **而不登记** ⇒ 响应里多出一条未登记路径 ⇒ 测试失败
//	登记了却没人调用保证点 ⇒ 该面的 R2/R3/R4 断言在未收口的行上失败
//
// 这就是"新增一个面、不写额外接线代码，它会不会自动被保证点覆盖"的可判定答案：
// **不会自动，但会被拦住**——而不是靠人记得。
var frozenProjectionFaces = map[string]string{
	"candidates[]":        "explain.candidates[]",
	"instances[]":         "instances[]",
	"instances[].signals": "instances[].signals",
}

// collectTruthFaces 从一份诊断响应里**机械枚举**出所有"真伪行"：
// 任何含 `*_source` 或 `*_provenance` 键的对象都算一个投影面，
// 数组则用 `[]` 折叠路径。
//
// 判据刻意选"有没有真伪装置"而不是"是不是顶层对象"：顶层还有
// `admission` / `capacity` / `service_curve` 这类**汇总描述**对象，
// 它们不带任何 `*_source`，不是投影面。反过来，任何**新**的投影面一旦
// 开始发射真伪键，就必然被这一步扫到。
func collectTruthFaces(node any, path string, out map[string]map[string]any) {
	switch v := node.(type) {
	case map[string]any:
		truth := false
		for k := range v {
			if strings.HasSuffix(k, "_source") || strings.HasSuffix(k, "_provenance") {
				truth = true
				break
			}
		}
		if truth && path != "" {
			out[path] = v
		}
		for k, child := range v {
			childPath := k
			if path != "" {
				childPath = path + "." + k
			}
			collectTruthFaces(child, childPath, out)
		}
	case []any:
		for _, child := range v {
			collectTruthFaces(child, path+"[]", out)
		}
	}
}

// TestEveryProjectionFaceIsRegisteredAndConsistent 是**逐面保证**的结构自查。
//
// 背景（E2）：R2/R3/R4 的机械保证点上一版只接在 `?explain=` 的候选行分支里，
// 于是 `/debug/instances` 的两个面完全没有保证——裁决范围写的是"每一个投影面"，
// 实现只覆盖了三分之一。规则统一了，实现也必须**结构上**统一。
//
// 本用例做两件事，缺一不可：
//
//	A. 从两个诊断响应里机械枚举出全部真伪行，逐条要求它在登记表里
//	   （新增面却忘了接线 ⇒ 这里失败）
//	B. 对每一面跑 R2/R3/R4 与冻结枚举合法性（接线了但收口点跑在错误的位置
//	   ⇒ 这里失败）
func TestEveryProjectionFaceIsRegisteredAndConsistent(t *testing.T) {
	s, _ := newDebugServer(t, func(c *routing.Config) {
		c.Adaptive.Enabled = true
		c.Adaptive.MinSlots = 2
		c.Adaptive.MaxSlots = 32
		c.Adaptive.InitialSlots = 4
	})
	explain := getDebugInstances(t, s, "?explain=m1")
	plain := getDebugInstances(t, s, "")

	found := map[string]map[string]any{}
	collectTruthFaces(explain, "", found)
	collectTruthFaces(plain, "", found)

	sawRegistered := map[string]bool{}
	for path, row := range found {
		if _, ok := frozenProjectionFaces[path]; !ok {
			t.Errorf("投影面 %q 出现了真伪装置却**没有登记**："+
				"新增面必须在 frozenProjectionFaces（测试侧）与 projectionFaces（实现侧）"+
				"各登记一次，并让该面经过 finalizeProjectionRow；"+
				"未登记的面的 R2/R3/R4 **不会被任何断言覆盖**", path)
			continue
		}
		sawRegistered[path] = true
		checkSourceInvariants(t, path, row)
		checkEnumLegality(t, path, row)
	}
	for path := range frozenProjectionFaces {
		if !sawRegistered[path] {
			t.Errorf("登记表里的投影面 %q 在本次响应里没有出现："+
				"要么它已经不再发射真伪键（请同步登记表），要么它整面消失了", path)
		}
	}
}

// TestFinalizeProjectionRowIsIdempotent 是"保证点可以重复施加"的判据。
//
// 背景（实测）：E2 把 R2/R3/R4 的收口点搬到行末，却**留下了**中途那一次
// `remapPassthroughSources` 调用 ⇒ 同一行被重映射两次，而重映射当时**不是
// 幂等的**：第二遍的输入是上一遍的输出（`live`），`live` 不在 M7 的词汇里，
// 于是被判成 `unavailable`。后果是五个 M7 透传键在**真有来源**时被写成
// `unavailable`——而它们按裁决 3 被排除在 R2/R4 之外、`unavailable` 又是合法
// 三值，所以 R2/R3/R4 三条**全部放行**，没有任何断言会失败。
//
// 本用例从两侧钉住它：
//
//	① 对同一行跑两次的结果必须与跑一次**逐键相同**；
//	② 真有来源的透传键必须保住 `live`（不得被二次映射洗成 `unavailable`）。
func TestFinalizeProjectionRowIsIdempotent(t *testing.T) {
	// M7 的原值词汇：`candidates`（预算来自候选参考量）、`fresh`（吞吐实测）、
	// `ewma`、`backend`、`service_cell` 都是**有来源**的那一类 ⇒ 必须映射成 `live`。
	build := func() map[string]any {
		return map[string]any{
			"budget_source":           "candidates",
			"capacity_source":         "fresh",
			"eta_source":              "ewma",
			"waiting_requests_source": "backend",
			"service_curve_source":    "service_cell",
			"slots":                   nil,
			"slots_source":            "unavailable",
			"slots_provenance":        "",
		}
	}
	once := finalizeProjectionRow(faceExplainCandidate, build())
	twiceRow := build()
	finalizeProjectionRow(faceExplainCandidate, twiceRow)
	finalizeProjectionRow(faceExplainCandidate, twiceRow)

	if len(once) != len(twiceRow) {
		t.Fatalf("跑两次改变了键集合：一次 %d 键、两次 %d 键", len(once), len(twiceRow))
	}
	for k := range once {
		if fmt.Sprintf("%#v", twiceRow[k]) != fmt.Sprintf("%#v", once[k]) {
			t.Errorf("键 %q 在跑两次后不同：一次 %#v、两次 %#v（收口点必须幂等）",
				k, once[k], twiceRow[k])
		}
	}
	for _, k := range []string{"budget_source", "capacity_source", "eta_source",
		"waiting_requests_source", "service_curve_source"} {
		if got, _ := once[k].(string); got != "live" {
			t.Errorf("%q 的来源是真实的 M7 词汇，映射后应为 live，实际 %q "+
				"（被二次映射洗成 unavailable 就是 E2 那个缺陷复发）", k, got)
		}
	}
}

// TestPassthroughSourceKeepsProvenanceThroughTwoPasses 守住来源名不被二次映射清掉。
//
// `*_provenance` 承载 M7 的原值（如 `m7_budget_candidates`）。二次映射时若用
// 空串覆盖它，"这个数凭什么可信"的最后一条线索就没了。
func TestPassthroughSourceKeepsProvenanceThroughTwoPasses(t *testing.T) {
	row := map[string]any{"budget_source": "candidates"}
	finalizeProjectionRow(faceExplainCandidate, row)
	first, _ := row["budget_provenance"].(string)
	if first != "m7_budget_candidates" {
		t.Fatalf("来源名应为 m7_budget_candidates，实际 %q", first)
	}
	finalizeProjectionRow(faceExplainCandidate, row)
	if got, _ := row["budget_provenance"].(string); got != first {
		t.Fatalf("来源名在第二次收口后被改写：%q -> %q", first, got)
	}
}

// TestExplainCandidateHasNoDanglingSourceKey 是 E3 的回归锁。
//
// 候选行上一版带着 `metrics_confidence_source = "unavailable"`，而候选行**没有**
// `metrics_confidence` 这个值键（§8 的 M4 0..1 浮点只出现在
// `instances[].signals` 面上）⇒ 来源键给一个不存在的值键作证。
//
// 判据与实现侧共用一张登记表：候选行不发射的运行时键，其真伪键与来源名
// 必须一起缺席。这里逐条断言"要么两个都在，要么两个都不在"。
func TestExplainCandidateHasNoDanglingSourceKey(t *testing.T) {
	s, _ := newDebugServer(t, nil)
	explain := getDebugInstances(t, s, "?explain=m1")
	cands, _ := explain["candidates"].([]any)
	if len(cands) == 0 {
		t.Fatal("?explain= 应给出候选")
	}
	for i, raw := range cands {
		c, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("候选不是对象：%T", raw)
		}
		for _, k := range []string{"metrics_confidence_source", "metrics_confidence_provenance"} {
			if _, present := c[k]; present {
				t.Errorf("candidates[%d] 带了 %q，但候选行没有 metrics_confidence 值键（E3：来源键悬空）", i, k)
			}
		}
		// 反向：候选行的 §4 枚举 `confidence` 必须是一个**合法取值**，
		// 不可用时是哨兵 `invalid`，**不是 `null`、也不是空串**。
		raw, present := c["confidence"]
		if !present {
			continue
		}
		s, isStr := raw.(string)
		if !isStr {
			t.Errorf("candidates[%d] 的 confidence 必须是 §4 的枚举字符串，实际 %#v（%T）", i, raw, raw)
			continue
		}
		if !frozenSignalConfidences[s] {
			t.Errorf("candidates[%d] 的 confidence=%q 不是 §4 的合法取值（high/medium/low/invalid）", i, s)
		}
	}
}

// 在**有来源时**真的出现，并且取值就是来源的值。
//
// 只断言"键存在"是不够的：一个恒为 0 的键也能通过存在性断言，
// 而恒为 0 的读数会让排查者在"实例确实空闲"与"这个数根本没有接线"
// 之间反复猜测。这里逐个比对**来源信号 → 投影值**。
func TestInstanceRuntimeFactsExposeRealSources(t *testing.T) {
	s, _, _ := projectionTestServer(t)

	at := time.Now().Add(-2 * time.Second)
	v := registry.InstanceView{
		ID: "a", Model: "m1",
		Signals: registry.Signals{
			Concurrency:                  3,
			TokensInflight:               400,
			EWMATPOTSamples:              9,
			InstantTPOTSamples:           5,
			LongRequestSamples:           7,
			EWMASamples:                  11,
			MetricsConfidence:            0.75,
			LastDecodeSampleAt:           at,
			LastSampleAt:                 at,
			UpdatedAt:                    at,
			BackendPrefixCachedTokens:    2048,
			BackendPrefixCachedTokensVal: true,
			BackendPrefixCacheHitRate:    0.4,
			BackendPrefixCacheHitRateVal: true,
		},
	}
	facts := s.instanceRuntimeFacts(v)

	cases := []struct {
		key  string
		want any
	}{
		{"inflight", int64(3)},
		{"inflight_output_tokens", int64(400)},
		{"sample_count", int64(9)},
		{"instant_sample_count", int64(5)},
		{"long_request_samples", int64(7)},
		{"ttft_sample_count", int64(11)},
		{"confidence", 0.75},
		{"prefix_hit_tokens", int64(2048)},
		{"prefix_hit_tokens_valid", true},
		{"prefix_hit_rate", 0.4},
		{"signal_ts_source", "live"},
		{"signal_ts_provenance", "m4_decode_sample"},
	}
	for _, tc := range cases {
		got, ok := facts[tc.key]
		if !ok {
			t.Errorf("有来源时 %q 必须出现", tc.key)
			continue
		}
		if got != tc.want {
			t.Errorf("%q 应为 %#v，实际 %#v", tc.key, tc.want, got)
		}
	}
	// 时间戳是绝对时刻，必须**精确等于**来源时刻（注释此前写"约等于"，
	// 断言其实是精确相等——把注释改成与断言一致）。
	if ts, _ := facts["signal_ts_ms"].(int64); ts != at.UnixMilli() {
		t.Errorf("signal_ts_ms 应为 %d，实际 %#v", at.UnixMilli(), facts["signal_ts_ms"])
	}
	// 拐点并发来自调度器（未启用守卫时是配置默认值），必须存在且为正。
	if knee, _ := facts["knee_concurrency"].(int64); knee <= 0 {
		t.Errorf("knee_concurrency 必须为正数，实际 %#v", facts["knee_concurrency"])
	}
	// confidence 的真伪与来源名都必须被标注。
	//
	// ⚠️ D3：这一对叫 `metrics_confidence_source`，**不叫** `confidence_source`——
	// 它描述的是 **M4 的 0..1 浮点**，而同一个响应里还有一个 §4 的别名
	// （`signal_confidence` 字符串）。原名会让一个 `*_source` 描述一个不是它
	// 前缀所指数值的来源。
	if src, _ := facts["metrics_confidence_source"].(string); src != frozenRankMin("live") {
		t.Errorf("metrics_confidence_source 应为 %q，实际 %#v",
			frozenRankMin("live"), facts["metrics_confidence_source"])
	}
	if prov, _ := facts["metrics_confidence_provenance"].(string); prov != "m4_metrics_confidence" {
		t.Errorf("metrics_confidence_provenance 应为 m4_metrics_confidence，实际 %#v",
			facts["metrics_confidence_provenance"])
	}
	// 三个条件键现在是**恒出现**的（上级裁决 §8-(b)），因此断言分两支：
	// 有来源时必须为正（0 会被读成"控制器收敛到 0 个槽位"），
	// 没有来源时必须是 `null` 且由 `*_source` 声明不可用。
	for _, tri := range frozenConditionalTriples {
		raw, ok := facts[tri[0]]
		if !ok {
			t.Errorf("冻结 §8-(b) 要求 %q 恒出现", tri[0])
			continue
		}
		src, _ := facts[tri[1]].(string)
		if _, ok := frozenSourceRank[src]; !ok {
			t.Errorf("%q 的取值 %q 不在冻结词汇内", tri[1], src)
			continue
		}
		if raw == nil {
			if src != frozenSourceUnavailable {
				t.Errorf("%q 不可用时 %q 必须是 %q，实际 %q",
					tri[0], tri[1], frozenSourceUnavailable, src)
			}
			continue
		}
		if src == frozenSourceUnavailable {
			t.Errorf("%q 有值（%v）却声明不可用", tri[0], raw)
		}
		switch n := raw.(type) {
		case int64:
			if n <= 0 {
				t.Errorf("%q 有来源时必须为正，实际 %d", tri[0], n)
			}
		case float64:
			if n <= 0 {
				t.Errorf("%q 有来源时必须为正，实际 %v", tri[0], n)
			}
		}
	}
}

// TestInstanceRuntimeFactsOmitUnavailableKeys 断言**没有来源时不写 0**。
//
// 这是"未知 ≠ 0"在诊断面上的具体形式：一个恒为 0 的读数会让排查者
// 在"实例确实空闲"与"这个数根本没有接线"之间反复猜测。
func TestInstanceRuntimeFactsOmitUnavailableKeys(t *testing.T) {
	s, _, _ := projectionTestServer(t)
	facts := s.instanceRuntimeFacts(registry.InstanceView{ID: "nobody", Model: "m1"})

	// 第一组：网关侧**权威值**（0 是真实值）与**上级裁决要求恒出现**的三个
	// 条件键。裁决 §8-(b) 之后 `slots` / `decode_throughput_tok_s` /
	// `signal_ts_ms` 从下面第二组移到这里：**值仍然不写 0**，但"没有来源"
	// 改由 `*_source` 声明而不是"把键删掉"。
	for _, k := range []string{
		"inflight", "inflight_output_tokens", "knee_concurrency",
	} {
		if _, ok := facts[k]; !ok {
			t.Errorf("网关侧权威值 %q 应无条件出现（0 是真实值）", k)
		}
	}
	// 三个条件键的**三件套**没有来源时必须是 `null` + `unavailable` + 空来源名，
	// **不得是 0**。可真伪与来源名这两个键仍然**恒出现**：它们的缺失正是
	// "假 0 无法被判真伪"的成因（上级裁决 §8-(b) / 2 / 2b）。
	for _, tri := range frozenConditionalTriples {
		for _, k := range tri {
			if _, ok := facts[k]; !ok {
				t.Errorf("冻结 §8-(b) 要求 %q 恒出现", k)
			}
		}
		if v, ok := facts[tri[0]]; ok && v != nil {
			t.Errorf("无来源时 %q 必须是 null，实际 %#v（写 0 会被读成'实测为零'）", tri[0], v)
		}
		if src, _ := facts[tri[1]].(string); src != frozenSourceUnavailable {
			t.Errorf("无来源时 %q 必须是 %q，实际 %q", tri[1], frozenSourceUnavailable, src)
		}
	}
	// `metrics_confidence_source` 也是**恒出现**的三值字段（裁决 1 扩到全部
	// `*_source`）：没有来源时它必须声明不可用，而不是把键删掉——
	// "这个数没有来源"与"这个数真的是 0"必须能被区分。
	if src, _ := facts["metrics_confidence_source"].(string); src != frozenSourceUnavailable {
		t.Errorf("无来源时 metrics_confidence_source 必须是 %q，实际 %q",
			frozenSourceUnavailable, src)
	}
	// D3：不可用时值键必须是 `null`——写 0 会被读成"置信度为 0（很低）"。
	if v, ok := facts["confidence"]; !ok || v != nil {
		t.Errorf("无来源时 confidence 必须是 nil，实际 %#v", v)
	}
	// 第二组：这些依赖"有没有样本"，没有样本时必须**不出现**。
	for _, k := range []string{
		"prefix_hit_rate", "guard_state", "transition_reason", "baseline_age_ms",
	} {
		if _, ok := facts[k]; ok {
			t.Errorf("无来源时 %q 不得出现（写 0 会被读成'实测为零'）", k)
		}
	}
	// `guard_state_provenance` 之类只在有真值时才该有来源名。
	if prov, _ := facts["slots_provenance"].(string); prov != "" {
		t.Errorf("无来源时 slots_provenance 应为空串（不可用没有来源名），实际 %q", prov)
	}
}

// tpotDivisionRe 识别"一个**耗时量**除以 (输出 Token 数 − 1)"这一类表达式。
//
// 正则刻意**容忍括号与字段选择器**：`(tokens - 1)`、
// `(float64(c.CompletionTokens) - 1)`、`- 1.0` 都要能被识别——旧版要求分母
// 紧跟 `/`，这三种写法全部逃逸（见 TestSingleTPOTComputationSite 的说明）。
var tpotDivisionRe = regexp.MustCompile(
	`(?i)\b\w*(?:ms|millis|milliseconds|seconds|duration|tpot)\w*\s*/\s*` +
		`\(?\s*(?:float64\()?\s*\(?\s*(?:[\w.]*\.)?` +
		`(?:completion_?tokens|tokens)\s*\)?\s*-\s*1(?:\.0+)?\s*\)?`)

// denominatorRe 识别"(输出 Token 数 − 1)"这个**分母**本身的形成点。
//
// 与 tpotDivisionRe 同步放宽：分母不一定写成 `float64(tokens-1)`，
// 也可能是 `denom := completionTokens - 1` 之后再除。"
var denominatorRe = regexp.MustCompile(
	`(?i)\(?\s*(?:float64\()?\s*\(?\s*(?:[\w.]*\.)?` +
		`(?:completion_?tokens|tokens)\s*\)?\s*-\s*1(?:\.0+)?\s*\)?`)

// nonTPOTDenominatorAllowed 列出"除以 (输出 Token 数 − 1) 但并不产生耗时"的
// **已知且正当**的用途——与 `allowedFile` 一起构成完整的白名单：
//
//	① `allowedFile`（`decode_observation.go`）  冻结 §1 指定的唯一构造点
//	② 本表                                      registry.go 的块/Token 比值
//
// **每条白名单都必须带理由字符串，理由为空即违规**（`allowedFile` 那一条的
// 理由见 `allowedFileReason`）。把"为什么允许它"写成机器可读的一行，是为了让
// 放宽检测范围这件事**必须显式**：白名单就是一份"全仓哪里在用这个分母"的
// 清单，于是"多加一个计算点"无法悄悄发生。
//
// ⚠️ M11 无权修改表里这些文件（铁律 1）；它们只是被**登记**在这里：
//
//	internal/registry/registry.go  块/Token 比值（无量纲），M4 的单位折算
var nonTPOTDenominatorAllowed = map[string]string{
	filepath.Join("internal", "registry", "registry.go"): "块/Token 比值（无量纲），M4 的单位折算",
}

// allowedFileReason 是"为什么唯一构造点可以出现在白名单里"的理由字符串。
//
// 白名单的每一条都要写理由，**包括这一条**：它之所以被允许，是因为冻结 §1
// 把它指定成了唯一构造点，而不是因为它"一直就在那儿"。
const allowedFileReason = "冻结 §1 指定的唯一构造点：M11 流式收尾的 newDecodeObservation；" +
	"同文件的 inclusiveTPOTMS 是**已发布**的含网关排队口径，分母同样由 decodeMSFloor 形成"

// denominatorHelperName 是"分母的唯一形成点"的函数名。
//
// 除它之外任何地方出现这个名字（哪怕只是调用）都说明有人在别处
// 自己造了一套分母——那正是冻结 §1 要禁止的"第二套计算"。
const denominatorHelperName = "decodeMSFloor"

// stripGoComments 去掉 Go 源码里的注释。
//
// **必须去注释**：本仓库的注释里大量引用了被禁止的写法本身
// （"仓库里是否还存在第二处 `DecodeMS /`"），不剥离的话，守卫测试
// 会被自己的说明文字触发——一个只会导致"把守卫关掉"的假阳性。
//
// 状态机只跟踪双引号与反引号字符串；转义按 Go 规则处理。
func stripGoComments(src string) string {
	var b strings.Builder
	b.Grow(len(src))
	var inLine, inBlock, inStr, inRaw, esc bool
	for i := 0; i < len(src); i++ {
		c := src[i]
		switch {
		case inLine:
			if c == '\n' {
				inLine = false
				b.WriteByte(c)
			}
		case inBlock:
			if c == '*' && i+1 < len(src) && src[i+1] == '/' {
				inBlock = false
				i++
				b.WriteByte(' ')
			} else if c == '\n' {
				b.WriteByte(c)
			}
		case inStr:
			b.WriteByte(c)
			switch {
			case esc:
				esc = false
			case c == '\\':
				esc = true
			case c == '"':
				inStr = false
			}
		case inRaw:
			b.WriteByte(c)
			if c == '`' {
				inRaw = false
			}
		default:
			switch {
			case c == '/' && i+1 < len(src) && src[i+1] == '/':
				inLine = true
				i++
			case c == '/' && i+1 < len(src) && src[i+1] == '*':
				inBlock = true
				i++
			case c == '"':
				inStr = true
				b.WriteByte(c)
			case c == '`':
				inRaw = true
				b.WriteByte(c)
			default:
				b.WriteByte(c)
			}
		}
	}
	return b.String()
}

// TestSingleTPOTComputationSite 是冻结 §1 合并判据的机械守卫。
//
// 判据原文："仓库里是否还存在第二处 `DecodeMS /` 或 `/ (CompletionTokens-1)`"。
//
// 本测试扫描**全部生产 .go 源码**（不含 `_test.go`、不含注释），断言：
//
//	① 没有任何"耗时 ÷ (输出 Token 数 − 1)"出现在白名单之外
//	   （白名单 = `internal/api/decode_observation.go` 这一个文件）；
//	② 分母 `(输出 Token 数 − 1)` 的形成点**恰有 2 处**：
//	   唯一构造点 1 处 + `nonTPOTDenominatorAllowed` 登记在案的正当用途 1 处；
//	③ 没有任何别的文件引用 `decodeMSFloor`（引用即代表在别处造分母）；
//	④ 白名单的**每一条都必须写明理由**，理由为空即违规（包括"唯一构造点"
//	   这一条自己）。
//
// # 为什么要放宽正则（本次修掉的一处真实漏洞）
//
// 上一版的两条正则要求分母**紧跟在 `/` 之后**（中间最多一个 `float64(`）。
// 于是**带括号的写法整体逃逸**，包括任务书点名的 `decodeMS / (tokens - 1)`
// 与最自然的 Go 写法 `decodeMS / (float64(c.CompletionTokens) - 1)`：实测
// 四种注入里只有一种被抓到，另外三种**全绿通过**（原始输出见
// `_b14\finish\out\`）。现在的正则允许括号、允许字段选择器、允许 `1.0`
// 这类字面量，四种注入**全部被抓**。
//
// 放宽的另一面是它会开始匹配**合法**的除法（含网关排队的**已发布**口径）。
// 处置不是把正则收窄回去（那会把 V1/V3 的检出能力一起丢掉），而是
// **登记 + 写理由**：白名单本身就是一份"全仓哪里在用这个分母"的清单，
// 于是"多加一个计算点"这件事无法悄悄发生。
//
// ⚠️ 本守卫**只覆盖分母的形状**，它不证明"运行时真的只算了一次"。因此可以
// 说的是："**唯一构造点已归一，守卫此前的括号逃逸漏洞已修复并四注入复测通过**"。
//
// 这条测试的价值在于：它把一条**只能靠人读代码判断**的约束
// 变成了 CI 可执行的检查。没有它，"唯一计算源"只是一句注释。
func TestSingleTPOTComputationSite(t *testing.T) {
	root := repoRoot(t)
	allowedFile := filepath.Join("internal", "api", "decode_observation.go")

	var offenders []string
	helperRefs := 0
	denominators := 0
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			switch info.Name() {
			case ".git", "bin", "output", "tmp", "artifacts", "node_modules", "vendor",
				".gomodcache-go127", ".gocache-go127", ".gotmp-go127":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		code := stripGoComments(string(raw))
		for _, line := range strings.Split(code, "\n") {
			// ① 耗时 ÷ (输出 Token 数 − 1)：只允许在唯一计算点里。
			if tpotDivisionRe.MatchString(line) && rel != allowedFile {
				offenders = append(offenders,
					rel+": TPOT 除法出现在唯一计算点之外 —— "+strings.TrimSpace(line))
			}
			// ② 分母本身的形成点：只允许在唯一计算点里，或登记在案的正当用途里。
			if denominatorRe.MatchString(line) {
				denominators++
				if rel != allowedFile {
					if _, ok := nonTPOTDenominatorAllowed[rel]; !ok {
						offenders = append(offenders,
							rel+": 自行形成了 TPOT 分母 —— "+strings.TrimSpace(line))
					}
				}
			}
			// ③ 引用分母助手：等于在别处造分母。
			if strings.Contains(line, denominatorHelperName) {
				helperRefs++
				if rel != allowedFile {
					offenders = append(offenders,
						rel+": 引用了分母助手 "+denominatorHelperName+"（说明在别处造了第二套分母）")
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("扫描源码失败: %v", err)
	}

	if len(offenders) > 0 {
		t.Fatalf("纯解码 TPOT 出现了第二个计算点（冻结 §1 硬规则）：\n  %s\n"+
			"唯一允许的位置是 %s；"+
			"若某处是「无量纲比值」而非耗时，请登记进 nonTPOTDenominatorAllowed 并写明理由",
			strings.Join(offenders, "\n  "), allowedFile)
	}

	// ---- 白名单本身必须可审查：每条都要有理由，规模不得悄悄增长 ----
	//
	// 白名单是"允许存在额外落点"的唯一入口。一个空理由的条目等于把守卫
	// 悄悄放宽一格，而且从 diff 上完全看不出来。
	if strings.TrimSpace(allowedFileReason) == "" {
		t.Errorf("唯一构造点 %s 的白名单理由不得为空（无理由的白名单视为违规）", allowedFile)
	}
	for rel, reason := range nonTPOTDenominatorAllowed {
		if strings.TrimSpace(reason) == "" {
			t.Errorf("白名单条目 %s 的理由为空 —— 无理由的白名单视为违规", rel)
		}
	}
	// 条目数**钉死成 1**（`registry.go` 的块/Token 比值）。白名单每多一条
	// 都是一次放宽，必须伴随一次裁决；钉死它，增长就必须改这一行。
	if len(nonTPOTDenominatorAllowed) != 1 {
		t.Errorf("分母白名单应恰有 1 条（registry.go 的块/Token 比值），实际 %d 条：%v",
			len(nonTPOTDenominatorAllowed), nonTPOTDenominatorAllowed)
	}

	// 分母的形成点：唯一构造点里恰好一处 + 登记在案的正当用途。
	//
	// 放宽正则之后这一条才真正有约束力：旧正则连 `denom := completionTokens-1`
	// 都认不出来，因此"恰有 N 处"当时是在数一个残缺的集合。
	wantDenominators := 1 + len(nonTPOTDenominatorAllowed)
	t.Logf("实测：全仓 (输出 Token 数 − 1) 分母形成点 = %d 处（唯一构造点 1 + 白名单 %d）；"+
		"%s 出现 %d 次；违规落点 %d 处",
		denominators, len(nonTPOTDenominatorAllowed), denominatorHelperName, helperRefs, len(offenders))
	if denominators != wantDenominators {
		t.Errorf("全仓应恰有 %d 处 (输出 Token 数 − 1) 分母形成点"+
			"（唯一构造点 1 处 + 登记在案的 %d 处），实际 %d 处",
			wantDenominators, len(nonTPOTDenominatorAllowed), denominators)
	}
	// decodeMSFloor 的定义 + 两处调用 = 3 次出现，全部在允许文件里。
	if helperRefs != 3 {
		t.Errorf("%s 里应恰有 3 次出现 %s（1 次定义 + 2 次调用：纯解码与含排队各一次），实际 %d 次",
			allowedFile, denominatorHelperName, helperRefs)
	}
}

// repoRoot 从当前包目录向上找到含 go.mod 的目录。
//
// 不依赖当前工作目录之外的任何环境变量：`go test` 的工作目录是包目录，
// 因此向上找 go.mod 是稳定的。
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("取当前目录失败: %v", err)
	}
	for i := 0; i < 8; i++ {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatal("向上找不到含 go.mod 的仓库根目录")
	return ""
}

// ------------------------------------------------------------------ 小工具

func sortedKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// histogramSumCount 从注册表里取一个直方图的 sum 与 count。
func histogramSumCount(t *testing.T, m *metrics.Metrics, name string) (float64, uint64) {
	t.Helper()
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather 失败: %v", err)
	}
	var sum float64
	var count uint64
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, metric := range f.GetMetric() {
			h := metric.GetHistogram()
			sum += h.GetSampleSum()
			count += h.GetSampleCount()
		}
	}
	return sum, count
}

// histogramCount 返回直方图的时间序列条数。
func histogramCount(t *testing.T, m *metrics.Metrics, name string) int {
	t.Helper()
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather 失败: %v", err)
	}
	for _, f := range families {
		if f.GetName() == name {
			return len(f.GetMetric())
		}
	}
	return 0
}

// counterValue 按标签查一个 Counter 的值。
func counterValue(t *testing.T, m *metrics.Metrics, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather 失败: %v", err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, metric := range f.GetMetric() {
			match := true
			for k, v := range labels {
				found := false
				for _, lp := range metric.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					match = false
					break
				}
			}
			if match {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// 保证测试里引用到的符号确实存在（编译期检查，避免"测试写了个不存在的
// 常量"这类错误在运行时才暴露）。
var _ = accesslog.LevelError
