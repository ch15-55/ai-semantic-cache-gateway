package cache

import (
	"encoding/json"
	"os"
	"testing"
)

func TestSemanticInlineRequestedUnitGuards(t *testing.T) {
	for _, tc := range []struct{ text, want string }{
		{"超时门限以秒登记，记录结果。", "s"},
		{"请按照毫秒输出响应时间。", "ms"},
		{"归档等待上限用毫秒填写。", "ms"},
		{"请采用千克计价。", "kg"},
		{"把跨度换算成厘米。", "cm"},
		{"将耗时折算为微秒。", "µs"},
		{"将容量记为MB返回。", "mb"},
		{"计量单位：基点，回复该指标。", "bp"},
		{"请求处理时长单位是秒，返回该字段。", "s"},
		{"Please report timing in milliseconds.", "ms"},
		{"Return the value as seconds.", "s"},
		{"Group entries by bytes.", "byte"},
		{"Measure using GB.", "gb"},
		{"Return elapsed time, unit=ms.", "ms"},
		{"请用日程管理系统确认。", ""},
		{"请按月份汇总归档。", ""},
		{"当前可以秒登记。", ""},
		{"Store it in messages or using ms_legacy.", ""},
		{"请核对时限多少秒？", "s"},
		{"延迟上限是多少，单位为毫秒。", "ms"},
		{"查询过去的记录并以小时为单位。", "h"},
	} {
		if got := semanticRequestedUnit(tc.text); got != tc.want {
			t.Errorf("%q requested unit = %q, want %q", tc.text, got, tc.want)
		}
	}
	seconds := extractSlots("延迟以秒登记。")
	milliseconds := extractSlots("延迟以毫秒登记。")
	if semanticSlotMismatch(seconds, milliseconds) != semanticSlotValueConflict ||
		semanticSlotMismatch(milliseconds, seconds) != semanticSlotValueConflict {
		t.Fatalf("requested unit mismatch must be a value conflict: %v vs %v", seconds, milliseconds)
	}
}

func TestSemanticExplicitPolarityGuards(t *testing.T) {
	for _, text := range []string{
		"是否允许自动复位？", "允不允许自动复位？", "允许不允许自动复位？",
		"计时器开启还是关闭？", "计时器关闭或启用？", "Enable or disable the timer?",
		"可不可以登记？", "该选项会被排除在结果之外吗？",
		"接口的停用时间是 2026 年 5 月 7 日吗？", "停用时间？", "关闭原因：维护。",
	} {
		if negationValue(text) != "false" {
			t.Errorf("neutral question marked negative: %q", text)
		}
	}
	for _, text := range []string{
		"禁止自动复位", "严禁自动复位", "禁用自动复位", "停用自动复位", "关闭自动复位", "拒绝自动复位",
		"拦截自动复位", "屏蔽自动复位", "排除自动复位", "取消自动复位", "不得自动复位", "不可自动复位",
		"forbid automatic reset", "prohibit automatic reset", "disable automatic reset", "deny automatic reset",
		"reject automatic reset", "block automatic reset", "是否不支持自动复位",
	} {
		if negationValue(text) != "true" {
			t.Errorf("negative predicate missed: %q", text)
		}
	}
	if semanticNegatedPredicateMismatch("接口的停用时间是 2026 年 5 月 7 日吗？", "接口在 2026 年 5 月 7 日下线，对吗？") ||
		!semanticClaimMismatch("启用日期为 2026 年 5 月 7 日。", "停用日期为 2026 年 5 月 7 日。") {
		t.Fatal("a named field was handled as a literal predicate or lost its polarity distinction")
	}
	if negationValue("thread blocker has a permit") != "false" {
		t.Fatal("English word stem was mistaken for a negator")
	}
	for _, pair := range [][2]string{
		{"监测站允许自动复位", "监测站禁止自动复位"},
		{"Enable the alarm", "Disable the alarm"},
		{"Allow downloads", "Prohibit downloads"},
	} {
		left, right := pair[0], pair[1]
		for range 2 {
			if !slotConflict(extractSlots(left), extractSlots(right)) || !semanticClaimMismatch(left, right) || !semanticNegatedPredicateMismatch(left, right) {
				t.Errorf("polarity conflict passed: %q vs %q", left, right)
			}
			left, right = right, left
		}
	}
	if semanticNegatedPredicateMismatch("请核对，设备禁止自动复位吗？", "烦请确认，设备禁止自动复位么？") {
		t.Fatal("same negative predicate with courtesy rewrite was rejected")
	}
}

func TestSemanticRequestedFieldGuards(t *testing.T) {
	const anchor = "查询项是仪器校准条件。"
	for _, candidate := range []string{"核对项为仪器交接步骤。", "请查询仪器校准信息。"} {
		if !semanticClaimMismatch(anchor, candidate) || !semanticClaimMismatch(candidate, anchor) {
			t.Errorf("different or missing target passed in a direction: %q", candidate)
		}
	}
	if semanticClaimMismatch(anchor, "麻烦核对，目标字段：仪器校准条件？") ||
		semanticClaimMismatch("Requested field: status.Code.", "Target attribute is status.code.") ||
		!semanticClaimMismatch("Query field: status.Code.", "Check field: status.state.") {
		t.Fatal("explicit target did not compare and canonicalize both grammars")
	}
	if semanticGuardSlots("查询项是什么？")[semanticQueryTargetClaim] != "" ||
		semanticGuardSlots("Which query field is what?")[semanticQueryTargetClaim] != "" {
		t.Fatal("an unspecified target was recorded as a value")
	}
}

func TestSemanticRequestedClaimsAcrossRankingPaths(t *testing.T) {
	for _, tc := range []struct {
		name, anchor, rewrite, different string
	}{
		{"unit", "请确认，压力监测的等待时长以秒登记。", "烦请核对，压力监测的等待时长用秒填写。", "压力监测的等待时长以毫秒登记。"},
		{"polarity", "请核对，安全模块允许自动复位。", "请核实，安全模块允许自动复位。", "安全模块禁止自动复位。"},
		{"negative rewrite", "请确认，设备禁止自动复位。", "烦请核对，设备禁止自动复位。", "设备禁止自动调温。"},
		{"attribute", "请确认，大门的查询项是放行步骤。", "请核对，大门的查询项为放行步骤。", "大门的查询项是交接条件。"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			temperature := .25
			opts := SemanticOptions{SingleTurnOnly: true, SkipTemporal: true, strictCompletion: true,
				MaxTemperature: &temperature, MinCosine: .85, FastAcceptCosine: .95, MinLengthRatio: .8, MaxLengthRatio: 1.25,
				DenseCandidates: 1, SparseCandidates: 1, FusedCandidates: 1,
				VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack"},
				Score: SemanticScoreOptions{Question: .35, Evidence: .35, Session: .15, Slots: .15,
					Threshold: .92, Margin: .08, minDense: .85}}
			makeEntry := func(question string) semanticEntry {
				return semanticEntry{ID: "candidate", Question: question, taskContextFree: true, Slots: extractSlots(question),
					ModelScope: "model", PromptScope: "prompt", DenseScore: .99, Value: []byte(engineeringAnswer)}
			}
			anchor := makeEntry(tc.anchor)
			for _, c := range []struct {
				text string
				hit  bool
			}{{tc.rewrite, true}, {tc.different, false}} {
				t.Run(c.text, func(t *testing.T) {
					q := makeEntry(c.text)
					targets := semanticTargetMemo{query: q}
					candidates, _ := hybridCandidates(q, nil, []semanticEntry{anchor}, opts)
					_, _, fast := semanticFastWinner(q, nil, candidates, []semanticEntry{anchor}, opts, targets.mismatch)
					rerank := false
					if len(candidates) > 0 {
						winner := candidates[0]
						winner.rerank, winner.logit = .99, 8
						rerank = semanticDecisionReason(winner, .99, opts.Score, targets.mismatch(winner.entry)) == "accepted"
					}
					if fast != c.hit || rerank != c.hit {
						t.Fatalf("fast=%v rerank=%v want=%v, candidates=%d targetMismatch=%v, slots %v/%v", fast, rerank, c.hit, len(candidates), targets.mismatch(anchor), q.Slots, anchor.Slots)
					}
				})
			}
		})
	}
}

func TestSemanticGuardArchivedWorkload(t *testing.T) {
	source := os.Getenv("ROUTECACHE_GUARD_WORKLOAD_SAMPLE")
	if source == "" {
		t.Skip("set ROUTECACHE_GUARD_WORKLOAD_SAMPLE to run the archived workload sample")
	}
	var fixtures []struct {
		Kind, ID, Anchor, Request string
	}
	content, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(content, &fixtures); err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]int)
	for _, fixture := range fixtures {
		counts[fixture.Kind]++
		q := semanticEntry{Question: fixture.Request, Slots: extractSlots(fixture.Request), taskContextFree: true}
		e := semanticEntry{Question: fixture.Anchor, Slots: extractSlots(fixture.Anchor), taskContextFree: true}
		slot := semanticSlotMismatch(q.Slots, e.Slots)
		predicate := semanticNegatedPredicateMismatch(q.Question, e.Question)
		target := semanticTargetMismatch(q, e)
		allowed := slot == semanticSlotMatch && !predicate && !target
		if allowed != (fixture.Kind == "semantic") {
			t.Errorf("%s/%s approved=%v, slot=%d predicate=%v target=%v query=%v anchor=%v", fixture.Kind, fixture.ID, allowed, slot, predicate, target, q.Slots, e.Slots)
		}
	}
	t.Logf("archived workload guard cases: %v", counts)
}
