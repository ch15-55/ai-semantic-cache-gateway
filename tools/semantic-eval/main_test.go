package main

import (
	"os"
	"path/filepath"
	"testing"
)

// assessForTest 用默认门槛调用 assess：precision>=0.99、recall>=0.75、误命中=0、P95<=80ms、净收益>=1ms。
func assessForTest(got, base []result) report {
	return assess("dataset", "l3", "baseline", "all", nil, got, base, .99, .75, 0, 80, 1)
}

func TestAssessPassesLabeledColdComparison(t *testing.T) {
	got := []result{
		{ID: "seed", Phase: "seed", Status: 200, TotalMS: 40},
		{ID: "positive", Phase: "query", ExpectedL3Hit: true, Status: 200, Layer: "L3", SemanticQueryMS: 12, TotalMS: 15},
		{ID: "negative", Phase: "query", ExpectedL3Hit: false, Status: 200, SemanticQueryMS: 11, TotalMS: 42},
	}
	base := []result{
		{ID: "seed", Phase: "seed", Status: 200, TotalMS: 40},
		{ID: "positive", Phase: "query", Status: 200, TotalMS: 70},
		{ID: "negative", Phase: "query", Status: 200, TotalMS: 43},
	}
	r := assessForTest(got, base)
	if !r.Passed || r.Precision != 1 || r.FalseHitRate != 0 || r.QueryP95MS != 12 || r.NetBenefitMS != 56 {
		t.Fatalf("验收汇总错误: %+v", r)
	}
	if r.Recall != 1 || r.TruePositiveHits != 1 || r.FalseNegativeHits != 0 {
		t.Fatalf("召回统计错误: %+v", r)
	}
}

func TestAssessRejectsHardNegativeHit(t *testing.T) {
	got := []result{{ID: "negative", Phase: "query", ExpectedL3Hit: false, Status: 200, Layer: "L3", SemanticQueryMS: 10, TotalMS: 5}}
	base := []result{{ID: "negative", Phase: "query", Status: 200, TotalMS: 50}}
	r := assessForTest(got, base)
	if r.Passed || r.FalsePositiveHits != 1 || r.FalseHitRate != 1 {
		t.Fatalf("hard negative 错误命中必须拒绝验收: %+v", r)
	}
	if r.FPR != 1 {
		t.Fatalf("FPR 应按负样本数计算: %+v", r)
	}
}

// 零 L3 命中曾经会因为「没有命中所以误命中率为 0」而看起来没问题。
// 现在必须同时报出召回率不足，验收不得通过。
func TestAssessRejectsZeroRecall(t *testing.T) {
	got := []result{
		{ID: "positive", Phase: "query", ExpectedL3Hit: true, Status: 200, SemanticQueryMS: 9, TotalMS: 60},
		{ID: "negative", Phase: "query", ExpectedL3Hit: false, Status: 200, SemanticQueryMS: 9, TotalMS: 61},
	}
	base := []result{
		{ID: "positive", Phase: "query", Status: 200, TotalMS: 70},
		{ID: "negative", Phase: "query", Status: 200, TotalMS: 71},
	}
	r := assessForTest(got, base)
	if r.Passed {
		t.Fatalf("一条都没命中时不得通过验收: %+v", r)
	}
	if r.Recall != 0 || r.FalseNegativeHits != 1 {
		t.Fatalf("召回统计错误: %+v", r)
	}
	found := false
	for _, reason := range r.FailureReasons {
		if len(reason) > 0 && (contains(reason, "recall") || contains(reason, "没有 L3 命中")) {
			found = true
		}
	}
	if !found {
		t.Fatalf("失败原因里应说明召回不足: %+v", r.FailureReasons)
	}
}

// 数据集带 category / variant 标注时，报告必须给出分组统计。
func TestAssessGroupsByCategoryAndVariant(t *testing.T) {
	got := []result{
		{ID: "p", Phase: "query", ExpectedL3Hit: true, Status: 200, Layer: "L3", Category: "amount", Variant: "paraphrase", SemanticQueryMS: 5, TotalMS: 10},
		{ID: "n", Phase: "query", ExpectedL3Hit: false, Status: 200, Category: "amount", Variant: "hard_negative", SemanticQueryMS: 5, TotalMS: 30},
	}
	r := assessForTest(got, nil)
	amount, ok := r.ByCategory["amount"]
	if !ok {
		t.Fatalf("缺少 amount 分组: %+v", r.ByCategory)
	}
	if amount.Queries != 2 || amount.TruePositive != 1 || amount.TrueNegative != 1 || amount.Recall != 1 {
		t.Fatalf("amount 分组统计错误: %+v", amount)
	}
	hard, ok := r.ByVariant["hard_negative"]
	if !ok || hard.TrueNegative != 1 {
		t.Fatalf("hard_negative 分组统计错误: %+v", r.ByVariant)
	}
}

func TestFilterSplit(t *testing.T) {
	message := []map[string]any{{"role": "user", "content": "x"}}
	tagged := []sample{
		{ID: "seed-cal", Phase: "seed", Split: "calibration", Messages: message},
		{ID: "seed-tst", Phase: "seed", Split: "test", Messages: message},
		{ID: "q-tst", Phase: "query", Split: "test", ExpectedL3Hit: true, Messages: message},
	}
	got, err := filterSplit(tagged, "calibration")
	if err != nil {
		t.Fatalf("不应报错: %v", err)
	}
	if len(got) != 1 || got[0].ID != "seed-cal" {
		t.Fatalf("calibration 过滤结果错误: %+v", got)
	}
	got, err = filterSplit(tagged, "test")
	if err != nil || len(got) != 2 {
		t.Fatalf("test 过滤结果错误: %v %+v", err, got)
	}
	got, err = filterSplit(tagged, "all")
	if err != nil || len(got) != 3 {
		t.Fatalf("all 不应过滤: %v %+v", err, got)
	}

	legacy := []sample{{ID: "a", Phase: "query", Messages: message}}
	if _, err := filterSplit(legacy, "test"); err == nil {
		t.Fatal("没有 split 标注的数据集按 split 过滤时必须明确报错")
	}
	if got, err := filterSplit(legacy, "all"); err != nil || len(got) != 1 {
		t.Fatalf("legacy 数据集应支持 -split all: %v", err)
	}
}

func writeDataset(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dataset.jsonl")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadReadsExtendedFields(t *testing.T) {
	path := writeDataset(t, `{"id":"cal-a-seed","phase":"seed","expected_l3_hit":false,"intent_id":"a","pair_id":"a","category":"number","split":"calibration","variant":"seed","slot_key":"k","slots":{"k":"5"},"expected_answer_id":"ans-a","confusable_with":null,"mutation":null,"changed_slots":null,"messages":[{"role":"user","content":"q"}]}`+"\n")
	samples, err := load(path)
	if err != nil {
		t.Fatalf("解析失败: %v", err)
	}
	if len(samples) != 1 {
		t.Fatalf("行数错误: %d", len(samples))
	}
	s := samples[0]
	if s.IntentID != "a" || s.Category != "number" || s.Split != "calibration" || s.Variant != "seed" || s.ExpectedAnswerID != "ans-a" {
		t.Fatalf("扩展字段未解析: %+v", s)
	}
	if s.Slots["k"] != "5" {
		t.Fatalf("slots 未解析: %+v", s.Slots)
	}
}

// legacy 数据集只有四个字段，必须继续可读——这是既有契约，不得因为新增标注而破坏。
func TestLoadStillReadsLegacyFormat(t *testing.T) {
	path := writeDataset(t, `{"id":"seed-cache","phase":"seed","expected_l3_hit":false,"messages":[{"role":"system","content":"s"},{"role":"user","content":"q"}]}`+"\n")
	samples, err := load(path)
	if err != nil {
		t.Fatalf("legacy 格式解析失败: %v", err)
	}
	if len(samples) != 1 || samples[0].Variant != "" || samples[0].Split != "" {
		t.Fatalf("legacy 行不应带标注: %+v", samples[0])
	}
}

func TestLoadRejectsMalformedRows(t *testing.T) {
	for name, body := range map[string]string{
		"空行":          "\n",
		"非法 phase":    `{"id":"a","phase":"warmup","messages":[{"role":"user","content":"q"}]}` + "\n",
		"没有 messages": `{"id":"a","phase":"query","expected_l3_hit":true}` + "\n",
		"非法 JSON":     "not json\n",
	} {
		if _, err := load(writeDataset(t, body)); err == nil {
			t.Fatalf("%s 必须报错", name)
		}
	}
}

func contains(haystack, needle string) bool {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}
