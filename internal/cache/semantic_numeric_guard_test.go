package cache

import (
	"math"
	"testing"
)

// 这一组测试把「非有限数不得穿过分数归一化」钉成可执行证据，而不是留在注释里。
//
// 背景（改动前的事实）：clamp01 是全包分数归一化的唯一出口——cosine 的
// 返回值、以及没有向量时对存储 DenseScore 的兜底，都经过它。但它对 NaN 是
// 穿透的：NaN 与 0、1 比较全为 false，两条 range 判断都不命中，于是把 NaN
// 原样返回，[0,1] 不变式被静默破坏。
//
// 连带后果有两处，都在本文件里各自有正对照断言：
//   - semanticRejectReason / semanticDecisionReason 用 `<` 比较，NaN 会跳过
//     low_score 分支，把「分数不是数」误报成「低间隔（知识库重复）」甚至
//     "accepted"；
//   - 候选排序用 `>` 比较器，NaN 使严格弱序不成立，排序结果失去意义。
//
// 说明：这里的判据是「非有限输入必须得到有限输出」，不是「得到某个具体
// 分数」。具体分数属于语义质量，本组测试不做也无法做那种主张。

func TestClamp01MapsNonFiniteToZero(t *testing.T) {
	cases := []struct {
		name string
		in   float64
		want float64
	}{
		{"NaN", math.NaN(), 0},
		{"正无穷", math.Inf(1), 0},
		{"负无穷", math.Inf(-1), 0},
		{"负值夹到 0", -0.25, 0},
		{"超过 1 夹到 1", 1.25, 1},
		{"零", 0, 0},
		{"一", 1, 1},
		{"区间内原样", 0.375, 0.375},
	}
	for _, tc := range cases {
		if got := clamp01(tc.in); got != tc.want {
			t.Errorf("%s: clamp01(%v) = %v，期望 %v", tc.name, tc.in, got, tc.want)
		}
	}
}

// clamp01 的输出必须永远有限且落在 [0,1]——这是下游所有阈值比较与排序的
// 前提；只要有一类输入能穿过去，那些比较就都失去意义。
func TestClamp01OutputIsAlwaysFiniteInUnitRange(t *testing.T) {
	values := []float64{
		math.NaN(), math.Inf(1), math.Inf(-1),
		-math.MaxFloat64, math.MaxFloat64,
		math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64,
		0, 1, -1, 0.5,
	}
	for _, v := range values {
		got := clamp01(v)
		if math.IsNaN(got) || math.IsInf(got, 0) {
			t.Fatalf("clamp01(%v) = %v：非有限数穿过了归一化", v, got)
		}
		if got < 0 || got > 1 {
			t.Fatalf("clamp01(%v) = %v：越出 [0,1]", v, got)
		}
	}
}

// cosine 的入口只挡了维度不匹配与零向量，本身不筛非有限数；因此它的出口
// clamp01 是唯一防线。这里逐类构造，断言出口仍然有限。
func TestCosineWithNonFiniteInputsStaysFinite(t *testing.T) {
	cases := []struct {
		name string
		a, b []float64
	}{
		{"查询含 NaN", []float64{math.NaN(), 1}, []float64{1, 1}},
		{"条目含 NaN", []float64{1, 1}, []float64{math.NaN(), 1}},
		{"查询含 +Inf", []float64{math.Inf(1), 1}, []float64{1, 1}},
		{"条目含 -Inf", []float64{1, 1}, []float64{math.Inf(-1), 1}},
		{"两侧全 NaN", []float64{math.NaN()}, []float64{math.NaN()}},
		{"Inf 乘零得 NaN", []float64{math.Inf(1), 0}, []float64{0, 1}},
		{"极大值相乘溢出", []float64{math.MaxFloat64, math.MaxFloat64}, []float64{math.MaxFloat64, math.MaxFloat64}},
	}
	for _, tc := range cases {
		got := cosine(tc.a, tc.b)
		if math.IsNaN(got) || math.IsInf(got, 0) {
			t.Errorf("%s: cosine() = %v：非有限数穿过了归一化", tc.name, got)
		}
		if got < 0 || got > 1 {
			t.Errorf("%s: cosine() = %v：越出 [0,1]", tc.name, got)
		}
	}
}

// 正对照：clamp01 加的非有限分支不能改变原有的正常语义。
func TestCosineExistingGuardsUnchanged(t *testing.T) {
	if got := cosine([]float64{0, 0}, []float64{1, 1}); got != 0 {
		t.Errorf("零向量: cosine() = %v，期望 0", got)
	}
	if got := cosine(nil, nil); got != 0 {
		t.Errorf("空向量: cosine() = %v，期望 0", got)
	}
	if got := cosine([]float64{1}, []float64{1, 2}); got != 0 {
		t.Errorf("维度不匹配: cosine() = %v，期望 0", got)
	}
	if got := cosine([]float64{1, 0}, []float64{1, 0}); got != 1 {
		t.Errorf("同向量: cosine() = %v，期望 1", got)
	}
	if got := cosine([]float64{1, 0}, []float64{0, 1}); got != 0 {
		t.Errorf("正交向量: cosine() = %v，期望 0", got)
	}
}

// 非有限分数必须归入 low_score，而不是 low_margin。
//
// 用 `<` 比较时 NaN 两侧皆假、整体为假，会跳过 low_score 落到 low_margin，
// 把「分数没算成数」误报成「两个答案一样相关（知识库重复）」——把排查引向
// 一个不存在的问题。末条是正对照，确保改动没有把正常的 low_margin 也吃掉。
func TestSemanticRejectReasonTreatsNonFiniteAsLowScore(t *testing.T) {
	score := SemanticScoreOptions{Threshold: 0.7}

	best := semanticCandidate{semantic: math.NaN(), rerank: 0.9}
	if got := semanticRejectReason(best, 0.5, score); got != semanticReasonLowScore {
		t.Errorf("semantic=NaN: reason=%v，期望 semanticReasonLowScore(%v)", got, semanticReasonLowScore)
	}

	best = semanticCandidate{semantic: 0.9, rerank: math.NaN()}
	if got := semanticRejectReason(best, 0.5, score); got != semanticReasonLowScore {
		t.Errorf("rerank=NaN: reason=%v，期望 semanticReasonLowScore(%v)", got, semanticReasonLowScore)
	}

	// 评分边界自身也拒绝无穷值，不依赖上游 clamp 或分数来源。
	best = semanticCandidate{semantic: math.Inf(1), rerank: .9}
	if got := semanticRejectReason(best, .5, score); got != semanticReasonLowScore {
		t.Fatalf("infinite semantic score accepted: %v", got)
	}

	// 正对照：两者都过阈值而间隔不足，仍必须是 low_margin。
	best = semanticCandidate{semantic: 0.9, rerank: 0.9}
	if got := semanticRejectReason(best, 0.01, score); got != semanticReasonLowMargin {
		t.Errorf("正对照: reason=%v，期望 semanticReasonLowMargin(%v)", got, semanticReasonLowMargin)
	}
}

// 同上，针对返回字符串的 semanticDecisionReason。
//
// 这一处的后果比整数版本更直接：NaN 会一路落到末尾返回 "accepted"，而调用
// 方的接受闸门（best.semantic >= Threshold）实际判的是不通过——跟踪数据与会
// 发生的实际决策互相矛盾。
func TestSemanticDecisionReasonTreatsNonFiniteAsLowScore(t *testing.T) {
	opts := SemanticScoreOptions{Threshold: 0.7, Margin: 0.1}

	best := semanticCandidate{semantic: math.NaN(), rerank: 0.9}
	if got := semanticDecisionReason(best, 0.5, opts, false); got != "low_score" {
		t.Errorf("semantic=NaN: got %q，期望 \"low_score\"", got)
	}

	best = semanticCandidate{semantic: 0.9, rerank: math.NaN()}
	if got := semanticDecisionReason(best, 0.5, opts, false); got != "low_score" {
		t.Errorf("rerank=NaN: got %q，期望 \"low_score\"", got)
	}

	best = semanticCandidate{semantic: math.NaN(), rerank: math.NaN()}
	if got := semanticDecisionReason(best, 0.5, opts, false); got != "low_score" {
		t.Errorf("两者皆 NaN: got %q，期望 \"low_score\"", got)
	}

	// target_mismatch 优先级最高，不受本改动影响。
	best = semanticCandidate{semantic: 0.9, rerank: 0.9}
	if got := semanticDecisionReason(best, 0.5, opts, true); got != "target_mismatch" {
		t.Errorf("targetMismatch 正对照: got %q，期望 \"target_mismatch\"", got)
	}
	// 正对照：都过阈值且间隔充足。
	if got := semanticDecisionReason(best, 0.5, opts, false); got != "accepted" {
		t.Errorf("accepted 正对照: got %q，期望 \"accepted\"", got)
	}
	// 正对照：都过阈值但间隔不足。
	if got := semanticDecisionReason(best, 0.01, opts, false); got != "low_margin" {
		t.Errorf("low_margin 正对照: got %q，期望 \"low_margin\"", got)
	}
}

// 本组改动引入的不变式，用穷举钉死：
//
//	原因函数判「低分」  ⟺  ¬(接受闸门)    其中闸门 = semantic >= T && rerank >= T
//
// 这正是改动的内容。改动前两个原因函数用的是 `<`，与闸门的 `>=` 不互补：
// NaN 使两边同时为假，于是闸门拒绝、原因却报 low_margin（整数版）或
// "accepted"（字符串版），跟踪数据与实际决策互相矛盾。
//
// 用 `<` 的旧实现跑这个测试会在 NaN 的坐标上失败，因此它是一条真正的
// 回归护栏，而不只是对新实现的复述。
func TestReasonFunctionsAgreeWithAcceptanceGate(t *testing.T) {
	score := SemanticScoreOptions{Threshold: 0.7}
	values := []float64{math.NaN(), math.Inf(1), math.Inf(-1), 0, 0.69, 0.7, 0.71, 1, 1.01}

	checked := 0
	for _, sem := range values {
		for _, rer := range values {
			best := semanticCandidate{semantic: sem, rerank: rer}
			gateAccepts := !math.IsNaN(sem) && !math.IsInf(sem, 0) && sem >= score.Threshold && sem <= 1 &&
				!math.IsNaN(rer) && !math.IsInf(rer, 0) && rer >= score.Threshold && rer <= 1

			if lowScore := semanticRejectReason(best, 0.5, score) == semanticReasonLowScore; lowScore != !gateAccepts {
				t.Errorf("semantic=%v rerank=%v: 闸门接受=%v 而 low_score=%v，两者不互补",
					sem, rer, gateAccepts, lowScore)
			}
			if got := semanticDecisionReason(best, 0.5, score, false); (got == "low_score") != !gateAccepts {
				t.Errorf("semantic=%v rerank=%v: 闸门接受=%v 而 decision=%q，两者不互补",
					sem, rer, gateAccepts, got)
			}
			checked++
		}
	}
	t.Logf("穷举组合 %d 组，原因函数与接受闸门全部互补", checked)
}
