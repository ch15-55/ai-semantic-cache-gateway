package cache

// 「分阶段延迟的样本数」的单测。
//
// 为什么必须单独测这一条：`p95Of` 在样本环为空时返回 **0**，而 0ms 是一个
// 「看起来最好」的值。只看 `stage1_p95_us` / `embed_p95_ms` / … 的消费者
// 会把「这一段从来没有执行过」读成「这一段快到 0 ms」——这正是本项目里
// 最贵的一类缺陷（「没测到」被当成「通过」）。样本数就是 P95 的必要附注，
// 本文件把「附注与 P95 必须成对、且跳过路径的样本数必须是 0」锁死。

import (
	"context"
	"testing"
	"time"
)

// TestStageLatencyIsNeverMeasuredByAccident 逐条走「没有执行 L3」的路径，
// 断言这些路径**不产生任何分阶段延迟样本**，同时各自的计数器必须可见。
//
// 判据：样本数为 0 ⇒ 该阶段的 P95 无意义。任何把样本数为 0 的 P95 当成
// 实测值的读取方式都是错的，而这一点只能由「样本数」这个字段表达。
func TestStageLatencyIsNeverMeasuredByAccident(t *testing.T) {
	t.Run("第一阶段确定无候选", func(t *testing.T) {
		svc := newStage1CountingService(t)
		defer svc.Close()
		store := newStage1FakeStore()
		o := newStage1TestCache(t, svc, store)
		stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")

		if got := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "如何配置日志级别？")); got.Hit {
			t.Fatalf("不相关的问题不得命中: %+v", got)
		}
		stage := o.Stats().Semantic.Stage
		if stage.Stage1Samples == 0 {
			t.Fatal("第一阶段真的跑过，样本数必须大于 0")
		}
		if stage.EmbedSamples != 0 || stage.VectorSamples != 0 || stage.RerankSamples != 0 {
			t.Fatalf("第二阶段没跑，三个样本数必须为 0（否则 P95 会被读成实测值）: %+v", stage)
		}
	})

	t.Run("第二阶段被预算门跳过", func(t *testing.T) {
		svc := newStage1CountingService(t)
		defer svc.Close()
		store := newStage1FakeStore()
		o := newStage1TestCache(t, svc, store)
		o.semantic.opts.Tuning.MinStage2Budget = 20 * time.Millisecond
		stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")

		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		defer cancel()
		if got := o.LookupSemantic(ctx, stage1TestInput("tenant-a", "退款金额上限是 100 元吗？")); got.Hit {
			t.Fatalf("预算不足时必须回源: %+v", got)
		}
		stats := o.Stats()
		if stats.Semantic.Stage.EmbedSamples != 0 || stats.Semantic.Stage.VectorSamples != 0 ||
			stats.Semantic.Stage.RerankSamples != 0 {
			t.Fatalf("跳过时不得留下第二阶段延迟样本: %+v", stats.Semantic.Stage)
		}
		// 「跳过」与「判定为未命中」必须是两个不同的量：
		// 只有后者是结论，前者只是没测。
		if stats.Outcomes.NotExecuted != 1 {
			t.Fatalf("跳过必须记 l3_not_executed，实际 %+v", stats.Outcomes)
		}
		if stats.Outcomes.SearchMiss != 0 || stats.Outcomes.SemanticL3 != 0 {
			t.Fatalf("没有执行 L3 时不得记成 miss 或 hit，实际 %+v", stats.Outcomes)
		}
	})

	t.Run("精确层前置命中", func(t *testing.T) {
		svc := newStage1CountingService(t)
		defer svc.Close()
		store := newStage1FakeStore()
		o := newStage1TestCache(t, svc, store)

		in := stage1TestInput("tenant-a", "Explain route cache")
		keyIn := KeyInput{
			TenantID:           in.TenantID,
			Model:              in.Model,
			ModelRevision:      in.ModelRevision,
			NormalizedMessages: in.NormalizedMessages,
			Parameters:         in.Parameters,
			Extra:              in.Extra,
		}
		res, err := o.Lookup(keyIn, CheckInput{Temperature: &zeroTemp})
		if err != nil {
			t.Fatal(err)
		}
		if err := o.Store(res.Key, []byte("exact-answer"), "application/json", false); err != nil {
			t.Fatal(err)
		}
		if got := o.LookupSemantic(context.Background(), in); !got.Hit || !got.Promoted {
			t.Fatalf("精确层命中必须由 M8 自己拦下: %+v", got)
		}
		stage := o.Stats().Semantic.Stage
		if stage.Stage1Samples != 0 || stage.EmbedSamples != 0 || stage.VectorSamples != 0 || stage.RerankSamples != 0 {
			t.Fatalf("L3 一次都没跑，四个样本数必须全为 0: %+v", stage)
		}
	})
}

// TestStageLatencySamplesAccompanyRealStage2Run 是上一条的对照面：
// 当第二阶段**真的**跑完时，四个阶段的样本数必须都大于 0。
//
// 没有这条对照，「样本数恒为 0」也能让上一条测试通过——那就是另一种
// 「没测到被当成通过」。
func TestStageLatencySamplesAccompanyRealStage2Run(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	stage1Seed(t, o, "退款金额上限是 100 元吗？", "answer-100")

	got := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "退款金额上限是 100 元吗？"))
	if !got.Hit || got.Layer != "L3" {
		t.Fatalf("同一问题必须命中 L3: %+v", got)
	}
	stats := o.Stats()
	stage := stats.Semantic.Stage
	if stage.Stage1Samples == 0 || stage.EmbedSamples == 0 || stage.VectorSamples == 0 || stage.RerankSamples == 0 {
		t.Fatalf("四个阶段都真的跑过，样本数必须都大于 0: %+v", stage)
	}
	if stage.Stage2Runs != 1 {
		t.Fatalf("stage2_runs 必须为 1，实际 %d", stage.Stage2Runs)
	}
	// 命中路径的结局是语义命中，不是精确层命中，也不是合并。
	if stats.Outcomes.SemanticL3 != 1 || stats.Outcomes.SearchMiss != 0 || stats.Outcomes.NotExecuted != 0 {
		t.Fatalf("命中必须记 semantic_hit_l3 且不污染其它结局: %+v", stats.Outcomes)
	}
	// 语义命中的 TTFT / TPOT 归 M11 的 DecodeObservation 口径；M8 只报查询延迟，
	// 且该延迟必须与「分阶段延迟」分开可读（需求 5：query latency 单独统计）。
	if stats.Semantic.QueryP95MS < 0 {
		t.Fatal("查询延迟 P95 不得为负")
	}
}
