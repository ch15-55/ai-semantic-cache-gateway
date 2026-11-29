package cache

import (
	"context"
	"maas-smart-gateway/internal/cache/legacyguard"
	"testing"
)

type semanticRelationTestPair struct{ name, source, paraphrase, opposite string }

var semanticIndependentRelationPairs = []semanticRelationTestPair{
	{"conversion", "请将 11 厘米折合为毫米。", "11 厘米等于多少毫米？", "请将 11 毫米折合为厘米。"},
	{"ratio", "配比规则：每 1 毫升甲液需要 4 毫升乙液。已有 15 毫升甲液，需多少乙液？", "甲液和乙液按体积比 1 比 4 混合，现有甲液 15 毫升，需要多少乙液？", "配比规则：每 1 毫升甲液需要 4 毫升乙液。已有 15 毫升乙液，需多少甲液？"},
	{"account", "准入规则要求账户未停用并且额度至少 12。实际账户未停用，可用额度 18，是否准许操作？", "只有账户没有停用且额度不低于 12 才允许操作。账户没有停用，额度为 18，是否允许？请说明判断依据。", "准入规则要求账户已停用并且额度至少 12。实际账户未停用，可用额度 18，是否准许操作？"},
	{"set", "许可的数量集合为 [4,7,9]，申请数量为 7 件，能否通过？", "只允许这些批量数量：9、4、7 件。请求 7 件能否通过？回答时列出允许集合。", "排除的数量集合为 [4,7,9]，申请数量为 7 件，能否通过？"},
	{"inventory", "现有库存 18 件，目标是 75 件，还需要补多少件？", "目标库存是 75 件，当前只有 18 件，还差多少件？", "现有库存 18 件，又到货 75 件，目前库存合计多少件？"},
	{"time", "开始时刻为第 2 天 09:15，持续 45 分钟，求完成时刻。", "任务在第 2 天 09:15 开始，持续 45 分钟，何时完成？请注明天数和时分。", "完成时刻为第 2 天 09:15，耗时 45 分钟，求开始时刻。"},
	{"rectangle_area", "已知矩形的长为 17 厘米，宽为 9 厘米；请计算其面积，以平方厘米为单位。", "一个宽 9 厘米、长 17 厘米的矩形，面积是多少平方厘米？", "长方形长 17 厘米、宽 9 厘米，求对角线长度的平方，单位用平方厘米。"},
	{"rectangle_perimeter", "矩形的长为 13 毫米，宽为 4 毫米；计算周长，以毫米为单位。", "已知矩形宽 4 毫米而长 13 毫米，周长应为多少毫米？", "长方形长 13 毫米、宽 4 毫米，求面积，单位用平方毫米。"},
	{"rectangle_diagonal_squared", "矩形的宽为 8 米，长为 19 米。请计算对角线的平方，以平方米为单位。", "长方形长 19 米、宽 8 米，求对角线平方，单位用平方米。", "长方形长 19 米、宽 8 米，求面积，单位用平方米。"},
}

func TestSemanticTaskRelationsBindRolesAndPreserveIndependentParaphrases(t *testing.T) {
	for _, pair := range semanticIndependentRelationPairs {
		t.Run(pair.name, func(t *testing.T) {
			first, equivalent, opposite := legacyguard.Relation(pair.source), legacyguard.Relation(pair.paraphrase), legacyguard.Relation(pair.opposite)
			if first == "" || first == "?" || equivalent != first {
				t.Fatalf("complete independent paraphrases did not preserve the relation: %q / %q", first, equivalent)
			}
			if opposite == "" || opposite == "?" || opposite == first {
				t.Fatalf("same-number changed relation was not independently bound: %q / %q", first, opposite)
			}
			if semanticSlotMismatch(extractSlots(pair.source), extractSlots(pair.opposite)) == semanticSlotMatch {
				t.Fatal("same numbers with changed roles/policy passed the hard gate")
			}
		})
	}
}

func TestSemanticTaskRelationsRejectAmbiguityWithoutMatchingQuestionMarks(t *testing.T) {
	for _, question := range []string{
		"把 11 厘米换算为毫米，再换算为米。",
		"把 1 1 厘米换算为毫米。",
		"把 11 英寸换算为厘米。",
		"请将 11 M 折合为毫米。",
		"甲液和乙液按体积比 1 比 4 混合，现有甲液 15 ML，需要多少乙液？",
		"甲液和乙液按体积比 1 比 4 混合，现有丙液 15 毫升，需要多少乙液？",
		"准入规则要求账户未停用或者额度至少 12。实际账户未停用，可用额度 18，是否准许操作？",
		"许可的数量集合为 [4,7,9]，申请数量为 7 件，能否通过？若缺货则拒绝。",
		"现有库存 18 件，还需要补多少件？",
		"完成时刻为第 2 天 24:15，耗时 45 分钟，求开始时刻。",
		"完成时刻为第 2 天 09:60，耗时 45 分钟，求开始时刻。",
		"完成时刻为第 2 天 09:15，耗时 45 分钟，求开始时刻并考虑夏令时。",
	} {
		if legacyguard.Relation(question) != "?" {
			t.Fatal("detected incomplete/ambiguous task was normalized")
		}
		slots := extractSlots(question)
		if semanticSlotMismatch(slots, slots) != semanticSlotMissing {
			t.Fatal("two ambiguous relation markers matched each other")
		}
	}
	for _, unrelated := range []string{"Go 的类型转换有哪些规则？", "向量集合的维度配置为多少？", "页面配色应该注意什么？", "库存模块有哪些补货策略？", "账户停用规则是什么？", "体积比的定义是什么？", "体积比 1 比 4 表示什么？"} {
		if legacyguard.Relation(unrelated) != "" {
			t.Fatal("task relation grammar changed unrelated knowledge questions")
		}
	}
}

func TestSemanticTimeRelationsPreserveBothArithmeticDirections(t *testing.T) {
	start := "任务在第 0 天 08:00 开始，持续 30 分钟，何时完成？请注明天数和时分。"
	finish := "任务在第 0 天 08:00 完成，总共持续 30 分钟，它何时开始？请注明天数和时分。"
	a, b := legacyguard.Relation(start), legacyguard.Relation(finish)
	if a == "" || a == "?" || b == "" || b == "?" || a == b {
		t.Fatal("the same clock/duration did not preserve start versus finish roles")
	}
	if semanticSlotMismatch(extractSlots(start), extractSlots(finish)) == semanticSlotMatch {
		t.Fatal("reverse time arithmetic passed the role gate")
	}
	hours := legacyguard.Relation("开始时刻为第 1 天 23:15，持续 1 小时，求完成时刻。")
	minutes := legacyguard.Relation("开始时刻为第 1 天 23:15，持续 60 分钟，求完成时刻。")
	if hours == "?" || hours == "" || hours != minutes {
		t.Fatal("an explicit hour and its equivalent minutes changed the relation")
	}
}

func TestSemanticTaskRelationStage1RejectsSameNumberWrongAnswers(t *testing.T) {
	service := newStage1CountingService(t)
	defer service.Close()
	for _, pair := range semanticIndependentRelationPairs {
		t.Run(pair.name, func(t *testing.T) {
			store := newStage1FakeStore()
			o := newStage1TestCache(t, service, store)
			entry := stage1Seed(t, o, pair.source, `{"answer":"source only"}`)
			// Historical serialized slots cannot supply or hide a relation. The
			// current entry question is authoritative for the first-stage index.
			delete(entry.Slots, string(slotTaskRelation))
			store.put(entry)
			o.semantic.index.load([]semanticEntry{entry})
			result := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", pair.opposite))
			if result.Hit || result.Failed || result.Stage1 == "" {
				t.Fatalf("wrong role/policy was not rejected locally: %+v", result)
			}
		})
	}
	if embed, rerank := service.calls(); embed != 0 || rerank != 0 {
		t.Fatal("known incompatible relations used model work instead of the local hard gate")
	}
}
