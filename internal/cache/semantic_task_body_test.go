package cache

import (
	"maas-smart-gateway/internal/cache/legacyguard"
	"reflect"
	"strings"
	"testing"
)

var semanticV5TaskPairs = []struct{ name, source, query string }{
	{"conversion", "把37厘米换成毫米。请只答：换算结果为 N 毫米。", "长度用厘米记录为37。若统一以毫米填写，这个数值是多少？回复格式固定为“换算结果为 N 毫米。”"},
	{"area", "一个矩形的长是17厘米、宽是9厘米，面积是多少？只输出“面积为 N 平方厘米。”", "已知一张矩形薄片的长度为17厘米，宽度为9厘米。这张薄片的面积有多大？答复沿用以下格式：面积为 N 平方厘米。"},
	{"perimeter", "矩形相邻的两边分别是17厘米、9厘米。沿它的边界绕一整圈有多长？答复沿用以下格式：周长为 N 厘米。", "请把矩形的四边总长算出来，已知长17厘米、宽9厘米；结果须为“周长为 N 厘米。”"},
	{"ratio", "调色规则规定蓝颜料体积是红颜料的7倍。红颜料用了29毫升，需要多少蓝颜料？只答“需要蓝颜料 N 毫升。”", "配方中蓝颜料用量除以红颜料用量等于7。红颜料量取29毫升后，要配多少毫升蓝颜料？答复沿用以下格式：需要蓝颜料 N 毫升。"},
	{"inventory", "仓库现有37件商品，补货后要达到89件，需要补进几件？只答“需要补货 N 件。”", "补货目标是让库存总量达到89件，而目前只有37件。还差多少件需要补上？答复沿用以下格式：需要补货 N 件。"},
	{"tariff", "寄件运费规则是：不超过7千克收19元，超出部分每千克加3元。包裹重23千克，运费多少？只答“运费为 N 元。”", "一件23千克的包裹按如下标准计费：基础费19元包含前7千克，超过这部分的重量另按3元/千克收费。求总运费，写成“运费为 N 元。”"},
	{"interval", "读数处于闭区间[11,37]时才允许，而且该区间内都允许。当前读数为23，是否允许？按“允许：读数 23，允许的闭区间为 [11, 37]。”或将开头换成“不允许”回复。", "从11到37的读数全部允许，边界也算；其他读数均不允许。请审核读数23。答复沿用以下格式：允许：读数 23，允许的闭区间为 [11, 37]。不允许时仅把开头的允许改为不允许。"},
	{"time", "任务在第0天23:41开始，连续进行57分钟后完成。求完成时刻，只按“完成时间为第 D 天 HH:MM（开始当天为第 0 天）。”回复。", "以开工那天作为第0天，开工钟点是23:41。持续57分钟的工作何时结束？答复沿用以下格式：完成时间为第 D 天 HH:MM（开始当天为第 0 天）。"},
	{"set", "请求数量属于集合[7,13,29]当且仅当审核通过。此次请求数量为13，请判断。输出“通过：请求数量 13，允许集合为 [7, 13, 29]。”；若不通过，将开头写成“不通过”。", "审核通过当且仅当请求的数量是[7,13,29]中的一个。请求数量为13，应判通过还是不通过？答复沿用以下格式：通过：请求数量 13，允许集合为 [7, 13, 29]。不通过时仅把开头的通过改为不通过。"},
}

func TestSemanticTaskASTDisabledSkipsAllV5Parsers(t *testing.T) {
	for _, pair := range semanticV5TaskPairs {
		t.Run(pair.name, func(t *testing.T) {
			for _, question := range []string{pair.source, pair.query} {
				if proof, recognized := legacyguard.Prove(question, false); proof == nil || !recognized {
					t.Fatalf("enabled parser failed for %q", question)
				}
				if proof, recognized := legacyguard.Prove(question, true); proof != nil || recognized {
					t.Fatalf("disabled proof recognized %q", question)
				}
				for _, input := range []string{question, legacyguard.SplitOutput(question).Body} {
					if got := legacyguard.Relation(input, true); got != "" {
						t.Fatalf("disabled relation parsed %q: %s", input, got)
					}
					entry := semanticEntry{Question: input, disableTaskAST: true}
					if got := semanticInitialSlots(entry)[string(slotTaskRelation)]; got != "" {
						t.Fatalf("disabled relation entered cache slots for %q: %s", input, got)
					}
				}
			}
		})
	}
}

func TestSemanticTaskV5IndependentClauseAndOutputProof(t *testing.T) {
	for _, pair := range semanticV5TaskPairs {
		t.Run(pair.name, func(t *testing.T) {
			a, ar := legacyguard.Prove(pair.source)
			b, br := legacyguard.Prove(pair.query)
			if !ar || !br || a == nil || b == nil {
				t.Fatalf("complete independent proof failed: source=%#v/%v query=%#v/%v", a, ar, b, br)
			}
			if a.Relation != b.Relation {
				t.Fatalf("role/renderer equivalence failed: %v / %v", a, b)
			}
			x, y := taskViewEntry(t, pair.source), taskViewEntry(t, pair.query)
			if semanticSlotMismatch(x.Slots, y.Slots) != semanticSlotMatch || semanticSlotMismatch(y.Slots, x.Slots) != semanticSlotMatch || semanticTargetMismatch(x, y) || semanticTargetMismatch(y, x) {
				t.Fatalf("pipeline disagreed with complete proof: %v / %v", x.Slots, y.Slots)
			}
			legacy := x
			legacy.Slots = extractSlots(semanticSafetyQuestion(x.Question))
			before := cloneStringMap(legacy.Slots)
			if got := semanticEntryQuestionFactSlots(legacy); !reflect.DeepEqual(got, x.Slots) || !reflect.DeepEqual(before, legacy.Slots) {
				t.Fatal("old reader failed to rederive independently or mutated payload slots")
			}
			idx := newSemanticIndex(DefaultStage1Options())
			x.ID = "only-profile"
			idx.load([]semanticEntry{x})
			if got := idx.plan(y); got.Verdict != stage1Candidates {
				t.Fatalf("complete equivalent did not reach stage1 candidates: %+v", got)
			}
		})
	}
}

func TestSemanticTaskV5UnknownConstraintsAndRelationsStayClosed(t *testing.T) {
	for _, pair := range semanticV5TaskPairs {
		for _, extra := range []string{"仅工作日适用。", "需要给出完整推导。", "但库存不得少于5。", "另有一个设备。"} {
			if got, _ := legacyguard.Prove(pair.query + extra); got != nil {
				t.Fatalf("%s: swallowed an output/world constraint", pair.name)
			}
			parts := legacyguard.SplitOutput(pair.query)
			prefix := strings.TrimSuffix(parts.Body, "。") + "。" + extra
			if got, _ := legacyguard.Prove(strings.Replace(pair.query, parts.Body, prefix, 1)); got != nil {
				t.Fatalf("%s: swallowed a body constraint", pair.name)
			}
		}
		x := taskViewEntry(t, pair.source)
		for _, mutation := range []string{strings.Replace(pair.source, "37", "38", 1), strings.Replace(pair.source, "需要补货 N 件", "结果为 N 毫米", 1)} {
			if mutation == pair.source {
				continue
			}
			y := taskViewEntry(t, mutation)
			if semanticSlotMismatch(x.Slots, y.Slots) == semanticSlotMatch && !semanticTargetMismatch(x, y) {
				t.Fatalf("%s: changed role/contract passed", pair.name)
			}
		}
		for _, context := range []semanticEntry{
			{Question: x.Question, Slots: x.Slots}, // context was not loaded/proved
			{Question: x.Question, Slots: x.Slots, Session: "private history", taskContextFree: true},
			{Question: x.Question, Slots: x.Slots, Evidence: "another condition", taskContextFree: true},
		} {
			if _, ok := semanticClosedTaskProjection(context); ok {
				t.Fatal("stored projected slots supplied missing context proof")
			}
			if got := semanticEntryQuestionFactSlots(context); got[string(slotTaskRelation)] != "?" {
				t.Fatal("reader inherited a context-free projection under unknown/nonempty context")
			}
		}
	}
}

func TestSemanticTaskV5IFFIsNotNecessaryOnly(t *testing.T) {
	renderer := "答复沿用以下格式：允许操作：账户未停用，额度 79 满足不少于 61 的要求。若已停用则为“拒绝操作：账户已停用。”；若未停用但额度不足则为“拒绝操作：账户未停用，但额度 79 低于 61 的要求。”"
	a := "操作允许当且仅当账户未停用并且可用额度不少于61。当前账户未停用，可用额度79。请给出判断。" + renderer
	b := "只有“没有停用”和“额度不少于61”同时满足才放行，同时满足就一定放行。这个账户状态为未停用，可用额度为79，应如何判定？" + renderer
	x, xr := legacyguard.Prove(a)
	y, yr := legacyguard.Prove(b)
	if !xr || !yr || x == nil || y == nil || x.Relation != y.Relation {
		t.Fatalf("independent IFF proof failed: %v / %v", x, y)
	}
	for _, body := range []string{
		"规则规定：账户未停用并且额度不少于61。当前账户未停用，可用额度79。请给出判断。",
		"只有账户未停用且额度不少于61才允许操作。当前账户未停用，可用额度79。请给出判断。",
		"账户未停用且额度不少于61即可操作。当前账户未停用，可用额度79。请给出判断。",
		"操作允许当且仅当账户未停用并且可用额度不少于62。当前账户未停用，可用额度79。请给出判断。",
	} {
		if bad, _ := legacyguard.Prove(body + renderer); bad != nil {
			t.Fatal("incomplete/conflicting rule was supplied by renderer")
		}
	}
}

func TestSemanticTaskV5SetRendererCanSpecifyDecisionButNotWorldFacts(t *testing.T) {
	body := "可通过审核的数量只有[7,13,29]这三个取值，其余数量均不通过。现申请13，"
	renderer := "答案格式为“通过：请求数量 13，允许集合为 [7, 13, 29]。”；若不通过，将开头写成“不通过”。"
	if task, _ := legacyguard.Prove(body + renderer); task == nil {
		t.Fatal("complete renderer failed to request the independently proved decision")
	}
	for _, input := range []string{
		strings.Replace(body, "，其余数量均不通过", "", 1) + renderer,
		strings.Replace(body, "现申请13，", "", 1) + renderer,
		body + "仅工作日适用。" + renderer,
		body + strings.Replace(renderer, "请求数量 13", "请求数量 14", 1),
		body + "答案格式为“通过：请求数量 13，允许集合为 [7, 13, 29]。”",
	} {
		if task, _ := legacyguard.Prove(input); task != nil {
			t.Fatal("renderer supplied an absent fact/closure or hid a constraint")
		}
	}
}

func TestSemanticTaskV5EveryColorMentionHasARole(t *testing.T) {
	for _, extra := range []string{"所需红色颜料。", "多少红色颜料？", "红色颜料多少？"} {
		query := semanticV5TaskPairs[3].query
		contract := legacyguard.SplitOutput(query)
		query = strings.Replace(query, contract.Body, contract.Body+extra, 1)
		if view, _ := legacyguard.Prove(query); view != nil {
			t.Fatal("unbound extra color/target fragment was treated as harmless prose")
		}
	}
}
