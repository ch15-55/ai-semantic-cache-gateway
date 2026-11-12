package cache

import (
	"regexp"
	"strings"
	"testing"
)

func TestSemanticLexicalOwnershipAndCanonicalBindings(t *testing.T) {
	p := newSemanticLexicalTask("001.0件，1件")
	p.take(regexp.MustCompile(`(?P<stock>[0-9.]+)件`), "given.stock")
	if !p.complete("stock") || p.facts["stock"] != "1" || len(p.spans) != 2 || len(p.rest) != len("001.0件，1件") {
		t.Fatal("repeated exact numeric fact did not merge with stable owned spans")
	}
	p.request("area")
	p.request("area")
	if !p.complete("stock") {
		t.Fatal("same requested quantity was treated as a second task")
	}
	p.request("diagonal_squared")
	if p.complete("stock") {
		t.Fatal("different requested quantity disappeared")
	}
	for _, text := range []string{"1件，2件", "1件，仅工作日", "1件，红色颜料多少"} {
		q := newSemanticLexicalTask(text)
		q.take(regexp.MustCompile(`(?P<stock>[0-9.]+)件`), "given.stock")
		if q.complete("stock") {
			t.Fatal("conflicting fact or an unowned semantic token passed")
		}
	}
	q := newSemanticLexicalTask("1件")
	q.take(regexp.MustCompile(`(?P<stock>[0-9.]+)件`), "given.stock")
	q.take(regexp.MustCompile(` +`), "borrowed")
	if q.complete("stock") {
		t.Fatal("a later production borrowed an already-owned span")
	}
}

func lexicalAccountRenderer(quota, minimum string) string {
	return "满足规则时答“允许操作：账户未停用，额度 " + quota + " 满足不少于 " + minimum + " 的要求。”；已停用时答“拒绝操作：账户已停用。”；其余情况答“拒绝操作：账户未停用，但额度 " + quota + " 低于 " + minimum + " 的要求。”"
}

func TestSemanticLexicalLogicIndependentRoleClauses(t *testing.T) {
	account := lexicalAccountRenderer("79", "61")
	pairs := []struct{ name, source, query string }{
		{"account", "操作允许当且仅当账户未停用并且可用额度不少于61。当前账户未停用，可用额度79。请给出判断。" + account,
			"当前资料先给出：账户未停用，可用额度为79。本次操作获准的充要条件是账户未停用且额度达到至少61，请判定。" + account},
		{"set", "请求数量属于集合[7,13,29]当且仅当审核通过。此次请求数量为13，请判断。输出“通过：请求数量 13，允许集合为 [7, 13, 29]。”；若不通过，将开头写成“不通过”。",
			"本次待审核的请求量是13。全部准许取值为[7,13,29]，属于其中便通过，除此之外均不通过。请给出判断。输出“通过：请求数量 13，允许集合为 [7, 13, 29]。”；若不通过，将开头写成“不通过”。"},
		{"interval", "读数处于闭区间[11,37]时才允许，而且该区间内都允许。当前读数为23，是否允许？按“允许：读数 23，允许的闭区间为 [11, 37]。”或将开头换成“不允许”回复。",
			"请审核本次读数23。完整准入标准是数值不得低于11，也不得高于37；满足这两条便允许，否则不允许。按“允许：读数 23，允许的闭区间为 [11, 37]。”或将开头换成“不允许”回复。"},
		{"time", "任务在第0天23:41开始，连续进行57分钟后完成。求完成时刻，只按“完成时间为第 D 天 HH:MM（开始当天为第 0 天）。”回复。",
			"完成时刻待填写：任务连续运行57分钟，起点是第0天的23:41。请计算运行结束的天数和时刻，起始日期编号为第0天。只按“完成时间为第 D 天 HH:MM（开始当天为第 0 天）。”回复。"},
		{"tariff", "寄件运费规则是：不超过7千克收19元，超出部分每千克加3元。包裹重23千克，运费多少？只答“运费为 N 元。”",
			"包裹实际重23千克，请核算总费用：重量在7千克以内含端点时一律收19元，仅超过7千克的那部分另收每千克3元。只答“运费为 N 元。”"},
	}
	for _, pair := range pairs {
		t.Run(pair.name, func(t *testing.T) {
			a, _ := semanticTaskV5Proof(pair.source)
			b, _ := semanticTaskV5Proof(pair.query)
			if a == nil || b == nil || a.relation != b.relation {
				t.Fatalf("independent typed clauses differ: %#v / %#v", a, b)
			}
			x, y := taskViewEntry(t, pair.source), taskViewEntry(t, pair.query)
			if semanticSlotMismatch(x.Slots, y.Slots) != semanticSlotMatch || semanticTargetMismatch(x, y) || semanticTargetMismatch(y, x) {
				t.Fatal("query/reader/final target did not share the complete proof")
			}
			for _, extra := range []string{"仅在工作日适用。", "另需两个账户。", "请解释完整推导。"} {
				contract := semanticSplitTaskOutput(pair.query)
				changed := strings.Replace(pair.query, contract.Body, contract.Body+extra, 1)
				if bad, _ := semanticTaskV5Proof(changed); bad != nil {
					t.Fatal("unowned world/output condition was removed")
				}
			}
		})
	}
}

func TestSemanticLexicalLogicKeepsDirectionScopeAndNumericRoles(t *testing.T) {
	account := lexicalAccountRenderer("79", "61")
	for _, rule := range []string{
		"本次操作获准的必要条件是账户未停用且额度至少61。",
		"本次操作获准的充要条件是账户未停用或额度至少61。",
		"本次操作获准的充要条件是账户未停用且额度至少62。",
	} {
		if bad, _ := semanticTaskV5Proof(rule + "账户未停用，可用额度79。请判断。" + account); bad != nil {
			t.Fatal("necessary/disjunctive/conflicting rule borrowed the renderer's world facts")
		}
	}
	for _, text := range []string{
		"完成时刻是第0天23:41，任务连续运行57分钟。请计算完成时刻。只按“完成时间为第 D 天 HH:MM（开始当天为第 0 天）。”回复。",
		"完整准入标准是数值高于11，也不得高于37；满足这两条便允许，否则不允许。请审核本次读数23。按“允许：读数 23，允许的闭区间为 [11, 37]。”或将开头换成“不允许”回复。",
		"本次待审核的请求量是13。全部准许取值为[7,13,29]，属于其中便不通过，除此之外均通过。输出“通过：请求数量 13，允许集合为 [7, 13, 29]。”；若不通过，将开头写成“不通过”。",
	} {
		if bad, _ := semanticTaskV5Proof(text); bad != nil {
			t.Fatal("changed direction/polarity/endpoints were treated as the original task")
		}
	}
}

func TestSemanticLexicalInventoryTotalIsNotAnUnstatedGoal(t *testing.T) {
	for _, text := range []string{
		"现货为23件，总库存为91件，求补货数量。只答“需要补货 N 件。”",
		"现货为23件，总库存91件，求补货数量。只答“需要补货 N 件。”",
	} {
		if task, _ := semanticTaskV5Proof(text); task != nil {
			t.Fatal("a different actual stock measure supplied the absent desired target")
		}
	}
}

func TestSemanticLexicalOnlyDomainDoesNotSupplySufficiency(t *testing.T) {
	for _, text := range []string{
		"完整名单为[7,13,29]。仅名单内数量通过审核。请求数量为13。输出“通过：请求数量 13，允许集合为 [7, 13, 29]。”；若不通过，将开头写成“不通过”。",
		"仅[11,37]这一含两端的数值段可以获准。读数23，请判断。按“允许：读数 23，允许的闭区间为 [11, 37]。”或将开头换成“不允许”回复。",
	} {
		if task, _ := semanticTaskV5Proof(text); task != nil {
			t.Fatal("necessary domain acquired the absent sufficient direction from the renderer")
		}
	}
}

func TestSemanticLexicalGoalAndRequestedUnknownRemainRoleBound(t *testing.T) {
	stock := "现存商品23件，计划把库存补齐为91件。求计划所需新增的件数。只答“需要补货 N 件。”"
	if task, _ := semanticTaskV5Proof(stock); task == nil {
		t.Fatal("explicit desired stock was not bound")
	}
	ratio := "蓝色部分尚未量取，红色部分为29毫升。请按蓝色体积是红色7倍的要求，求蓝色用量。只答“需要蓝颜料 N 毫升。”"
	if task, _ := semanticTaskV5Proof(ratio); task == nil {
		t.Fatal("unmeasured requested role failed its complete deterministic ratio proof")
	}
	for _, bad := range []string{
		strings.Replace(ratio, "蓝色部分尚未量取", "红色部分尚未量取", 1),
		strings.Replace(ratio, "红色部分为29毫升", "红色部分为29毫升，另有绿色颜料", 1),
	} {
		if task, _ := semanticTaskV5Proof(bad); task != nil {
			t.Fatal("an inconsistent or extra unknown color was discarded")
		}
	}
}

func TestSemanticLexicalTariffConditionNeedsAConsequence(t *testing.T) {
	base := "包裹实际重23千克，请核算总费用：重量在7千克以内含端点时一律收19元，超出部分每千克加3元。只答“运费为 N 元。”"
	original, _ := semanticTaskV5Proof(base)
	if original == nil {
		t.Fatal("control failed")
	}
	contract := semanticSplitTaskOutput(base)
	for _, extra := range []string{"若更重。", "超过时。"} {
		bad := strings.Replace(base, contract.Body, contract.Body+extra, 1)
		if task, _ := semanticTaskV5Proof(bad); task != nil {
			t.Fatal("dangling condition was claimed without any consequence")
		}
	}
	complete := strings.Replace(base, "超出部分每千克加3元", "若更重，超出部分每千克加3元", 1)
	if task, _ := semanticTaskV5Proof(complete); task == nil || task.relation != original.relation {
		t.Fatal("the same complete piecewise rule lost its attached conditional head")
	}
}
