package main

import (
	"fmt"
	"math/rand"
)

// auditSemanticTrace 自查这份轨迹是否"问的是我们以为的问题"。
//
// 三项自查，任何一项不通过都会让结论失去意义，因此都打印出来：
//
//  1. **字节唯一性**：模板池是有限的。若池子不够大，模板会绕回来，
//     出现两条完全相同的请求——它们命中 L1/L2 精确缓存，于是"语义重复"
//     的结论里又混进了精确重复。旧版曾实测 1258 条重复请求里 1018 条同名。
//  2. **意图空间**：新请求的（主题, 任务）组合数有限，抽干之后会重复
//     同一个意图 —— 那时"新请求"不再新，误命中率会被自己造出来的
//     近似重复污染。
//  3. **改写档位覆盖**：三档改写各自的池子是否够用（每档的抽取次数不能
//     超过池子大小，否则同档内会出现完全相同的改写）。
//
// 只警告不报错：把判断交给使用者，同时给出达到"零重复"所需的最小参数，
// 避免靠猜。
func auditSemanticTrace(cfg Config, dataset []string, recs []TraceRecord) []TraceRecord {
	if len(recs) == 0 {
		return recs
	}

	// 0) 锚点语料自查（2026-09-26 新增）。
	//
	//    两项都直接决定结论能不能成立：
	//      a. 主题**两两不同**：`-dataset-size` 超过主题池时主题会绕回，
	//         两道"不同题"其实问的是同一件事——那正是被本轮修掉的旧语料缺陷，
	//         绕回等于把它重新引进来；
	//      b. 主题长度不越过 Mock 回答的 40-rune 区分窗口：越界意味着两条不同
	//         主题可能得到**逐字节相同**的答案，"每个锚点的答案确实不同"失效。
	anchorDup, anchorLong, firstLongSubject := 0, 0, ""
	seenSubject := map[string]int{}
	for i := range dataset {
		s := anchorSubject(i)
		if n, ok := seenSubject[s]; ok {
			anchorDup++
			if anchorDup == 1 {
				fmt.Printf("[trace] ⚠️ 锚点主题绕回：第 %d 题与第 %d 题都是「%s」，"+
					"建议 -dataset-size <= %d。\n", n, i, s, len(anchorSubjects))
			}
			continue
		}
		seenSubject[s] = i
		if anchorPromptSubjectUnsafe(i) {
			anchorLong++
			if firstLongSubject == "" {
				firstLongSubject = s
			}
		}
	}
	fmt.Printf("[trace] 锚点语料自查: 主题去重=%d/%d  超长主题=%d（上限 %d rune）",
		len(seenSubject), len(dataset), anchorLong, anchorSubjectMaxRunes)
	if anchorDup == 0 && anchorLong == 0 {
		fmt.Printf(" → 通过（锚点两两主题不同，且主题完整落在 Mock 的 40-rune 区分窗口内）\n")
	} else {
		fmt.Printf(" → ⚠️ 不通过")
		if anchorLong > 0 {
			fmt.Printf("（首个超长主题「%s」）", firstLongSubject)
		}
		fmt.Printf("\n")
	}

	// 1) 字节唯一性：整份轨迹（含新请求）里不允许出现完全相同的文本。
	//    新请求带 8 位十六进制标签，标签与轨迹序号双射，因此结构上唯一；
	//    这里仍然实测一遍——"结构上应该唯一"和"实际唯一"是两件事。
	seen := make(map[string]int, len(recs))
	duplicate := 0
	firstDup := ""
	for _, r := range recs {
		if n, ok := seen[r.Prompt]; ok {
			duplicate++
			if firstDup == "" {
				firstDup = fmt.Sprintf("i=%d 与 i=%d 完全相同", n, r.I)
			}
			continue
		}
		seen[r.Prompt] = r.I
	}

	// 2) 分类计数 + 改写档位覆盖 + 期望命中分布。
	counts := map[string]int{}
	expectedTrue, expectedFalse := 0, 0
	repeatRows, newRows := 0, 0
	newIntents := map[string]struct{}{}
	// 池子是**按题**建索引的（pool[within%len]），所以"会不会绕回来"
	// 取决于**同一道题在同一档上的抽取次数**，而不是全轨迹的抽取次数。
	// 用全局次数判会误报（实测：全轨迹 340 次 > 95 条的 light 池，
	// 但摊到每题只有 34 次，并没有绕回）。
	perIntentKind := map[string]map[string]int{}
	// 安全集自查用：每个（锚点题 × 探针）被抽了几次。
	negProbeSeen := map[string]int{}
	negProbeDup := 0
	firstProbeDup := ""
	for _, r := range recs {
		counts[r.RewriteKind]++
		if r.ExpectedL3Hit {
			expectedTrue++
		} else {
			expectedFalse++
		}
		switch r.Kind {
		case "repeat":
			repeatRows++
		case "new":
			newRows++
		}
		if r.Kind == "new" && r.IntentID != "" {
			newIntents[r.IntentID] = struct{}{}
		}
		m := perIntentKind[r.RewriteKind]
		if m == nil {
			m = map[string]int{}
			perIntentKind[r.RewriteKind] = m
		}
		m[r.IntentID]++
		if r.RewriteKind == rewriteKindNeg {
			// 同一个（锚点题 × 探针）被发两次 ⇒ 安全集里出现了两条"问同一件事"
			// 的请求，后者命中前者是**正确行为**，不能再算误命中。
			key := r.IntentID + "|" + r.Mutation
			negProbeSeen[key]++
			if negProbeSeen[key] > 1 {
				negProbeDup++
				if firstProbeDup == "" {
					firstProbeDup = key
				}
			}
		}
	}

	fmt.Printf("[trace] 字节唯一性自查: 总条数=%d 重复文本=%d", len(recs), duplicate)
	if duplicate == 0 {
		fmt.Printf(" → 通过\n")
	} else {
		fmt.Printf(" → ⚠️ 不通过（%s）\n", firstDup)
	}

	fmt.Printf("[trace] 分类: repeat=%d（改写 %d + 硬负样本 %d + 锚点 %d）  new=%d\n",
		repeatRows,
		counts[rewriteKindLight]+counts[rewriteKindMedium]+counts[rewriteKindHeavy],
		counts[rewriteKindNeg], counts[rewriteKindAnchor], newRows)
	fmt.Printf("[trace] expected_l3_hit: true=%d  false=%d\n", expectedTrue, expectedFalse)
	fmt.Printf("[trace] 新请求意图: 唯一 intent_id=%d  可用意图空间=%d（主题 %d × 任务 %d）\n",
		len(newIntents), newIntentSpace(), len(newIntentSubjects), len(newIntentTasks))
	if len(newIntents) < newRows {
		fmt.Printf("[trace] ⚠️ 有 %d 条新请求重复使用了已有意图（意图空间已抽干），"+
			"它们彼此语义相同，会污染误命中率。\n", newRows-len(newIntents))
	}
	if len(newIntents) == newRows && newRows > 0 {
		fmt.Printf("[trace] 新请求自查: %d 条请求两两来自不同（主题 × 任务）意图 → 通过\n", newRows)
	}

	// 2b) 独立安全集自查：每个（锚点题 × 探针）在一轮内只出现一次。
	if counts[rewriteKindNeg] > 0 {
		safe := negativeSafeSetSize(len(dataset))
		fmt.Printf("[trace] 安全集自查: 硬负样本 %d 条  组合重复 %d 条  「只问一次」容量=%d",
			counts[rewriteKindNeg], negProbeDup, safe)
		switch {
		case negProbeDup == 0:
			fmt.Printf(" → 通过（没有任何两个（锚点题 × 探针）组合被问两次）\n")
		case cfg.NegativeShare >= 0:
			fmt.Printf(" → ⚠️ 安全集已绕回（首个重复组合 %s）：第 %d 条之后的负样本会命中"+
				"先前同组合的条目，那是**正确行为**，不应再计入误命中。\n",
				firstProbeDup, safe+1)
		default:
			// 历史口径（-negative-ratio）本身就把同一探针的多个礼貌变体当作
			// 同一意图发送，重复是预期行为，不能按缺陷报。
			fmt.Printf(" → 说明: 历史口径（-negative-ratio）下同一探针会发多个礼貌变体，" +
				"重复是预期行为；要拿到「每个问题只问一次」的安全集请用 -negative-share。\n")
		}
	}

	// 3) 池子容量：每道题在每一档上的抽取次数不得超过该档池子大小。
	pools := map[string]int{
		rewriteKindLight:  len(semanticLightTemplates),
		rewriteKindMedium: len(semanticRepeatTemplates),
		rewriteKindHeavy:  len(semanticHeavyTemplates),
		rewriteKindNeg:    negativePoolSize(len(dataset)),
	}
	wrapWarn := false
	for _, kind := range append(append([]string{}, rewriteKinds...), rewriteKindNeg) {
		worst, worstIntent := 0, ""
		for intent, n := range perIntentKind[kind] {
			if n > worst {
				worst, worstIntent = n, intent
			}
		}
		pool := pools[kind]
		if pool > 0 && worst > pool {
			wrapWarn = true
			fmt.Printf("[trace] ⚠️ %s 池子 %d 条，但 %s 被抽了 %d 次：同一档内会出现完全相同的样本，"+
				"会被精确缓存命中。\n", kind, pool, worstIntent, worst)
		}
		if pool > 0 {
			fmt.Printf("[trace] 池子容量: %-15s 单题最多抽 %-4d / 池子 %-4d\n", kind, worst, pool)
		}
	}
	if !wrapWarn {
		fmt.Printf("[trace] 池子容量自查 → 通过（没有任何一档绕回）\n")
	}

	// 旧口径的自查（exact 模式或整份轨迹全是锚点时）也要保留：
	// 那时重复请求就是同一批锚点原句，字节重复是**预期行为**，
	// 因此只在 semantic 模式下把重复文本判为缺陷。
	if cfg.RepeatMode != "semantic" {
		if duplicate > 0 {
			fmt.Printf("[trace] 说明: exact 模式下锚点原句重复是预期行为，"+
				"上面的 %d 条重复文本不计为缺陷。\n", duplicate)
		}
		return recs
	}
	if duplicate > 0 {
		need := len(dataset) + 1
		if t := len(semanticRepeatTemplates); t > 0 && counts[rewriteKindMedium]+counts[rewriteKindLight]+counts[rewriteKindHeavy] > 0 {
			need = (counts[rewriteKindMedium]+counts[rewriteKindLight]+counts[rewriteKindHeavy]+t-1)/t + 1
		}
		fmt.Printf("[trace]    建议 -dataset-size >= %d（当前 %d），或加大模板池。\n", need, len(dataset))
	}
	return recs
}

// warmupRecordCount 把预热时长换算成预热记录条数。
//
// 预热也走轨迹、也占用计划时刻，因此两面连"预热发了哪几条、什么时候发"
// 都完全一致。这一点很关键：预热决定了网关缓存被填充成什么样，
// 若两面预热不同，正式段的命中率就没有可比性。
func warmupRecordCount(cfg Config) int {
	if cfg.Warmup <= 0 || cfg.TargetRPS <= 0 {
		return 0
	}
	n := int(cfg.Warmup.Seconds() * cfg.TargetRPS)
	if n < 0 {
		return 0
	}
	return n
}

func plannedTraceRPS(recs []TraceRecord) float64 {
	if len(recs) < 2 {
		return 0
	}
	spanMS := recs[len(recs)-1].AtMS - recs[0].AtMS
	if spanMS <= 0 {
		return 0
	}
	return float64(len(recs)-1) * 1000 / float64(spanMS)
}

// pickTracePrompt 按比例挑选重复请求或新请求（轨迹版本）。
//
// 与 pickPrompt 的差别有两点：
//
//  1. **新请求的唯一性怎么来**。原先用 time.Now().UnixNano()（19 位数字）做
//     唯一后缀，恰好命中缓存策略的银行卡号规则 `\b\d{16,19}\b`，于是**所有
//     新请求都走了 BYPASS（不缓存）而不是 MISS**。实测网关侧 284 条新请求
//     全部 BYPASS、MISS 只有 1 条，就是这条误判造成的。轨迹路径改用固定种子
//     的 8 位十六进制标签：长度不足以匹配任何一条敏感规则（手机号 11 位、
//     银行卡 16~19 位、身份证 18 位），且与墙钟无关，两面完全一致。
//     （开环路径仍保留时间戳口径 —— 那是被测试脚本依赖的既有形态。）
//
//  2. **新请求的语义内容**。2026-09-25 起改用 newIntentSubjects ×
//     newIntentTasks 的组合式语料：每条新请求是一个**语义不同的真实问题**
//     （不同主题 + 不同分析任务），不再是同一个句子模板换编号。
//     旧口径实测 1182 条 new 请求 30 个字符里 21 个是公共前缀，
//     语义模型看它们几乎是同一句话，L3 消融里因此出现大量"new 命中"。
//
// nextRepeat / nextNew 由 buildTrace 提供，使计数状态完全落在一次轨迹生成内部。
func pickTracePrompt(
	cfg Config,
	dataset []string,
	rnd *rand.Rand,
	i int,
	nextRepeat func(int, float64) promptPick,
	nextNew func() promptPick,
) promptPick {
	if rnd.Float64() < cfg.RepeatRatio && len(dataset) > 0 {
		idx := rnd.Intn(len(dataset))
		// 硬负样本也属于「重复面」（它针对的是同一道锚点题），
		// 因此 kind 仍是 repeat —— 对外两值契约不变，
		// "该不该命中"由 expected_l3_hit 与 rewrite_kind 表达。
		return nextRepeat(idx, rnd.Float64())
	}
	pick := nextNew()
	tag := uint32(i+1) * traceTagMultiplier
	pick.Prompt = fmt.Sprintf("%s 任务号 q%08x。", pick.Prompt, tag)
	return pick
}
