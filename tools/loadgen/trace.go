package main

// 固定请求轨迹（trace）：把"请求序列"从被测系统的运行时行为里彻底剥离出来。
//
// 为什么必须有这个东西（评审指出的对照实验缺陷）：
//
//	原先的开环压测每次运行都用 time.Now().UnixNano() 播种随机源，
//	"新请求"的提示词里还嵌了墙钟时间戳。于是基线与网关两面拿到的
//	**根本不是同一批请求**——顺序不同、内容不同、System Prompt 不同，
//	两面的延迟差异里混进了输入差异，无法干净归因。
//
//	固定窗口（-duration）还会带来第二个不可控因素：窗口结束时在途请求被截断，
//	跑得慢的一面丢样本更多，"未完成"与"失败"的出现概率与被测系统的快慢相关，
//	这本身就是对慢的一面的二次惩罚。实测中第 2 轮基线出现 3 个未完成、
//	5 次失败，P99 从 1085ms 跳到 6839ms——这类数据不能作为成绩。
//
// 轨迹模式同时消除这两个问题：
//
//  1. **输入固定**：两面逐条使用同一份 Prompt / System / 顺序 / max_tokens，
//     且生成过程与墙钟无关（固定种子）。
//  2. **计划时刻固定**：派发时刻由轨迹给出，与被测系统的快慢无关（真开环）。
//     某个面跟不上计划时，worker 会"迟到"，迟到量被逐条记入 DispatchLagMS
//     ——这就是"这个面撑不住该速率"的直接证据，而不是靠事后猜。
//  3. **跑完为止**：轨迹是有限集合，不设窗口截断，因此 in_flight
//     在结构上不可能出现。"零未完成"是设计保证，不是运气。
//
// 用法：
//
//	loadgen -trace-out artifacts/trace.jsonl -rps 2 -duration 5m -warmup 30s ...
//	loadgen -trace artifacts/trace.jsonl -url http://127.0.0.1:8090 -label baseline_r1
//
// 生成与回放共用同一个二进制，避免两份实现漂移。

import (
	"math"
	"math/rand"
)

// TraceRecord 是轨迹里的一条请求。
//
// 字段刻意保持"自解释"：任何人拿到这个 JSONL 都能看出两面收到的是什么，
// 不需要回头读生成代码。这是"可复算"的前提。
//
// ⚠️ 2026-09-25 追加了 intent_id / expected_l3_hit / expected_answer_id /
// rewrite_kind / mutation / changed_slots 六个**逐请求正确性标记**，
// 原因是旧轨迹里没有任何"这条请求应当得到什么"的信息，于是只能证明
// 判定安全，**证明不了那几千条压测请求逐条回答正确**。
// 旧字段的名与义一律未变，因此旧轨迹文件仍可被本版本回放
// （缺少标记的记录只会在 CSV 里留下空标记，不影响发送与计时）。
type TraceRecord struct {
	// I 是记录序号，也是两面配对的键。
	I int `json:"i"`
	// AtMS 是相对运行起点的**计划派发时刻**（毫秒）。
	AtMS int64 `json:"at_ms"`
	// Kind 为 repeat（重复请求，应当命中缓存）或 new（唯一新请求）。
	Kind   string `json:"kind"`
	Prompt string `json:"prompt"`
	System string `json:"system,omitempty"`
	// MaxTokens 逐条记录，便于在同一份轨迹里混不同输出长度。
	MaxTokens int  `json:"max_tokens"`
	Stream    bool `json:"stream"`
	// Warmup 为 true 的记录只用于把两面预热到各自的稳态，
	// 其样本计入 CSV 但不计入统计。
	Warmup bool `json:"warmup,omitempty"`

	// --- 逐请求正确性标记（2026-09-25 追加）---
	//
	// IntentID 是意图标识：同一次改写的不同说法共享同一个 id，
	// 因此"同一意图的多次提问"可以在 CSV 里被分组归并。
	IntentID string `json:"intent_id,omitempty"`
	// ExpectedL3Hit 表示这条请求**应当**被缓存命中并返回 ExpectedAnswerID。
	// false 的行一旦命中 L3，就是一次误命中（返回了别人的答案）。
	ExpectedL3Hit bool `json:"expected_l3_hit"`
	// ExpectedAnswerID 是这条请求应当得到的答案标识。
	ExpectedAnswerID string `json:"expected_answer_id,omitempty"`
	// RewriteKind 是这条请求相对锚点的形态：
	// anchor / rewrite_light / rewrite_medium / rewrite_heavy / negative / distinct。
	RewriteKind string `json:"rewrite_kind,omitempty"`
	// Mutation 是改动的维度（wording_* / slot_count / slot_target /
	// slot_polarity / topic）。
	Mutation string `json:"mutation,omitempty"`
	// ChangedSlots 是改动的槽位清单，分号分隔。
	ChangedSlots string `json:"changed_slots,omitempty"`

	// LengthTier 是这条请求的输出长度档位（2026-09-26 追加）。
	//
	// 为什么它必须进轨迹：轨迹是"两面拿到同一批请求"的唯一凭据，
	// 而长短分池实验的输入差异**正是 max_tokens**——只靠 max_tokens 数值
	// 看不出"这是第几档"，按档统计也就无从做起。
	//
	// 未启用 -length-mix 时本字段省略（omitempty），因此旧参数生成的轨迹
	// 文件与引入本功能之前**逐字节相同**，旧轨迹文件也仍可被本版本回放。
	LengthTier string `json:"length_tier,omitempty"`
	// InputClass is short or long when -input-length-mix=alternating. Empty preserves old traces.
	InputClass string `json:"input_class,omitempty"`
}

const longInputPad = "补充背景仅用于拉开输入长度，不改变问题槽位。缓存一致性、模型版本、温度和租户围栏仍然有效。长输入应当占用独立保留容量，而不是把短请求堵在同一条队列里。"

const (
	// traceTagMultiplier 是奇数，因此 i -> (i+1)*C mod 2^32 是双射，
	// 保证每条新请求的唯一标签互不相同。
	traceTagMultiplier = 2654435761
)

// traceIntervalMS 返回轨迹的出请求间隔。
//
// 闭环模式（-rps 0）下轨迹退化为"背靠背"：计划间隔取 0，
// 由 worker 数决定实际并发。此时轨迹的价值只剩"输入固定"。
func traceIntervalMS(cfg Config) float64 {
	if cfg.TargetRPS <= 0 {
		return 0
	}
	return 1000.0 / cfg.TargetRPS
}

// buildTrace 生成一份固定轨迹。
//
// 随机源用**固定种子**，与墙钟完全无关：同样的参数在任何时刻、任何机器上
// 生成的轨迹逐字节相同。这正是"两面拿到同一批请求"能够成立的原因。
func buildTrace(cfg Config) []TraceRecord {
	dataset := buildDataset(cfg)
	systemPrompts := buildSystemPrompts(cfg)
	rnd := rand.New(rand.NewSource(cfg.TraceSeed))

	interval := traceIntervalMS(cfg)
	warm := warmupRecordCount(cfg)

	// 独立安全集（-negative-share >= 0）：硬负样本按该比例**额外追加**，
	// 不占 -repeat-ratio 的份额。因此计量段 = 主序列 N 条 + 安全集 M 条。
	//
	// 插入方式：安全集条目落在 p_k = floor((k+1)·T/(M+1))（Bresenham 式均匀
	// 铺开），从而与主序列交错，而不是全部堆在尾部——堆在尾部会让"缓存已经被
	// 自己的流量填满"这一状态只出现在后半段，前半段的误命中率与后半段不可比。
	//
	// 计划间隔不变，因此总计划跨度按 (N+M)/rps 变长。这一点必须显式写明：
	// "1 分钟回放"在启用安全集后会跑 1 分钟 + M/rate 秒。
	safeSet := cfg.NegativeShare >= 0 && cfg.RepeatMode == "semantic"
	safeCount := 0
	if safeSet {
		safeCount = int(float64(cfg.TraceCount) * cfg.NegativeShare)
		if safeCount < 0 {
			safeCount = 0
		}
	}
	mainCount := cfg.TraceCount
	total := warm + mainCount + safeCount
	if total <= warm {
		total = warm + 1
	}
	warmTiers := makeLengthSchedule(cfg.LengthMix, warm, 0, cfg.LengthOrder, rnd)
	measuredTiers := makeLengthSchedule(cfg.LengthMix, total-warm, warm, cfg.LengthOrder, rnd)

	probeAt := map[int]bool{}
	if safeCount > 0 {
		span := mainCount + safeCount
		for k := 0; k < safeCount; k++ {
			probeAt[(k+1)*span/(safeCount+1)] = true
		}
	}

	out := make([]TraceRecord, 0, total)

	// semantic 模式下，重复请求换成「同一道题的另一种说法」。
	//
	// 计数器跨预热段与计量段连续递增，且轨迹生成是单线程 + 固定种子，
	// 因此整份轨迹是**确定性**的：任何时刻、任何机器上生成的结果逐字节相同
	// ——这是「两面拿到同一批请求」仍然成立的前提。
	semSeq := make([]int, len(dataset))
	negSeq := make([]int, len(dataset))
	// 重复面抽取：改写（三档幅度轮转），或在历史口径下从重复面里切出硬负样本。
	//
	// 计数在本次调用内部维护（不用包级全局）：轨迹生成必须与进程内其他
	// 状态无关，否则"同一份参数生成同一份轨迹"就不再成立。
	nextRepeat := func(idx int, roll float64) promptPick {
		if cfg.RepeatMode != "semantic" {
			return anchorPick(idx)
		}
		if !safeSet && cfg.NegativeRatio > 0 && roll < cfg.NegativeRatio {
			n := negSeq[idx]
			negSeq[idx]++
			return pickNegative(idx, n)
		}
		n := semSeq[idx]
		semSeq[idx]++
		return pickRewrite(idx, n)
	}

	// 新请求序号独立计数：它决定取哪个（主题, 任务）意图，
	// 与"这条是第几条新请求"一一对应，因此整份轨迹里同一意图不会被抽两次
	// （除非意图空间被抽干，auditSemanticTrace 会告警）。
	newSeq := 0
	nextNew := func() promptPick {
		pick := pickDistinctNew(newSeq)
		newSeq++
		return pick
	}

	// 安全集序号独立计数：negativeLayout 保证"每个（锚点题 × 探针）在一轮内
	// 只出现一次"，因此安全集内部不存在两条"问同一件事"的请求。
	probeSeq := 0
	nextProbe := func() promptPick {
		a, m, v := negativeLayout(probeSeq, len(dataset))
		probeSeq++
		return pickNegativeAt(a, m, v)
	}

	// record 把一条 pick 落成轨迹记录（两处调用点共用，避免字段漂移）。
	//
	// 长度档位在这里按**记录序号 i** 取（与开环路径同一个 requestLength）：
	// 挑档是纯函数、不消耗随机数，因此打开/关闭长度混合**不改变**任何一条
	// 请求的内容与顺序——两份轨迹可以逐条对照，差异只有 max_tokens 与档位标记。
	record := func(i int, pick promptPick, sys string, warmup bool, planned lengthTier) TraceRecord {
		tierName, maxTokens := cfg.requestLength(i)
		if planned.Name != "" {
			tierName, maxTokens = planned.Name, planned.MaxTokens
		}
		inputClass := ""
		if cfg.InputLengthMix == "alternating" && i%2 == 1 {
			sys += longInputPad
			inputClass = "long"
		} else if cfg.InputLengthMix == "alternating" {
			inputClass = "short"
		}
		return TraceRecord{
			I:                i,
			AtMS:             int64(interval * float64(i)),
			Kind:             pick.Kind,
			Prompt:           pick.Prompt,
			System:           sys,
			MaxTokens:        maxTokens,
			Stream:           cfg.Stream,
			Warmup:           warmup,
			IntentID:         pick.IntentID,
			ExpectedL3Hit:    pick.ExpectedL3Hit,
			ExpectedAnswerID: pick.ExpectedAnswerID,
			RewriteKind:      pick.RewriteKind,
			Mutation:         pick.Mutation,
			ChangedSlots:     pick.ChangedSlots,
			LengthTier:       tierName,
			InputClass:       inputClass,
		}
	}

	mainSeq := 0
	for i := 0; i < total; i++ {
		var pick promptPick
		var sys string
		if i < warm {
			// 预热段用**确定性覆盖**，而不是随机抽样。
			//
			// 为什么：预热的唯一职责是把两面带到稳态。若预热也随机抽，
			// 就可能漏掉某些重复问题——它们会在计量段的**首次出现**上
			// 记成一次 MISS。实测踩过：30s 预热（60 条、其中 30 条重复）
			// 覆盖 10 条重复问题的概率只有约 58%，于是计量段混进
			// "首次访问"样本，把命中率与 TTFT 都往下拉，而且**每一轮
			// 漏掉哪几条是随机的**——这正是对照实验里最不该有的噪声。
			//
			// 覆盖顺序按"问题 × 前缀"遍历，DatasetSize × PrefixPool 条之后
			// 保证每种组合都至少出现过一次；再多的预热记录就重复覆盖。
			n := len(dataset)
			if n <= 0 {
				n = 1
			}
			idx := i % n
			// 预热段不抽硬负样本：它的职责是"把每条锚点的答案灌进缓存"，
			// 混进不该命中的样本只会让预热段的语义变模糊。
			pick = nextRepeat(idx, 1)
			if len(systemPrompts) > 0 {
				sys = systemPrompts[(i/n)%len(systemPrompts)]
			}
			out = append(out, record(i, pick, sys, true, tierAt(warmTiers, i, cfg, i)))
			continue
		}

		// 计量段：mainSeq 是计量段内的序号，安全集按预计算的位置插入，
		// 其余走主序列（重复面 / 新请求）。两条路径都递增同一个计数器，
		// 因此插入位置与"第几条计量记录"严格对应。
		isProbe := probeAt[mainSeq]
		mainSeq++
		if isProbe {
			pick = nextProbe()
		} else {
			pick = pickTracePrompt(cfg, dataset, rnd, i, nextRepeat, nextNew)
		}
		if len(systemPrompts) > 0 {
			// 与 runPhase 一致：每个请求独立挑一个前缀，
			// 使"前缀亲和"有可优化的对象（多前缀才有分散问题）。
			sys = systemPrompts[rnd.Intn(len(systemPrompts))]
		}
		out = append(out, record(i, pick, sys, false, tierAt(measuredTiers, i-warm, cfg, i)))
	}
	audited := auditSemanticTrace(cfg, dataset, out)
	// 长度档位的自查与"按档统计的分母"打印（未启用 -length-mix 时直接返回）。
	auditLengthMix(cfg, audited)
	return audited
}

func tierAt(schedule []lengthTier, position int, cfg Config, legacyIndex int) lengthTier {
	if position >= 0 && position < len(schedule) {
		return schedule[position]
	}
	if cfg.LengthOrder == "legacy" || cfg.LengthOrder == "" {
		name, maxTokens := cfg.requestLength(legacyIndex)
		return lengthTier{Name: name, MaxTokens: maxTokens}
	}
	return lengthTier{}
}

// makeLengthSchedule creates a fixed-composition tier sequence. balanced mode
// spreads each tier across the two parity classes consumed by round-robin; it
// minimizes request-count imbalance first, then max-token-work imbalance.
func makeLengthSchedule(mix *lengthMix, n, absoluteStart int, mode string, rnd *rand.Rand) []lengthTier {
	if mix == nil || n <= 0 || (mode != "shuffled" && mode != "balanced") {
		return nil
	}
	counts := make([]int, len(mix.Tiers))
	fractions := make([]float64, len(mix.Tiers))
	used := 0
	for i, tier := range mix.Tiers {
		exact := tier.Share * float64(n)
		counts[i] = int(math.Floor(exact))
		fractions[i] = exact - float64(counts[i])
		used += counts[i]
	}
	for used < n {
		best := 0
		for i := 1; i < len(fractions); i++ {
			if fractions[i] > fractions[best] {
				best = i
			}
		}
		counts[best]++
		fractions[best] = -1
		used++
	}

	if mode == "shuffled" {
		out := make([]lengthTier, 0, n)
		for i, count := range counts {
			for j := 0; j < count; j++ {
				out = append(out, mix.Tiers[i])
			}
		}
		rnd.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
		return out
	}

	positions := [2][]int{}
	for i := 0; i < n; i++ {
		positions[(absoluteStart+i)&1] = append(positions[(absoluteStart+i)&1], i)
	}
	odd := []int{}
	for i, count := range counts {
		if count%2 != 0 {
			odd = append(odd, i)
		}
	}
	bestMask, bestScore := 0, math.MaxFloat64
	for mask := 0; mask < 1<<len(odd); mask++ {
		parityCounts := [2]int{}
		work := [2]int64{}
		for i, count := range counts {
			base := count / 2
			for parity := 0; parity < 2; parity++ {
				parityCounts[parity] += base
				work[parity] += int64(base) * int64(mix.Tiers[i].MaxTokens)
			}
		}
		for j, i := range odd {
			parity := (mask >> j) & 1
			parityCounts[parity]++
			work[parity] += int64(mix.Tiers[i].MaxTokens)
		}
		countDiff := absInt(parityCounts[0]-parityCounts[1]) - absInt(len(positions[0])-len(positions[1]))
		if countDiff < 0 {
			countDiff = -countDiff
		}
		workDiff := work[0] - work[1]
		if workDiff < 0 {
			workDiff = -workDiff
		}
		score := float64(countDiff)*1e12 + float64(workDiff)
		if score < bestScore || (score == bestScore && rnd.Intn(2) == 0) {
			bestScore, bestMask = score, mask
		}
	}
	byParity := [2][]lengthTier{}
	for i, count := range counts {
		base := count / 2
		for parity := 0; parity < 2; parity++ {
			for j := 0; j < base; j++ {
				byParity[parity] = append(byParity[parity], mix.Tiers[i])
			}
		}
	}
	for j, i := range odd {
		parity := (bestMask >> j) & 1
		byParity[parity] = append(byParity[parity], mix.Tiers[i])
	}
	for parity := 0; parity < 2; parity++ {
		rnd.Shuffle(len(byParity[parity]), func(i, j int) { byParity[parity][i], byParity[parity][j] = byParity[parity][j], byParity[parity][i] })
	}
	out := make([]lengthTier, n)
	seen := [2]int{}
	for i := range out {
		parity := (absoluteStart + i) & 1
		out[i] = byParity[parity][seen[parity]]
		seen[parity]++
	}
	return out
}

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}
