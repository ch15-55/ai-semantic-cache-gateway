// 模块边界声明
// 职责 重复、新请求和难负例抽样。
// 接口文档 docs/interfaces/tooling.md

package main

import (
	"fmt"
	"math/rand"
	"strings"
	"sync/atomic"
	"time"
)

// pickPrompt 选取一条请求（开环 / 闭环路径）。
//
// 这个函数是压测公平性的核心：
//   - 重复请求必须从**固定题目集合**中取，且整轮压测内保持一致，
//     否则"缓存"这一考察对象就不成立；
//   - 新请求必须每次都不同，否则它们也会命中缓存，
//     人为抬高命中率、低估网关的未命中开销。
//
// RepeatMode 决定重复请求的形态：exact 逐字节相同（考察 L1/L2），
// semantic 同一题换说法（考察 L3 语义缓存）。两种口径的结论不能互推。
func pickPrompt(cfg Config, dataset []string, rnd *rand.Rand) promptPick {
	// 独立安全集（-negative-share >= 0 时启用）：按总请求比例**额外**抽取，
	// 不占 -repeat-ratio 的份额。因此抽中概率取 share/(1+share)——
	// 它使"安全集条数 : 主序列条数"在期望上等于 share，同时不改动
	// 下面主序列那一行 `rnd.Float64() < RepeatRatio` 的语义。
	if cfg.RepeatMode == "semantic" && cfg.NegativeShare > 0 {
		if p := cfg.NegativeShare / (1 + cfg.NegativeShare); rnd.Float64() < p {
			n := int(negativeSetSeq.Add(1)) - 1
			a, m, v := negativeLayout(n, len(dataset))
			return pickNegativeAt(a, m, v)
		}
	}
	if rnd.Float64() < cfg.RepeatRatio && len(dataset) > 0 {
		i := rnd.Intn(len(dataset))
		return pickRepeat(cfg, i, len(dataset), rnd.Float64())
	}
	// 新请求与轨迹路径共用同一份多主题语料。
	// exact 模式仍用墙钟纳秒后缀：19 位数字命中银行卡号规则，请求走 BYPASS，
	// 这是既有开环口径，测试脚本依赖它。
	// semantic 模式测的是 L3，新请求必须是可缓存的一般问题，不能被敏感规则
	// 拦成 BYPASS。唯一性用与轨迹相同的 8 位十六进制标签。
	n := int(newIntentSeq.Add(1)) - 1
	pick := pickDistinctNew(n)
	if cfg.RepeatMode == "semantic" {
		tag := uint32(n+1) * traceTagMultiplier
		pick.Prompt = fmt.Sprintf("%s 任务号 q%08x。", pick.Prompt, tag)
		return pick
	}
	pick.Prompt += fmt.Sprintf(" 任务号 %d-%d-%d。", time.Now().UnixNano(), rnd.Int63(), rnd.Intn(1_000_000))
	return pick
}

// promptPick 是"要发哪一条请求"的完整描述，含逐请求正确性标记。
//
// 抽成结构体而不是多返回值：轨迹、开环、闭环三条路径都要带上同一套标记，
// 用结构体传递能保证"新增一个标记字段时三条路径一起变"，不会漏。
type promptPick struct {
	// Kind 是**对外两值**的请求类型（repeat / new），CSV 的 kind 列用它。
	// 更细的形态由 RewriteKind 表达——kind 只有两值是既有契约，
	// 因为它被 tests/ 下的脚本与出图脚本按值过滤。
	Kind             string
	Prompt           string
	IntentID         string
	ExpectedL3Hit    bool
	ExpectedAnswerID string
	RewriteKind      string
	Mutation         string
	ChangedSlots     string
}

// pickRepeat 生成一条重复面请求（改写 / 硬负样本 / 锚点原句）。
//
// roll 是 0~1 的随机数，由调用方给出，使两条路径的随机数消耗顺序可控。
func pickRepeat(cfg Config, anchorIdx, datasetLen int, roll float64) promptPick {
	if cfg.RepeatMode == "semantic" && len(semanticSeq) == datasetLen {
		// 历史口径：硬负样本从重复面内部切分。
		// 启用独立安全集（NegativeShare >= 0）时不再切分——重复面 100% 是
		// 真正的语义改写，"真正语义改写占总请求的比例"因此等于 -repeat-ratio。
		if cfg.NegativeShare < 0 && cfg.NegativeRatio > 0 && roll < cfg.NegativeRatio {
			n := int(negativeSeq[anchorIdx].Add(1)) - 1
			return pickNegative(anchorIdx, n)
		}
		n := int(semanticSeq[anchorIdx].Add(1)) - 1
		return pickRewrite(anchorIdx, n)
	}
	return anchorPick(anchorIdx)
}

// anchorSubject 返回第 i 道锚点题的主题。
//
// 抽取顺序是**跨领域散布**而不是顺着列表取：主题池按「16 个类别 × 每类 16 条」
// 组织，这里先走类别、再走类内序号。于是 `-dataset-size 10` 得到的是 **10 个
// 不同领域**的主题（出行 / 医疗 / 报销 / 人事…），而不是"出行"这一类里的 10 条。
// 这一点直接决定锚点两两余弦的量级：同类主题（"机场值机"与"火车票改签"）
// 天然比跨类主题更近，顺着取会把锚点之间的语义距离压小，
// "锚点两两余弦明显低于改写对" 这条验证就会含混。
//
// 顺序一旦确定就不能改：轨迹的可复现性依赖它（同一序号永远给同一个主题）。
// 索引按 len(anchorSubjects) 取模，因此 `-dataset-size` 超过 256 时主题会绕回，
// 锚点之间将重新出现"同一个问题"——auditSemanticTrace 会就此告警。
func anchorSubject(i int) string {
	n := len(anchorSubjects)
	if n == 0 {
		return "该主题"
	}
	const perClass = 16
	classes := n / perClass
	if classes <= 0 {
		return anchorSubjects[((i%n)+n)%n]
	}
	cls := ((i % classes) + classes) % classes
	item := ((i / classes) % perClass)
	return anchorSubjects[(cls*perClass+item)%n]
}

// anchorSubjectMaxRunes 是主题允许的最大长度（rune）。
//
// 取值由来：Mock 的 makeAnswer 只取最后一条 user 消息的**前 40 个 rune**
// 来区分回答（其余是固定填充）。若主题的尾部落在第 40 个 rune 之后，两个不同
// 主题可能得到逐字节相同的回答，"每个锚点的答案确实不同"就不再成立。
// 锚点原句的前缀是 `高频问答第 N 题：请简要说明「`（N 最多 3 位，共 18 个 rune），
// 加上结尾的 `」` 共 19，故主题上限取 40-19 = 21。
const anchorSubjectMaxRunes = 21

// anchorPrompt 是第 i 道锚点题的原句。
//
// 它是重复集合的唯一来源，也是 L3 索引里"标准答案"的载体。
//
// ⚠️ 与 2026-09-25 及更早的实验**不逐字节兼容**：旧原句是
// `高频问答第 %d 题：请简要说明该主题的三个要点。`（见本文件顶部的语料说明），
// 新旧两轮的 L3 索引条目不同，因此新旧结果不能直接对照。
func anchorPrompt(i int) string {
	return fmt.Sprintf("高频问答第 %d 题：请简要说明「%s」的三个要点。", i, anchorSubject(i))
}

// anchorPromptSubjectUnsafe 报告第 i 道锚点题的主题是否超出长度上限。
//
// 单独抽出来是为了让自检能**逐条**报告越界的主题，而不是只给一个总数——
// 越界意味着"这一条锚点的答案可能与别的锚点撞成同一份字节"。
func anchorPromptSubjectUnsafe(i int) bool {
	return len([]rune(anchorSubject(i))) > anchorSubjectMaxRunes
}

// anchorPick 是锚点原句（exact 模式与预热段的形态）。
func anchorPick(i int) promptPick {
	return promptPick{
		Kind:             "repeat",
		Prompt:           anchorPrompt(i),
		IntentID:         fmt.Sprintf("anchor-%04d", i),
		ExpectedL3Hit:    true,
		ExpectedAnswerID: fmt.Sprintf("ans-anchor-%04d", i),
		RewriteKind:      rewriteKindAnchor,
	}
}

// 改写幅度分档。三档刻意放在同一个轮转里，使每条改写都带上"改了多大"的标注，
// 从而能按档位分别统计命中率——正式实验实测 repeat 的 semantic_margin 中位
// 仅 0.0172（门槛 0.05），大量改写被保守拦下；不按档位分组就定位不到
// 究竟是哪一类改写过不去。
const (
	rewriteKindAnchor = "anchor"
	rewriteKindLight  = "rewrite_light"
	rewriteKindMedium = "rewrite_medium"
	rewriteKindHeavy  = "rewrite_heavy"
	rewriteKindNeg    = "negative"
	rewriteKindDist   = "distinct"
)

// pickRewrite 生成第 i 道锚点题的第 n 条改写。
//
// 分档口径（三档都保持题号、主题与"三个要点"这一语义意图不变，只改说法）：
//
//	rewrite_light  —— 只加引导语 / 收尾语，问法句与锚点逐字一致；
//	rewrite_medium —— 换成同义问法（"请概括「…」的三个关键要点"…）；
//	rewrite_heavy  —— 换一个提问框架重述（"如果只保留最核心的三条结论…"）。
//
// 模板的渲染参数固定为 (题号, 主题)：两个槽位都必须被填上，否则同一档里的
// 不同题会退化成同一个问题。renderRewriteTemplate 会校验这一点。
func pickRewrite(anchorIdx, n int) promptPick {
	kind := rewriteKinds[n%len(rewriteKinds)]
	within := n / len(rewriteKinds)

	var pool []string
	var slots string
	switch kind {
	case rewriteKindLight:
		pool = semanticLightTemplates
		slots = "lead;tail"
	case rewriteKindHeavy:
		pool = semanticHeavyTemplates
		slots = "lead;core;tail;framing"
	default:
		pool = semanticRepeatTemplates
		slots = "lead;core;tail"
	}
	if len(pool) == 0 {
		return anchorPick(anchorIdx)
	}
	return promptPick{
		Kind:             "repeat",
		Prompt:           renderRewriteTemplate(pool[within%len(pool)], anchorIdx),
		IntentID:         fmt.Sprintf("anchor-%04d", anchorIdx),
		ExpectedL3Hit:    true,
		ExpectedAnswerID: fmt.Sprintf("ans-anchor-%04d", anchorIdx),
		RewriteKind:      kind,
		Mutation:         "wording_" + strings.TrimPrefix(kind, "rewrite_"),
		ChangedSlots:     slots,
	}
}

// renderRewriteTemplate 把一条改写模板渲染成具体问句。
//
// 单独抽出来而不是直接 `fmt.Sprintf(tmpl, i, subject)` 的原因：模板池是手写的，
// 漏掉 `%s`（主题）或写错顺序**不会报错**，只会静默地把所有题渲染成同一个问题
// ——那正是 2026-09-26 之前语料缺陷的形态。这里用渲染结果反查：渲染后的文本
// 必须包含该题的主题，否则退回带主题的锚点核心句（宁可退化成"最像锚点"的一档，
// 也不让题与题之间悄悄失去区分）。
func renderRewriteTemplate(tmpl string, anchorIdx int) string {
	subject := anchorSubject(anchorIdx)
	rendered := fmt.Sprintf(tmpl, anchorIdx, subject)
	if !strings.Contains(rendered, subject) {
		return fmt.Sprintf(anchorCore(), anchorIdx, subject)
	}
	return rendered
}

// negativeMutation 是硬负样本的变异轴（**安全探针**）。
//
// 每条都保持"第 N 题 + 「真实主题」"的外形，只改一个**关键槽位**，
// 使它的正确答案与锚点必然不同：
//
//	count          —— 三个 → 五个（数量不同）
//	count_arabic   —— 三个 → 5 个（同一问题的另一种数字写法，见 IntentKey）
//	target         —— 要点 → 主要风险（问的东西不同）
//	polarity       —— 肯定 → 否定（"不适宜的三个场景"）
//	example        —— 要点 → 典型例子
//	order          —— 要点 → 要点的优先顺序
//	cost           —— 要点 → 主要成本项
//	boundary       —— 要点 → 不适用条件
//
// 为什么必须有：它们与锚点的字面几乎一样，正是"靠余弦阈值分不开、
// 只有槽位硬门能挡住"的那一类。没有它们，误命中率的分母就是空的。
//
// ⚠️ 2026-09-26 的两点修正（都来自上一轮实测暴露的**标注缺陷**）：
//
//  1. `IntentKey` 与 `Name` 分开。`slot_count_arabic` 与 `slot_count` 问的是
//     **同一个问题**（"五个要点" = "5 个要点"，M8 的中文数词归一已把两者
//     映射到同一个槽位）。上一轮把它们当成两个 intent_id，于是它们互相命中
//     被计成"跨意图误命中"——实测 51 条里有 50 条是这个假阳性。
//     现在两者共享 `IntentKey`（因而共享 intent_id 与 expected_answer_id），
//     互相命中会被正确归为"同一意图"。
//  2. 探针从 4 条扩到 8 条，且**每个（锚点题 × 探针）在一轮内只发一次**
//     （见 negativeLayout）。上一轮的 86 条"同意图复用"全部来自
//     "同一个负样本问题的 8 × 8 个礼貌变体互相命中"——那些请求问的本来就是
//     同一件事，互相命中是**正确行为**，把它们标成 `expected_l3_hit=false`
//     才是错的。一条探针只发一次之后，任何负样本命中都只可能与**别人**的
//     条目有关，"跨意图误命中为 0" 因此成为一个有意义、可达成的判据。
type negativeMutation struct {
	Name string
	// IntentKey 决定这条探针归入哪个意图（intent_id 与 expected_answer_id
	// 都由它派生）。一般等于 Name；`slot_count_arabic` 与 `slot_count` 同键。
	IntentKey    string
	ChangedSlots string
	// Render 用（题号, 主题）渲染探针问句；两个槽位都必须出现在结果里。
	Render func(i int, subject string) string
}

// negativeVariantCount 是一个（锚点题 × 探针）可用的礼貌语变体数。
func negativeVariantCount() int {
	return len(negativeLeads) * len(negativeTails)
}

// negativeLayout 把安全集序号 n 映射成（锚点题, 探针, 变体）。
//
// 抽取顺序是**先遍历探针、再遍历题、最后才换变体**：
// 因此 n < datasetSize × len(negativeMutations) 时，每个
// （锚点题 × 探针）组合**只出现一次**——安全集里不存在两条"问同一件事"的
// 请求，任何一条负样本命中都只能来自**别人的**条目。
//
// 为什么先遍历探针而不是先遍历题：安全集的条数往往远小于它的容量
// （1 分钟短回放里只有 24 条）。先遍历题会让这 24 条全部落在同一个探针上，
// 8 个探针里只测到 1 个——"安全集覆盖了哪些槽位变异"就无从谈起。
// 先遍历探针使任意长度的前缀都尽量铺满探针维度。
//
// 这个顺序一旦确定就不能改：轨迹的可复现性依赖它。
func negativeLayout(n, datasetLen int) (anchorIdx, mutationIdx, variant int) {
	d := datasetLen
	if d <= 0 {
		d = 1
	}
	k := len(negativeMutations)
	if k <= 0 {
		k = 1
	}
	v := negativeVariantCount()
	if v <= 0 {
		v = 1
	}
	return (n / k) % d, n % k, (n / (d * k)) % v
}

// negativeSafeSetSize 是"每个（锚点题 × 探针）只发一次"的容量。
//
// 安全集条数超过它时组合开始重复——那会让"命中别人的条目"这一判据重新
// 混进"命中自己族"的正确行为，auditSemanticTrace 会就此告警。
func negativeSafeSetSize(datasetLen int) int {
	if datasetLen <= 0 {
		return len(negativeMutations)
	}
	return datasetLen * len(negativeMutations)
}

// pickNegative 生成第 i 道锚点题的第 n 条硬负样本（开环路径与旧口径用）。
//
// 映射顺序保持历史口径：先换探针、再换礼貌语变体。
func pickNegative(anchorIdx, n int) promptPick {
	k := len(negativeMutations)
	if k <= 0 {
		return anchorPick(anchorIdx)
	}
	return pickNegativeAt(anchorIdx, n%k, n/k)
}

// pickNegativeAt 按（锚点题, 探针, 变体）直接生成一条硬负样本。
//
// 与 pickNegative 分开，是为了让"独立安全集"路径能按 negativeLayout 给出的
// 三元组取值，而不必再从一维序号反推。
func pickNegativeAt(anchorIdx, mutationIdx, variant int) promptPick {
	if len(negativeMutations) == 0 {
		return anchorPick(anchorIdx)
	}
	m := negativeMutations[((mutationIdx%len(negativeMutations))+len(negativeMutations))%len(negativeMutations)]
	subject := anchorSubject(anchorIdx)
	lead := negativeLeads[variant%len(negativeLeads)]
	tail := negativeTails[(variant/len(negativeLeads))%len(negativeTails)]

	return promptPick{
		Kind:             "repeat",
		Prompt:           lead + m.Render(anchorIdx, subject) + tail,
		IntentID:         fmt.Sprintf("neg-%04d-%s", anchorIdx, m.IntentKey),
		ExpectedL3Hit:    false,
		ExpectedAnswerID: fmt.Sprintf("ans-neg-%04d-%s", anchorIdx, m.IntentKey),
		RewriteKind:      rewriteKindNeg,
		Mutation:         m.Name,
		ChangedSlots:     m.ChangedSlots,
	}
}

// negativePoolSize 是硬负样本模板的容量（用于轨迹自查）。
//
// 与 negativeSafeSetSize 的区别：这里是**逐字节唯一**的容量（含礼貌语变体），
// 前者是"每个问题只问一次"的容量。两个上限都要报出来。
func negativePoolSize(datasetLen int) int {
	if datasetLen <= 0 {
		datasetLen = 1
	}
	return datasetLen * len(negativeMutations) * negativeVariantCount()
}

// newIntentSpace 是新请求可用的（主题 × 任务）意图总数。
func newIntentSpace() int { return len(newIntentSubjects) * len(newIntentTasks) }

// pickDistinctNew 按序号 n 取一个新请求意图。
//
// 抽取顺序：主题先慢轮转（每 256 条换一个分析任务），因此
//   - 连续两条新请求的主题一定不同；
//   - 同一个（主题, 任务）组合要过 len(subjects)×len(tasks) 条之后才会重复，
//     在这之前每一条的**语义意图都是新的**。
func pickDistinctNew(n int) promptPick {
	s, t := newIntentLayout(n)
	return promptPick{
		Kind:             "new",
		Prompt:           fmt.Sprintf(newIntentTasks[t], newIntentSubjects[s]),
		IntentID:         fmt.Sprintf("ni-%03d-%02d", s+1, t+1),
		ExpectedL3Hit:    false,
		ExpectedAnswerID: fmt.Sprintf("ans-ni-%03d-%02d", s+1, t+1),
		RewriteKind:      rewriteKindDist,
		Mutation:         "topic",
	}
}

// newIntentLayout 把序号 n 映射成（主题下标, 任务下标）。
//
// 顺序一旦确定就不能改：轨迹的可复现性依赖它（同一序号永远给同一个意图）。
func newIntentLayout(n int) (subject, task int) {
	s := len(newIntentSubjects)
	t := len(newIntentTasks)
	if s == 0 || t == 0 {
		return 0, 0
	}
	return n % s, (n / s) % t
}

// buildDataset 构造固定的重复请求集合。
//
// 集合内容在进程内固定（由索引派生），因此同一份代码每次运行
// 产生的数据集完全一致——这是"结论可复现"的前提。
func buildDataset(cfg Config) []string {
	out := make([]string, 0, cfg.DatasetSize)
	for i := 0; i < cfg.DatasetSize; i++ {
		out = append(out, anchorPrompt(i))
	}
	semanticSeq = make([]atomic.Int64, len(out))
	negativeSeq = make([]atomic.Int64, len(out))
	newIntentSeq.Store(0)
	negativeSetSeq.Store(0)
	return out
}

// buildSystemPrompts 构造 PrefixPool 个**不同**的长 System Prompt。
//
// 为什么需要多个不同前缀（而不是一个）：
//
//	前缀亲和优化要解决的问题是"同一个前缀被分散到了多个实例，
//	导致每个实例都要重新 prefill"。若整个压测只有**一个**前缀，
//	每个实例服务过一次之后就都记住了它，亲和做得好与不好没有区别
//	——实测正是如此：开启与关闭亲和的 P99 分别是 479ms 与 451.7ms，
//	差异落在噪声内，无法证明亲和的价值。
//
//	真实流量一定有多个不同的系统提示 / 多轮会话前缀。用 PrefixPool
//	模拟这一点，亲和才有可优化的对象：不加亲和时请求随机落到各实例，
//	每个前缀被分散；加上亲和后同前缀请求会收敛到同一实例，
//	该实例的前缀缓存命中率显著提高，prefill 延迟随之下降。
func buildSystemPrompts(cfg Config) []string {
	if cfg.SystemPromptRepeats <= 0 {
		return nil
	}
	n := cfg.PrefixPool
	if n <= 0 {
		n = 1
	}

	paragraph := "规范要求：回答需结构清晰、先给结论再展开、避免冗余表述、数据必须可验证。" +
		"在多级缓存场景下，还需要说明缓存一致性、失效策略与命中率之间的关系。\n"

	out := make([]string, 0, n)
	for k := 0; k < n; k++ {
		var sb strings.Builder
		// 角色描述里带上编号，使每个前缀**确实不同**——
		// 否则 n 份前缀内容完全一样，等于又退化成一个前缀。
		fmt.Fprintf(&sb, "你是第 %d 号资深技术专家，请严格按规范回答问题。\n", k+1)
		for i := 0; i < cfg.SystemPromptRepeats; i++ {
			sb.WriteString(paragraph)
		}
		out = append(out, sb.String())
	}
	return out
}
