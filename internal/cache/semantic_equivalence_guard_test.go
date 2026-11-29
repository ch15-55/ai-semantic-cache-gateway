package cache

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSemanticFixedWeekdayAndServiceTierGuards(t *testing.T) {
	legacy := legacyBenchmarkOptions(t)
	for _, tc := range []struct {
		first, second string
		conflict      bool
	}{
		{"西区窗口周一开始办理吗？", "西区窗口星期一开始办理吗？", false},
		{"西区窗口周一开始办理吗？", "西区窗口周二开始办理吗？", true},
		{"Check labor coverage under the standard warranty after month six.", "Check labor coverage under the extended warranty after month six.", true},
		{"Verify the standard warranty provisions for labor after the sixth month.", "Check labor coverage under the extended warranty after month six.", true},
		{"Check labor coverage under the standard warranty after month six.", "Past six months, does the regular warranty still cover the labor?", false},
		{"Check labor coverage under the standard warranty.", "Does the warranty cover labor?", false},
		{"Use standard mode to test the warranty.", "Use extended mode to test the warranty.", false},
		{"基础保修包含人工费吗？", "延保包含人工费吗？", true},
		{"查看标准套餐的可用范围", "查看企业版套餐的可用范围", true},
	} {
		left, right := semanticEntry{Question: tc.first}, semanticEntry{Question: tc.second}
		// Old persisted profiles may have no weekday slot yet.
		leftSlots, rightSlots := semanticEntryQuestionFactSlots(left), semanticEntryQuestionFactSlots(right)
		got := legacy.constraintConflict(tc.first, tc.second) ||
			semanticEquivalenceSlotMismatch(leftSlots, rightSlots) != semanticSlotMatch
		if got != tc.conflict {
			t.Errorf("%q vs %q: conflict=%v, want %v", tc.first, tc.second, got, tc.conflict)
		}
	}
	for _, day := range []struct{ cn, en, canonical string }{
		{"周一 星期一 礼拜一", "Monday", "mon"}, {"周二 星期二 礼拜二", "Tuesday", "tue"},
		{"周三 星期三 礼拜三", "Wednesday", "wed"}, {"周四 星期四 礼拜四", "Thursday", "thu"},
		{"周五 星期五 礼拜五", "Friday", "fri"}, {"周六 星期六 礼拜六", "Saturday", "sat"},
		{"周日 周天 星期日 星期天 礼拜日 礼拜天", "Sunday", "sun"},
	} {
		if got := extractSlots(day.cn + " " + day.en)[string(slotWeekday)]; got != day.canonical {
			t.Errorf("normalized %q to %q, want %q", day.cn, got, day.canonical)
		}
	}
	if got := extractSlots("Mon fri preMonday mondayish")[string(slotWeekday)]; got != "" {
		t.Fatalf("abbreviation or substring incorrectly parsed: %q", got)
	}
}

func TestSemanticEquivalenceGuard(t *testing.T) {
	for _, tc := range []struct {
		left, right string
		conflict    bool
	}{
		{"检索早于 2025-09-18 的档案", "检索不晚于 2025-09-18 的档案", true},
		{"检索早于 2025-09-18 的档案", "检索 2025-09-18 之前的档案", false},
		{"检索不低于 9 度的观测", "检索高于 9 度的观测", true},
		{"检索温度至少 9 度的观测", "检索温度 >= 9 度的观测", false},
		{"how many readings were at most 2 m", "how many readings were less than 2 m", true},
		{"keep readings at or above ten degrees", "keep readings above ten degrees", true},
		{"keep readings at or below ten degrees", "keep readings <= ten degrees", false},
	} {
		if got := semanticComparisonConflict(tc.left, tc.right); got != tc.conflict {
			t.Errorf("%q / %q conflict = %v", tc.left, tc.right, got)
		}
	}
	if !semanticEquivalenceConstraintConflict("Totals over the last 14 days", "Totals for the previous calendar month") ||
		!semanticEquivalenceConstraintConflict("核算过去两天的差旅费", "核算上个自然月的差旅费") ||
		semanticEquivalenceConstraintConflict("统计最近七日的到访次数", "统计过去七天的到访次数") {
		t.Fatal("absolute calendar periods and rolling days must remain distinct")
	}
	if semanticWordNegatedPredicates("这里需要剔除押金") != semanticWordNegatedPredicates("这里需要不含押金") {
		t.Fatal("equivalent exclusion verbs produced different predicates")
	}
	if semanticCanonicalNegation("款项尚未确认") != semanticCanonicalNegation("款项还没确认") {
		t.Fatal("equivalent incomplete states produced different predicates")
	}
	if !semanticExplicitPolarityConflict("金额包含押金", "金额不含押金") ||
		!semanticExplicitPolarityConflict("允许共享快照", "不允许共享快照") ||
		semanticExplicitPolarityConflict("从金额中除去押金", "金额不计入押金") {
		t.Fatal("explicit polarity was not preserved")
	}
}

func TestSemanticEquivalenceInlineEvidenceFence(t *testing.T) {
	query := "Provided context: The door is blue.\nQuestion: What color is the door?"
	for _, tt := range []struct {
		document string
		conflict bool
	}{
		{"Reference material: The door is blue.\nQuery: Which color is the door?", false},
		{"Reference material: The door is red.\nQuery: Which color is the door?", true},
		{"Which color is the door?", true},
	} {
		if got := semanticEquivalenceConstraintConflict(query, tt.document); got != tt.conflict {
			t.Errorf("%q: conflict = %v, want %v", tt.document, got, tt.conflict)
		}
	}
}

func TestSemanticEquivalenceUnscopedAssertions(t *testing.T) {
	pairs := []struct {
		source, query string
	}{
		{"The gallery publishes two maps. The archived map shows the south exit. Which exit does the archive identify?",
			"The gallery publishes two maps. The archived map shows the south exit. Which exit does the live map identify?"},
		{"评定办法：先比可靠性；再按耗时排序。两项结果已经公布。 选出首位。",
			"评定办法：先比可靠性；再按耗时排序。两项结果已经公布。 选出末位。"},
		{"交接条件：甲乙均签字才可通行；缺签时等待。本次只有甲签字。能否通行？",
			"交接条件：甲乙任一签字即可通行；缺签时等待。本次只有甲签字。能否通行？"},
	}
	cache := semanticCache{opts: SemanticOptions{VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack"},
		Reranker: SemanticServiceOptions{Equivalence: true}}}
	for _, p := range pairs {
		source := cache.entryFrom(semanticTestInput("t", p.source), false)
		query := cache.entryFrom(semanticTestInput("t", p.query), false)
		again := cache.entryFrom(semanticTestInput("t", p.source), false)
		if source.PromptScope == query.PromptScope || !sameSemanticFence(source, again) ||
			source.taskContextFree || query.taskContextFree {
			t.Fatalf("incorrect inline source isolation for %q", p.source)
		}
		if !semanticEquivalenceConstraintConflict(p.source, p.query) ||
			!semanticEquivalenceConstraintConflict(p.source, "Which option should I pick?") ||
			semanticEquivalenceConstraintConflict(p.source, p.source) {
			t.Fatalf("legacy profiles were not checked for %q", p.source)
		}
	}
	for _, ordinary := range []string{
		"Where is the entrance? Give the address.",
		"你好。 请说明开放时间？",
		"The report uses v2.0. Which edition is archived?",
		"Provided context: The door is blue. The window is white.\nQuestion: What color is the door?",
	} {
		if semanticUnscopedAssertions(ordinary) {
			t.Fatalf("unexpected exact scope for %q", ordinary)
		}
	}
}

func TestSemanticEquivalenceNumericBoundVersusScope(t *testing.T) {
	query := "每位访客至多借阅 3 本书，对吗？"
	for _, tt := range []struct {
		document string
		conflict bool
	}{
		{"仅对登记访客开放借阅，对吗？", true},
		{"每位访客最多能借三本书，是这样吗？", false},
		{"每位访客只允许借三本书，对吗？", false},
		{"每位访客都可以借书，对吗？", false},
	} {
		if got := semanticNumericBoundScopeConflict(query, tt.document); got != tt.conflict {
			t.Errorf("%q: conflict = %v, want %v", tt.document, got, tt.conflict)
		}
	}
}

func TestSemanticEquivalenceDelegatesInferredSlots(t *testing.T) {
	hint := map[string]string{string(slotModel): "xml"}
	if semanticSlotMismatch(hint, nil) != semanticSlotMissing ||
		semanticSlotMismatch(hint, nil, true) != semanticSlotMatch {
		t.Fatal("an isolated inferred acronym ought to reach the equivalence model")
	}
	explicit := map[string]string{string(slotModel): "d-107"}
	if semanticSlotMismatch(explicit, nil, true) != semanticSlotMissing ||
		semanticSlotMismatch(explicit, map[string]string{string(slotModel): "d-108"}, true) != semanticSlotValueConflict ||
		semanticSlotMismatch(hint, map[string]string{string(slotModel): "csv"}, true) != semanticSlotMatch {
		t.Fatal("opaque identifiers must bind exactly, while inferred acronyms reach the judge")
	}
	left := map[string]string{string(slotQuantity): "40", string(slotQuantifier): "limited", string(slotTarget): "overview"}
	if semanticSlotMismatch(left, map[string]string{string(slotQuantity): "41"}, true) != semanticSlotValueConflict ||
		semanticSlotMismatch(left, map[string]string{string(slotQuantity): "40", string(slotTarget): "summary"}, true) != semanticSlotMatch {
		t.Fatal("numeric disagreement must veto equivalence independently of inferred target words")
	}
}

func TestSemanticEquivalenceSingleCandidateRequiresNoDistinctEligibleAnswer(t *testing.T) {
	top := semanticCandidate{entry: semanticEntry{ID: "top", Value: []byte("first")}, denseScore: .96, semantic: .96}
	other := semanticCandidate{entry: semanticEntry{ID: "other", Value: []byte("second")}, denseScore: .77, semantic: .77}
	threshold := SemanticScoreOptions{minDense: .70}
	valid := func(semanticEntry) bool { return false }
	if semanticEquivalenceSingleCandidate(semanticEntry{}, top, []semanticCandidate{top, other}, threshold, valid) {
		t.Fatal("dense lead cannot exclude an eligible answer")
	}
	if !semanticEquivalenceSingleCandidate(semanticEntry{}, top, []semanticCandidate{top, other}, threshold,
		func(entry semanticEntry) bool { return entry.ID == "other" }) {
		t.Fatal("hard-ineligible answer should not require a model document")
	}
	top.denseScore = .83
	if semanticEquivalenceSingleCandidate(semanticEntry{}, top, []semanticCandidate{top}, threshold, valid) {
		t.Fatal("lower-confidence dense top should use the normal reranker")
	}
}

func TestSemanticEquivalenceLowConfidenceRespectsCloserNegative(t *testing.T) {
	rows := []semanticCandidate{
		{entry: semanticEntry{ID: "paraphrase", Value: []byte("first")}, denseScore: .82, semantic: .82, logit: 1.9, rerank: .87},
		{entry: semanticEntry{ID: "closer", Value: []byte("second")}, denseScore: .94, semantic: .94, logit: -1.5, rerank: .18},
	}
	threshold := SemanticScoreOptions{minDense: .62, Threshold: .28}
	valid := func(semanticEntry) bool { return false }
	if semanticEquivalenceMargin(rows, semanticEntry{}, threshold, valid) != 0 {
		t.Fatal("an ambiguous lower-ranked candidate must not authorize replay")
	}
	rows[0].logit, rows[0].rerank = 2.3, .91
	if semanticEquivalenceMargin(rows, semanticEntry{}, threshold, valid) != 1 {
		t.Fatal("strong equivalence may beat a confident rejection of a different answer")
	}
	rows[0].denseScore, rows[0].semantic = .73, .73
	if semanticEquivalenceMargin(rows, semanticEntry{}, threshold, valid) != 0 {
		t.Fatal("a strong judge score alone cannot resolve a large dense disagreement")
	}
}

func TestSemanticEquivalenceRejectsRelevanceOnlyResponse(t *testing.T) {
	service := SemanticServiceOptions{Equivalence: true}
	for _, kind := range []string{"", "equivalence_log_odds"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprintf(w, `{"score_kind":%q,"results":[{"index":0,"relevance_score":2.0}]}`, kind)
		}))
		service.Endpoint = server.URL
		candidates := []semanticCandidate{{entry: semanticEntry{Question: "How old is the archive?"}}}
		err := rerank(context.Background(), service, "When was the archive created?", candidates)
		server.Close()
		if (err == nil) != (kind != "") {
			t.Fatalf("score kind %q: %v", kind, err)
		}
		if kind != "" && candidates[0].rerank < .8 {
			t.Fatal("valid log odds did not reach the ranking gate")
		}
	}
}

func TestSemanticPromptLimitBypassesLookupAndLearning(t *testing.T) {
	in := SemanticInput{Model: "mock", NormalizedMessages: []byte(`[{"role":"system","content":"` +
		strings.Repeat("上下文", 1000) + `"},{"role":"user","content":"请回答"}]`)}
	cache := &semanticCache{opts: SemanticOptions{MaxPromptTokens: 2048}, queue: make(chan semanticTask, 1)}
	o := &Orchestrator{semantic: cache, policy: DefaultPolicy()}
	if got := o.LookupSemantic(context.Background(), in).Reason; got != "prompt_too_long" {
		t.Fatalf("long lookup = %q", got)
	}
	o.StoreSemantic(in, []byte("complete response"), "text/plain")
	if len(cache.queue) != 0 || cache.lookupEmbeddings.Load() != 0 {
		t.Fatal("the prompt reached a background queue or the online model")
	}
	cache.opts.MaxPromptTokens = semanticPromptTokens(in)
	if got := cache.semanticRequestRejection(in); got != "" {
		t.Fatalf("input at the boundary failed: %s", got)
	}
	cache.opts.MaxPromptTokens = 0
	if got := cache.semanticRequestRejection(in); got != "" {
		t.Fatalf("unlimited input failed: %s", got)
	}
}

func TestSemanticExplicitMultilingualContrasts(t *testing.T) {
	for _, pair := range [][2]string{
		{"归档卷的容量是 3 GiB 吗？", "Is the archive volume 3 MiB?"},
		{"没有接地的机柜怎样登记？", "How do I register a grounded cabinet?"},
		{"查看 Cobalt 服务的状态", "Check the status of Amber service."},
		{"过去 14 天的流水", "Entries from the previous calendar month."},
		{"Export the last seven days of samples.", "导出上一个 calendar week 的样本。"},
		{"订单收货地址怎么编辑", "How do I edit the billing address on the order?"},
	} {
		if !semanticExplicitContrastConflict(pair[0], pair[1]) || !semanticExplicitContrastConflict(pair[1], pair[0]) {
			t.Errorf("unrecognized contrast: %q", pair)
		}
	}
	for _, pair := range [][2]string{
		{"归档卷的容量是 1 GiB 吗？", "Is the archive volume 1024 MiB?"},
		{"查看 Cobalt 服务的状态", "Check the status of Cobalt service."},
		{"更新收货地址", "How do I edit the shipping address?"},
		{"更新收货地址", "How do I edit the address?"},
	} {
		if semanticExplicitContrastConflict(pair[0], pair[1]) {
			t.Errorf("blocked equivalent or unspecified values: %q", pair)
		}
	}
}

func TestSemanticLongPrefixIntegration(t *testing.T) {
	rpc := semanticTestService(t)
	defer rpc.Close()
	o := newSemanticTestOrchestrator(t, rpc.URL, "enforce")
	s := o.semantic
	s.opts.MaxPromptTokens = 32768
	s.opts.ContextWindowTokens = 32768
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go o.RunSemantic(ctx)
	prefix := strings.Repeat("检", 30*1024) + " rate 7"
	input := func(history, question string) SemanticInput {
		raw := fmt.Appendf(nil, `[{"role":"system","content":%q},{"role":"user","content":%q}]`, history, question)
		normalized, err := NormalizeMessages(raw)
		if err != nil {
			t.Fatal(err)
		}
		return SemanticInput{TenantID: "test", Model: "mock", NormalizedMessages: normalized,
			Extra: map[string]string{"long_prompt_prefix": LongPromptPrefixScope(raw)}}
	}
	anchor := input(prefix, "How can I reset my plan?")
	o.StoreSemantic(anchor, []byte("Answer from the origin"), "text/plain")
	waitForSemanticStore(t, o)
	query := input(prefix, "How do I reset my plan?")
	if got := o.LookupSemantic(context.Background(), query); !got.Hit {
		t.Fatalf("shared 30K context failed L3 lookup: reason=%q stage=%q", got.Reason, got.Stage1)
	}
	for _, history := range []string{prefix[:len(prefix)-1] + "8", prefix + " "} {
		changed := input(history, "How do I reset my plan?")
		if got := o.LookupSemantic(context.Background(), changed); got.Hit {
			t.Fatal("changed long context reused a cached answer")
		}
	}
	long := semanticTestInput("test", strings.Repeat("问", 20*1024))
	if got := o.LookupSemantic(context.Background(), long).Reason; got != "guard_question_too_long" {
		t.Fatalf("oversized question gate = %q", got)
	}
}

func TestSemanticTemporalRequestKeepsStaticRuleWording(t *testing.T) {
	cache := semanticCache{opts: SemanticOptions{SingleTurnOnly: true, SkipTemporal: true, Reranker: SemanticServiceOptions{Equivalence: true}}}
	for _, tc := range []struct {
		text    string
		allowed bool
	}{
		{"现在还在试用期，如何申请转正？", true},
		{"目前启用的目录如何导出？", true},
		{"现在几点？", false},
		{"今天的天气怎么样？", false},
		{"What's the current exchange rate?", false},
	} {
		in := SemanticInput{NormalizedMessages: fmt.Appendf(nil, `[{"role":"user","content":%q}]`, tc.text)}
		if got := cache.semanticRequestAllowed(in); got != tc.allowed {
			t.Errorf("%q allowed = %v", tc.text, got)
		}
	}
}

func TestSemanticOnlineLookupPreemptsProfileEmbedding(t *testing.T) {
	cache := &semanticCache{}
	ctx, release, ok := cache.beginBackgroundEmbedding(context.Background())
	if !ok {
		t.Fatal("idle background work was declined")
	}
	cache.beginProfileLookup()
	if !errors.Is(context.Cause(ctx), errSemanticProfileEmbeddingDeferred) {
		t.Fatal("online lookup did not preempt a running profile embedding")
	}
	release()
	if _, _, ok := cache.beginBackgroundEmbedding(context.Background()); ok {
		t.Fatal("active online lookup admitted new profile embedding")
	}
	cache.endProfileLookup()
	if _, release, ok := cache.beginBackgroundEmbedding(context.Background()); ok {
		release()
	} else {
		t.Fatal("foreground completion did not reopen background work")
	}
}

func TestSemanticEquivalenceExplicitOutputAndState(t *testing.T) {
	for _, tc := range []struct {
		left, right string
		conflict    bool
	}{
		{"将审计条目导出为 JSON 文件。", "将审计条目导出为 XML 文件。", true},
		{"将审计条目导出为 XML 文件。", "按 XML 格式导出审计条目。", false},
		{"把网页翻译成德文。", "把网页翻译成法语。", true},
		{"把网页翻译成德文。", "把网页翻译成德语。", false},
		{"将这段答复翻译为意大利语。", "将这段答复总结成意大利文。", true},
		{"查询报告已归档时的查看权限。", "查询报告未归档时的查看权限。", true},
		{"查询报告尚未归档时的查看权限。", "查询报告还没归档时的查看权限。", false},
	} {
		if got := semanticEquivalenceConstraintConflict(tc.left, tc.right); got != tc.conflict {
			t.Errorf("%q / %q conflict = %v", tc.left, tc.right, got)
		}
	}
}

func TestSemanticEquivalenceExplicitBusinessProperties(t *testing.T) {
	legacy := legacyBenchmarkOptions(t)
	for _, tc := range []struct {
		name, query, equivalent, conflicting string
	}{
		{"predicate action", "报告已经完成归档，如何审阅", "查询已归档报告的审阅方式", "报告尚未归档时怎么审阅"},
		{"independent states", "此门诊完成缴费，还没进去看，如何拿收据？", "未看诊且已支付时的收据领取", "已缴费并且已就诊时怎么拿收据"},
		{"unbroken states", "已缴费未就诊，凭证在哪里补领", "缴过费但尚未看诊，哪里重新领取凭证", "补领已就诊且完成缴费的凭证"},
		{"tax basis", "Compute the pre-tax total", "算不含税总额", "求含税总额"},
		{"tax abbreviation", "Get the total excl. tax", "What is the balance before tax?", "Total incl. tax"},
		{"payment state", "未缴上门费怎么改约", "How to reschedule if the service fee is not yet paid?", "已经支付上门费，如何改约"},
		{"payment state paid", "已缴的服务费用如何核对？", "What is the status of the paid service fees?", "Unpaid service fees"},
		{"departure", "火车开车前能改签吗", "尚未发车时可以改签吗", "改签必须在开车后吗"},
		{"deadline", "截止前能提交吗", "请说明到期之前的提交规则", "截止后提交的规则"},
		{"withdrawal", "退选前的审批流程", "What approval is required before dropping a class? 退选之前。", "退选后如何补办审批"},
		{"withdrawal window", "请提供本科阶段在补退选窗口内撤销已选公共选修课程的手续。", "查询本科生在补退选期间退掉已选公共选修课的申请流程。", "查询本科生在补退选结束后退掉已选公共选修课的申请流程。"},
		{"withdrawal before opening", "How can I make a change during the course withdrawal period?", "查询补退选时段内更改申请的方法", "How can I make a change before the add/drop window opens?"},
		{"mixed-language window", "本科 public elective 已选上，add/drop period 里怎么 drop？", "How do I drop a public elective in the add/drop period?", "How do I drop a public elective after the add/drop period?"},
		{"maintenance window", "如何在维护时间窗内查看状态？", "Check the status within the maintenance window", "Check the status after the maintenance period ends"},
		{"maintenance window overlap", "Check the status before the maintenance window closes", "查询检修窗口内的状态", "Check the status after the maintenance window closes"},
		{"end", "咨询活动结束前的退款", "活动结束以前怎样退款", "活动结束后如何退费"},
		{"backup mode", "增量备份保留多久", "Retention for incremental backups", "Retention for full backups"},
		{"lifecycle", "暂停工作区的订阅", "Suspend the subscription for this workspace", "Cancel the workspace subscription"},
		{"lifecycle duration", "专业版先停一个月，原来的数据能留吗？ 请按题目要求作答。", "暂停专业版订阅1个月期间能保留数据吗？", "查询暂停专业版订阅三个月后数据保留的规则。"},
		{"lifecycle duration cross-language", "暂停账号三个月后能恢复使用吗？", "Can I restore it if I suspend the account for three months?", "Can I restore it if I suspend the account for 1 month?"},
		{"lifecycle fixed duration", "该账号暂停一周后怎么恢复？", "How can I resume if I pause my account for seven days?", "How can I resume if I pause my account for 14 days?"},
		{"data action", "Erase outdated customer data", "删除过期的客户数据", "匿名化过期的客户数据"},
		{"return scope", "部分退货流程", "How can I make a partial return?", "Process a full return"},
		{"refund scope", "如何办理全额退款", "How can I receive a full refund?", "办理部分退款的入口"},
		{"receipt reprint order", "请定位同一门诊已完成缴费、尚未就诊场景下的缴费凭证补打窗口。", "同一家门诊缴费后还未看诊，去哪里补印缴费收据？", "查询同一家门诊已缴费但未就诊时办理缴费退费的窗口。"},
		{"receipt reprint English", "Where is the voucher reprint counter?", "Where can I reprint the paid receipt?", "Where do I request a refund?"},
		{"masked identifier", "CSV 里的手机号码，头尾留着，把中间四位挡上。 请按题目要求作答。", "导出 CSV 时只给联系人手机号的中间四位加掩码。", "在 CSV 导出前对联系人证件号只遮蔽中间四位。"},
		{"masked identifier cross-language", "Redact the middle four digits of the phone number.", "对手机号码的中间四位进行脱敏。", "Mask the middle four digits of the passport number."},
		{"granularity minute", "每分钟调用上限", "Rate limit per minute", "Rate limit per hour"},
		{"granularity hour", "每小时的调用配额", "Quota per hour", "Quota per day"},
		{"granularity daily", "每日额度", "Quota per day", "每分钟额度"},
		{"warranty coverage", "Will the warranty cover labor?", "保障是否涵盖人工费", "Will the warranty cover parts?"},
		{"course category", "公选课怎么退", "公共选修课的退选步骤", "专业必修课的退选步骤"},
		{"paired state", "外箱破损但商品完好怎么理赔", "The outer box was damaged, the goods are intact. How do I file a claim?", "货物破损、包装完好时如何理赔？外箱完好。"},
		{"comparison", "Find escalation rules over 8°C", "Find escalation rules above 8°C", "Find escalation rules at or above 8°C"},
		{"format position", "Provide a TSV export for active accounts", "Export active accounts as a TSV file", "Export active accounts as a CSV file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conflict := func(a, b string) bool {
				return legacy.constraintConflict(a, b) || semanticComparisonConflict(a, b) ||
					semanticExplicitPolarityConflict(a, b)
			}
			if conflict(tc.query, tc.equivalent) || conflict(tc.equivalent, tc.query) {
				t.Errorf("equivalent requests conflict: %q / %q", tc.query, tc.equivalent)
			}
			if !conflict(tc.query, tc.conflicting) || !conflict(tc.conflicting, tc.query) {
				t.Errorf("conflicting requests passed: %q / %q", tc.query, tc.conflicting)
			}
		})
	}
	if legacy.constraintConflict("请给前端添加一个输入框", "前端增加一个输入框") ||
		legacy.constraintConflict("列出仓库后门的开放时间", "后门什么时候对外开放") ||
		legacy.constraintConflict("查询检修窗口内的状态", "查询补退选结束后的状态") ||
		legacy.constraintConflict("按手机号查联系人的城市", "按证件号查联系人的城市") {
		t.Error("unscoped words asserted a hard property")
	}
}

func TestSemanticDurationBoundScope(t *testing.T) {
	for _, tc := range []struct {
		a, b     string
		conflict bool
	}{
		{"已结算、用现金付款的订单，退款到账用时小于3天的是哪个回执档次？", "查询已结算订单退款的到账时间，付款渠道为现金。", true},
		{"退款到账用时不超过三天，对应的回执是什么？", "退款到账用时至多三天，对应的回执是什么？", false},
		{"Which refunds arrive in less than three days?", "When will refunds arrive?", true},
		{"Which refunds arrive in less than three days?", "Which refunds arrive in under three days?", false},
	} {
		a := semanticEquivalenceConstraintConflict(tc.a, tc.b)
		b := semanticEquivalenceConstraintConflict(tc.b, tc.a)
		if a != tc.conflict || b != tc.conflict {
			t.Errorf("%q / %q: forward=%t reverse=%t want=%t", tc.a, tc.b, a, b, tc.conflict)
		}
	}
}

func TestSemanticSettlementStateGuard(t *testing.T) {
	legacy := legacyBenchmarkOptions(t)
	settled := []string{
		"订单已结算", "订单已经结算", "这笔订单已经结算", "这笔订单已完成结算",
		"这笔订单的结算已经完成", "订单的结算已完成", "现在订单已经结算完了",
	}
	for _, state := range settled {
		paid := state + "，用现金付款。请核对退款时间。"
		for _, other := range []string{"订单待审核", "订单还未结算", "结算尚未完成"} {
			changed := other + "，用现金付款。请核对退款时间。"
			if !legacy.constraintConflict(paid, changed) || !legacy.constraintConflict(changed, paid) {
				t.Errorf("opposing states passed: %q / %q", paid, changed)
			}
		}
		same := "请核对已结算、用现金付款的订单退款时间。"
		if legacy.constraintConflict(paid, same) || legacy.constraintConflict(same, paid) {
			t.Errorf("equivalent settlement wording rejected: %q / %q", paid, same)
		}
	}
	if !legacy.constraintConflict("Refund ETA for a settled cash order.", "Refund ETA for a not yet settled cash order.") {
		t.Fatal("opposing English settlement states passed")
	}
}

func TestSemanticPaymentChannelGuard(t *testing.T) {
	legacy := legacyBenchmarkOptions(t)
	channels := [][]string{
		{"信用卡", "credit card"},
		{"借记卡", "储蓄卡", "debit card"},
		{"电子钱包", "digital wallet", "e-wallet"},
		{"微信支付", "微信付款", "WeChat Pay"},
		{"支付宝", "Alipay"},
		{"网上银行", "网银", "online banking", "internet banking", "e-banking"},
		{"银行转账", "对公转账", "电汇", "bank transfer", "wire transfer"},
		{"银联", "云闪付", "UnionPay"},
		{"现金", "cash"},
		{"Apple Pay"},
		{"PayPal"},
	}
	for i, aliases := range channels {
		for _, alias := range aliases {
			left := "已结算订单通过" + alias + "支付，退款入口在哪？"
			for j, channel := range channels {
				right := "怎么给使用" + channel[0] + "付款的已结算订单退款？"
				want := i != j
				if forward, reverse := legacy.constraintConflict(left, right), legacy.constraintConflict(right, left); forward != want || reverse != want {
					t.Errorf("%q / %q: forward=%t, reverse=%t, want %t", alias, channel[0], forward, reverse, want)
				}
			}
		}
	}
}

func TestSemanticLifecycleDurationScope(t *testing.T) {
	for _, text := range []string{
		"专业版先停一个月，原来的数据能留吗？",
		"暂停专业版订阅1个月期间能保留数据吗？",
		"Pause my subscription for a month.",
	} {
		if kind, value := semanticLifecycleDuration(text); kind != "calendar_month" || value != "1" {
			t.Errorf("calendar duration in %q: %s/%s", text, kind, value)
		}
	}
	for _, text := range []string{
		"暂停订阅，3个月内可以导出数据吗？",
		"暂停订阅后数据保留三个月。",
		"暂停订阅一个月或三个月会有什么差别？",
		"Pause the account for one month or three months.",
	} {
		if kind, value := semanticLifecycleDuration(text); kind != "" || value != "" {
			t.Errorf("ambiguous or unbound duration in %q: %s/%s", text, kind, value)
		}
	}
	if semanticEquivalenceConstraintConflict("暂停订阅一个月再恢复", "Pause the subscription for 30 days, then restore it.") {
		t.Error("calendar and fixed duration units were conflated")
	}
}

func TestSemanticEquivalenceTargetLanguage(t *testing.T) {
	for _, tc := range []struct {
		left, right string
		conflict    bool
	}{
		{"把展签翻译成日文。", "‘请勿触摸’用英语怎么说？", true},
		{"把展签译为法语。", "请用英文回答。", true},
		{"请把展签写成德文。", "How do you say this in German?", false},
		{"把展签翻成英文。", "请用英语表达。", false},
		{"把展签总结成英文要点。", "‘限时参观’用英语怎么说？", true},
		{"How do you say this in Japanese?", "Translate it from Japanese into Korean.", true},
		{"把展签译为中文。", `Translate "write this in French" into Chinese.`, false},
		{"法语展签的原句是什么？", "请翻译一下展签。", false},
		{"用英文语料查找展签。", "请用中文解释。", false},
		{"Explain currency in English history.", "请用日语说明。", false},
	} {
		if got := semanticEquivalenceConstraintConflict(tc.left, tc.right); got != tc.conflict {
			t.Errorf("%q / %q conflict = %v, want %v", tc.left, tc.right, got, tc.conflict)
		}
	}
}

func TestSemanticEquivalenceMarginKeepsConfidentPairsDistinct(t *testing.T) {
	candidates := []semanticCandidate{
		{entry: semanticEntry{Question: "What year?", Value: []byte("2026"), ContentType: "text/plain"}, semantic: .8, logit: 7, rerank: rerankProbability(7)},
		{entry: semanticEntry{Question: "When?", Value: []byte("2025"), ContentType: "text/plain"}, semantic: .85, logit: 5, rerank: rerankProbability(5)},
	}
	finalizeCandidates(candidates, true)
	if candidates[0].logit != 7 {
		t.Fatal("confidence scores were reordered by near-saturated probabilities")
	}
	if got := semanticEquivalenceMargin(candidates, semanticEntry{}, SemanticScoreOptions{Threshold: .55}, func(semanticEntry) bool { return false }); got < .7 {
		t.Errorf("log-odds margin = %g", got)
	}
}

func TestSemanticNearNeighborMissSuppressesOnlyBoundLearning(t *testing.T) {
	cache := &semanticCache{opts: SemanticOptions{Mode: "enforce", SuppressAmbiguousWriteback: true}}
	in := SemanticInput{NormalizedMessages: []byte("[1]")}
	miss := cache.bindAmbiguousWriteback(in, SemanticLookupResult{Reason: "slot_conflict", closeNeighborMiss: true})
	if !cache.suppressAmbiguousWriteback(in, []SemanticLookupResult{miss}) {
		t.Fatal("unproved near neighbor queued another semantic profile")
	}
	if cache.suppressAmbiguousWriteback(SemanticInput{NormalizedMessages: []byte("[2]")}, []SemanticLookupResult{miss}) {
		t.Fatal("suppression affected a different input")
	}
	distant := cache.bindAmbiguousWriteback(in, SemanticLookupResult{Reason: "low_score"})
	if cache.suppressAmbiguousWriteback(in, []SemanticLookupResult{distant}) {
		t.Fatal("a distant new intent cannot be learned")
	}
}

func TestSemanticEquivalenceDelimitedFormats(t *testing.T) {
	for _, tc := range []struct {
		left, right string
		conflict    bool
	}{
		{"将数据导出为 TSV 文件。", "把数据输出成一份制表符分隔的文件。", false},
		{"将数据导出为 CSV 文件。", "把数据输出成一份制表符分隔的文件。", true},
		{"把记录导出为 CSV 文件。", "使用分号分隔的记录文件。", true},
		{"输出为 CSV 文件，分号作分隔符。", "输出分号分隔的文件。", false},
		{"output the records as TSV", "save the records as a tab-delimited file", false},
		{"output the records as CSV", "save the records as a pipe-separated file", true},
	} {
		if got := semanticEquivalenceConstraintConflict(tc.left, tc.right); got != tc.conflict {
			t.Errorf("%q / %q conflict = %v", tc.left, tc.right, got)
		}
	}
}
