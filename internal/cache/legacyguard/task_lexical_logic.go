package legacyguard

import (
	"math/big"
	"regexp"
)

// These are typed clause productions, not complete-question templates. Their
// subject/predicate/request lexemes compose independently, and every matched
// clause owns its full span. Unrecognized clauses cannot become filler.
const (
	lexicalAccount       = `(?:本|该|这个|当前)?账户`
	lexicalQuota         = `(?:可用|现有|当前可用|当前)?额度`
	lexicalGE            = `(?:达到至少|大于或等于|大于等于|不少于|不低于|不小于|不得低于|至少达到|至少为?|达到)`
	lexicalLE            = `(?:小于或等于|小于等于|不大于|不高于|不得高于|至多达到|至多为?)`
	lexicalAnd           = `(?:并且|而且|且|和)`
	lexicalTaskAsk       = `(?:请)?(?:给出判断|作出判断|作出判定|核验|核查|检验|判定|判断|审核|检查|求)`
	lexicalRequiredState = `(?:账户(?P<required>` + semanticRelationState + `)|(?P<required>` + semanticRelationState + `)账户)`
	lexicalRequiredQuota = lexicalQuota + `(?P<cmp>` + lexicalGE + `)(?P<minimum>` + semanticRelationNumber + `)`
	lexicalSetLabel      = `(?:名单|清单|集合)`
)

var (
	lexicalAccountIff = regexp.MustCompile(`(?:(?:本次|这次|此次)?操作(?:获准|允许|准许|放行)的(?:充要条件|必要且充分条件)(?:是|为)|允许操作的(?:充要条件|必要且充分条件)(?:是|为)|操作允许当且仅当)` +
		lexicalAccount + `(?P<required>` + semanticRelationState + `)` + lexicalAnd + lexicalQuota + `(?P<cmp>` + lexicalGE + `)(?P<minimum>` + semanticRelationNumber + `)(?:或以上)?`)
	lexicalAccountBooleanRule   = regexp.MustCompile(`是否(?:准许|允许|批准)(?:此次|本次|这次)?操作[，,]由[“"]` + lexicalQuota + `(?P<cmp>` + lexicalGE + `)(?P<minimum>` + semanticRelationNumber + `)[”"]和[“"]` + lexicalAccount + `(?P<required>` + semanticRelationState + `)[”"]这两个条件的合取完全决定`)
	lexicalAccountGiven         = regexp.MustCompile(`(?:` + lexicalAccount + `(?:目前)?(?:状态(?:为|是))?|(?:当前)?状态(?:为|是)?)(?P<actual>` + semanticRelationState + `)`)
	lexicalAccountQuotaAndState = regexp.MustCompile(lexicalQuota + `(?:为|是)?(?P<quota>` + semanticRelationNumber + `)的这个账户目前(?P<actual>` + semanticRelationState + `)`)
	lexicalQuotaGiven           = regexp.MustCompile(`(?:手头|资料显示|待审核的账户)?` + lexicalQuota + `(?:为|是)?(?P<quota>` + semanticRelationNumber + `)`)
	lexicalGivenHeader          = regexp.MustCompile(`(?:(?:当前|现有|本次)?(?:资料|信息)(?:先)?给出|先看本次账户资料)[:：]`)
	lexicalDecisionAsk          = regexp.MustCompile(lexicalTaskAsk + `(?:本次|这次|此次)?(?:可否操作|能否操作|是否操作|审核结果|结果|结论|操作|申请)?`)
	lexicalSetDefinition        = regexp.MustCompile(`(?:全部(?:准许|允许)的?(?:数量)?取值|完整(?:(?:许可|允许|准许)` + lexicalSetLabel + `|白名单)(?:已经列好[，,])?)(?:为|是)(?P<members>` + semanticRelationList + `)`)
	lexicalSetBranches          = regexp.MustCompile(`(?:(?:属于其中|在名单中|属于集合)(?:便|就|即)通过[，,](?:除此之外|其余|不属于)(?:均|都|即)不通过|` + lexicalSetLabel + `内一律通过[，,]` + lexicalSetLabel + `外一律不通过)`)
	lexicalSetWhitelistPolicy   = regexp.MustCompile(`仅名单内数量通过审核`)
	lexicalSetRequest           = regexp.MustCompile(`(?:(?:本次|这次|此次|当前|待判)(?:待审核的)?)?(?:请求量|请求数量|请求数|数量)(?:记为|为|是)?(?P<request>` + semanticRelationNumber + `)(?:是否在白名单内|能否获批|应如何判断)?`)
	lexicalIntervalBounds       = regexp.MustCompile(`(?:完整准入标准|完整准入条件)(?:是|为)(?:数值|读数)?(?P<lower_cmp>` + lexicalGE + `)(?P<lower>` + semanticRelationNumber + `)[，,](?:也|且|并且)?(?P<upper_cmp>` + lexicalLE + `)(?P<upper>` + semanticRelationNumber + `)`)
	lexicalIntervalBranches     = regexp.MustCompile(`满足这两条(?:便|就)允许[，,]否则不允许`)
	lexicalIntervalDefinition   = regexp.MustCompile(`仅\[(?P<lower>` + semanticRelationNumber + `)[,，](?P<upper>` + semanticRelationNumber + `)\]这一含两端的数值段可以获准[，,]且该段内全部允许`)
	lexicalIntervalReading      = regexp.MustCompile(`(?:(?:请)?(?:审核|检查))?(?:(?:本次|这次|当前|现有)的?)?读数(?:为|是)?(?P<reading>` + semanticRelationNumber + `)`)
	lexicalIntervalAsk          = regexp.MustCompile(`(?:请)?(?:依此|据此)?(?:作出判断|给出判断|判断|审核|判定)`)
	lexicalTimeStart            = regexp.MustCompile(`(?:(?:任务|工作|它)(?:在|从))?第(?P<day>` + semanticRelationNumber + `)天(?:的)?(?P<hour>\d{1,2})[:：](?P<minute>\d{2})(?:开始|启动|开工)`)
	lexicalTimeStartPoint       = regexp.MustCompile(`(?:起点|开始时刻)(?:为|是)第(?P<day>` + semanticRelationNumber + `)天(?:的)?(?P<hour>\d{1,2})[:：](?P<minute>\d{2})`)
	lexicalTimeEnd              = regexp.MustCompile(`(?:完成|结束)时刻(?:为|是)第(?P<day>` + semanticRelationNumber + `)天(?:的)?(?P<hour>\d{1,2})[:：](?P<minute>\d{2})`)
	lexicalTimeOrigin           = regexp.MustCompile(`(?:起始日期编号|开始当天编号|开工当天编号)(?:为|是)第(?P<day>` + semanticRelationNumber + `)天`)
	lexicalTimeDurationRE       = regexp.MustCompile(`(?:(?:任务|工作)(?:要)?)?(?:连续)?(?:运行|执行|进行|持续|耗时|用时)(?P<duration>` + semanticRelationNumber + `)(?P<duration_unit>分钟|小时)`)
	lexicalTimeAskEnd           = regexp.MustCompile(`(?:(?:请|要)?(?:计算|确定|给出|填写|求))?(?:该|其|这个)?(?:(?:任务|工作|它|运行)(?:在|的)?)?(?:哪天何时(?:完成|结束)|(?:完成|结束)(?:的)?(?:天数和时刻|天数与钟点|时刻|时间))(?:待填写)?`)
	lexicalTimeAskStart         = regexp.MustCompile(`(?:(?:请|要)?(?:计算|确定|给出|填写|求))?(?:(?:任务|工作|它|运行)(?:在|的)?)?(?:哪天何时开始|开始(?:的)?(?:天数和时刻|天数与钟点|时刻|时间))(?:待填写)?`)
	lexicalTariffBaseInclusive  = regexp.MustCompile(`(?:重量|包裹重)(?:在|为)(?P<base>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)以内(?:含端点)?(?:时)?(?:一律|统一|只)?(?:收取|收费|收)(?P<fee>` + semanticRelationNumber + `)元`)
	lexicalTariffBaseContains   = regexp.MustCompile(`前(?P<base>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)(?:含在|包含在)(?P<fee>` + semanticRelationNumber + `)元基础费内`)
	lexicalTariffBelowBase      = regexp.MustCompile(`不足或等于此重量也只收基础费`)
	lexicalTariffExtraExplicit  = regexp.MustCompile(`仅超过(?P<base_echo>` + semanticRelationNumber + `)(?P<base_echo_unit>` + semanticTariffUnit + `)的(?:那)?部分(?:另收|加收)每(?P<rate_unit>` + semanticTariffUnit + `)(?P<rate>` + semanticRelationNumber + `)元`)
	lexicalTariffExtraReference = regexp.MustCompile(`(?:多出的重量|超出部分)每(?P<rate_unit>` + semanticTariffUnit + `)(?:另收|加收|加|收)(?P<rate>` + semanticRelationNumber + `)元`)
	lexicalTariffUsage          = regexp.MustCompile(`(?:包裹|本件|这件)(?:的)?(?:实际)?(?:重量|重)(?:为|是)?(?P<usage>` + semanticRelationNumber + `)(?P<usage_unit>` + semanticTariffUnit + `)`)
	lexicalTariffAsk            = regexp.MustCompile(`(?:运单)?(?:请|要)?(?:核算|计算|给出|填写|填|求|确定)(?:总)?(?:运费|费用)`)
)

var lexicalPermissionProductions = []*regexp.Regexp{
	regexp.MustCompile(`完整权限规则要求` + lexicalRequiredQuota + `与` + lexicalRequiredState + `同时成立[，,]此时且仅此时允许`),
	regexp.MustCompile(`规则是只有` + lexicalRequiredState + `且` + lexicalRequiredQuota + `才准许[，,]两项都达到便准许`),
	regexp.MustCompile(`规定` + lexicalRequiredQuota + `且` + lexicalRequiredState + `就允许[，,]任一条件不成立便拒绝`),
	regexp.MustCompile(`完整判断标准规定[:：]` + lexicalRequiredState + `且` + lexicalRequiredQuota + `为允许操作的必要充分条件`),
	regexp.MustCompile(`如且仅如` + lexicalRequiredState + `并满足` + lexicalRequiredQuota + `[，,]操作才能获准`),
	regexp.MustCompile(`允许操作当且仅当既(?P<required>` + semanticRelationState + `)账户又有至少(?P<minimum>` + semanticRelationNumber + `)的可用额度`),
}

var lexicalClosedSetProductions = []*regexp.Regexp{
	regexp.MustCompile(`数量必须属于(?P<members>` + semanticRelationList + `)才能通过[，,]并且属于该集合的数量都能通过`),
	regexp.MustCompile(`审核只以数量是否在(?P<members>` + semanticRelationList + `)内为依据[:：]在集合中是通过的充分且必要条件`),
	regexp.MustCompile(`数量审核使用封闭清单(?P<members>` + semanticRelationList + `)[:：]只有所列取值能通过[，,]所列取值也全部通过`),
	regexp.MustCompile(`可通过的数量范围是枚举集合(?P<members>` + semanticRelationList + `)本身[，,]未列出的任何数量都不通过`),
	regexp.MustCompile(`允许数量由集合(?P<members>` + semanticRelationList + `)完整给定[，,]属于集合即通过[，,]不属于即不通过`),
	regexp.MustCompile(`通过当且仅当该数与集合(?P<members>` + semanticRelationList + `)中的某个元素相等[，,]其他情况不通过`),
	regexp.MustCompile(`检验时以(?P<members>` + semanticRelationList + `)作为全部可通过数量[，,]任何未列出的值均不能通过`),
}

var lexicalSetScalarAsk = regexp.MustCompile(lexicalTaskAsk + `(?:对)?(?:请求数|请求量|数量)?(?P<request>` + semanticRelationNumber + `)(?:的审核结论|的结论)?`)

var lexicalClosedIntervalProductions = []*regexp.Regexp{
	regexp.MustCompile(`(?:判定时只使用|采用)?从(?P<lower>` + semanticRelationNumber + `)到(?P<upper>` + semanticRelationNumber + `)的闭区间[:：]区间内全部允许[，,]区间外全部不允许`),
	regexp.MustCompile(`采用的完整规则为[:：](?P<lower_cmp>` + lexicalGE + `)(?P<lower>` + semanticRelationNumber + `)且(?P<upper_cmp>` + lexicalLE + `)(?P<upper>` + semanticRelationNumber + `)就允许[，,]其余数值不允许`),
	regexp.MustCompile(`允许当且仅当它落在\[(?P<lower>` + semanticRelationNumber + `)[,，](?P<upper>` + semanticRelationNumber + `)\]内[，,]两个边界值也都允许`),
	regexp.MustCompile(`限制要求(?P<lower_cmp>` + lexicalGE + `)(?P<lower>` + semanticRelationNumber + `)并且(?P<upper_cmp>` + lexicalLE + `)(?P<upper>` + semanticRelationNumber + `)[，,]同时满足即允许[，,]未同时满足即不允许`),
	regexp.MustCompile(`范围下限设为(?P<lower>` + semanticRelationNumber + `)[、，,]上限设为(?P<upper>` + semanticRelationNumber + `)[，,]两端均算在允许范围内[，,]范围以外均禁止`),
	regexp.MustCompile(`读数的允许集合由闭区间\[(?P<lower>` + semanticRelationNumber + `)[,，](?P<upper>` + semanticRelationNumber + `)\]完整给出`),
	regexp.MustCompile(`数值(?P<lower_cmp>` + lexicalGE + `)(?P<lower>` + semanticRelationNumber + `)且(?P<upper_cmp>` + lexicalLE + `)(?P<upper>` + semanticRelationNumber + `)是允许的充要条件`),
	regexp.MustCompile(`准入取决于是否在含边界的范围内[:：]从(?P<lower>` + semanticRelationNumber + `)到(?P<upper>` + semanticRelationNumber + `)都允许[，,]其他值都不允许`),
}

var lexicalIntervalValue = regexp.MustCompile(`(?:(?:请)?(?:审核|判断|判定))?(?:(?:本次|这次|当前|现要判定)(?:的)?)?(?:读数|数值|值|待判断值|测得)(?:为|是)?(?P<reading>` + semanticRelationNumber + `)(?:是否可被允许|是否属于这一允许范围|应如何判断|的准入结论)?`)
var lexicalIntervalScalarAsk = regexp.MustCompile(`(?:检查|求读数)(?P<reading>` + semanticRelationNumber + `)(?:能否通过范围限制|的准入结论)`)

var (
	lexicalTimeStartDeclaration = regexp.MustCompile(`(?:开工时刻|最初的时间点)(?:为|是)第(?P<day>` + semanticRelationNumber + `)天(?:的)?(?P<hour>\d{1,2})[:：](?P<minute>\d{2})`)
	lexicalTimeStartCount       = regexp.MustCompile(`从编号为第(?P<day>` + semanticRelationNumber + `)天的(?P<hour>\d{1,2})[:：](?P<minute>\d{2})起算`)
	lexicalTimeDayOrigin        = regexp.MustCompile(`(?:以|已知)?(?:任务的起始日|开始那天|启动当日|启动当天|开始当天)(?:编号为|记作|记为|称|为)第(?P<day>` + semanticRelationNumber + `)天`)
	lexicalTimeClockOnly        = regexp.MustCompile(`(?:(?:一项)?任务从|启动时钟为|开始钟点是|时刻为)(?P<hour>\d{1,2})[:：](?P<minute>\d{2})(?:启动)?`)
	lexicalTimeElapsed          = regexp.MustCompile(`(?:(?:任务|工作)(?:的)?|结束由|从此刻|其)?(?:随后)?(?:不间断|连续)?(?:持续时间(?:为|是)|时长为|运行|执行|进行|经过|计时|用时)(?P<duration>` + semanticRelationNumber + `)(?P<duration_unit>分钟|小时)(?:即完成|到结束|确定)?`)
	lexicalTimeElapsedFirst     = regexp.MustCompile(`(?P<duration>` + semanticRelationNumber + `)(?P<duration_unit>分钟|小时)后任务结束`)
	lexicalTimeAddition         = regexp.MustCompile(`请将(?P<duration>` + semanticRelationNumber + `)(?P<duration_unit>分钟|小时)的连续耗时加到第(?P<day>` + semanticRelationNumber + `)天(?P<hour>\d{1,2})[:：](?P<minute>\d{2})这一开始时刻上`)
	lexicalTimeEndResult        = regexp.MustCompile(`(?:(?:请)?(?:得到|求|填写|计算))?(?:该|此时的|最终的)?(?:完成的|结束的)?(?:日期编号与钟点|日期编号和钟点|天数编号和时钟时间|天数及时间|第几天及几点几分)|结束是第几天几点`)
	lexicalTimeCalendar         = regexp.MustCompile(`跨过零点时天数随之递增`)
)

const lexicalExcessWeight = `(?:超重部分|超出部分|余下重量|超过的重量|多出的重量|超出的千克数|超出重量|重于此门槛的部分|高出这个重量的部分)`

var (
	lexicalTariffBaseCovered    = regexp.MustCompile(`(?:基础收费|基础运费|基础费)(?:为)?(?P<fee>` + semanticRelationNumber + `)元(?:覆盖|包住)(?:不多于|不超过)(?P<base>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)的(?:重量|部分)`)
	lexicalTariffBaseUnder      = regexp.MustCompile(`(?:整件在|规则完整如下[:：]不超过)?(?P<base>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)(?:及以下|以内)(?:收费|收|统一)(?P<fee>` + semanticRelationNumber + `)元`)
	lexicalTariffFee            = regexp.MustCompile(`(?:基础(?:运费|费用|收费|费)(?:为|是)?|费用从)(?P<fee>` + semanticRelationNumber + `)元(?:起)?`)
	lexicalTariffCoverage       = regexp.MustCompile(`(?:这笔费用(?:包含|覆盖)(?:至多|不超过)|对应不超过)(?P<base>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)(?:的包裹)?`)
	lexicalTariffComposed       = regexp.MustCompile(`收费由覆盖前(?P<base>` + semanticRelationNumber + `)(?P<unit>` + semanticTariffUnit + `)的(?P<fee>` + semanticRelationNumber + `)元及超出部分每(?P<rate_unit>` + semanticTariffUnit + `)(?P<rate>` + semanticRelationNumber + `)元组成`)
	lexicalTariffExtra          = regexp.MustCompile(`(?:(?:若更重|超过时)[，,])?(?:只将|只有|另按)?` + lexicalExcessWeight + `(?:的部分)?(?:才)?(?:按|以)?每(?P<rate_unit>` + semanticTariffUnit + `)(?:另计|另收|加收|加)?(?P<rate>` + semanticRelationNumber + `)元(?:追加|计价|计费并加到基础费|加到基础费上)?`)
	lexicalTariffBelowReference = regexp.MustCompile(`(?:未超出时只收基础费|未超重则不追加|超出时基础费照收)`)
	lexicalTariffWeightSubject  = regexp.MustCompile(`(?:(?:待核实总运费的|本次|现有)?(?:包裹|待寄件)(?:重量|重)?(?:为)?|对于)(?P<usage>` + semanticRelationNumber + `)(?P<usage_unit>` + semanticTariffUnit + `)(?:包裹)?`)
	lexicalTariffWeightRequest  = regexp.MustCompile(`(?:需要结算一个|请给出这件)(?P<usage>` + semanticRelationNumber + `)(?P<usage_unit>` + semanticTariffUnit + `)(?:包裹|货物)的运费`)
	lexicalTariffIntro          = regexp.MustCompile(`(?:按两段计费计算总运费|适用的标准为)[:：]`)
	lexicalTariffTotalAsk       = regexp.MustCompile(`(?:(?:请)?(?:求|算|给出|计算))?(?:该件的)?(?:总运费|总费用|总价|合计多少)`)
)

func semanticLexicalAccount(p *semanticLexicalTask) bool {
	rules := p.take(lexicalAccountIff, "rule.iff", "scope", "iff") + p.take(lexicalAccountBooleanRule, "rule.iff", "scope", "iff", "_request", "decision")
	for _, production := range lexicalPermissionProductions {
		rules += p.take(production, "rule.iff", "scope", "iff", "cmp", ">=")
	}
	p.take(lexicalGivenHeader, "given.introduction")
	p.take(lexicalAccountQuotaAndState, "given.account")
	p.take(lexicalAccountGiven, "given.state")
	p.take(lexicalQuotaGiven, "given.quota")
	p.take(lexicalDecisionAsk, "request", "_request", "decision")
	return rules > 0 && p.complete("required", "actual", "cmp", "minimum", "quota", "scope") && p.facts["scope"] == "iff"
}

func semanticLexicalSet(p *semanticLexicalTask) bool {
	closed := 0
	for _, production := range lexicalClosedSetProductions {
		closed += p.take(production, "rule.closed-allow", "policy", "allow")
	}
	definitions := p.take(lexicalSetDefinition, "rule.closed-allow", "policy", "allow")
	branches := p.take(lexicalSetBranches, "rule.membership-iff")
	if definitions > 0 {
		// "complete whitelist" defines the entire allowed domain. This
		// shorthand merely restates that policy and supplies no missing set.
		branches += p.take(lexicalSetWhitelistPolicy, "rule.whitelist-policy")
	}
	p.take(lexicalSetScalarAsk, "given.request-and-decision", "_request", "membership")
	p.take(lexicalSetRequest, "given.request", "_request", "membership")
	p.take(lexicalDecisionAsk, "request", "_request", "membership")
	return (closed > 0 || definitions > 0 && branches > 0) && p.complete("members", "request", "policy")
}

func semanticLexicalInterval(p *semanticLexicalTask) bool {
	definitions := 0
	for _, production := range lexicalClosedIntervalProductions {
		definitions += p.take(production, "rule.closed-interval")
	}
	bounds := p.take(lexicalIntervalBounds, "rule.bounds")
	branches := p.take(lexicalIntervalBranches, "rule.bounds-iff")
	definitions += p.take(lexicalIntervalDefinition, "rule.closed-allow")
	p.take(lexicalIntervalScalarAsk, "given.reading-and-request", "_request", "membership")
	p.take(lexicalIntervalReading, "given.reading", "_request", "membership")
	p.take(lexicalIntervalValue, "given.reading", "_request", "membership")
	p.take(lexicalIntervalAsk, "request", "_request", "membership")
	p.take(lexicalDecisionAsk, "request", "_request", "membership")
	if (bounds == 0 || branches == 0) && definitions == 0 {
		return false
	}
	if !p.complete("lower", "upper", "reading") {
		return false
	}
	// The productions accept inclusive bounds only. Comparator captures are
	// checked, not silently discarded if a future grammar changes.
	if p.facts["lower_cmp"] != "" && p.facts["lower_cmp"] != ">=" || p.facts["upper_cmp"] != "" && p.facts["upper_cmp"] != "<=" {
		return false
	}
	lower, _ := new(big.Rat).SetString(p.facts["lower"])
	upper, _ := new(big.Rat).SetString(p.facts["upper"])
	if lower.Cmp(upper) > 0 {
		return false
	}
	delete(p.facts, "lower_cmp")
	delete(p.facts, "upper_cmp")
	p.set("closed_lower", "true")
	p.set("closed_upper", "true")
	p.set("policy", "allow")
	return p.valid
}

func semanticLexicalTime(p *semanticLexicalTask) bool {
	p.take(lexicalTimeAddition, "rule.add-elapsed", "given", "start", "asked", "end", "_request", "end")
	p.take(lexicalTimeStartDeclaration, "given.start", "given", "start")
	p.take(lexicalTimeStartCount, "given.start", "given", "start")
	p.take(lexicalTimeStart, "given.start", "given", "start")
	p.take(lexicalTimeStartPoint, "given.start", "given", "start")
	p.take(lexicalTimeEnd, "given.end", "given", "end")
	p.take(lexicalTimeOrigin, "given.origin")
	p.take(lexicalTimeDayOrigin, "given.origin", "given", "start")
	if p.facts["given"] == "start" {
		p.take(lexicalTimeClockOnly, "given.start-clock")
	}
	p.take(lexicalTimeElapsed, "given.duration")
	p.take(lexicalTimeElapsedFirst, "given.duration")
	p.take(lexicalTimeDurationRE, "given.duration")
	p.take(lexicalTimeEndResult, "request", "asked", "end", "_request", "end")
	p.take(lexicalTimeAskEnd, "request", "asked", "end", "_request", "end")
	p.take(lexicalTimeAskStart, "request", "asked", "start", "_request", "start")
	p.take(lexicalTimeCalendar, "rule.calendar")
	if !p.complete("day", "hour", "minute", "duration", "duration_unit", "given", "asked") ||
		p.facts["given"] == p.facts["asked"] || !semanticLexicalInteger(p.facts["day"], ^uint64(0)) ||
		!semanticLexicalInteger(p.facts["hour"], 23) || !semanticLexicalInteger(p.facts["minute"], 59) {
		return false
	}
	return semanticLexicalDuration(p)
}

func semanticLexicalTariff(p *semanticLexicalTask) bool {
	composed := p.take(lexicalTariffComposed, "rule.base-and-excess")
	bases := composed + p.take(lexicalTariffBaseCovered, "rule.base-inclusive") + p.take(lexicalTariffBaseUnder, "rule.base-inclusive")
	bases += p.take(lexicalTariffBaseInclusive, "rule.base-inclusive") + p.take(lexicalTariffBaseContains, "rule.base-inclusive")
	fees := p.take(lexicalTariffFee, "rule.base-fee")
	coverage := p.take(lexicalTariffCoverage, "rule.base-inclusive")
	if fees > 0 && coverage > 0 {
		bases++
	}
	if bases > 0 {
		p.take(lexicalTariffBelowBase, "rule.base-reference")
		p.take(lexicalTariffBelowReference, "rule.piecewise-reference")
	}
	extras := composed + p.take(lexicalTariffExtra, "rule.excess-only") + p.take(lexicalTariffExtraExplicit, "rule.excess-only") + p.take(lexicalTariffExtraReference, "rule.excess-only")
	p.take(lexicalTariffWeightRequest, "given.usage-and-request", "_request", "total-fee")
	p.take(lexicalTariffUsage, "given.usage")
	p.take(lexicalTariffWeightSubject, "given.usage")
	p.take(lexicalTariffIntro, "rule.introduction", "_request", "total-fee")
	p.take(lexicalTariffAsk, "request", "_request", "total-fee")
	p.take(lexicalTariffTotalAsk, "request", "_request", "total-fee")
	if bases == 0 || extras == 0 || !p.complete("base", "fee", "rate", "usage", "unit", "rate_unit", "usage_unit") ||
		p.facts["unit"] != p.facts["rate_unit"] || p.facts["unit"] != p.facts["usage_unit"] {
		return false
	}
	if echo := p.facts["base_echo"]; echo != "" && (echo != p.facts["base"] || p.facts["base_echo_unit"] != p.facts["unit"]) {
		return false
	}
	for _, key := range []string{"base_echo", "base_echo_unit", "rate_unit", "usage_unit"} {
		delete(p.facts, key)
	}
	p.set("money", "cny")
	return p.valid
}
