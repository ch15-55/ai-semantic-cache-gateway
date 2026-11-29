package legacyguard

import (
	"regexp"
	"strings"
)

// These are lexical components, not complete question templates. Each match
// owns its predicate and arguments; unmatched words (including extra requests
// and conditions) stay in the shared parser's punctuation-only remainder.
const (
	lexMathAsk = `(?:请)?(?:给出|求|计算|算出|填写|填|登记|标注|核对|确定)`
	lexMathEq  = `(?:记录为|记录是|量得|测得|标成|写作|写成|记为|为|是|有|共)?`
	lexRect    = `(?:平面)?(?:矩形|长方形)(?:纸板|薄片|卡片|材料|区域|边框|板)?`
	lexRectObj = `(?:(?:这|那)(?:块|张|片|个)|一(?:块|张|片|个))?` + lexRect
)

var (
	lexLengthSource          = regexp.MustCompile(`(?:而)?(?:(?:已知|所给|原始|原|现有|目前|现在|需要处理的|同一段|这段|一段|一根|手头却只有)(?:的)?)?(?:长度(?:目前的写法)?|线段|记录|测量值|测量记录|原测量值|原始长度)?` + lexMathEq + `(?P<value>` + semanticRelationNumber + `)(?P<source_unit>` + semanticRelationLength + `)(?:的长度|这一测量值)?`)
	lexLengthSourceUnitFirst = regexp.MustCompile(`(?:已知|所给)?(?P<source_unit>` + semanticRelationLength + `)数(?:为|是)(?P<value>` + semanticRelationNumber + `)`)
	lexLengthTarget          = regexp.MustCompile(`(?:(?:请)?(?:给出|求|填写|填|登记|标注|核对)|(?:现)?(?:改用|换成|转换为)|把(?:计量|长度)单位(?:改为|统一为)|(?:测量表中的长度一栏|记录员)(?:要填|需要)|待核对的是)(?:等长的|等值的|以|其)?(?P<target_unit>` + semanticRelationLength + `)(?:计的长度|表示的长度|单位的结果|作为长度单位|数值|长度|数)?(?:即可|后)?`)
	lexLengthTargetPrefix    = regexp.MustCompile(`(?:若)?以(?P<target_unit>` + semanticRelationLength + `)(?:重新标注|表示)(?:一段)?`)
	lexLengthRequest         = regexp.MustCompile(`(?:请)?(?:给出|求|填写|填|登记|标注|核对)?(?:记录|标注数值|对应读数|换算结果|数值)?(?:应(?:是|为|登记)|是|为)?(?:多少)(?P<target_unit>` + semanticRelationLength + `)?`)
	lexLengthConversion      = regexp.MustCompile(`(?:请)?(?:完成|进行|做)(?:这次|本次)?(?:长度)?换算`)
	lexLengthValueRequest    = regexp.MustCompile(lexMathAsk + `(?:对应读数|换算结果|(?:标注|记录)?数值)`)
	lexLengthSame            = regexp.MustCompile(`(?:长度数据仍表示同一距离|长度本身保持相同)`)
	lexRectLength            = regexp.MustCompile(`(?:已知|已测得)?(?:它的|其)?(?:长度|长)(?:度)?` + lexMathEq + `(?P<a>` + semanticRelationNumber + `)(?P<a_unit>` + semanticRelationLength + `)`)
	lexRectWidth             = regexp.MustCompile(`(?:已知|已测得)?(?:它的|其)?(?:宽度|宽)` + lexMathEq + `(?P<b>` + semanticRelationNumber + `)(?P<b_unit>` + semanticRelationLength + `)`)
	lexRectAdjacent          = regexp.MustCompile(`(?:两条邻边|两条相邻边|相邻的两边|两(?:条)?边)(?:的长度)?分别(?:长|为|是)?(?P<a>` + semanticRelationNumber + `)(?P<a_unit>` + semanticRelationLength + `)(?:和|、|，|,)(?P<b>` + semanticRelationNumber + `)(?P<b_unit>` + semanticRelationLength + `)`)
	lexRectSubject           = regexp.MustCompile(`(?:对于|这是|对象是|现有|已知)?(?:一(?:块|张|片|个))?(?:的)?` + lexRect + `(?:的)?`)
	lexRectDimIntro          = regexp.MustCompile(`(?:已测得|这是一(?:块|张|片|个))`)
	lexRectLabeledPair       = regexp.MustCompile(`(?:已知|已测得|对于|对象是|两项边长数据分别为)?长(?P<a>` + semanticRelationNumber + `)(?P<a_unit>` + semanticRelationLength + `)(?:和|、|，|,)宽(?P<b>` + semanticRelationNumber + `)(?P<b_unit>` + semanticRelationLength + `)`)
	lexRectAreaAsk           = regexp.MustCompile(`(?:(?:要|需要)(?:填写|知道)|` + lexMathAsk + `|待求量(?:是|为))?(?:` + lexRectObj + `(?:的)?|(?:这|它|其|整块|内部区域|卡片|边框)(?:覆盖的|的)?)?(?:面积)(?:数值|是多少|有多大)?`)
	lexRectPerimeterAsk      = regexp.MustCompile(`(?:(?:要|需要)(?:填写|知道)|` + lexMathAsk + `|待求量(?:是|为))?(?:` + lexRectObj + `(?:的)?|(?:这|它|其|整块|卡片|边框)(?:的)?)?(?:周长|全部边界的总长度|边界总长度|四边相加的长度|四边总长|四边合起来多长)(?:数值|是多少)?`)
	lexRectDiagonalAsk       = regexp.MustCompile(`(?:` + lexMathAsk + `|待求量(?:是|为))?(?:它的|其|` + lexRectObj + `的)?(?:对角线(?:长度)?的平方|对角线平方)(?:数值|是多少)?`)
	lexRectAreaExtent        = regexp.MustCompile(lexRectObj + `(?:有多大|占多少(?P<output_unit>平方(?:毫米|厘米|米|千米)))`)
	lexRectPerimeterExtent   = regexp.MustCompile(`(?:沿四条边走完一圈共有多长|` + lexRectObj + `周围一圈有多长)`)
	lexRectOutputArea        = regexp.MustCompile(`(?:请)?(?:用|以)(?P<output_unit>` + semanticRectangleUnit + `)(?:计|表示)面积`)
	lexRectOutputPerimeter   = regexp.MustCompile(`(?:请)?(?:用|以)(?P<output_unit>` + semanticRectangleUnit + `)(?:计|表示)周长`)
	lexRectOutputDiagonal    = regexp.MustCompile(`(?:请)?(?:用|以)(?P<output_unit>` + semanticRectangleUnit + `)(?:计|表示)对角线平方`)
	lexRectUnitOnly          = regexp.MustCompile(`单位(?:用|为|是)(?P<output_unit>` + semanticRectangleUnit + `)`)
	lexStock                 = regexp.MustCompile(`(?:而)?(?:(?:仓库|库存|商品|货物)(?:里|中)?)?(?:(?:目前|当前|现在|现存|实有|已经|已|补货前)(?:的)?)?(?:库存|存货|现货|商品|实有库存)?(?:已有|现有|只(?:有)|已备|存放|盘点数为|为|是|共|现存)(?P<stock>` + semanticRelationNumber + `)件(?:商品|货)?`)
	lexStockLabel            = regexp.MustCompile(`(?:仓库(?:已|现)?有|目前库存|当前库存|已清点到的|现存商品|当前已备)(?P<stock>` + semanticRelationNumber + `)件(?:计入总数)?`)
	lexStockTarget           = regexp.MustCompile(`(?:(?:此次|这次|本次)?(?:盘点后|补货后|补齐后|补完后|备齐时)(?:的)?)?(?:(?:希望|要求|计划)(?:把|让)?(?:总库存|库存|总量|总数)?(?:恰好)?(?:达到|为|是)|(?:目标(?:库存|总量)?)(?:设为|要求达到|定为|恰好为|为|是)?|(?:把)?库存补齐为|(?:把)?(?:库存|总数)?(?:补齐|补足|补到|补至)(?:后共(?:有)|为)?)(?P<target>` + semanticRelationNumber + `)件`)
	lexStockFromTo           = regexp.MustCompile(`(?:(?:这次|本次)?要把)?(?:货物总数|库存|总数)从(?P<stock>` + semanticRelationNumber + `)件(?:增加到|补到|补至)(?P<target>` + semanticRelationNumber + `)件`)
	lexStockPair             = regexp.MustCompile(`目标库存和实有库存分别是(?P<target>` + semanticRelationNumber + `)件(?:与|和)(?P<stock>` + semanticRelationNumber + `)件`)
	lexStockAfterTarget      = regexp.MustCompile(`(?:补货|补齐|补完|备齐)后(?:的)?(?:总数|总库存|总量)(?:定为|应为|应达到|为|是)(?P<target>` + semanticRelationNumber + `)件`)
	lexStockPlannedTarget    = regexp.MustCompile(`(?:计划|希望|要求)(?:把|让)?(?:库存|总库存|总量|总数)(?:补齐|补足|补到|补至)(?:为)?(?P<target>` + semanticRelationNumber + `)件`)
	lexStockAsk              = regexp.MustCompile(`(?:为达到这个总数[，,])?(?:仓库)?(?:` + lexMathAsk + `)?(?:尚未备齐的商品数量|本次补入数量|为补齐目标需要采购的件数|计划所需新增的件数|从实有量补到目标量所需的件数|所欠的补货数量|(?:应|还|尚|需要)?(?:再)?(?:入库|补进|补货|采购|新增|补齐|补足)(?:的)?(?:数量|件数)?(?:是|应是)?(?:多少件|几件)?|(?:还差多少件才够目标|差额))`)
	lexStockGoalRef          = regexp.MustCompile(`(?:补完后达到目标即可|本次只需补足库存差额)`)
	lexRatioMultiple         = regexp.MustCompile(`(?:(?:配方|调色规则)(?:中|要求|规定)|请按)?(?P<right>` + v5Color + `)(?:的)?(?:体积|用量)?(?:必须等于|必须是|规定为|等于|应等于|须为|是|为)(?P<left>` + v5Color + `)(?:的)?(?:体积)?(?:的)?(?P<right_n>` + semanticRelationNumber + `)(?:倍的要求|倍)`)
	lexRatioMultiply         = regexp.MustCompile(`(?P<right>` + v5Color + `)(?:必须|应当)?等于(?P<left>` + v5Color + `)体积乘以(?P<right_n>` + semanticRelationNumber + `)`)
	lexRatioQuotient         = regexp.MustCompile(`(?:按)?(?P<right>` + v5Color + `)(?:体积|用量)除以(?P<left>` + v5Color + `)(?:体积|用量)等于(?P<right_n>` + semanticRelationNumber + `)(?:的配比)?`)
	lexRatioFactor           = regexp.MustCompile(`(?:而所用配方中)?(?P<right>` + v5Color + `)与(?P<left>` + v5Color + `)(?:的体积倍数是|相比要达到)(?P<right_n>` + semanticRelationNumber + `)(?:倍)?`)
	lexRatioKnown            = regexp.MustCompile(`(?:现已确定|已用|现在)?(?P<known_role>` + v5Color + `)(?:用量)?(?:已经量好[，,]共|已经量取|量取|给定为|为|是|有|用了|用量)?(?P<known_n>` + semanticRelationNumber + `)(?P<known_unit>` + semanticRelationVolume + `)`)
	lexRatioKnownUnitFirst   = regexp.MustCompile(`(?:已准备|以)(?P<known_n>` + semanticRelationNumber + `)(?P<known_unit>` + semanticRelationVolume + `)(?P<known_role>` + v5Color + `)(?:配制)?`)
	lexRatioPending          = regexp.MustCompile(`(?P<pending_role>` + v5Color + `)(?:尚未|还未)(?:量取|量好)`)
	lexRatioAskRoleFirst     = regexp.MustCompile(`(?:` + lexMathAsk + `)?(?:待配的)?(?P<ask_role>` + v5Color + `)(?:的)?(?:应取|应有|要|该用|该量|用量是|体积是)?(?:多少|是多少)(?P<ask_unit>` + semanticRelationVolume + `)?(?:数)?`)
	lexRatioAsk              = regexp.MustCompile(`(?:` + lexMathAsk + `|请为这次配色算)(?:应当加入的)?(?P<ask_role>` + v5Color + `)(?:的)?(?:用量|量|体积|毫升数)?`)
)

func semanticLexicalMathBody(kind, text string) (map[string]string, bool) {
	p := newSemanticLexicalTask(text)
	var ok bool
	switch kind {
	case "length_conversion":
		ok = semanticLexicalLength(p)
	case "rectangle":
		ok = semanticLexicalRectangle(p)
	case "inventory":
		ok = semanticLexicalInventory(p)
	case "volume_ratio":
		ok = semanticLexicalRatio(p)
	}
	return p.facts, ok
}

func semanticLexicalLength(p *semanticLexicalTask) bool {
	p.take(lexLengthSourceUnitFirst, "given-length")
	p.take(lexLengthSource, "given-length")
	targets := p.take(lexLengthTarget, "requested-unit", "_request", "length_conversion")
	targets += p.take(lexLengthTargetPrefix, "requested-unit", "_request", "length_conversion")
	requests := p.take(lexLengthRequest, "request", "_request", "length_conversion")
	requests += p.take(lexLengthConversion, "conversion", "_request", "length_conversion")
	requests += p.take(lexLengthValueRequest, "request-value", "_request", "length_conversion")
	p.take(lexLengthSame, "physical-length-invariant")
	return targets+requests > 0 && p.complete("value", "source_unit", "target_unit")
}

func semanticLexicalRectangle(p *semanticLexicalTask) bool {
	if !semanticRelationHasAny(p.rest, "矩形", "长方形") {
		return false
	}
	adjacent := semanticRelationHasAny(p.rest, "邻边", "相邻")
	// Requests are owned before subject declarations so a repeated subject
	// inside a request is not detached from its predicate by prior consumption.
	p.take(lexRectAreaExtent, "request-area", "task", "area", "_request", "area")
	p.take(lexRectPerimeterExtent, "request-perimeter", "task", "perimeter", "_request", "perimeter")
	p.take(lexRectOutputArea, "output-target", "task", "area", "_request", "area")
	p.take(lexRectOutputPerimeter, "output-target", "task", "perimeter", "_request", "perimeter")
	p.take(lexRectOutputDiagonal, "output-target", "task", "diagonal_squared", "_request", "diagonal_squared")
	p.take(lexRectAreaAsk, "request-area", "task", "area", "_request", "area")
	p.take(lexRectPerimeterAsk, "request-perimeter", "task", "perimeter", "_request", "perimeter")
	p.take(lexRectDiagonalAsk, "request-diagonal", "task", "diagonal_squared", "_request", "diagonal_squared")
	p.take(lexRectUnitOnly, "output-unit")
	paired := p.take(lexRectAdjacent, "given-adjacent-pair") > 0
	p.take(lexRectLabeledPair, "given-labeled-pair")
	p.take(lexRectLength, "given-length")
	p.take(lexRectWidth, "given-width")
	p.take(lexRectSubject, "rectangle-subject")
	p.take(lexRectDimIntro, "dimension-declaration")
	if len(p.targets) != 1 || !p.complete("a", "a_unit", "b", "b_unit", "task") ||
		p.facts["a"] == "0" || p.facts["b"] == "0" || strings.HasPrefix(p.facts["a"], "-") || strings.HasPrefix(p.facts["b"], "-") {
		return false
	}
	if paired && !adjacent && semanticRectanglePhysicalLength(p.facts["a"], p.facts["a_unit"]).Cmp(semanticRectanglePhysicalLength(p.facts["b"], p.facts["b_unit"])) == 0 {
		return false
	}
	if p.facts["a"]+"\x00"+p.facts["a_unit"] > p.facts["b"]+"\x00"+p.facts["b_unit"] {
		p.facts["a"], p.facts["b"] = p.facts["b"], p.facts["a"]
		p.facts["a_unit"], p.facts["b_unit"] = p.facts["b_unit"], p.facts["a_unit"]
	}
	return true
}

func semanticLexicalInventory(p *semanticLexicalTask) bool {
	p.take(lexStockPair, "given-stock-target")
	p.take(lexStockFromTo, "target-transition")
	p.take(lexStockAfterTarget, "target-after-replenishment")
	p.take(lexStockPlannedTarget, "desired-target")
	p.take(lexStockTarget, "target-total")
	p.take(lexStockLabel, "given-stock")
	p.take(lexStock, "given-stock")
	p.take(lexStockGoalRef, "target-gap-relation", "_request", "target_gap")
	p.take(lexStockAsk, "request-gap", "_request", "target_gap")
	return len(p.targets) == 1 && p.complete("stock", "target")
}

func semanticLexicalRatio(p *semanticLexicalTask) bool {
	rules := p.take(lexRatioMultiple, "ratio-multiple", "left_n", "1")
	rules += p.take(lexRatioMultiply, "ratio-multiply", "left_n", "1")
	rules += p.take(lexRatioQuotient, "ratio-quotient", "left_n", "1")
	rules += p.take(lexRatioFactor, "ratio-factor", "left_n", "1")
	p.take(lexRatioKnownUnitFirst, "given-color-volume")
	p.take(lexRatioKnown, "given-color-volume")
	p.take(lexRatioPending, "unknown-requested-volume")
	asks := p.take(lexRatioAskRoleFirst, "requested-color-volume", "_request", "ratio_volume")
	asks += p.take(lexRatioAsk, "requested-color-volume", "_request", "ratio_volume")
	if rules < 1 || asks < 1 || !p.complete("left", "left_n", "right", "right_n", "known_role", "known_n", "known_unit", "ask_role") {
		return false
	}
	if pending := p.facts["pending_role"]; pending != "" {
		if pending != p.facts["ask_role"] || pending == p.facts["known_role"] {
			return false
		}
		delete(p.facts, "pending_role")
	}
	if p.facts["left"] == p.facts["right"] || p.facts["known_role"] == p.facts["ask_role"] ||
		p.facts["left_n"] == "0" || p.facts["right_n"] == "0" || strings.HasPrefix(p.facts["right_n"], "-") {
		return false
	}
	if p.facts["ask_unit"] == "" {
		p.facts["ask_unit"] = p.facts["known_unit"]
	}
	if p.facts["left"] > p.facts["right"] {
		p.facts["left"], p.facts["right"] = p.facts["right"], p.facts["left"]
		p.facts["left_n"], p.facts["right_n"] = p.facts["right_n"], p.facts["left_n"]
	}
	return true
}
