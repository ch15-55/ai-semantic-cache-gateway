package taskast

import (
	"strings"
)

func semanticASTLengthSubject(p *semanticASTState, required bool) bool {
	if p.Take("它", "其") {
		p.Optional("的")
		p.Optional("长度")
		return p.Ref("physical-length")
	}
	if p.Take("同一", "等长", "等值") {
		p.Optional("段")
		if !p.Take("长度", "距离", "线段") {
			return false
		}
		return p.Ref("physical-length")
	}
	mode, ok := semanticASTMathObjectPrefix(p, "段", "根")
	if !ok {
		return false
	}
	p.Optional("原始", "原", "所给")
	if !p.Take("长度", "线段", "测量值", "原测量值", "测量记录", "记录") {
		return !required && mode == "mention"
	}
	p.Optional("的")
	return p.Entity("physical-length", mode)
}

func semanticASTLengthGiven(p *semanticASTState) bool {
	semanticASTMathIntro(p)
	p.Optional("当前", "目前", "现在")
	if !semanticASTLengthSubject(p, true) {
		return false
	}
	p.Optional("已经", "已")
	p.Optional("确定")
	if !semanticASTMathCopula(p) {
		return false
	}
	if _, ok := p.Number("value"); !ok {
		return false
	}
	if _, ok := p.Unit("source_unit", "length"); !ok {
		return false
	}
	return true
}

func semanticASTLengthTransform(p *semanticASTState) bool {
	p.Optional("请")
	p.Optional("把", "将")
	if _, ok := p.Number("value"); !ok {
		return false
	}
	if _, ok := p.Unit("source_unit", "length"); !ok {
		return false
	}
	p.Optional("的")
	p.Optional("长度")
	if p.Take("等于") {
		if !p.Take("多少") {
			return false
		}
	} else {
		if !p.Take("换算", "转换", "换成", "改用") {
			return false
		}
		p.Optional("成", "为", "用")
	}
	if _, ok := p.Unit("target_unit", "length"); !ok {
		return false
	}
	p.Optional("记录", "表示")
	return p.Entity("physical-length", "mention") && p.Request("length_conversion")
}

func semanticASTLengthCorrespondence(p *semanticASTState) bool {
	if !semanticASTMathAskPrefix(p) {
		return false
	}
	if _, ok := p.Number("value"); !ok {
		return false
	}
	if _, ok := p.Unit("source_unit", "length"); !ok {
		return false
	}
	p.Optional("的")
	if !p.Take("所对应", "对应") {
		return false
	}
	p.Optional("的")
	if _, ok := p.Unit("target_unit", "length"); !ok {
		return false
	}
	if !p.Take("数", "数值", "长度", "结果") {
		return false
	}
	return p.Entity("physical-length", "mention") && p.Request("length_conversion")
}

func semanticASTLengthRepresentation(p *semanticASTState) bool {
	// The optional hypothetical scopes only the representation change itself.
	p.Optional("若", "现", "现在")
	p.Optional("请")
	if p.Take("把", "将") {
		if !semanticASTLengthSubject(p, true) {
			return false
		}
		p.Optional("的")
		p.Optional("单位", "计量单位")
		if !p.Take("改为", "统一为", "转换为", "换成") {
			return false
		}
	} else if !p.Take("改用", "换用", "换成", "转换为", "以", "用") {
		return false
	}
	if _, ok := p.Unit("target_unit", "length"); !ok {
		return false
	}
	p.Optional("重新")
	p.Optional("记录", "标注", "表示", "计", "作为长度单位", "作为单位")
	p.Optional("的")
	p.Optional("等长", "等值")
	p.Optional("长度", "数值", "数")
	return p.Request("length_conversion")
}

func semanticASTLengthRequest(p *semanticASTState) bool {
	return semanticASTMathTry(p, func(q *semanticASTState) bool {
		if semanticASTMathAskPrefix(q) {
			q.Optional("其")
			q.Optional("等长", "等值", "对应")
			q.Optional("的")
			if q.Take("以", "用") {
				if _, ok := q.Unit("target_unit", "length"); !ok {
					return false
				}
				q.Optional("计", "表示")
				q.Optional("的")
				if !q.Take("长度", "数值", "数", "结果") {
					return false
				}
			} else if _, ok := q.Unit("target_unit", "length"); ok {
				q.Optional("计")
				q.Optional("的")
				q.Optional("长度", "数值", "数")
			} else if !q.Take("换算结果", "对应读数", "数值", "换算", "长度") {
				return false
			}
			return q.Request("length_conversion")
		}
		return false
	}, func(q *semanticASTState) bool {
		if !semanticASTLengthSubject(q, true) {
			return false
		}
		q.Optional("应", "应该", "应当")
		if !q.Take("记为", "记录为", "写为", "写作", "是", "为") {
			return false
		}
		if !q.Take("多少", "几") {
			return false
		}
		if _, ok := q.Unit("target_unit", "length"); !ok {
			return false
		}
		return q.Request("length_conversion")
	}, func(q *semanticASTState) bool {
		q.Optional("请")
		if !q.Take("完成", "进行", "做") {
			return false
		}
		q.Optional("这次", "本次")
		q.Optional("长度")
		if !q.Take("换算") {
			return false
		}
		return q.Request("length_conversion")
	})
}

func semanticASTLengthInvariant(p *semanticASTState) bool {
	if !semanticASTLengthSubject(p, true) {
		return false
	}
	p.Optional("数据", "本身")
	p.Optional("仍", "仍然")
	if p.Take("表示") {
		if !p.Take("同一") || !p.Take("距离", "长度") {
			return false
		}
	} else {
		if !p.Take("保持") {
			return false
		}
		p.Optional("完全")
		if !p.Take("相同", "等长") {
			return false
		}
	}
	return true
}

func semanticASTLengthFinish(p *semanticASTState) bool {
	return semanticASTMathRequired(p, "value", "source_unit", "target_unit") && !strings.HasPrefix(p.Facts["value"], "-") &&
		p.CanonicalAttrs(map[string]string{"_object_count": "1"})
}
