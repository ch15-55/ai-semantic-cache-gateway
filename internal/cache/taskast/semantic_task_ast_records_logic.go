package taskast

// These clauses bind a closed roster, an application, or temporal event roles.
// No clause consumes arbitrary remainder text or obtains a fact from output.
func astLogicSetRecordDefinition(p *semanticASTState) bool {
	return astLogicTry(p, func(q *semanticASTState) bool {
		q.Optional("数量审核", "审核")
		q.Optional("的")
		if !q.Take("完整") || !q.Take("允许") || !astLogicSetNoun(q) {
			return false
		}
		astLogicCopula(q)
		if _, ok := q.List("members"); !ok {
			return false
		}
		return q.Entity("set", "mention") && q.Attr("_set_closed", "true")
	}, func(q *semanticASTState) bool {
		if !q.Take("可通过数量", "可通过的数量", "允许的数量") || !q.Take("恰好") || !q.Take("只有") || !astLogicSetNoun(q) {
			return false
		}
		if _, ok := q.List("members"); !ok || !q.Take("内的全部元素", "中的全部元素") {
			return false
		}
		return q.Entity("set", "mention") && q.Attr("_set_closed", "true")
	})
}

func astLogicSetRecordEquivalence(p *semanticASTState) bool {
	n, ok := p.Number("_set_request_count")
	if !ok || !p.Take("个") || !p.Take("请求", "申请") || !p.Entity("set-rule-application", "mention") || !p.Take("当且仅当") {
		return false
	}
	if !p.Take("它", "其") || !p.Ref("set-rule-application") {
		return false
	}
	p.Optional("的")
	if !p.Take("数量") || !p.Take("是", "等于") || !astLogicSetNoun(p) || !p.Ref("set") || !p.Take("中的", "内的") || !p.Take("某个") || !p.Take("值", "元素") || !p.Take("才") || !astLogicPass(p, true) {
		return false
	}
	if n != "1" {
		p.hardConflict, p.conflict = true, true
	}
	return p.Attr("_set_closed", "true")
}

func astLogicSetRecordValue(p *semanticASTState) bool {
	if !p.Take("此次", "本次", "这次") || !p.Take("要") || !p.Take("检查", "审核") || !p.Take("数量") {
		return false
	}
	astLogicCopula(p)
	if _, ok := p.Number("request"); !ok {
		return false
	}
	p.Optional("的")
	return p.Take("请求", "申请") && p.Entity("application", "mention")
}

func astLogicSetClosedRest(p *semanticASTState) bool {
	return p.Attrs["_set_closed"] == "true" && p.Ref("set") && p.Take("没有") && p.Take("其他", "其它") && p.Take("允许值", "允许的值")
}

func astLogicSetEllipticOutside(p *semanticASTState) bool {
	if p.Attrs["_set_inside"] != "true" || !p.Ref("set") || !p.Take("不属于") || !p.Take("就", "则") || !astLogicPass(p, false) {
		return false
	}
	return p.Attr("_set_outside", "true")
}

func astLogicTimeRecordOrigin(p *semanticASTState) bool {
	if p.Take("时间轴") {
		return astLogicTimeOrigin(p)
	}
	if !p.Take("把", "将") || !astLogicTaskSubject(p) {
		return false
	}
	event, ok := astLogicEvent(p)
	if !ok || !p.Take("所在") {
		return false
	}
	p.Optional("的")
	if !p.Take("日期") || !p.Take("编号") || !p.Take("为") || !p.Take("第") {
		return false
	}
	if _, ok := p.Number("day"); !ok || !p.Take("天") {
		return false
	}
	return p.Attr("_time_origin", event)
}

func astLogicTimeRecordClock(p *semanticASTState) bool {
	return astLogicTry(p, func(q *semanticASTState) bool {
		astLogicTaskSubject(q)
		event, ok := astLogicEvent(q)
		if !ok || !q.Take("钟面时间", "钟面时刻") {
			return false
		}
		astLogicCopula(q)
		return astLogicClock(q) && q.Entity("task", "mention") && q.Fact("given", event)
	}, func(q *semanticASTState) bool {
		if !astLogicTaskSubject(q) || !q.Take("起点") || !q.Take("在") || !q.Take("该天", "当天") || !q.Ref("task") || q.Attrs["_time_origin"] != "start" {
			return false
		}
		return astLogicClock(q) && q.Fact("given", "start")
	})
}

func astLogicTimeForwardReference(p *semanticASTState) bool {
	if !p.Ref("task") || p.Facts["given"] != "start" {
		return false
	}
	return astLogicTry(p, func(q *semanticASTState) bool {
		if !q.Take("从") || !q.Take("这个时刻", "该时刻") || !q.Take("连续", "不间断") || !q.Take("运行", "计时") {
			return false
		}
		if _, ok := q.Number("duration"); !ok {
			return false
		}
		if _, ok := q.Unit("_duration_unit", "duration"); !ok || !q.Take("后", "之后") || !q.Take("即完成", "完成") {
			return false
		}
		return q.Attr("_time_elapsed", "true")
	}, func(q *semanticASTState) bool {
		if !q.Take("完成点") || !q.Take("在") || !q.Take("起点") || !q.Take("之后", "后") {
			return false
		}
		if _, ok := q.Number("duration"); !ok {
			return false
		}
		if _, ok := q.Unit("_duration_unit", "duration"); !ok {
			return false
		}
		return q.Attr("_time_elapsed", "true")
	})
}

func astLogicTimeContinuity(p *semanticASTState) bool {
	return p.Attrs["_time_elapsed"] == "true" && p.Ref("task") && p.Take("中途") && p.Take("连续", "不间断") && p.Take("计时")
}

func astLogicTimeRecordAsk(p *semanticASTState) bool {
	astLogicPlease(p)
	command := p.Take("把", "将")
	if !command && !p.Take("算出", "计算", "给出") {
		return false
	}
	event := ""
	if p.Take("完成时刻", "完成点") {
		event = "end"
	} else if p.Take("开始时刻", "起点") {
		event = "start"
	} else {
		return false
	}
	p.Optional("的")
	if command {
		if !p.Take("写成", "记为", "记录为") || !p.Take("日期编号") || !p.Take("以及", "和", "与") || !p.Take("时") || !p.Take("、", "，", ",") {
			return false
		}
		label, ok := p.Unit("_clock_minute_label", "duration")
		if !ok {
			return false
		}
		if label != "min" {
			p.hardConflict, p.conflict = true, true
		}
	} else if !p.Take("天数编号", "日期编号") || !p.Take("和", "与", "以及") || !p.Take("钟面时刻", "钟面时间") {
		return false
	}
	return p.Fact("asked", event) && p.Request(event)
}
