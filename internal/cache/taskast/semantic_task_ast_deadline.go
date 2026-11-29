package taskast

import (
	"math/big"
)

func astLogicTaskSubject(p *semanticASTState) bool {
	p.Optional("该", "这个", "本次", "这次", "这项", "一项")
	if p.Take("任务", "工作") {
		return p.Entity("task", "mention")
	}
	if p.Take("它", "其") {
		return p.Ref("task")
	}
	return false
}
func astLogicEvent(p *semanticASTState) (string, bool) {
	if p.Take("开始", "启动", "开工", "起始") {
		return "start", true
	}
	if p.Take("完成", "结束") {
		return "end", true
	}
	return "", false
}
func astLogicTimeOrigin(p *semanticASTState) bool {
	p.Optional("把", "将", "以")
	astLogicTaskSubject(p)
	event, ok := astLogicEvent(p)
	if !ok {
		if p.Take("启动当天", "开始当天", "开始那天", "起始日", "起始日期", "启动当日", "开工当天", "开始当天编号", "起始日期编号", "开工当天编号") {
			event = "start"
		} else if p.Take("完成当天", "完成当日", "结束当天") {
			event = "end"
		} else {
			return false
		}
	}
	p.Optional("的")
	if p.Take("这", "那") {
		if !p.End() && p.Tokens[p.Pos].Kind == "number" {
			n, ok := p.Number("_day_reference_count")
			if !ok || n != "1" {
				return false
			}
		}
		if !p.Take("天", "日") {
			return false
		}
	} else {
		p.Optional("当天", "日", "日期", "天")
	}
	p.Optional("编号")
	if !p.Take("为", "是", "编号", "记为", "记作", "设为", "定为", "称为", "作为") {
		return false
	}
	p.Optional("为", "是")
	if !p.Take("第") {
		return false
	}
	if _, ok := p.Number("day"); !ok || !p.Take("天") {
		return false
	}
	p.Entity("task", "mention")
	return p.Attr("_time_origin", event)
}
func astLogicClock(p *semanticASTState) bool {
	if _, ok := p.Number("hour"); !ok || !p.Take(":", "：") {
		return false
	}
	if _, ok := p.Number("minute"); !ok {
		return false
	}
	return true
}
func astLogicTimeClock(p *semanticASTState) bool {
	return astLogicTry(p,
		func(q *semanticASTState) bool {
			astLogicTaskSubject(q)
			event, ok := astLogicEvent(q)
			if !ok {
				if q.Take("起点", "开始时刻", "启动时刻", "起始时刻", "起始钟点", "启动时钟", "开始钟点", "开工时刻") {
					event = "start"
				} else if q.Take("完成时刻", "结束时刻") {
					event = "end"
				} else {
					return false
				}
			}
			q.Optional("的")
			if !q.Optional("时刻", "时钟", "钟点", "时间") {
				q.Optional("时")
			}
			astLogicCopula(q)
			if q.Take("第") {
				if _, ok := q.Number("day"); !ok || !q.Take("天") {
					return false
				}
				q.Optional("的")
				q.Attr("_time_origin", event)
			}
			if !astLogicClock(q) {
				return false
			}
			q.Entity("task", "mention")
			return q.Fact("given", event)
		},
		func(q *semanticASTState) bool {
			astLogicTaskSubject(q)
			q.Optional("在", "从")
			if !q.Take("第") {
				return false
			}
			if _, ok := q.Number("day"); !ok || !q.Take("天") {
				return false
			}
			q.Optional("的")
			if !astLogicClock(q) {
				return false
			}
			event, ok := astLogicEvent(q)
			if !ok {
				return false
			}
			q.Entity("task", "mention")
			return q.Attr("_time_origin", event) && q.Fact("given", event)
		},
	)
}
func astLogicTimeTimer(p *semanticASTState) bool {
	if !p.Take("从", "自") || !p.Take("第") {
		return false
	}
	if _, ok := p.Number("day"); !ok || !p.Take("天") {
		return false
	}
	p.Optional("的")
	if !astLogicClock(p) || !p.Take("起", "起算") {
		return false
	}
	if !p.Take("连续", "不间断", "连续地", "不间断地") || !p.Take("计时") {
		return false
	}
	if _, ok := p.Number("duration"); !ok {
		return false
	}
	if _, ok := p.Unit("_duration_unit", "duration"); !ok {
		return false
	}
	p.Entity("timer", "declare")
	return p.Attr("_time_timer", "true") && p.Attr("_time_origin", "start") && p.Fact("given", "start")
}
func astLogicTimeTimerEnd(p *semanticASTState) bool {
	if !astLogicTaskSubject(p) || !p.Take("在") || !p.Take("计时") || !p.Ref("timer") || !p.Take("结束") || !p.Take("时") || !p.Take("完成", "结束") {
		return false
	}
	return p.Attr("_time_elapsed", "true") && p.Attr("_time_timer_end_tie", "true")
}
func astLogicTimeDuration(p *semanticASTState) bool {
	astLogicTaskSubject(p)
	p.Optional("的")
	p.Optional("随后", "然后", "从此刻", "自此")
	p.Optional("连续", "不间断", "不间断地", "连续地")
	if !p.Take("持续", "耗时", "时长", "持续时间", "运行", "执行", "进行", "经过", "用时", "计时") {
		return false
	}
	astLogicCopula(p)
	if _, ok := p.Number("duration"); !ok {
		return false
	}
	if _, ok := p.Unit("_duration_unit", "duration"); !ok {
		return false
	}
	p.Optional("后", "之后")
	p.Optional("即完成", "到结束")
	p.Entity("task", "mention")
	return p.Attr("_time_elapsed", "true")
}
func astLogicTimeAsk(p *semanticASTState) bool {
	astLogicPlease(p)
	command := p.Optional("计算", "确定", "给出", "填写", "求", "记录", "记下")
	astLogicTaskSubject(p)
	event, ok := astLogicEvent(p)
	if !ok {
		return false
	}
	p.Optional("对应")
	p.Optional("的")
	noun := p.Optional("时间", "时刻", "钟点")
	if !noun {
		p.Optional("时")
	}
	if p.Take("是", "为") {
		p.Optional("第几天", "几天")
		p.Optional("的", "及", "和", "与")
		if !p.Take("几点几分", "几点", "何时") {
			return false
		}
	} else if !p.Take("日期编号与钟点", "日期编号和钟点", "天数和时刻", "天数与钟点", "天数及时间", "天数编号和时钟时间", "第几天及几点几分", "哪天何时") {
		if !command || !noun {
			return false
		}
	}
	p.Optional("待填写", "待记录")
	return p.Fact("asked", event) && p.Request(event)
}

func astLogicTimeCalendar(p *semanticASTState) bool {
	if !p.Take("跨过") || !p.Take("零点") || !p.Take("时") || !p.Take("天数") {
		return false
	}
	p.Optional("随之")
	return p.Take("递增")
}
func astLogicTimeFinish(p *semanticASTState) bool {
	if !astLogicRequired(p, "day", "hour", "minute", "duration", "given", "asked") || p.Attrs["_time_elapsed"] != "true" || p.Attrs["_time_origin"] != p.Facts["given"] || p.Facts["given"] == p.Facts["asked"] {
		return false
	}
	if !BoundedInteger(p.Facts["day"], ^uint64(0)) || !BoundedInteger(p.Facts["hour"], 23) || !BoundedInteger(p.Facts["minute"], 59) {
		return false
	}
	if p.Attrs["_time_timer"] == "true" && p.Attrs["_time_timer_end_tie"] != "true" {
		return false
	}
	d, ok := new(big.Rat).SetString(p.Facts["duration"])
	if !ok || d.Sign() < 0 {
		return false
	}
	if p.Attrs["_duration_unit"] == "h" {
		d.Mul(d, big.NewRat(60, 1))
	} else if p.Attrs["_duration_unit"] != "min" {
		return false
	}
	if !d.IsInt() {
		return false
	}
	p.Facts["duration"] = d.RatString()
	return p.CanonicalAttrs(map[string]string{"_time_origin": p.Facts["given"], "_duration_unit": p.Attrs["_duration_unit"], "_time_elapsed": "true", "_time_timer": "true", "_time_timer_end_tie": "true", "_day_reference_count": "1", "_clock_minute_label": "min"})
}
