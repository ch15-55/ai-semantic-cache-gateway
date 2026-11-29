package api

import (
	"net/http"
)

// ---------------------------------------------------------------------------
// 接入点
// ---------------------------------------------------------------------------

// phaseTimelineOf 从请求字段表里取回时间线。
func phaseTimelineOf(fields map[string]any) *phaseTimeline {
	if fields == nil {
		return nil
	}
	p, _ := fields[phaseTimelineField].(*phaseTimeline)
	return p
}

// observePhases 把一条请求的分段样本写入环形缓冲。
//
// 由 logAccess 调用——它是所有终止路径的必经之处（正常、错误、取消都经过），
// 在这里收口可以保证不漏记，也不会漏掉异常分支。
func (s *Server) observePhases(p *phaseTimeline, fields map[string]any) {
	if s == nil || s.phaseStats == nil || p == nil {
		return
	}
	// 同一条请求只计一次（live-fanout 的订阅者会拿到 leader 的时间线副本）。
	if p.recorded {
		return
	}
	p.recorded = true
	values := p.phaseValues()

	sample := phaseSample{
		instance: p.instance,
		values:   values,
	}

	// TTFT：首个可见内容相对请求起点的时长。
	if !p.markFirst.IsZero() {
		sample.ttftMS = elapsedMS(p.origin, p.markFirst)
		sample.ttftValid = true
	}
	// TPOT：纯解码窗口（首字→末字），与既有 tpot_pure 口径同源。
	decodeWindow := elapsedMS(p.markFirst, p.markLast)
	if sample.ttftValid && decodeWindow > 0 {
		sample.tpotMS = decodeWindow
		sample.tpotValid = true
	}
	// 拖尾倍率：本请求的**每 token 间隔**与该实例 TPOT 基线之比。
	//
	// 分子直接取既有的 `tpot_pure_ms`（冻结 §1 的唯一计算点已经算好的纯解码
	// 每 token 值），**不在这里重新除一次**：
	//
	//   · 重新除会变成第二个 TPOT 计算点，破坏"纯解码 TPOT 只算一次"这条硬规则；
	//   · 拿解码窗口（毫秒）去除以基线（毫秒/token）是把两个不同量纲相除，
	//     得到的数字只反映输出长度，与"慢"无关。
	//
	// 两个分子分母都是每 token 值，比值无量纲。
	if p.instanceEWMATPOT > 0 {
		if pure, ok := fields["tpot_pure_ms"].(float64); ok && pure > 0 {
			sample.stragglerRatio = pure / p.instanceEWMATPOT
			sample.stragglerValid = true
		}
	}

	// TPOT 侧的三个段。
	if len(values) > 0 {
		batch := p.batchWaitMS()
		overlap := s.phaseStats.overlapWithOtherRequests(p.instance, p.markFirst, p.markLast)
		extra := make([]phaseValue, 0, 2)
		if batch > 0 {
			extra = append(extra, phaseValue{name: phaseBatchWait, ms: batch, observed: true})
		}
		if overlap > 0 {
			extra = append(extra, phaseValue{name: phasePrefillOverlap, ms: overlap, observed: true})
		}
		sample.values = append(values, extra...)
	}

	// 记录本请求自己的 TTFT 窗口，供后续请求判断 prefill 插队。
	if p.instance != "" && !p.markDispatch.IsZero() && !p.markFirst.IsZero() {
		s.phaseStats.noteWindow(p.instance, p.markDispatch, p.markFirst)
	}

	s.phaseStats.add(sample)
	for _, value := range sample.values {
		if value.observed {
			s.metrics.ObserveLatencyPhase(p.instance, value.name, value.ms/1000)
		}
	}

	// 把分段写进访问日志字段，便于按请求核对。
	if fields != nil {
		flat := make(map[string]any, len(sample.values))
		for _, v := range sample.values {
			flat[v.name+"_ms"] = v.ms
		}
		fields["phase_segments"] = flat
	}
}

// handleLatencyPhases 暴露分段归因视图。
//
// 路径与其它 /debug/* 一致，复用同一套鉴权。
func (s *Server) handleLatencyPhases(w http.ResponseWriter, r *http.Request) {
	if err := s.authorize(r); err != nil {
		WriteError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, s.phaseStats.snapshot())
}
