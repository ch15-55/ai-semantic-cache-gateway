// 模块边界声明
// 职责 按档历史基线的采样与回退。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"time"
)

// tierBaselineState 是一个输出档位的基线状态（**按档、不按实例**）。
//
// 按档而不是按实例，是因为预算的定义就是"这一档请求在达标线上的耗时"：
// 它是集群级的目标，不是某台实例的能力。按实例保存会退化成"每台都和
// 自己比"，违约永远不会发生。
type tierBaselineState struct {
	ring  []serviceSample
	head  int
	count int

	frozenTTFTP99MS float64
	frozenTPOTP99MS float64
	frozen          bool
	frozenAt        time.Time
}

func (tb *tierBaselineState) put(s serviceSample, window int) {
	if window <= 0 {
		window = DefaultServiceCurveWindowSamples
	}
	if len(tb.ring) != window {
		tb.ring = make([]serviceSample, window)
		tb.head, tb.count = 0, 0
	}
	tb.ring[tb.head] = s
	tb.head = (tb.head + 1) % len(tb.ring)
	if tb.count < len(tb.ring) {
		tb.count++
	}
}

// baselineReading 是一次按档预算推导的结果。
type baselineReading struct {
	TTFTP99MS   float64
	TPOTP99MS   float64
	TTFTValid   bool
	TPOTValid   bool
	TTFTSamples int
	TPOTSamples int
	Source      string
}

// baseline 推导某个输出档位本次生效的基线。
//
// 回退顺序（每一档都必须在结果里被标出来，否则报告无法解释"这个预算
// 是标定的还是临时的"）：
//
//	① 配置            baseline_*_p99_ms.<档位>        → config
//	② 冻结            预热样本数达标后记下并不再改动   → frozen
//	③ 窗口临时值      当前窗口的 P99（样本不足）        → provisional
//	④ 无              连窗口都没有样本                  → none
//
// `advance` 为 false 时**不执行冻结**（只读已有的冻结值或窗口临时值）：
// 冻结会写状态，而 `Explain` 是诊断路径——让诊断行为改变被诊断的系统
// 与禁止事项 11 对过载状态机的要求同源。
func (s *Scheduler) baselineFor(class OutputClass, cfg ServiceCurveConfig, now time.Time, advance bool) baselineReading {
	var out baselineReading
	out.Source = BudgetSourceNone

	name := class.String()
	if v, ok := cfg.BaselineTTFTP99MS[name]; ok && v > 0 {
		out.TTFTP99MS, out.TTFTValid = v, true
	}
	if v, ok := cfg.BaselinePureTPOTP99MS[name]; ok && v > 0 {
		out.TPOTP99MS, out.TPOTValid = v, true
	}
	if out.TTFTValid && out.TPOTValid {
		out.Source = BudgetSourceConfig
		return out
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.serviceWin == nil {
		return out
	}
	tb := s.serviceWin.tiers[name]
	if tb == nil {
		return out
	}

	// ② 冻结：样本数达标即冻结一次（"基线启动后按 tier 保存"）。
	if !tb.frozen && advance {
		ttfts, tpots := tb.collect(now, cfg)
		if len(ttfts) >= cfg.BaselineWarmupSamples && len(tpots) >= cfg.BaselineWarmupSamples {
			tb.frozenTTFTP99MS = percentileOf(ttfts, 0.99)
			tb.frozenTPOTP99MS = percentileOf(tpots, 0.99)
			tb.frozen = tb.frozenTTFTP99MS > 0 && tb.frozenTPOTP99MS > 0
			tb.frozenAt = now
		}
	}
	if tb.frozen {
		if !out.TTFTValid && tb.frozenTTFTP99MS > 0 {
			out.TTFTP99MS, out.TTFTValid = tb.frozenTTFTP99MS, true
		}
		if !out.TPOTValid && tb.frozenTPOTP99MS > 0 {
			out.TPOTP99MS, out.TPOTValid = tb.frozenTPOTP99MS, true
		}
		out.Source = BudgetSourceFrozen
		return out
	}

	// ③ 窗口临时值。
	ttfts, tpots := tb.collect(now, cfg)
	out.TTFTSamples, out.TPOTSamples = len(ttfts), len(tpots)
	if !out.TTFTValid && len(ttfts) > 0 {
		out.TTFTP99MS = percentileOf(ttfts, 0.99)
		out.TTFTValid = out.TTFTP99MS > 0
	}
	if !out.TPOTValid && len(tpots) > 0 {
		out.TPOTP99MS = percentileOf(tpots, 0.99)
		out.TPOTValid = out.TPOTP99MS > 0
	}
	if out.TTFTValid || out.TPOTValid {
		out.Source = BudgetSourceProvisional
	}
	return out
}

// collect 取出该档窗口内**未超期**的 TTFT 与纯 decode TPOT 样本。
func (tb *tierBaselineState) collect(now time.Time, cfg ServiceCurveConfig) ([]float64, []float64) {
	ttl := time.Duration(0)
	if cfg.WindowTTLMS > 0 {
		ttl = time.Duration(cfg.WindowTTLMS) * time.Millisecond
	}
	ttfts := make([]float64, 0, tb.count)
	tpots := make([]float64, 0, tb.count)
	for i := 0; i < tb.count; i++ {
		s := tb.ring[(tb.head-tb.count+i+len(tb.ring))%len(tb.ring)]
		if !s.at.IsZero() && ttl > 0 && now.Sub(s.at) > ttl {
			continue
		}
		if s.ttftMS > 0 {
			ttfts = append(ttfts, s.ttftMS)
		}
		if s.tpotMS > 0 {
			tpots = append(tpots, s.tpotMS)
		}
	}
	return ttfts, tpots
}
