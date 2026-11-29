package routing

import (
	"fmt"
	"sync"
	"time"
)

// ---------------------------------------------------------------- 累计计数器

// CounterBaseline 把一个**累计计数器**换算成速率/增量。
//
// **为什么必须有这个东西**：`prefix_hit_tokens` 这类信号是进程生命周期累计值
// （实测 llama.cpp 的 `prompt_tokens_cached_total` = 1.019e6）。直接把它当
// "当前的量"用，等于把开机以来的总和当成瞬时负载，量级能差 5 个数量级。
// 跨请求批次直接相减同样是错的：必须知道上一次读数的**时刻**才能得出速率。
//
// 语义（与 M4 的 TPOT 区间增量同源）：
//
//	第一次读          → 只建立基线，本轮回 unavailable（不是 0，也不是"没变"）
//	计数器回退        → invalid（引擎重启），并以本次为新基线
//	Δt <= 0           → invalid，基线不动
//	正常              → available，值为 (cur-prev)/Δt，单位 = 计数单位/秒
//
// **不允许把回退算成负速率**：负值会被读成"倒着省时间"，与 M4 里
// "负 TPOT 会被读成解码最快"是同一类错误。
type CounterBaseline struct {
	mu    sync.Mutex
	prev  float64
	at    time.Time
	valid bool
}

// NewCounterBaseline 构造一个还没有基线的计数器读取器。
func NewCounterBaseline() *CounterBaseline { return &CounterBaseline{} }

// Rate 用当前累计值 cur 与当前时刻 now 计算速率。
//
// 返回值的三态与 note 共同构成归因：调用方不需要（也不应该）自己猜
// "为什么这次没有值"。
func (b *CounterBaseline) Rate(cur float64, now time.Time) (float64, SignalState, string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if now.IsZero() {
		now = time.Now()
	}
	if !b.valid {
		b.prev, b.at, b.valid = cur, now, true
		return 0, SignalUnavailable, "首次读取只建立基线（累计值不能当瞬时值用）"
	}
	dt := now.Sub(b.at).Seconds()
	if dt <= 0 {
		return 0, SignalInvalid, "时间窗为零或倒退，区间增量无意义"
	}
	if cur < b.prev {
		prev := b.prev
		b.prev, b.at = cur, now
		return 0, SignalInvalid, fmt.Sprintf("计数器回退（%.6g → %.6g），按引擎重启处理并重建基线", prev, cur)
	}
	delta := cur - b.prev
	b.prev, b.at = cur, now
	return delta / dt, SignalAvailable, ""
}

// Delta 返回区间增量（不除以时间），三态语义与 Rate 完全一致。
//
// 它是**独立实现**而不是"调 Rate 再乘回去"：两次调用会各自推进基线，
// 混用同一个 CounterBaseline 时相互污染，得到的是两个都错的数。
func (b *CounterBaseline) Delta(cur float64, now time.Time) (float64, SignalState, string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if now.IsZero() {
		now = time.Now()
	}
	if !b.valid {
		b.prev, b.at, b.valid = cur, now, true
		return 0, SignalUnavailable, "首次读取只建立基线（累计值不能当增量用）"
	}
	if cur < b.prev {
		prev := b.prev
		b.prev, b.at = cur, now
		return 0, SignalInvalid, fmt.Sprintf("计数器回退（%.6g → %.6g），按引擎重启处理并重建基线", prev, cur)
	}
	delta := cur - b.prev
	b.prev, b.at = cur, now
	return delta, SignalAvailable, ""
}

// ---------------------------------------------------------------- 速率推导

// CounterPairBaseline 用**两个累计计数器**的区间增量算一个比值。
//
// 用于 llama.cpp 这类"只发布累计秒数与累计 token 数、不发布速率"的引擎：
//
//	prefill_rate = Δprompt_tokens_total        / Δprompt_seconds_total
//	decode_rate  = Δtokens_predicted_total     / Δtokens_predicted_seconds_total
//	pure_tpot    = Δtokens_predicted_seconds_total / Δtokens_predicted_total × 1000
//
// 三种失败情形各有独立归因（**都不是 0**）：
//
//	首次读取            → unavailable：只建立基线
//	Δdenominator <= 0   → invalid：区间内没有可分摊的工作量/耗时
//	任一回退            → invalid：引擎重启，以本次为新基线
type CounterPairBaseline struct {
	mu       sync.Mutex
	haveBase bool
	prevNum  float64
	prevDen  float64
	at       time.Time
}

// Ratio 返回 Δnum/Δden。
func (b *CounterPairBaseline) Ratio(num, den float64, now time.Time) (float64, SignalState, string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if now.IsZero() {
		now = time.Now()
	}
	if !b.haveBase {
		b.prevNum, b.prevDen, b.at, b.haveBase = num, den, now, true
		return 0, SignalUnavailable, "首次读取只建立基线（累计计数器不能当瞬时值用）"
	}
	if num < b.prevNum || den < b.prevDen {
		b.prevNum, b.prevDen, b.at = num, den, now
		return 0, SignalInvalid, "累计计数器回退（引擎重启），本轮无效并重建基线"
	}
	dNum := num - b.prevNum
	dDen := den - b.prevDen
	b.prevNum, b.prevDen, b.at = num, den, now
	if dDen <= 0 {
		return 0, SignalInvalid, fmt.Sprintf("区间分母 Δ=%.6g 非正，本轮算不出比值", dDen)
	}
	return dNum / dDen, SignalAvailable, ""
}

// RateSpec 声明「哪两个累计计数器构成一个速率信号」。
//
// 把这件事写成数据而不是代码，是为了让"新引擎接进来"只需要填一张表。
type RateSpec struct {
	Signal SignalID
	// Numerator / Denominator 是后端发布的**原始字段名**（逐字，不改写）。
	Numerator   string
	Denominator string
	// Scale 把比值换算到信号单位。例：秒/token → 毫秒/token 时 Scale = 1000。
	Scale float64
	// Invert 为 true 时取 Denominator/Numerator（用于"每 Token 耗时"这类信号）。
	Invert bool
	// Note 是该条推导的口径说明（会写进信号来源）。
	Note string
}

// RateDeriver 按一组 RateSpec 把原始计数器读数换算成速率信号。
//
// **它持有跨轮状态（基线），因此由调用方拥有**，不放进适配器里：
// 适配器必须保持纯函数（无状态、无副作用），否则"同一个读数翻译两次得到
// 两个结果"这类问题无法排查。
type RateDeriver struct {
	specs []RateSpec
	base  []*CounterPairBaseline
}

// NewRateDeriver 按声明构造一个速率推导器。规格表为空时返回的对象
// `Derive` 恒返回空 map（合法的"这个引擎不需要推导"）。
func NewRateDeriver(specs []RateSpec) *RateDeriver {
	d := &RateDeriver{specs: specs, base: make([]*CounterPairBaseline, len(specs))}
	for i := range d.base {
		d.base[i] = &CounterPairBaseline{}
	}
	return d
}

// Specs 返回规格表（副本）。
func (d *RateDeriver) Specs() []RateSpec {
	if d == nil {
		return nil
	}
	out := make([]RateSpec, len(d.specs))
	copy(out, d.specs)
	return out
}

// Derive 用一份原始读数算出全部速率信号。
//
// 缺任一计数器 ⇒ 该信号 unavailable（**不是 0**），source 写明"后端未发布 <字段>"。
func (d *RateDeriver) Derive(raw RawBackendReport, now time.Time) map[SignalID]SignalValue {
	if d == nil || len(d.specs) == 0 {
		return make(map[SignalID]SignalValue)
	}
	out := make(map[SignalID]SignalValue, len(d.specs))
	for i, sp := range d.specs {
		num, okNum := raw.Field(sp.Numerator)
		den, okDen := raw.Field(sp.Denominator)
		src := fmt.Sprintf("derived:%s/Δ%s", sp.Numerator, sp.Denominator)
		if sp.Invert {
			src = fmt.Sprintf("derived:Δ%s/%s", sp.Denominator, sp.Numerator)
		}
		switch {
		case !okNum:
			out[sp.Signal] = Unavailable("", fmt.Sprintf("后端未发布 %s（本机实测确认）", sp.Numerator))
			continue
		case !okDen:
			out[sp.Signal] = Unavailable("", fmt.Sprintf("后端未发布 %s（本机实测确认）", sp.Denominator))
			continue
		}
		ratio, state, note := d.base[i].Ratio(num, den, now)
		switch state {
		case SignalAvailable:
			v := ratio * sp.Scale
			if sp.Invert {
				if ratio == 0 {
					out[sp.Signal] = Invalid(src, "比值分母为 0，取倒数无意义")
					continue
				}
				v = sp.Scale / ratio
			}
			sv := Available(v, src).At(now)
			if sp.Note != "" {
				sv = sv.WithNote(sp.Note)
			}
			out[sp.Signal] = sv
		case SignalInvalid:
			out[sp.Signal] = Invalid(src, note).At(now)
		default:
			out[sp.Signal] = Unavailable(src, note).At(now)
		}
	}
	return out
}
