// 模块边界声明
// 职责 解码样本口径和时间窗信号。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"math"
	"time"

	"maas-smart-gateway/internal/registry"
)

// PureDecodeTPOT 是 B15 共享接口冻结 **§1** 的 `DecodeObservation` 在调度器
// 侧的**只读投影**。
//
// **为什么不能自己算**（§1 硬规则）：`tpot_pure_ms = decode_ms / max(completion_tokens-1, 1)`
// 只允许有**唯一**一个计算点 —— M11 流式收尾构造的那一个不可变
// `DecodeObservation`。合并审查的判据就是"仓库里是否存在第二处
// `DecodeMS /` 或 `/ (completion_tokens-1)`"。因此 M7 **一次都不做**这个除法：
// 它只消费别人算好的值。
//
// ⚠️ **不得改用 `registry.Signals.InstantTPOTTokenMS` 顶替**：那个值由 M4 从
// **块口径**瞬时 TPOT 乘一个 `generatedChunks/(completionTokens-1)` 的折算因子
// 得到 —— 它本身就是第二处比值计算点。两者量纲相同，因此这个替换在数值上
// 看起来"也能用"，恰恰因此更需要一条明文禁令。
type PureDecodeTPOT struct {
	// TPOTPureMS 是纯 decode 阶段的每输出 Token 耗时（毫秒）。
	TPOTPureMS float64
	// Valid 为 false 表示该样本**必须被禁用**（不进分位、不参与判定）。
	//
	// 与 `Signals` 里的"值 + 有效位"约定一致：`Valid=false` 时
	// `TPOTPureMS` 无意义，**绝不允许把 0 当成"每 Token 零耗时"**。
	Valid bool
	// Reason 是 §2.1 的取值（`ok` / `not_streaming` / `no_first_token` /
	// `no_last_token` / `completion_tokens_le_1` / `gen_ms_le_0` / `cache_replay`）。
	//
	// M7 只透传、不解释：它是"这个样本为什么不可用"的归因，而判定权在生产者。
	Reason string
	// Samples 是该实例累计的**有效**纯 TPOT 观测数。
	//
	// 它是"样本不足时不降槽位"那条要求的输入：一个只有 1 个样本的实例
	// 不该被判定为"持续恶化"。
	Samples int64
	// ObservedAt 是本次观测的时刻，用于计算 `baseline_age_ms` 与新鲜度。
	ObservedAt time.Time
}

// PureTPOTSource 提供某实例最近的纯 Token TPOT 观测。
//
// **由组合根（M12）注入**，数据来自 M11 流式收尾唯一产出的
// `DecodeObservation`。未注入时（或返回 Valid=false 时）控制器的行为是
// **有标记的降级路径**：回退到块口径窗口并把 `CrossUnit` 置真，由
// "有界保持退出"承担活性（见 ControlTransitionExitBoundedHold）。
type PureTPOTSource interface {
	// PureTPOT 返回某实例最近一次纯 Token TPOT 观测；第二个返回值为 false
	// 表示该实例没有任何可用观测。`now` 由调用方给出，便于确定性测试。
	PureTPOT(instanceID string, now time.Time) (PureDecodeTPOT, bool)
}

// SetPureTPOTSource 注入纯 Token TPOT 来源（组合根在装配阶段调用一次）。
func (s *Scheduler) SetPureTPOTSource(src PureTPOTSource) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.pureTPOT = src
	s.mu.Unlock()
}

// pureTPOTFor 读取某实例的纯 TPOT 观测（未注入时返回零值）。
func (s *Scheduler) pureTPOTFor(instanceID string, now time.Time) PureDecodeTPOT {
	if s == nil {
		return PureDecodeTPOT{}
	}
	s.mu.Lock()
	src := s.pureTPOT
	s.mu.Unlock()
	if src == nil {
		return PureDecodeTPOT{}
	}
	obs, ok := src.PureTPOT(instanceID, now)
	if !ok || !obs.Valid {
		// §1：Valid=false 的样本一律禁用。这里**不**把 Reason 以外的
		// 任何东西传下去，避免调用方误用一个无效值。
		return PureDecodeTPOT{Reason: obs.Reason}
	}
	return obs
}

// baselineAgeOf 返回基线样本的年龄与"是否陈旧"。
//
// 两种基线来源的处置**不同**，这一点必须写清楚：
//
//	explicit  配置里逐字写死的基线。它自身没有年龄（常量不会过期），
//	          因此年龄只用来判断**证据链**是否还在走：实例仍有 decode
//	          样本时用它判断，一条样本都没有时不判（配置基线的部署
//	          本来就可能从未产生 decoded 样本）。
//	ewma      实例自己的 EWMA，**确实会过期**：长时间没有请求时它停在
//	          最后一次观测上。零时刻（从未有过 decode 样本）按**陈旧**
//	          处理——"从没观测过"与"很久没观测"在保守方向上是一回事。
func baselineAgeOf(v registry.InstanceView, source string, now time.Time) (time.Duration, bool) {
	at := v.Signals.LastDecodeSampleAt
	if at.IsZero() {
		if source == "explicit" {
			// 配置基线 + 从未有 decode 样本：不判陈旧（否则任何
			// "只配了基线、还没跑过请求"的部署都无法降级），
			// 但年龄记为 0 并在诊断里给出 Unknown=true 的语义由
			// BaselineAge==0 表达。
			return 0, false
		}
		return 0, true
	}
	age := now.Sub(at)
	if age < 0 {
		age = 0
	}
	if age > stalenessFull {
		return age, true
	}
	return age, false
}

// 尾部稳健上界所用的分位。
//
// 常量而不是配置项：它是"稳健性"与"灵敏度"之间的一个统计选择，与部署
// 规模无关；把它开放成配置只会多出一个调不对的旋钮。**但它的取值依赖
// 窗口长度**（见 tailReading.TailMS 的说明），因此窗口长度变化时必须
// 重新核对它。
const tailRobustQuantile = 0.75

// tailOf 读取某实例的尾延迟与基线（以上一次调用时刻为 now，无纯样本源）。
//
// 保留它作为 `tailOfAt` 的薄封装：既有的单测与诊断路径以它为入口，
// 而需要确定性时间基准与 §1 纯样本的调用方（`controlObserve`）显式传参。
func tailOf(v registry.InstanceView, cfg AdaptiveConcurrencyConfig) tailReading {
	return tailOfAt(v, cfg, time.Now(), PureDecodeTPOT{})
}

// tailOfAt 读取某实例的尾延迟与基线。
//
// **无信号时 Valid=false，调用方一律跳过判定**（既不当成"恶化"，也不当成
// "良好"）：把未知当成恶化会让控制器无理由地收缩到一个后端，把它当成
// 良好会让控制器在后端正在变慢时继续加并发。两种都错，跳过才对——
// 这与过载门对缺失信号的处理是同一条约定。
//
// # 分子与分母必须同口径（2026-09-27 修订）
//
// 原实现固定用 `RecentTPOTMS` 窗口（毫秒/**块**）作分子，而显式基线取自
// OFF 面 P99 的 TPOT（毫秒/**Token**）。两个口径之间差一个由块大小决定的
// 因子（本机 Mock 逐档可达 10 倍），于是比值既不能被解释，也不能被用于
// 与恢复阈值的比较——**恢复条件因此不可达**（吸收态）。
//
// 修订后的选取顺序：
//
//	基线是显式值（Token 口径）
//	    → 优先用 §1 的 `PureDecodeTPOT.TPOTPureMS`（同口径，CrossUnit=false）
//	    → 它不可用时退回块口径窗口，并把 CrossUnit 置真（**有标记的降级**）
//	基线是实例自己的 EWMA（块口径）
//	    → 用块口径窗口（同口径）
//
// 退回跨口径**不移除**判定能力（拿不到 usage 的后端上放大守卫与尾保护仍要
// 工作），而是让它变成一条有标记的降级路径：跨口径时恢复条件可能不可达，
// 此时由保护态的"停滞退出"承担活性（见 guardStallWindows）。
func tailOfAt(
	v registry.InstanceView,
	cfg AdaptiveConcurrencyConfig,
	now time.Time,
	pure PureDecodeTPOT,
) tailReading {
	sig := v.Signals

	// ---- 基线先定：分子的口径由它决定 ----
	var (
		baselineMS float64
		source     string
	)
	if base := cfg.BaselineFor(v.ID); base > 0 {
		baselineMS, source = base, "explicit"
	} else if sig.EWMATPOTSamples > 0 && sig.EWMATPOTMS > 0 &&
		!math.IsNaN(sig.EWMATPOTMS) && !math.IsInf(sig.EWMATPOTMS, 0) {
		baselineMS, source = sig.EWMATPOTMS, "ewma"
	} else {
		return tailReading{}
	}
	if baselineMS <= 0 {
		return tailReading{}
	}

	age, stale := baselineAgeOf(v, source, now)
	if pure.Valid && !pure.ObservedAt.IsZero() {
		// §1 的样本比 EWMA 基线更有时间参考价值：它就是"这个实例最近一次
		// 真实解码发生在什么时候"。纯观测更新时以它为准。
		if d := now.Sub(pure.ObservedAt); d >= 0 && pure.ObservedAt.After(sig.LastDecodeSampleAt) {
			age, stale = d, d > stalenessFull
		}
	}

	// ---- 主路径：§1 的纯 Token TPOT（与显式基线同口径） ----
	if source == "explicit" && pure.Valid &&
		pure.TPOTPureMS > 0 &&
		!math.IsNaN(pure.TPOTPureMS) && !math.IsInf(pure.TPOTPureMS, 0) {
		n := int(pure.Samples)
		if n < 1 {
			// 生产者的样本计数缺失时，至少承认"这一个观测"存在，
			// 而不是把它当成 0 个样本（那会让 TailGuard 永久静默）。
			n = 1
		}
		return tailReading{
			TailMS:         pure.TPOTPureMS,
			RawTailMS:      pure.TPOTPureMS,
			BaselineMS:     baselineMS,
			BaselineSource: source,
			BaselineAge:    age,
			BaselineStale:  stale,
			Samples:        n,
			Unit:           tailUnitToken,
			CrossUnit:      false,
			Sufficient:     n >= minTailSamplesFor(tailUnitToken),
			Valid:          true,
		}
	}

	// ---- 回退路径：块口径窗口 ----
	window := validTailSamples(sig.RecentTPOTMS)
	if len(window) == 0 {
		return tailReading{}
	}
	raw := percentileOf(window, tailRobustQuantile)
	if raw <= 0 || math.IsNaN(raw) || math.IsInf(raw, 0) {
		return tailReading{}
	}
	return tailReading{
		TailMS:         raw,
		RawTailMS:      raw,
		BaselineMS:     baselineMS,
		BaselineSource: source,
		BaselineAge:    age,
		BaselineStale:  stale,
		Samples:        len(window),
		Unit:           tailUnitBlock,
		// 块口径分子 + Token 口径基线 = 跨口径。自相对基线（ewma）
		// 时两者同为块口径，不算跨口径。
		CrossUnit:  source == "explicit",
		Sufficient: len(window) >= minTailSamplesFor(tailUnitBlock),
		Valid:      true,
	}
}
