// 模块边界声明
// 职责 实例负载、解码吞吐及容量样本。
// 接口文档 docs/interfaces/metrics.md

package metrics

import (
	"time"
)

// InstanceSnapshot 是一个实例的观测快照。
//
// 每个 decode 负载字段都带一个 Valid 位，语义与 GPU/GPUValid 一致：
// **Valid 为 false 时不写入指标**（保留上次的值），而不是写 0。
type InstanceSnapshot struct {
	ID      string
	Model   string
	Healthy bool
	// Breaker 取值 0 closed / 1 half_open / 2 open
	Breaker  int
	Inflight int64
	EWMATTFT float64
	GPU      float64
	GPUValid bool
	Failures int64

	// EWMATPOT 是每输出 Token 耗时的 EWMA，单位**秒**
	// （M4 内部以毫秒存储，调用方传入前要 /1000）。
	EWMATPOT      float64
	EWMATPOTValid bool

	// DecodeQueue 是等待被调度进 decode 的请求数。
	DecodeQueue      int64
	DecodeQueueValid bool

	// DecodingTokens 是当前正在生成的 Token 总数。
	DecodingTokens      int64
	DecodingTokensValid bool

	// LongRequestRatio 是长输出请求占比（0~1）。
	LongRequestRatio      float64
	LongRequestRatioValid bool

	// KVCacheUsage 是 KV Cache 使用率（0~1）。
	KVCacheUsage        float64
	KVCacheUsageValid   bool
	PrefixHitRatio      float64
	PrefixHitRatioValid bool

	// ---- 剩余 Token 工作量与三级过载门 ----

	// TokensInflight 是预计剩余 Token 总量（个）。
	// 与 Inflight 一样是网关侧权威值，**始终写入**（0 是真实值，不是"未知"）。
	TokensInflight int64
	// ActiveDecode 是处于 decode 阶段的活跃请求数，**始终写入**。
	ActiveDecode int64
	// InstantTPOT 是瞬时 TPOT（**秒**/输出块；M4 内部以毫秒存储，
	// 调用方传入前要 /1000）。仅 InstantTPOTValid 时写入。
	InstantTPOT      float64
	InstantTPOTValid bool
	// DecodePressure 是 decode 压力（**秒**）= tokens_inflight × TPOT。
	// 仅 DecodePressureValid 时写入。
	DecodePressure      float64
	DecodePressureValid bool
	// Overload 是三级过载门状态：0 正常 / 1 拥塞 / 2 过载。
	// 仅 OverloadValid（过载门已启用）时写入。
	Overload      int
	OverloadValid bool
}

// UpdateInstances 更新全部实例的观测指标。
func (m *Metrics) UpdateInstances(items []InstanceSnapshot) {
	if m == nil {
		return
	}
	for _, it := range items {
		m.InstanceHealth.WithLabelValues(it.ID, it.Model).Set(boolFloat(it.Healthy))
		m.BreakerState.WithLabelValues(it.ID, it.Model).Set(float64(it.Breaker))
		m.InstanceInflight.WithLabelValues(it.ID, it.Model).Set(float64(it.Inflight))
		m.InstanceTTFT.WithLabelValues(it.ID, it.Model).Set(it.EWMATTFT)
		if it.GPUValid {
			m.InstanceGPU.WithLabelValues(it.ID, it.Model).Set(it.GPU)
		}

		// decode 负载五项：与 GPU 同一约定——只有采到信号才写。
		//
		// 有两个信号（EWMATPOT / LongRequestRatio）来自网关请求路径而不是
		// 后端指标，因此它们的有效性由"有没有样本"决定，而不是由
		// /metrics 能否抓到决定。这样即使后端不暴露任何 decode 指标，
		// TPOT 感知路由的观测面依然存在。
		if it.EWMATPOTValid {
			m.InstanceEWMATPOT.WithLabelValues(it.ID, it.Model).Set(it.EWMATPOT)
		}
		if it.DecodeQueueValid {
			m.InstanceDecodeQueue.WithLabelValues(it.ID, it.Model).Set(float64(it.DecodeQueue))
		}
		if it.DecodingTokensValid {
			m.InstanceDecodingTokens.WithLabelValues(it.ID, it.Model).Set(float64(it.DecodingTokens))
		}
		if it.LongRequestRatioValid {
			m.InstanceLongRequest.WithLabelValues(it.ID, it.Model).Set(it.LongRequestRatio)
		}
		if it.KVCacheUsageValid {
			m.InstanceKVCacheUsage.WithLabelValues(it.ID, it.Model).Set(it.KVCacheUsage)
		}
		if it.PrefixHitRatioValid {
			m.InstancePrefixHitRatio.WithLabelValues(it.ID, it.Model).Set(it.PrefixHitRatio)
		} else {
			m.InstancePrefixHitRatio.DeleteLabelValues(it.ID, it.Model)
		}

		// 剩余 Token 工作量与三级过载门。
		//
		// tokens_inflight 与 active_decode **无条件写入**：它们是网关侧
		// 统计的权威值，"0"是真实值而不是未知——这一点与 GPU / decode 队列
		// 那些后端信号不同，后者的 0 与"采集不到"无法区分，所以必须靠有效位。
		// 把权威值也做成"仅有效才写"会让一个真正空闲的实例永远停留在
		// 上一次的非零值上，看板读到的积压是假的。
		m.InstanceTokensInflight.WithLabelValues(it.ID, it.Model).Set(float64(it.TokensInflight))
		m.InstanceActiveDecode.WithLabelValues(it.ID, it.Model).Set(float64(it.ActiveDecode))

		if it.InstantTPOTValid {
			m.InstanceInstantTPOT.WithLabelValues(it.ID, it.Model).Set(it.InstantTPOT)
		}
		if it.DecodePressureValid {
			m.InstanceDecodePressure.WithLabelValues(it.ID, it.Model).Set(it.DecodePressure)
		}
		if it.OverloadValid {
			m.InstanceOverloadState.WithLabelValues(it.ID, it.Model).Set(float64(it.Overload))
		}
	}
}

// RecordInstanceError records one failed backend attempt for an instance.
// Client cancellation must not call this method: cancellation is neutral and
// does not represent an instance error.
func (m *Metrics) RecordInstanceError(instance, model string) {
	if m == nil {
		return
	}
	m.InstanceErrors.WithLabelValues(instance, model).Inc()
}

// ---------------------------------------------------------------- 归因面（M11）
//
// 下面的方法对应「是谁把并发压下来的」这一组问题。每一个方法都只做一件事，
// 并且都遵守同两条约定（与既有的 Observe* / Record* 一致）：
//
//   - **空标签值不写入**：缺维度的样本只会污染基数，且查不到来源；
//   - **非正数不写入**（对时长 / 速率类）：把"测不出来"写成 0 会与真实值
//     混在一起，而"0 秒的 prefill"是一个比缺失更误导的读数。

// ObservePrefill 记录一次 prefill 阶段耗时（秒）。
//
// class 取 M7 的输出档位名；backend_id 为空时仍写入（prefill 是网关侧
// 计算量，与实例无关时也有意义），但 model / class 必须非空。
func (m *Metrics) ObservePrefill(model, backendID, class string, d time.Duration) {
	if m == nil || model == "" || class == "" || d <= 0 {
		return
	}
	m.PrefillSeconds.WithLabelValues(model, backendID, class).Observe(d.Seconds())
}

// SetDecodeTPOTQuantiles 写入纯解码 TPOT 的 P95 / P99（秒/Token）。
//
// 两个值必须由**同一份滚动窗口**派生，因此一次写入两个 Gauge：
// 分别写入会让同一时刻的 P95 与 P99 来自不同样本集，两者的大小关系
// 甚至可能反过来。p95 <= 0 时两个都不写（样本不足）。
func (m *Metrics) SetDecodeTPOTQuantiles(model, class string, p95, p99 float64) {
	if m == nil || model == "" || class == "" || p95 <= 0 {
		return
	}
	m.DecodeTPOTP95.WithLabelValues(model, class).Set(p95)
	if p99 > 0 {
		m.DecodeTPOTP99.WithLabelValues(model, class).Set(p99)
	}
}

// SetInstanceThroughput 写实例的实时输出 Token 吞吐（Token/秒）。
//
// 它由 M7 的 CapacitySnapshot 提供（**值已经在进程内算好**），
// M11 只负责搬运。tps <= 0 时不写：那表示"还没有任何有效观测"，
// 写 0 会让看板上这个实例看起来"完全跑不动"。
func (m *Metrics) SetInstanceThroughput(instance, model string, tps float64) {
	if m == nil || instance == "" || tps <= 0 {
		return
	}
	m.InstanceThroughput.WithLabelValues(instance, model).Set(tps)
}

// ObserveInstanceInflight 以一次采样的方式观察某实例当前的在途请求数。
//
// 由 M11 的 StatsCollector 周期调用（**不在请求路径上**）：每一次调用
// 往直方图里放一个当前值，于是 p50/p90/p99 与"超过拐点的占比"都可以由
// `histogram_quantile` / `_bucket` 直接算出。
//
// 这是本组指标里唯一一个"需要重复采样才有意义"的指标：单次调用只多一个
// 样本，它回答的是 M2 的既有 Gauge（瞬时值）答不了的那个问题。
func (m *Metrics) ObserveInstanceInflight(instance, model string, v int64) {
	if m == nil || instance == "" || v < 0 {
		return
	}
	m.InstanceInflightSamples.WithLabelValues(instance, model).Observe(float64(v))
}

// SetInstanceInflightAboveKnee 写"处于放大区内的采样占比"（0~1）。
//
// 与直方图并存而不是二选一：直方图给出分布，这个 Gauge 给出**一句话结论**
// （"mock-a 有 62% 的采样时间处在放大区里"），后者才是报告里能直接引用的
// 那个数。ratio < 0 时不写；0 是真实值（"从没进过放大区"），必须写入。
func (m *Metrics) SetInstanceInflightAboveKnee(instance, model string, ratio float64) {
	if m == nil || instance == "" || ratio < 0 {
		return
	}
	m.InstanceInflightAboveKnee.WithLabelValues(instance, model).Set(ratio)
}
