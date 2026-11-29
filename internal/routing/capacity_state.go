package routing

import (
	"maas-smart-gateway/internal/registry"
	"time"
)

// ---------------------------------------------------------------- 吞吐状态

// capacityState 是一个实例的实时输出 Token 吞吐估计。
//
// 它放在调度器自己的映射里，而不是写进 M4 的信号（禁止事项 2：Pick 路径
// 不得修改实例信号）。这与 overload / dispatches / tokenBuckets 同一处理。
type capacityState struct {
	// tokensPerSecond 是平滑后的实时输出 Token 吞吐（Token/秒）。
	tokensPerSecond float64
	// valid 为 false 表示从未得到过任何有效观测。
	valid bool
	// updatedAt 是最近一次**有效观测**写入的时刻，用于判断是否超过保鲜期。
	updatedAt time.Time
	// samples 是累计有效观测数，供诊断与测试核对平滑是否真的在推进。
	samples int64

	// kvSuppressed 是 KV 硬过滤的迟滞状态：进入后必须回落到恢复阈值才解除。
	kvSuppressed   bool
	kvSuppressedAt time.Time
}

// capacityReading 是一次容量读取的结果。
type capacityReading struct {
	// TokensPerSecond 是本次采用的实时吞吐（Token/秒），恒 > 0。
	TokensPerSecond float64
	// Source 说明这个值来自哪里：
	//   fresh   本次收到了该实例自己的新样本（并已推进 EWMA）
	//   last    无新样本，沿用上一次有效值（**这是本项刻意保留的语义**）
	//   cluster 从未有过有效值，或上一次有效值已超过保鲜期，用集群中位数兜底
	//   min     连集群中位数都没有（冷启动），用配置下界
	Source string
	// Stale 为 true 表示本次沿用的值已超过保鲜期（仅在 Source 为 last 时可能为真）。
	Stale bool
}

// ---------------------------------------------------------------- 读取

// capacityStateFor 取出（必要时创建）某实例的吞吐状态。调用方必须已持有 s.mu。
func (s *Scheduler) capacityStateFor(instanceID string) *capacityState {
	if s.capacity == nil {
		s.capacity = make(map[string]*capacityState, 4)
	}
	st, ok := s.capacity[instanceID]
	if !ok {
		st = &capacityState{}
		s.capacity[instanceID] = st
	}
	return st
}

// observedTokensPerSecond 取该实例**自己**的一次新鲜吞吐观测（Token/秒）。
//
// 三条来源都必须是"每流速率"量纲，取到的值才可跨实例比较：
//
//	instant TPOT  流式进行中观测（毫秒/输出 Token）→ 1000 / tpot
//	EWMA TPOT     请求结束后观测（毫秒/输出 Token）→ 1000 / tpot
//	backend TPOT  后端自报（毫秒/输出 Token）      → 1000 / tpot
//
// **刻意不用 BackendDecodeTokensPS**：它是"该实例所有流加起来的聚合吞吐"，
// 与本函数要估计的"单流推进速度"不是同一个量纲。混在一批实例里会让
// 一个自报聚合吞吐的实例（数值可达上千）把只报 TPOT 的实例（数值几十）
// 瞬间比下去，选点直接塌向它——这与本仓库反复强调的"两边必须同口径"
// 是同一条要求。
//
// 与 pickInstantTPOT 的区别：本函数**不**用集群中位数兜底。兜底发生在
// 调用方（capacityOf），并且带保鲜期，语义是"延迟回退"而不是"立刻回退"。
func observedTokensPerSecond(v registry.InstanceView) (float64, bool) {
	sig := v.Signals
	if sig.InstantTPOTSamples > 0 && sig.InstantTPOTMS > 0 {
		if sig.InstantTPOTAt.IsZero() || time.Since(sig.InstantTPOTAt) <= stalenessFull {
			return 1000.0 / sig.InstantTPOTMS, true
		}
	}
	if sig.EWMATPOTSamples > 0 && sig.EWMATPOTMS > 0 {
		if sig.LastDecodeSampleAt.IsZero() || time.Since(sig.LastDecodeSampleAt) <= stalenessFull {
			return 1000.0 / sig.EWMATPOTMS, true
		}
	}
	if sig.BackendTPOTMSVal && sig.BackendTPOTMS > 0 {
		return 1000.0 / sig.BackendTPOTMS, true
	}
	return 0, false
}

// capacityOf 读取某实例本次生效的实时输出 Token 吞吐。
//
// advance 为 false 时只读最近一次有效值、不推进 EWMA（供 Explain 使用：
// 让诊断行为改变被诊断的系统，会让"看一眼"本身成为一次扰动——这与
// 禁止事项 11 对过载状态机的要求同源）。
func (s *Scheduler) capacityOf(
	v registry.InstanceView,
	stats registry.ClusterStats,
	cfg CapacityConfig,
	now time.Time,
	advance bool,
) capacityReading {
	minThroughput := cfg.MinThroughput
	if minThroughput <= 0 {
		minThroughput = DefaultCapacityMinThroughput
	}

	obs, hasObs := observedTokensPerSecond(v)

	s.mu.Lock()
	st := s.capacityStateFor(v.ID)
	if hasObs && advance {
		if !st.valid {
			// 第一个样本直接作为初值：从 0 开始做 EWMA 需要多轮才能收敛，
			// 而在这期间该实例会被误判为"吞吐极低"并被系统性避开。
			st.tokensPerSecond = obs
		} else {
			a := cfg.ThroughputAlpha
			if a <= 0 || a > 1 {
				a = DefaultCapacityThroughputAlpha
			}
			st.tokensPerSecond = a*obs + (1-a)*st.tokensPerSecond
		}
		st.valid = true
		st.updatedAt = now
		st.samples++
	}
	last := st.tokensPerSecond
	lastValid := st.valid && last > 0
	lastAt := st.updatedAt
	s.mu.Unlock()

	if hasObs && advance {
		return capacityReading{TokensPerSecond: last, Source: "fresh"}
	}
	if lastValid {
		age := now.Sub(lastAt)
		stale := cfg.ThroughputTTLMS > 0 && age > time.Duration(cfg.ThroughputTTLMS)*time.Millisecond
		if !stale {
			// **关键**：无新样本时保留上一次有效值，不回退到集群平均值。
			return capacityReading{TokensPerSecond: last, Source: "last"}
		}
		if stats.MedianTPOTMS > 0 {
			return capacityReading{TokensPerSecond: 1000.0 / stats.MedianTPOTMS, Source: "cluster", Stale: true}
		}
		// 超过保鲜期但集群连基准都没有：沿用旧值（它仍是手上最好的信息），
		// 只是标记为陈旧供诊断。
		return capacityReading{TokensPerSecond: last, Source: "last", Stale: true}
	}
	if stats.MedianTPOTMS > 0 {
		return capacityReading{TokensPerSecond: 1000.0 / stats.MedianTPOTMS, Source: "cluster"}
	}
	return capacityReading{TokensPerSecond: minThroughput, Source: "min"}
}
