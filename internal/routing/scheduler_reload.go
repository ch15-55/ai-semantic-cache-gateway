// 模块边界声明
// 职责 发布调度策略快照，保留在途租约和队列状态。
// 接口文档 docs/interfaces/routing.md

package routing

import (
	"sync"
	"time"

	"maas-smart-gateway/internal/config"
)

// HotConfig is immutable once installed. Queue state and dispatch leases are shared.
type HotConfig struct {
	weights Weights
	maxConc int64
	softPD  config.SoftPDConf
	slo     *QueueSLOConfig
}

func NewHotConfig(c config.RoutingConfig) *HotConfig {
	limit := c.MaxConcurrencyPerInstance
	if limit == 0 {
		limit = DefaultConfig().MaxConcurrencyPerInstance
	}
	return &HotConfig{
		weights: Weights(c.Weights), maxConc: limit, softPD: c.SoftPD, slo: QueueSLOFromConfig(c.Queue.SLO),
	}
}

func QueueSLOFromConfig(slo config.QueueSLOConf) *QueueSLOConfig {
	if !slo.Enabled || slo.ObserveOnly {
		return nil
	}
	name, tier := slo.Tier(slo.DefaultTierName())
	_, gold := slo.Tier("gold")
	return &QueueSLOConfig{
		Default: QueueSLOTarget{
			Tier: name, Priority: tier.Priority,
			TTFT: time.Duration(tier.TTFTMS) * time.Millisecond,
			TPOT: time.Duration(tier.TPOTMS) * time.Millisecond,
		},
		ShedExpired:     slo.ShouldShedExpired(),
		AgingBoost:      time.Duration(slo.EffectiveAgingBoostMS()) * time.Millisecond,
		TopPriority:     gold.Priority,
		WorkConserving:  slo.ShouldConserveWork(),
		PrefillFloor:    time.Duration(slo.MinPrefillMS) * time.Millisecond,
		GoldBurstWindow: time.Duration(slo.EffectiveGoldBurstWindowMS()) * time.Millisecond,
	}
}

// SetTopologyGate is called during assembly, before requests can be dispatched.
func (s *Scheduler) SetTopologyGate(gate *sync.RWMutex) { s.topologyGate = gate }

// InstallHotConfig is called under the topology write lock with validated values.
func (s *Scheduler) InstallHotConfig(next *HotConfig) {
	s.hot.Store(next)
	s.weights.Store(nil)
	if s.queue.Enabled() {
		s.queue.signal()
	}
}
