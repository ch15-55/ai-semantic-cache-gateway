package config

import "fmt"

const MaxQueueSLOBudgetMS = 120000

type QueueSLOConf struct {
	WorkConserving         *bool                   `yaml:"work_conserving"`
	MinPrefillMS           int                     `yaml:"min_prefill_ms"`
	GoldBurstWindowMS      *int                    `yaml:"gold_burst_window_ms"`
	Enabled                bool                    `yaml:"enabled"`
	ObserveOnly            bool                    `yaml:"observe_only"`
	Tiers                  map[string]QueueSLOTier `yaml:"tiers"`
	DefaultTier            string                  `yaml:"default_tier"`
	ShedExpired            *bool                   `yaml:"shed_expired"`
	AgingBoostMS           *int                    `yaml:"aging_boost_ms"`
	DeductEstimatedPrefill bool                    `yaml:"deduct_estimated_prefill"`
	PrefillReserveMS       int                     `yaml:"prefill_reserve_ms"`
}

type QueueSLOTier struct {
	TTFTMS   int `yaml:"ttft_ms" json:"ttft_ms"`
	TPOTMS   int `yaml:"tpot_ms" json:"tpot_ms"`
	Priority int `yaml:"priority" json:"priority"`
}

var defaultQueueSLOTiers = map[string]QueueSLOTier{
	"gold":        {TTFTMS: 1500, TPOTMS: 40, Priority: 3},
	"silver":      {TTFTMS: 3000, TPOTMS: 60, Priority: 2},
	"best-effort": {TTFTMS: 8000, TPOTMS: 120, Priority: 1},
}

func (c QueueSLOConf) DefaultTierName() string {
	if c.DefaultTier == "" {
		return "silver"
	}
	return c.DefaultTier
}

func (c QueueSLOConf) Tier(name string) (string, QueueSLOTier) {
	base, ok := defaultQueueSLOTiers[name]
	if !ok {
		name = c.DefaultTierName()
		base, ok = defaultQueueSLOTiers[name]
		if !ok {
			name, base = "silver", defaultQueueSLOTiers["silver"]
		}
	}
	tier := c.Tiers[name]
	if tier.TTFTMS == 0 {
		tier.TTFTMS = base.TTFTMS
	}
	if tier.TPOTMS == 0 {
		tier.TPOTMS = base.TPOTMS
	}
	if tier.Priority == 0 {
		tier.Priority = base.Priority
	}
	return name, tier
}

func (c QueueSLOConf) EffectiveAgingBoostMS() int {
	if c.AgingBoostMS == nil {
		return 1000
	}
	return *c.AgingBoostMS
}

func (c QueueSLOConf) ShouldShedExpired() bool {
	return c.ShedExpired == nil || *c.ShedExpired
}

func (c QueueSLOConf) ShouldConserveWork() bool {
	return c.WorkConserving == nil || *c.WorkConserving
}

func (c QueueSLOConf) EffectiveGoldBurstWindowMS() int {
	if c.GoldBurstWindowMS == nil {
		return 40
	}
	return *c.GoldBurstWindowMS
}

func (c QueueSLOConf) validate() error {
	if c.MinPrefillMS < 0 || c.MinPrefillMS > MaxQueueSLOBudgetMS {
		return fmt.Errorf("routing.queue.slo.min_prefill_ms must be in [0,%d]", MaxQueueSLOBudgetMS)
	}
	if window := c.EffectiveGoldBurstWindowMS(); window < 0 || window > 1000 {
		return fmt.Errorf("routing.queue.slo.gold_burst_window_ms must be in [0,1000]")
	}
	if c.PrefillReserveMS < 0 || c.PrefillReserveMS > MaxQueueSLOBudgetMS {
		return fmt.Errorf("routing.queue.slo.prefill_reserve_ms must be in [0,%d]", MaxQueueSLOBudgetMS)
	}
	if _, ok := defaultQueueSLOTiers[c.DefaultTierName()]; !ok {
		return fmt.Errorf("routing.queue.slo.default_tier must be gold, silver or best-effort")
	}
	for name, tier := range c.Tiers {
		if _, ok := defaultQueueSLOTiers[name]; !ok {
			return fmt.Errorf("routing.queue.slo.tiers has unknown tier %q", name)
		}
		if tier.TTFTMS < 0 || tier.TTFTMS > MaxQueueSLOBudgetMS ||
			tier.TPOTMS < 0 || tier.TPOTMS > MaxQueueSLOBudgetMS || tier.Priority < 0 || tier.Priority > 100 {
			return fmt.Errorf("routing.queue.slo.tiers.%s budgets must be in [0,%d] and priority in [0,100]", name, MaxQueueSLOBudgetMS)
		}
	}
	aging := c.EffectiveAgingBoostMS()
	if aging < 0 || aging > MaxQueueSLOBudgetMS {
		return fmt.Errorf("routing.queue.slo.aging_boost_ms must be in [0,%d]", MaxQueueSLOBudgetMS)
	}
	_, gold := c.Tier("gold")
	_, silver := c.Tier("silver")
	_, bestEffort := c.Tier("best-effort")
	if gold.Priority <= silver.Priority || silver.Priority <= bestEffort.Priority {
		return fmt.Errorf("routing.queue.slo priorities must descend from gold to silver to best-effort")
	}
	return nil
}
