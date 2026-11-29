// 模块边界声明
// 职责 租户预算、计价和配额配置。
// 接口文档 docs/interfaces/config.md

package config

import (
	"fmt"
	"math"
	"strings"
)

type BudgetConfig struct {
	Enabled               bool                    `yaml:"enabled"`
	DefaultDailyUSDLimit  float64                 `yaml:"default_daily_usd_limit"`
	DefaultTPMLimit       int64                   `yaml:"default_tpm_limit"`
	CacheHitDiscountRatio *float64                `yaml:"cache_hit_discount_ratio,omitempty"`
	ModelPricing          map[string]ModelPricing `yaml:"model_pricing"`
	Tenants               map[string]BudgetTenant `yaml:"tenants"`
}

type ModelPricing struct {
	InputPer1KUSD  float64 `yaml:"input_per_1k_usd"`
	OutputPer1KUSD float64 `yaml:"output_per_1k_usd"`
}

type BudgetTenant struct {
	DailyUSDLimit *float64 `yaml:"daily_usd_limit,omitempty"`
	TPMLimit      *int64   `yaml:"tpm_limit,omitempty"`
}

func (c BudgetConfig) Discount() float64 {
	if c.CacheHitDiscountRatio == nil {
		return 0.1
	}
	return *c.CacheHitDiscountRatio
}

func (c BudgetConfig) Price(model string) ModelPricing {
	if price, ok := c.ModelPricing[model]; ok {
		return price
	}
	return c.ModelPricing["*"]
}

func (c BudgetConfig) Limits(tenant string) (dailyUSD float64, tpm int64) {
	dailyUSD, tpm = c.DefaultDailyUSDLimit, c.DefaultTPMLimit
	override := c.Tenants[tenant]
	if override.DailyUSDLimit != nil {
		dailyUSD = *override.DailyUSDLimit
	}
	if override.TPMLimit != nil {
		tpm = *override.TPMLimit
	}
	return dailyUSD, tpm
}

func (c BudgetConfig) validate() error {
	if !finiteUSD(c.DefaultDailyUSDLimit) || c.DefaultTPMLimit < 0 {
		return fmt.Errorf("budget default limits must be finite and nonnegative")
	}
	if discount := c.Discount(); !(discount >= 0 && discount <= 1) {
		return fmt.Errorf("budget.cache_hit_discount_ratio must be in [0,1]")
	}
	for model, price := range c.ModelPricing {
		// Keep multiplication by an int64 token count finite.
		if strings.TrimSpace(model) == "" || !finiteUSD(price.InputPer1KUSD) || !finiteUSD(price.OutputPer1KUSD) ||
			max(price.InputPer1KUSD, price.OutputPer1KUSD) > math.MaxFloat64/math.MaxInt64 {
			return fmt.Errorf("budget.model_pricing requires a model name and finite nonnegative unit prices")
		}
	}
	for tenant, limit := range c.Tenants {
		if strings.TrimSpace(tenant) == "" || limit.DailyUSDLimit != nil && !finiteUSD(*limit.DailyUSDLimit) ||
			limit.TPMLimit != nil && *limit.TPMLimit < 0 {
			return fmt.Errorf("budget.tenants requires a tenant name and finite nonnegative limits")
		}
	}
	return nil
}

func finiteUSD(v float64) bool { return v >= 0 && !math.IsInf(v, 0) }
