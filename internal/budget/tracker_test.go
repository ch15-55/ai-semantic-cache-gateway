package budget

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maas-smart-gateway/internal/config"
)

func TestBudgetDiscountAndRollover(t *testing.T) {
	now := time.Date(2026, 11, 28, 23, 59, 50, 0, time.FixedZone("UTC+8", 8*3600))
	x := New(config.BudgetConfig{Enabled: true, DefaultDailyUSDLimit: 0.066, DefaultTPMLimit: 500})
	x.now = func() time.Time { return now }
	usage := Usage{Input: 20, Output: 20}
	price := config.ModelPricing{InputPer1KUSD: 1, OutputPer1KUSD: 2}
	for _, ratio := range []float64{1, 0.1} {
		r, rejected := x.Reserve("a", usage, price, ratio)
		if rejected != nil {
			t.Fatalf("ratio %.1f rejected: %+v", ratio, rejected)
		}
		charge := r.Settle(usage)
		if charge.Spent <= 0 {
			t.Fatalf("charge %+v", charge)
		}
		r.Cancel()
	}
	if got := x.Check("a"); got.Reason != DailyExceeded || got.RetryAfter != 10*time.Second {
		t.Fatalf("daily rejection = %+v", got)
	}
	row := x.Snapshot().Tenants["a"]
	if math.Abs(row.SpentUSD-0.066) > 1e-12 || math.Abs(row.SavedUSD-0.054) > 1e-12 || row.CurrentTPM != 80 {
		t.Fatalf("ledger = %+v", row)
	}
	now = now.Add(11 * time.Second)
	row = x.Snapshot().Tenants["a"]
	if row.SpentUSD != 0 || row.SavedUSD != 0 || row.TotalSavedUSD <= 0 || row.CurrentTPM != 80 {
		t.Fatalf("midnight ledger = %+v", row)
	}
	now = now.Add(time.Minute)
	if row := x.Snapshot().Tenants["a"]; row.CurrentTPM != 0 {
		t.Fatalf("rolling TPM = %d", row.CurrentTPM)
	}
}

func TestBudgetConcurrentReservationsAndOverage(t *testing.T) {
	x := New(config.BudgetConfig{Enabled: true, DefaultDailyUSDLimit: 1, DefaultTPMLimit: 100})
	price := config.ModelPricing{InputPer1KUSD: 1}
	var wg sync.WaitGroup
	var accepted atomic.Int64
	for range 32 {
		wg.Go(func() {
			r, rejected := x.Reserve("a", Usage{Input: 10}, price, 1)
			if rejected == nil {
				accepted.Add(1)
				r.Settle(Usage{Input: 10})
			} else if rejected.Reason != TPMExceeded {
				t.Error(rejected)
			}
		})
	}
	wg.Wait()
	if accepted.Load() != 10 {
		t.Fatal(accepted.Load())
	}
	b, rejected := x.Reserve("b", Usage{Input: 1}, price, 1)
	if rejected != nil {
		t.Fatalf("tenant b rejected: %v", rejected)
	}
	x.SetConfig(config.BudgetConfig{Enabled: true, DefaultDailyUSDLimit: .002})
	b.Settle(Usage{Input: 20})
	row := x.Snapshot().Tenants["b"]
	if row.SpentUSD != .002 || math.Abs(row.UnbilledUSD-.018) > 1e-12 || row.CurrentTPM != 20 || row.ReservedTPM != 0 {
		t.Fatalf("overage %+v", row)
	}
}
