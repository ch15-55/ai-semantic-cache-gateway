// 模块边界声明
// 职责 租户预算预留、原子结算、滚动 TPM 与自然日账本。
// 接口文档 docs/interfaces/config.md

package budget

import (
	"math"
	"sync"
	"time"

	"maas-smart-gateway/internal/config"
)

const (
	DailyExceeded = "budget_exceeded"
	TPMExceeded   = "tpm_exceeded"
)

type Usage struct {
	Input  int64
	Output int64
}

func (u Usage) Cost(price config.ModelPricing) float64 {
	return float64(max(0, u.Input))/1000*price.InputPer1KUSD +
		float64(max(0, u.Output))/1000*price.OutputPer1KUSD
}

func (u Usage) tokens() int64 { return addTokens(max(0, u.Input), max(0, u.Output)) }

type Rejection struct {
	Reason     string
	RetryAfter time.Duration
}

type Charge struct {
	Spent, Saved float64
}

type TenantSnapshot struct {
	SpentUSD      float64  `json:"spent_usd"`
	DailyUSDLimit float64  `json:"daily_usd_limit"`
	RemainingUSD  *float64 `json:"remaining_usd"`
	ReservedUSD   float64  `json:"reserved_usd"`
	SavedUSD      float64  `json:"saved_usd"`
	TotalSavedUSD float64  `json:"total_saved_usd"`
	UnbilledUSD   float64  `json:"unbilled_usd"`
	CurrentTPM    int64    `json:"current_tpm"`
	ReservedTPM   int64    `json:"reserved_tpm"`
	TPMLimit      int64    `json:"tpm_limit"`
}

type Ledger struct {
	Enabled  bool                      `json:"enabled"`
	Date     string                    `json:"date"`
	Timezone string                    `json:"timezone"`
	Tenants  map[string]TenantSnapshot `json:"tenants"`
}

type tokenBucket struct {
	second int64
	tokens int64
}

type account struct {
	date                     string
	spent, saved, totalSaved float64
	unbilled, reservedUSD    float64
	reservedTPM              int64
	reservations             int
	minute                   [60]tokenBucket
}

type Tracker struct {
	mu      sync.Mutex
	cfg     config.BudgetConfig
	tenants map[string]*account
	now     func() time.Time
}

func New(cfg config.BudgetConfig) *Tracker {
	return &Tracker{cfg: cfg, tenants: make(map[string]*account), now: time.Now}
}

func (t *Tracker) SetConfig(cfg config.BudgetConfig) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.cfg = cfg
}

func (t *Tracker) Check(tenant string) *Rejection {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	return t.check(t.account(tenant, now), tenant, now, 0, 0)
}

// Reserve atomically accounts for all in-flight admissions alongside settled usage.
func (t *Tracker) Reserve(tenant string, usage Usage, price config.ModelPricing, ratio float64) (*Reservation, *Rejection) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	a := t.account(tenant, now)
	tokens, dollars := usage.tokens(), usage.Cost(price)*ratio
	if rejection := t.check(a, tenant, now, tokens, dollars); rejection != nil {
		return nil, rejection
	}
	a.reservedTPM += tokens
	a.reservedUSD += dollars
	a.reservations++
	return &Reservation{tracker: t, tenant: tenant, tokens: tokens, dollars: dollars, price: price, ratio: ratio}, nil
}

type Reservation struct {
	tracker *Tracker
	tenant  string
	tokens  int64
	dollars float64
	price   config.ModelPricing
	ratio   float64
	done    bool // under tracker.mu
}

func (r *Reservation) Settle(usage Usage) Charge { return r.finish(usage, true) }
func (r *Reservation) Cancel()                   { r.finish(Usage{}, false) }

func (r *Reservation) finish(usage Usage, bill bool) Charge {
	t := r.tracker
	t.mu.Lock()
	defer t.mu.Unlock()
	if r.done {
		return Charge{}
	}
	r.done = true
	now := t.now()
	a := t.account(r.tenant, now)
	a.reservations--
	a.reservedTPM -= r.tokens
	a.reservedUSD = max(0, a.reservedUSD-r.dollars)
	if a.reservations == 0 {
		a.reservedUSD = 0
	}
	if !bill {
		return Charge{}
	}
	sec := now.Unix()
	slot := &a.minute[(sec%60+60)%60]
	if slot.second != sec {
		*slot = tokenBucket{second: sec}
	}
	slot.tokens = addTokens(slot.tokens, usage.tokens())

	full := usage.Cost(r.price)
	price := full * r.ratio
	charged := price
	if cap, _ := t.cfg.Limits(r.tenant); cap > 0 {
		charged = min(charged, max(0, cap-a.spent-a.reservedUSD))
	}
	saved := full - price
	a.spent += charged
	a.saved += saved
	a.totalSaved += saved
	a.unbilled += price - charged
	return Charge{Spent: charged, Saved: saved}
}

func (t *Tracker) Snapshot() Ledger {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	ledger := Ledger{
		Enabled: t.cfg.Enabled, Date: day(now), Timezone: now.Location().String(),
		Tenants: make(map[string]TenantSnapshot, len(t.tenants)+len(t.cfg.Tenants)),
	}
	for tenant := range t.cfg.Tenants {
		ledger.Tenants[tenant] = t.snapshotTenant(tenant, now)
	}
	for tenant := range t.tenants {
		ledger.Tenants[tenant] = t.snapshotTenant(tenant, now)
	}
	return ledger
}

func (t *Tracker) snapshotTenant(tenant string, now time.Time) TenantSnapshot {
	a := t.tenants[tenant]
	if a == nil {
		a = &account{}
	}
	a.rollDay(now)
	cap, tpm := t.cfg.Limits(tenant)
	row := TenantSnapshot{
		SpentUSD: a.spent, DailyUSDLimit: cap, ReservedUSD: a.reservedUSD,
		SavedUSD: a.saved, TotalSavedUSD: a.totalSaved, UnbilledUSD: a.unbilled,
		CurrentTPM: a.tokens(now.Unix()), ReservedTPM: a.reservedTPM, TPMLimit: tpm,
	}
	if cap > 0 {
		remaining := max(0, cap-a.spent-a.reservedUSD)
		row.RemainingUSD = &remaining
	}
	return row
}

func (t *Tracker) account(tenant string, now time.Time) *account {
	a := t.tenants[tenant]
	if a == nil {
		a = &account{}
		t.tenants[tenant] = a
	}
	a.rollDay(now)
	return a
}

func (t *Tracker) check(a *account, tenant string, now time.Time, tokens int64, dollars float64) *Rejection {
	cap, tpm := t.cfg.Limits(tenant)
	committed := a.spent + a.reservedUSD
	if cap > 0 && (committed >= cap || committed+dollars > math.Nextafter(cap, math.Inf(1))) {
		year, month, date := now.Date()
		until := time.Date(year, month, date+1, 0, 0, 0, 0, now.Location()).Sub(now)
		return &Rejection{Reason: DailyExceeded, RetryAfter: until}
	}
	used := addTokens(a.reservedTPM, a.tokens(now.Unix()))
	if tokens > math.MaxInt64-a.reservedTPM || tpm > 0 && (used >= tpm || tokens > tpm-used) {
		return &Rejection{Reason: TPMExceeded, RetryAfter: time.Minute}
	}
	return nil
}

func (a *account) rollDay(now time.Time) {
	if date := day(now); a.date != date {
		a.date, a.spent, a.saved, a.unbilled = date, 0, 0, 0
	}
}

func (a *account) tokens(now int64) int64 {
	var total int64
	for _, bucket := range a.minute {
		if bucket.second <= now && now-bucket.second < 60 {
			total = addTokens(total, bucket.tokens)
		}
	}
	return total
}

func day(now time.Time) string { return now.Format(time.DateOnly) }

func addTokens(a, b int64) int64 {
	return a + min(b, math.MaxInt64-a)
}
