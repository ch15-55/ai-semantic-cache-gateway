package cache

import (
	"errors"
	"math"
	"sort"
	"time"
)

// SemanticEvictionOptions controls maintenance of an explicitly owned collection.
// All time fields are durations; M12 converts M0's millisecond configuration.
type SemanticEvictionOptions struct {
	PublicationWait     bool
	Enabled             bool
	Owner               string
	ExclusiveCollection bool
	Capacity            int
	HighWatermark       float64
	LowWatermark        float64
	DeleteRatio         float64
	Strategy            string
	WeightAge           float64
	WeightFrequency     float64
	WeightNever         float64
	NewGrace            time.Duration
	HitGrace            time.Duration
	AgeScale            time.Duration
	FrequencyHalfLife   time.Duration
	FrequencyScale      float64
	Interval            time.Duration
	BatchSize           int
	WorkBudget          time.Duration
}

func (o SemanticEvictionOptions) validate() error {
	if !o.Enabled {
		return nil
	}
	weights := []float64{o.WeightAge, o.WeightFrequency, o.WeightNever}
	for _, v := range append(weights, o.HighWatermark, o.LowWatermark, o.DeleteRatio, o.FrequencyScale) {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return errors.New("invalid semantic eviction finite value")
		}
	}
	if !o.ExclusiveCollection || o.Owner == "" || o.Capacity <= 0 || o.BatchSize <= 0 || o.BatchSize > o.Capacity ||
		!(o.LowWatermark > 0 && o.LowWatermark < o.HighWatermark && o.HighWatermark <= 1 && o.DeleteRatio > 0 && o.DeleteRatio <= 1) ||
		math.Abs(o.WeightAge+o.WeightFrequency+o.WeightNever-1) > 1e-9 ||
		o.NewGrace <= 0 || o.HitGrace <= 0 || o.AgeScale <= 0 || o.FrequencyHalfLife <= 0 || o.FrequencyScale <= 0 ||
		o.Interval <= 0 || o.WorkBudget <= 0 || o.WorkBudget > o.Interval || (o.Strategy != "" && o.Strategy != "weighted" && o.Strategy != "idle_ratio") {
		return errors.New("invalid semantic eviction ownership, capacity, ratios, weights or durations")
	}
	return nil
}

// One group represents one answer and all its evidence chunks. This state holds
// identifiers and scalar metadata only, never questions, answers or vectors.
type semanticHeat struct {
	Group          string    `json:"group"`
	Owner          string    `json:"owner"`
	PointIDs       []string  `json:"point_ids"`
	Created        time.Time `json:"created"`
	Expires        time.Time `json:"expires"`
	LastHit        time.Time `json:"last_hit"`
	Frequency      float64   `json:"frequency"`
	FrequencyAt    time.Time `json:"frequency_at"`
	revision       uint64
	pins           int
	dirty          bool
	recoveredUntil time.Time
}

func (h semanticHeat) protectedUntil(o SemanticEvictionOptions) time.Time {
	until := h.Created.Add(o.NewGrace)
	if h.recoveredUntil.After(until) {
		until = h.recoveredUntil
	}
	if !h.LastHit.IsZero() && h.LastHit.Add(o.HitGrace).After(until) {
		until = h.LastHit.Add(o.HitGrace)
	}
	return until
}

func (h semanticHeat) decayed(now time.Time, o SemanticEvictionOptions) float64 {
	if h.Frequency <= 0 || h.FrequencyAt.IsZero() {
		return 0
	}
	elapsed := now.Sub(h.FrequencyAt)
	if elapsed <= 0 {
		return h.Frequency
	}
	return h.Frequency * math.Exp2(-float64(elapsed)/float64(o.FrequencyHalfLife))
}

func (h semanticHeat) score(now time.Time, o SemanticEvictionOptions) float64 {
	if h.pins > 0 || !h.Expires.After(now) || !now.After(h.protectedUntil(o)) {
		return 0
	}
	idle := float64(now.Sub(h.protectedUntil(o))) / float64(o.AgeScale)
	frequency := h.decayed(now, o)
	if o.Strategy == "idle_ratio" {
		return idle / (1 + frequency)
	}
	age := -math.Expm1(-idle)
	cold := 1 / (1 + frequency/o.FrequencyScale)
	never := 0.0
	if h.LastHit.IsZero() {
		never = 1
	}
	return o.WeightAge*age + o.WeightFrequency*cold + o.WeightNever*never
}

func (h *semanticHeat) hit(now time.Time, o SemanticEvictionOptions) {
	h.Frequency = h.decayed(now, o) + 1
	h.FrequencyAt, h.LastHit = now, now
	h.revision++
	h.dirty = true
}

type semanticEvictionCandidate struct {
	group    string
	revision uint64
	score    float64
	lastUsed time.Time
}

// semanticEvictionCycle freezes the eligible denominator once per cycle.
// Expired groups are handled separately and never consume cold-eviction quota.
type semanticEvictionCycle struct {
	candidates []semanticEvictionCandidate
	eligible   int
	quota      int
	target     int
	removed    int
	next       int
}

func planSemanticEviction(groups map[string]*semanticHeat, now time.Time, o SemanticEvictionOptions) semanticEvictionCycle {
	cycle, _ := planSemanticEvictionWaterline(groups, now, o, false)
	return cycle
}

// Keep the H-to-L cleanup phase across bounded maintenance quanta. D remains
// the frozen eligible-set quota of each cycle, including continuation cycles.
func planSemanticEvictionWaterline(groups map[string]*semanticHeat, now time.Time, o SemanticEvictionOptions, cleaning bool) (semanticEvictionCycle, bool) {
	cycle := semanticEvictionCycle{target: int(math.Ceil(o.LowWatermark * float64(o.Capacity)))}
	valid := 0
	for _, h := range groups {
		if !h.Expires.After(now) {
			continue
		}
		valid++
		if score := h.score(now, o); score > 0 && h.Owner == o.Owner {
			last := h.LastHit
			if last.IsZero() {
				last = h.Created
			}
			cycle.candidates = append(cycle.candidates, semanticEvictionCandidate{h.Group, h.revision, score, last})
		}
	}
	if valid <= cycle.target {
		cycle.candidates = nil
		return cycle, false
	}
	cleaning = cleaning || float64(valid) >= o.HighWatermark*float64(o.Capacity)
	if !cleaning {
		cycle.candidates = nil
		return cycle, false
	}
	sort.Slice(cycle.candidates, func(i, j int) bool {
		a, b := cycle.candidates[i], cycle.candidates[j]
		if a.score != b.score {
			return a.score > b.score
		}
		if !a.lastUsed.Equal(b.lastUsed) {
			return a.lastUsed.Before(b.lastUsed)
		}
		return a.group < b.group
	})
	cycle.eligible = len(cycle.candidates)
	cycle.quota = min(int(math.Ceil(o.DeleteRatio*float64(cycle.eligible))), max(0, valid-cycle.target))
	return cycle, true
}

// batch rechecks hit revisions, expiry and pins. A changed candidate consumes no
// quota; scanning advances so a protected item cannot spin in the same cycle.
func (c *semanticEvictionCycle) batch(groups map[string]*semanticHeat, now time.Time, o SemanticEvictionOptions) []*semanticHeat {
	limit := min(o.BatchSize, c.quota-c.removed)
	valid := 0
	for _, h := range groups {
		if h.Expires.After(now) {
			valid++
		}
	}
	limit = min(limit, max(0, valid-c.target))
	var batch []*semanticHeat
	for c.next < len(c.candidates) && len(batch) < limit {
		candidate := c.candidates[c.next]
		c.next++
		h := groups[candidate.group]
		if h != nil && h.revision == candidate.revision && h.Owner == o.Owner && h.score(now, o) > 0 {
			batch = append(batch, h)
		}
	}
	return batch
}
