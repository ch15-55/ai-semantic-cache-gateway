package prefix

import (
	"math"
	"time"
)

// The event masses and the last reported pressure decay with the same half-life.
// Removal impulses use the larger of active blocks and recent writes as the
// exposure. The envelope rises immediately and decays even without new events.
type kvChurn struct {
	at                         time.Time
	written, removed, pressure float64
}

func (c kvChurn) decay(now time.Time, halfLife time.Duration) float64 {
	return math.Exp2(-float64(max(0, now.Sub(c.at))) / float64(halfLife))
}

func (c *kvChurn) observe(kind KVEventType, blocks, active int, now time.Time, halfLife time.Duration) {
	if kind == AllBlocksCleared {
		*c = kvChurn{at: now, pressure: 1}
		return
	}
	d := c.decay(now, halfLife)
	c.written *= d
	c.removed *= d
	c.pressure *= d
	if now.After(c.at) {
		c.at = now
	}
	if kind == BlockStored {
		c.written += float64(blocks)
	} else {
		c.removed += float64(blocks)
		exposure := max(1, float64(active), c.written)
		c.pressure = max(c.pressure, min(1, c.removed/exposure))
	}
}

// ChurnPressure reads this route model and endpoint's latest eviction signal.
// A target replacement starts with a clean history. Disconnected streams
// retain only the smoothly decaying signal from accepted events.
func (k *KVEvents) ChurnPressure(model, instance string, now time.Time) float64 {
	if k == nil || k.ctx.Err() != nil {
		return 0
	}
	k.mu.RLock()
	defer k.mu.RUnlock()
	in := k.instances[instance]
	if in == nil || in.RouteModel != model || in.churn.pressure == 0 {
		return 0
	}
	return in.churn.pressure * in.churn.decay(now, k.opts.ChurnHalfLife)
}
