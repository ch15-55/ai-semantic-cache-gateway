package routing

import "time"

func (q *Queue) inputTier(tokens int) int {
	switch {
	case q.cfg.InputWeights[0] <= 0 || tokens < q.cfg.InputBuckets[0]:
		return 0
	case tokens < q.cfg.InputBuckets[1]:
		return 1
	default:
		return 2
	}
}

func (q *Queue) InputLane(class OutputClass, tokens int) QueryLane {
	if q.cfg.InputWeights[0] <= 0 {
		return LaneOf(class)
	}
	if q.inputTier(tokens) == 2 {
		return LaneLong
	}
	return LaneShort
}

func effectiveInputTier(w *queueWaiter, now time.Time, aging time.Duration) int {
	if aging <= 0 {
		return w.inputTier
	}
	return max(0, w.inputTier-int(max(0, now.Sub(w.enqueuedAt))/aging))
}

// popWeighted keeps each input tier's credits when older waiters are promoted.
func (q *Queue) popWeighted(blindGate bool, instanceID string) *queueWaiter {
	type position struct {
		items *[]*queueWaiter
		index int
		at    time.Time
	}
	var heads, promoted [3]position
	now := time.Now()
	pollDelay := time.Duration(q.cfg.RetryIntervalMS) * time.Millisecond
	aging := time.Duration(q.cfg.AgingMS) * time.Millisecond
	for _, items := range []*[]*queueWaiter{&q.short, &q.long} {
		for i, w := range *items {
			wait := now.Sub(w.enqueuedAt)
			if blindGate && wait < pollDelay {
				continue
			}
			entry := position{items, i, w.enqueuedAt}
			if head := heads[w.inputTier]; head.items == nil || w.enqueuedAt.Before(head.at) {
				heads[w.inputTier] = entry
			}
			if tier := effectiveInputTier(w, now, aging); tier < w.inputTier {
				if older := promoted[tier]; older.items == nil || w.enqueuedAt.Before(older.at) {
					promoted[tier] = entry
				}
			}
		}
	}
	tier := q.inputCursor
	for range len(heads) {
		if heads[tier].items != nil || promoted[tier].items != nil {
			break
		}
		q.inputCredits[tier] = 0
		q.inputPromoted[tier] = false
		tier = (tier + 1) % len(heads)
	}
	q.inputCursor = tier
	pick := heads[tier]
	// An aged waiter can borrow one grant in a busy tier's turn.
	// Remaining credits stay available to requests originally in that tier.
	older := promoted[tier]
	if pick.items == nil || (older.items != nil && !q.inputPromoted[tier] && older.at.Before(pick.at)) {
		pick = older
	}
	if pick.items == nil {
		return nil
	}
	if instanceID != "" && q.cfg.ReleaseAffinityScan > 1 {
		head := (*pick.items)[pick.index]
		headTier := head.inputTier
		effective := effectiveInputTier(head, now, aging)
		pick.index = q.affinityIndex(*pick.items, pick.index, instanceID, now, func(w *queueWaiter) bool {
			withinGrant := w.inputTier == headTier || (tier < headTier && w.inputTier <= headTier)
			return withinGrant && effectiveInputTier(w, now, aging) == effective
		})
	}
	w := takeWaiter(pick.items, pick.index)
	if q.inputCredits[tier] == 0 {
		q.inputCredits[tier] = q.cfg.InputWeights[tier]
	}
	q.inputCredits[tier]--
	q.inputPromoted[tier] = q.inputPromoted[tier] || tier < w.inputTier
	if q.inputCredits[tier] == 0 {
		q.inputCursor = (tier + 1) % len(heads)
		q.inputPromoted[tier] = false
	}
	q.granted++
	q.lastGranted = w.lane
	if w.lane == LaneLong {
		q.longGranted++
	} else {
		q.shortGranted++
	}
	if tier < w.inputTier {
		q.agedGrants++
		if w.lane == LaneShort {
			q.shortAged++
		}
	}
	w.state = waiterDispatching
	return w
}
