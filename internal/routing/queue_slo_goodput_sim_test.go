package routing

import (
	"math/rand"
	"testing"
	"time"
)

const sloSimReplicas = 4

type sloSimRequest struct {
	arrived, prefill, service, ttft, tpot time.Duration
	priority, replica                     int
}

type sloSimSlot struct {
	busyUntil time.Duration
	job       *sloSimRequest
}

type sloSimCount struct {
	issued, met, gold, goldMet, shed, queueFull int
}

func newSLOLoad(seed int64, count int) []sloSimRequest {
	rng := rand.New(rand.NewSource(seed))
	jobs := make([]sloSimRequest, count)
	var totalService time.Duration
	for i := range jobs {
		priority := 1
		switch roll := rng.Intn(100); {
		case roll < 27:
			priority = 3
		case roll < 65:
			priority = 2
		}
		prefill := time.Duration(9+rng.Intn(33)) * time.Millisecond
		tpot := time.Duration(3+rng.Intn(6)) * time.Millisecond
		ttft := [...]time.Duration{0, 180, 115, 65}[priority] * time.Millisecond
		service := prefill + tpot*time.Duration(5+rng.Intn(13))
		jobs[i] = sloSimRequest{prefill: prefill, service: service,
			ttft: ttft, tpot: tpot, priority: priority, replica: i % sloSimReplicas}
		totalService += service
	}

	// Normalize the same exponential arrival intervals before giving every arm
	// the trace. Offered load is sum of work / (replicas × injection window).
	totalWindow := float64(totalService) / (1.65 * sloSimReplicas)
	offset := make([]float64, count+1)
	for i := 1; i <= count; i++ {
		offset[i] = offset[i-1] + rng.ExpFloat64()
	}
	for i := range jobs {
		jobs[i].arrived = time.Duration(totalWindow * offset[i] / offset[count])
	}
	return jobs
}

func simulateSLOGoodput(jobs []sloSimRequest, arm string) sloSimCount {
	var out sloSimCount
	epoch := time.Unix(1, 0)
	const (
		maxWait         = 245 * time.Millisecond
		floor           = 9 * time.Millisecond
		window          = 40 * time.Millisecond
		tick            = 8 * time.Millisecond
		queuePerReplica = 2
	)
	policy := &QueueSLOConfig{TopPriority: 3, ShedExpired: true, AgingBoost: 220 * time.Millisecond,
		WorkConserving: arm == "work_conserving", PrefillFloor: floor, GoldBurstWindow: window}
	queue := &Queue{cfg: QueueConfig{SLO: policy}}
	useSLO := arm == "old_slo" || arm == "work_conserving"
	type pendingJob struct {
		job    *sloSimRequest
		waiter queueWaiter
	}
	var waiting []pendingJob
	var slots [sloSimReplicas]sloSimSlot
	var history goldBurst
	var legacyGoldUntil time.Time
	var now time.Duration
	next := 0
	for next < len(jobs) || len(waiting) > 0 {
		stamp := epoch.Add(now)
		for i := range slots {
			slot := &slots[i]
			if slot.job == nil || slot.busyUntil > now {
				continue
			}
			if arm == "old_slo" && slot.job.priority == 3 {
				deadline := stamp.Add(slot.job.ttft)
				if deadline.After(legacyGoldUntil) {
					legacyGoldUntil = deadline
				}
			}
			slot.job = nil
		}
		for next < len(jobs) && jobs[next].arrived <= now {
			item := &jobs[next]
			at := epoch.Add(item.arrived)
			goal := QueueSLOTarget{Priority: item.priority, TTFT: item.ttft, Deadline: at.Add(item.ttft)}
			// The estimated lane mixes cold/warm work. It only determines the
			// legacy/soft cutoff. The simulator's known minimum stays separate.
			goal = goal.WithEstimatedPrefill(58 * time.Millisecond)
			out.issued++
			if item.priority == 3 {
				out.gold++
				history.observe(at, window)
				if goal.Deadline.After(legacyGoldUntil) {
					legacyGoldUntil = goal.Deadline
				}
			}
			next++
			queued, limit := len(waiting), queuePerReplica*sloSimReplicas
			if arm == "direct" {
				queued, limit = 0, queuePerReplica
				for _, p := range waiting {
					if p.job.replica == item.replica {
						queued++
					}
				}
			}
			if queued >= limit && (arm != "direct" || slots[item.replica].job != nil) {
				out.queueFull++
				continue
			}
			waiting = append(waiting, pendingJob{item, queueWaiter{slo: goal, sloPolicy: policy,
				enqueuedAt: at, deadline: at.Add(maxWait)}})
		}
		keep := waiting[:0]
		for i := range waiting {
			w := waiting[i]
			expiredSLO := useSLO && queue.sloExpired(&w.waiter, stamp)
			if expiredSLO || !stamp.Before(w.waiter.deadline) {
				if expiredSLO {
					out.shed++
				}
			} else {
				keep = append(keep, w)
			}
		}
		waiting = keep

		free, activeGold := 0, false
		for _, slot := range slots {
			if slot.job == nil {
				free++
			} else if slot.job.priority == 3 {
				activeGold = true
			}
		}
		for i := range slots {
			if slots[i].job != nil {
				continue
			}
			best := -1
			for j, p := range waiting {
				if arm == "direct" && p.job.replica != i {
					continue
				}
				if best == -1 || useSLO && queue.sloBefore(&waiting[j].waiter, &waiting[best].waiter, stamp) {
					best = j
				}
			}
			if best == -1 {
				continue
			}
			w := waiting[best]
			demand := arm == "old_slo" && (activeGold || stamp.Before(legacyGoldUntil)) ||
				arm == "work_conserving" && stamp.Before(history.until)
			if useSLO && free == 1 && w.job.priority < 3 && demand &&
				queue.sloPriority(&w.waiter, stamp, queue.sloStillEligible(&w.waiter, stamp)) <= w.job.priority {
				continue
			}
			waiting = append(waiting[:best], waiting[best+1:]...)
			job := w.job
			targetTPOT := [...]time.Duration{0, 9, 8, 7}[job.priority] * time.Millisecond
			if now-job.arrived+job.prefill <= job.ttft && job.tpot <= targetTPOT {
				out.met++
				if job.priority == 3 {
					out.goldMet++
				}
			}
			slots[i] = sloSimSlot{job: job, busyUntil: now + job.service}
			free--
			activeGold = activeGold || job.priority == 3
		}

		advance := now + tick
		if next < len(jobs) {
			advance = min(advance, jobs[next].arrived)
		}
		for _, slot := range slots {
			if slot.job != nil {
				advance = min(advance, slot.busyUntil)
			}
		}
		now = advance
	}
	return out
}

func TestSLOQueueGoodputSimulation(t *testing.T) {
	const perSeed = 2400
	arms := []string{"direct", "fifo", "old_slo", "work_conserving"}
	results := make(map[string]sloSimCount)
	for _, seed := range []int64{41, 73, 115, 127} {
		jobs := newSLOLoad(seed, perSeed)
		for _, arm := range arms {
			got, total := simulateSLOGoodput(jobs, arm), results[arm]
			total.issued += got.issued
			total.met += got.met
			total.gold += got.gold
			total.goldMet += got.goldMet
			total.shed += got.shed
			total.queueFull += got.queueFull
			results[arm] = total
		}
	}
	for _, arm := range arms {
		got := results[arm]
		t.Logf("SLO_SIM %s load=1.65 replicas=%d total=%d met=%d gold=%d gold_met=%d shed=%d queue_full=%d",
			arm, sloSimReplicas, got.issued, got.met, got.gold, got.goldMet, got.shed, got.queueFull)
	}
	direct, fifo, next := results["direct"], results["fifo"], results["work_conserving"]
	if next.goldMet < direct.goldMet || next.goldMet-fifo.goldMet < next.gold*8/100 ||
		next.met-direct.met < next.issued*2/100 || next.met <= results["old_slo"].met {
		t.Fatalf("Goodput gate: direct=%+v fifo=%+v work-conserving=%+v", direct, fifo, next)
	}
}
