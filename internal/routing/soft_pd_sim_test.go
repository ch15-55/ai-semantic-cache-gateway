package routing

import (
	"math"
	"math/rand"
	"slices"
	"testing"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/registry"
)

type softPDSimJob struct {
	arrival, prompt, prefill, output int
}

type softPDSimStream struct {
	job               softPDSimJob
	prefill           int
	tokens            float64
	first             int
	blockedWorkMillis float64
}

type softPDSimReplica struct {
	live   []*softPDSimStream
	queued []softPDSimJob
}

type softPDSimResult struct {
	short int
	tpot  []float64
	extra float64
}

const softPDSimCapacity = 6

func softPDSimLoad(seed int64) []softPDSimJob {
	rng := rand.New(rand.NewSource(seed))
	var jobs []softPDSimJob
	for at := 0; at < 8000; at += 2 + int(rng.ExpFloat64()*6) {
		jobs = append(jobs, softPDSimJob{at, 128 + rng.Intn(384), 1 + rng.Intn(4), 10 + rng.Intn(23)})
	}
	for at := 20; at < 8000; at += 75 + rng.Intn(45) {
		for burst := range 3 {
			jobs = append(jobs, softPDSimJob{at + burst*3, 4096 + rng.Intn(4096), 28 + rng.Intn(13), 5 + rng.Intn(11)})
		}
	}
	slices.SortStableFunc(jobs, func(a, b softPDSimJob) int { return a.arrival - b.arrival })
	return jobs
}

func (r *softPDSimReplica) signals() (prefs, decodes int64) {
	for _, job := range r.live {
		if job.prefill > 0 {
			prefs += int64(job.job.prompt)
		} else {
			decodes++
		}
	}
	return prefs, decodes
}

// Same prefill penalty and legacy 0.75 idle tax as the original applySoftPD.
func softPDSimLegacyGrade(rows []ScoreBreakdown, cfg config.SoftPDConf) {
	suitable, reuse := false, false
	for i := range rows {
		s := rows[i].softPD
		if s.serving && s.pressure < 1 {
			suitable = true
			reuse = reuse || s.decodeRoom
		}
	}
	if !suitable {
		return
	}
	for i := range rows {
		after := cfg.IsolatePenalty * rows[i].softPD.pressure
		if reuse && rows[i].softPD.idleDecode {
			after = cfg.IsolatePenalty * .75
		}
		rows[i].Cost += after
	}
}

func softPDSimPick(nodes []*softPDSimReplica, cfg config.SoftPDConf, j softPDSimJob, serial int, arm string) int {
	if arm == "direct" {
		return serial % len(nodes)
	}
	rows := make([]ScoreBreakdown, len(nodes))
	for i, node := range nodes {
		prefs, decodes := node.signals()
		view := registry.InstanceView{Healthy: true, Breaker: registry.BreakerClosed,
			Signals: registry.Signals{PrefillInflightTokens: prefs, ActiveDecode: decodes, QueueDepth: int64(len(node.queued))}}
		rows[i] = ScoreBreakdown{
			Cost:         float64(len(node.live))*.12 + float64(len(node.queued))*.20,
			Contribution: make(map[string]float64, 1),
			softPD:       scoreSoftPD(cfg, j.prompt, 0, view, int64(len(node.live))),
		}
		if arm == "old_soft_pd" && rows[i].softPD.role == softPDDecodeProtected && rows[i].softPD.pressure == 0 {
			rows[i].softPD.idleDecode = len(node.live) == 0
		}
	}
	switch arm {
	case "old_soft_pd":
		softPDSimLegacyGrade(rows, cfg)
	case "soft_pd":
		applySoftPD(rows, cfg)
	}
	best, bestFree := -1, -1
	for offset := range rows {
		i := (serial + offset) % len(rows)
		if best == -1 || rows[i].Cost < rows[best].Cost {
			best = i
		}
		if len(nodes[i].live)+len(nodes[i].queued) < softPDSimCapacity &&
			(bestFree == -1 || rows[i].Cost < rows[bestFree].Cost) {
			bestFree = i
		}
	}
	if bestFree != -1 {
		return bestFree
	}
	return best
}

func simulateSoftPD(jobs []softPDSimJob, arm string) softPDSimResult {
	nodes := []*softPDSimReplica{{}, {}, {}, {}}
	cfg := config.DefaultSoftPD()
	cfg.Enabled = true
	cfg.DecodeHeavyActive = 4
	var out softPDSimResult
	next, finished := 0, 0
	for now := 0; finished < len(jobs); now++ {
		for next < len(jobs) && jobs[next].arrival == now {
			job := jobs[next]
			i := softPDSimPick(nodes, cfg, job, next, arm)
			nodes[i].queued = append(nodes[i].queued, job)
			next++
		}
		for _, node := range nodes {
			for len(node.live) < softPDSimCapacity && len(node.queued) > 0 {
				job := node.queued[0]
				node.queued = node.queued[1:]
				node.live = append(node.live, &softPDSimStream{job: job, prefill: job.prefill, first: -1})
			}
			prefill, decodes := node.signals()
			overlap := prefill >= int64(cfg.PrefillHeavyTokens)
			tokensPerMS := .50 / (1 + .24*float64(max(0, decodes-1)))
			kept := node.live[:0]
			for _, stream := range node.live {
				if stream.prefill > 0 {
					stream.prefill--
				} else {
					progress := tokensPerMS
					if overlap {
						progress *= .35
						stream.blockedWorkMillis += 1 - progress/tokensPerMS
					}
					stream.tokens += progress
					if stream.first == -1 && stream.tokens >= 1 {
						stream.first = now
					}
				}
				if stream.tokens < float64(stream.job.output) {
					kept = append(kept, stream)
					continue
				}
				finished++
				if stream.job.prompt < cfg.LongPromptTokens {
					out.short++
					out.tpot = append(out.tpot, float64(now-stream.first)/float64(stream.job.output-1))
					out.extra += stream.blockedWorkMillis
				}
			}
			clear(node.live[len(kept):])
			node.live = kept
		}
	}
	return out
}

func TestSoftPDTailSimulation(t *testing.T) {
	arms := []string{"direct", "weighted", "old_soft_pd", "soft_pd"}
	tails := make(map[string]float64)
	waits := make(map[string]float64)
	for _, arm := range arms {
		var total softPDSimResult
		for _, seed := range []int64{19, 57, 103, 127} {
			got := simulateSoftPD(softPDSimLoad(seed), arm)
			total.short += got.short
			total.tpot = append(total.tpot, got.tpot...)
			total.extra += got.extra
		}
		slices.Sort(total.tpot)
		p99 := int(math.Ceil(float64(len(total.tpot))*.99)) - 1
		tails[arm] = total.tpot[p99]
		waits[arm] = total.extra / float64(total.short)
		t.Logf("SOFT_PD_SIM %s short=%d extra_wait_mean_ms=%.4f tpot_p99_ms=%.4f", arm, total.short, waits[arm], tails[arm])
	}
	if 3*waits["soft_pd"] > 2*waits["weighted"] || tails["soft_pd"] > tails["direct"] || tails["soft_pd"] >= tails["old_soft_pd"] {
		t.Fatalf("Soft-PD gate: interference=%v P99=%v", waits, tails)
	}
}
