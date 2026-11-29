package main

import (
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"time"
)

const pdReferenceTokens = 4096
const pdDefaultMaxMultiple = 3

// pdInterference models a node-local, bounded bandwidth penalty per decode step.
type pdInterference struct {
	slope, maxMultiple float64
	pendingPrefill     atomic.Int64
}

func (p *pdInterference) configure(slope, maxMultiple float64) error {
	if !(slope >= 0) || math.IsInf(slope, 0) {
		return fmt.Errorf("pd-interference-slope must be finite and nonnegative")
	}
	if maxMultiple == 0 {
		maxMultiple = pdDefaultMaxMultiple
	}
	if !(maxMultiple >= 1) || math.IsInf(maxMultiple, 0) {
		return fmt.Errorf("pd-interference-max-multiple must be zero or finite and at least 1")
	}
	p.slope, p.maxMultiple = slope, maxMultiple
	return nil
}

func (p *pdInterference) enabled() bool { return p.slope > 0 }

func (p *pdInterference) prefill(ctx context.Context, delay time.Duration, tokens int, workFraction float64) bool {
	if !p.enabled() {
		time.Sleep(delay)
		return true
	}
	work := int64(math.Ceil(float64(tokens) * workFraction))
	p.pendingPrefill.Add(work)
	defer p.pendingPrefill.Add(-work)
	return waitPDStep(ctx, delay)
}

func (p *pdInterference) stepDelay(base time.Duration) time.Duration {
	if !p.enabled() || base <= 0 {
		return base
	}
	tokens := p.pendingPrefill.Load()
	if tokens == 0 {
		return base
	}
	multiple := min(p.maxMultiple, 1+p.slope*(float64(tokens)/pdReferenceTokens))
	delay := float64(base) * multiple
	if delay >= float64(math.MaxInt64) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(delay)
}

func (p *pdInterference) decodeStep(ctx context.Context, base time.Duration, stage *requestStageLog) bool {
	delay := p.stepDelay(base)
	if delay <= 0 {
		return !p.enabled() || ctx.Err() == nil
	}
	start := time.Now()
	if p.enabled() {
		if !waitPDStep(ctx, delay) {
			return false
		}
		if extra := delay - base; extra > 0 {
			stage.PDInterferenceSteps++
			stage.PDInterferenceExtraMS += float64(extra) / float64(time.Millisecond)
		}
	} else {
		time.Sleep(delay)
	}
	stage.DecodeSleepSumMS += elapsedMS(start)
	return true
}

func (p *pdInterference) measureTPOT(stage *requestStageLog) {
	if p.enabled() && stage.OutputWorkUnits > 0 {
		stage.DecodeWallTPOTMS = stage.DecodeWallMS / float64(stage.OutputWorkUnits)
	}
}

func waitPDStep(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}
