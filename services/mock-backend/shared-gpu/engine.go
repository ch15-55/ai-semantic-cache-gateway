package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Clock interface {
	Now() time.Time
	Wait(context.Context, time.Duration) error
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
func (realClock) Wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type Event struct{ Unit int }

type Request struct {
	ID                                                       string
	Events                                                   chan Event
	replica                                                  *replicaState
	prompt, output, generated                                int
	prefillTarget, prefillDone, allocated                    int
	active, terminal                                         bool
	err                                                      error
	submitted, firstToken, finished                          time.Time
	admitted, prefillStarted, prefillFinished, decodeStarted time.Time
}

type replicaState struct {
	profile                                            ReplicaProfile
	pending, active                                    []*Request
	usedCache                                          int64
	completed, failed, cancelled, preempted, generated int64
}

type busyInterval struct{ begin, end time.Time }
type gpuState struct {
	profile     GPUProfile
	replicas    []*replicaState
	next        int
	wake        chan struct{}
	busy        []busyInterval
	working     bool
	workStarted time.Time
}

type Cluster struct {
	mu          sync.Mutex
	profile     *Profile
	clock       Clock
	replicas    map[string]*replicaState
	gpus        map[string]*gpuState
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	started     bool
	closed      bool
	logCh       chan map[string]any
	logWG       sync.WaitGroup
	closeOnce   sync.Once
	droppedLogs int64
}

func newCluster(p *Profile, clock Clock, allowEstimated, testOnly bool) (*Cluster, error) {
	plan, err := p.plan(allowEstimated, testOnly)
	if err != nil {
		return nil, err
	}
	if !plan.ServeReady {
		return nil, fmt.Errorf("profile cannot serve: %s", strings.Join(plan.Missing, "; "))
	}
	if clock == nil {
		clock = realClock{}
	}
	c := &Cluster{profile: p, clock: clock, replicas: map[string]*replicaState{}, gpus: map[string]*gpuState{}, logCh: make(chan map[string]any, 4096)}
	c.logWG.Add(1)
	go func() {
		defer c.logWG.Done()
		for record := range c.logCh {
			if data, err := json.Marshal(record); err == nil {
				log.Print(string(data))
			}
		}
	}()
	for _, p := range p.GPUs {
		c.gpus[p.ID] = &gpuState{profile: p, wake: make(chan struct{}, 1)}
	}
	for _, p := range p.Replicas {
		r := &replicaState{profile: p}
		c.replicas[p.ID] = r
		c.gpus[p.GPUID].replicas = append(c.gpus[p.GPUID].replicas, r)
	}
	return c, nil
}

func (c *Cluster) Start(ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started || c.closed {
		return
	}
	c.ctx, c.cancel = context.WithCancel(ctx)
	c.started = true
	for _, gpu := range c.gpus {
		c.wg.Add(1)
		go c.runGPU(gpu)
	}
}

func (c *Cluster) Close() {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		if c.cancel != nil {
			c.cancel()
		}
		for _, replica := range c.replicas {
			all := append(append([]*Request{}, replica.pending...), replica.active...)
			for _, request := range all {
				c.finishLocked(request, context.Canceled)
			}
		}
		c.mu.Unlock()
		c.wg.Wait()
		close(c.logCh)
		c.logWG.Wait()
	})
}

func (c *Cluster) Submit(replicaID, id string, inputUnits, outputUnits int) (*Request, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.replicas[replicaID]
	if r == nil {
		return nil, fmt.Errorf("unknown replica")
	}
	if c.closed || (c.ctx != nil && c.ctx.Err() != nil) {
		return nil, fmt.Errorf("cluster stopped")
	}
	if inputUnits <= 0 || outputUnits <= 0 || inputUnits > r.profile.MaxContextUnits || outputUnits > r.profile.MaxContextUnits-inputUnits {
		return nil, fmt.Errorf("positive input/output units must fit max_context_units=%d", r.profile.MaxContextUnits)
	}
	request := &Request{ID: id, Events: make(chan Event, 128), replica: r, prompt: inputUnits, output: outputUnits,
		prefillTarget: inputUnits, submitted: c.clock.Now()}
	r.pending = append(r.pending, request)
	c.wakeLocked(r.profile.GPUID)
	return request, nil
}

func (c *Cluster) wakeLocked(gpuID string) {
	select {
	case c.gpus[gpuID].wake <- struct{}{}:
	default:
	}
}

func (c *Cluster) Cancel(request *Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if request != nil && !request.terminal {
		c.finishLocked(request, context.Canceled)
		c.wakeLocked(request.replica.profile.GPUID)
	}
}

func (c *Cluster) Result(request *Request) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return request.generated, request.err
}

func without(requests []*Request, request *Request) []*Request {
	for i, r := range requests {
		if r == request {
			copy(requests[i:], requests[i+1:])
			requests[len(requests)-1] = nil
			return requests[:len(requests)-1]
		}
	}
	return requests
}

func (c *Cluster) finishLocked(request *Request, err error) {
	if request.terminal {
		return
	}
	r := request.replica
	if request.active {
		r.usedCache -= r.profile.RecurrentBytesPerSequence + int64(request.allocated)*r.profile.KVBytesPerToken
	}
	r.active = without(r.active, request)
	r.pending = without(r.pending, request)
	request.active = false
	request.allocated = 0
	request.terminal = true
	request.err = err
	request.finished = c.clock.Now()
	if err == nil {
		r.completed++
	} else if errors.Is(err, context.Canceled) {
		r.cancelled++
	} else {
		r.failed++
	}
	close(request.Events)
	stage := map[string]any{"event": "mock_request_stages", "request_id": request.ID, "backend_id": r.profile.ID,
		"gpu_id": r.profile.GPUID, "status": "completed", "timing_basis": "scheduler_event_wall",
		"calibration_status": c.profile.CalibrationStatus, "output_work_units": request.generated, "output_unit": "mock_output_work_unit",
		"queue_wall_ms": betweenMS(request.submitted, request.admitted), "prefill_wall_ms": betweenMS(request.prefillStarted, request.prefillFinished),
		"first_content_elapsed_ms": betweenMS(request.submitted, request.firstToken), "decode_wall_ms": betweenMS(request.decodeStarted, request.finished)}
	if err != nil {
		stage["status"] = "cancelled_or_incomplete"
	}
	select {
	case c.logCh <- stage:
	default:
		c.droppedLogs++
	}
}

func betweenMS(begin, end time.Time) float64 {
	if begin.IsZero() || end.IsZero() {
		return -1
	}
	return float64(end.Sub(begin)) / float64(time.Millisecond)
}

func (c *Cluster) admitLocked(r *replicaState) {
	for len(r.pending) > 0 && len(r.active) < r.profile.MaxSequences {
		request := r.pending[0]
		// Require state plus at least one KV unit before admission. Context then
		// grows per prefill chunk/decode step, never by a fixed request proxy.
		needed := r.profile.RecurrentBytesPerSequence + r.profile.KVBytesPerToken
		if needed > r.profile.CacheBytes-r.usedCache {
			return
		}
		r.pending = r.pending[1:]
		request.active = true
		if request.admitted.IsZero() {
			request.admitted = c.clock.Now()
		}
		r.usedCache += r.profile.RecurrentBytesPerSequence
		r.active = append(r.active, request)
	}
}

type prefillWork struct {
	request *Request
	units   int
}
type action struct {
	replica  *replicaState
	prefill  []prefillWork
	decode   []*Request
	duration time.Duration
}

func reserve(r *replicaState, request *Request, units int) bool {
	bytes := int64(units) * r.profile.KVBytesPerToken
	if bytes > r.profile.CacheBytes-r.usedCache {
		return false
	}
	r.usedCache += bytes
	request.allocated += units
	return true
}

func (c *Cluster) preemptLocked(r *replicaState) bool {
	if len(r.active) < 2 {
		return false
	}
	// Recompute one large context, retaining already emitted units. No output
	// is repeated. This policy is explicit simulator behavior, not vLLM parity.
	victim := r.active[len(r.active)-1]
	for _, candidate := range r.active {
		if candidate.allocated > victim.allocated {
			victim = candidate
		}
	}
	r.usedCache -= r.profile.RecurrentBytesPerSequence + int64(victim.allocated)*r.profile.KVBytesPerToken
	r.active = without(r.active, victim)
	victim.active = false
	victim.allocated = 0
	victim.prefillDone = 0
	victim.prefillTarget = victim.prompt + victim.generated
	r.pending = append(r.pending, victim)
	r.preempted++
	return true
}

func (c *Cluster) buildActionLocked(r *replicaState) (*action, error) {
	c.admitLocked(r)
	for attempts := 0; attempts <= r.profile.MaxSequences; attempts++ {
		a := &action{replica: r}
		var contextUnits int64
		for _, request := range r.active {
			if request.prefillDone != request.prefillTarget {
				continue
			}
			if reserve(r, request, 1) {
				a.decode = append(a.decode, request)
				contextUnits += int64(request.allocated)
				if request.decodeStarted.IsZero() {
					request.decodeStarted = c.clock.Now()
				}
			}
		}
		budget := r.profile.MaxBatchedPrefillUnits
		for _, request := range r.active {
			remaining := request.prefillTarget - request.prefillDone
			if remaining <= 0 || budget <= 0 {
				continue
			}
			units := min(remaining, r.profile.PrefillChunkUnits, budget)
			available := (r.profile.CacheBytes - r.usedCache) / r.profile.KVBytesPerToken
			if available < int64(units) {
				units = int(available)
			}
			if units <= 0 {
				continue
			}
			if reserve(r, request, units) {
				a.prefill = append(a.prefill, prefillWork{request, units})
				budget -= units
				contextUnits += int64(request.allocated)
				if request.prefillStarted.IsZero() {
					request.prefillStarted = c.clock.Now()
				}
				// Timing profiles charge recurrent-state traffic for one prefill
				// sequence per iteration, including a short final chunk.
				break
			}
		}
		prefill := r.profile.MaxBatchedPrefillUnits - budget
		if prefill > 0 || len(a.decode) > 0 {
			duration, err := c.profile.timing(r.profile.GPUID, prefill, len(a.decode), contextUnits)
			if err != nil {
				// Fail the affected engine rather than silently extrapolate timings.
				all := append([]*Request{}, r.active...)
				for _, request := range all {
					c.finishLocked(request, err)
				}
				return nil, err
			}
			a.duration = time.Duration(duration)
			return a, nil
		}
		if !c.preemptLocked(r) {
			if len(r.active) > 0 {
				request := r.active[0]
				c.finishLocked(request, fmt.Errorf("cache cannot advance current context"))
			}
			return nil, nil
		}
	}
	return nil, nil
}

func (c *Cluster) planGPULocked(gpu *gpuState) (*action, error) {
	for offset := 0; offset < len(gpu.replicas); offset++ {
		index := (gpu.next + offset) % len(gpu.replicas)
		r := gpu.replicas[index]
		a, err := c.buildActionLocked(r)
		if err != nil {
			return nil, err
		}
		if a != nil {
			gpu.next = (index + 1) % len(gpu.replicas)
			return a, nil
		}
	}
	return nil, nil
}

func (c *Cluster) commitLocked(a *action) {
	for _, work := range a.prefill {
		if !work.request.terminal {
			work.request.prefillDone += work.units
			if work.request.prefillDone == work.request.prefillTarget && work.request.prefillFinished.IsZero() {
				work.request.prefillFinished = c.clock.Now()
			}
		}
	}
	for _, request := range a.decode {
		if request.terminal {
			continue
		}
		request.generated++
		a.replica.generated++
		if request.firstToken.IsZero() {
			request.firstToken = c.clock.Now()
		}
		select {
		case request.Events <- Event{request.generated}:
			if request.generated == request.output {
				c.finishLocked(request, nil)
			}
		default:
			c.finishLocked(request, fmt.Errorf("response consumer did not keep up"))
		}
	}
}

func (c *Cluster) runGPU(gpu *gpuState) {
	defer c.wg.Done()
	for {
		c.mu.Lock()
		if c.ctx.Err() != nil {
			c.mu.Unlock()
			return
		}
		a, _ := c.planGPULocked(gpu)
		if a == nil {
			c.mu.Unlock()
			select {
			case <-c.ctx.Done():
				return
			case <-gpu.wake:
				continue
			}
		}
		start := c.clock.Now()
		gpu.working = true
		gpu.workStarted = start
		c.mu.Unlock()
		err := c.clock.Wait(c.ctx, a.duration)
		c.mu.Lock()
		end := c.clock.Now()
		gpu.working = false
		gpu.busy = append(gpu.busy, busyInterval{start, end})
		cutoff := end.Add(-time.Second)
		first := 0
		for first < len(gpu.busy) && gpu.busy[first].end.Before(cutoff) {
			first++
		}
		gpu.busy = append(gpu.busy[:0], gpu.busy[first:]...)
		if err == nil {
			c.commitLocked(a)
		}
		c.mu.Unlock()
		if err != nil {
			return
		}
	}
}

func (c *Cluster) busyRatioLocked(gpu *gpuState) float64 {
	now := c.clock.Now()
	left := now.Add(-time.Second)
	var busy time.Duration
	for _, interval := range gpu.busy {
		begin, end := interval.begin, interval.end
		if begin.Before(left) {
			begin = left
		}
		if end.After(now) {
			end = now
		}
		if end.After(begin) {
			busy += end.Sub(begin)
		}
	}
	if gpu.working {
		begin := gpu.workStarted
		if begin.Before(left) {
			begin = left
		}
		if now.After(begin) {
			busy += now.Sub(begin)
		}
	}
	return math.Min(1, math.Max(0, float64(busy)/float64(time.Second)))
}

func (c *Cluster) Snapshot(replicaID string) map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.replicas[replicaID]
	if r == nil {
		return map[string]any{"error": "unknown replica"}
	}
	var contextUnits, remaining int64
	for _, request := range r.active {
		contextUnits += int64(request.allocated)
		remaining += int64(request.output - request.generated)
	}
	return map[string]any{"replica_id": r.profile.ID, "node_id": r.profile.ID, "gpu_id": r.profile.GPUID, "model": c.profile.Model.ID,
		"calibration_status": c.profile.CalibrationStatus, "scheduler_model": "round-robin serialized replica kernels",
		"running": len(r.active), "waiting": len(r.pending), "inflight": len(r.active) + len(r.pending),
		"completed": r.completed, "failed": r.failed, "cancelled": r.cancelled, "rejected": int64(0), "preemptions": r.preempted, "dropped_stage_logs": c.droppedLogs,
		"generated_work_units": r.generated, "context_units": contextUnits, "pending_output_units": remaining,
		"cache_used_bytes": r.usedCache, "cache_budget_bytes": r.profile.CacheBytes,
		"kv_used_bytes": contextUnits * r.profile.KVBytesPerToken, "recurrent_used_bytes": int64(len(r.active)) * r.profile.RecurrentBytesPerSequence,
		"gpu_busy_ratio_last_second": c.busyRatioLocked(c.gpus[r.profile.GPUID]), "profile": r.profile}
}

func (c *Cluster) Metrics(replicaID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.replicas[replicaID]
	if r == nil {
		return ""
	}
	label := "{model_name=" + strconv.Quote(c.profile.Model.ID) + "}"
	cacheRatio := float64(r.usedCache) / float64(r.profile.CacheBytes)
	var remaining int
	for _, request := range r.active {
		remaining += request.output - request.generated
	}
	busy := c.busyRatioLocked(c.gpus[r.profile.GPUID])
	return fmt.Sprintf("vllm:num_requests_running%s %d\nvllm:num_requests_waiting%s %d\nvllm:gpu_cache_usage_perc%s %.9f\nvllm:kv_cache_usage_perc%s %.9f\nvllm:num_decoding_tokens%s %d\nmock_shared_gpu_busy_ratio{gpu_id=%s} %.9f\nmock_calibration_info{status=%s} 1\n",
		label, len(r.active), label, len(r.pending), label, busy, label, cacheRatio, label, remaining, strconv.Quote(r.profile.GPUID), busy, strconv.Quote(c.profile.CalibrationStatus))
}
