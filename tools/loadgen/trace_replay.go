package main

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"
)

// runTraceReplay 严格按轨迹的计划时刻回放请求，直到全部跑完。
//
// 与 runPhase 的差别见文件头注释。这里额外记录 DispatchLagMS：
// 请求的**实际开始时刻 − 计划时刻**。它把"这个面跟不上供给速率"
// 从一句猜测变成一条可复算的数据。
//
// 每条记录独立等待计划时刻，再取得并发额度；目标选择只由轨迹身份决定。
// 计划等待、并发等待及取消均保留审计行，不根据 goroutine 执行顺序分配目标。
func runTraceReplay(ctx context.Context, cfg Config, client *http.Client, recs []TraceRecord) []Sample {
	if cfg.TraceWorkerShards {
		return runShardedTraceReplay(ctx, cfg, client, recs)
	}
	limit := cfg.Concurrency
	if limit < 1 {
		limit = 1
	}
	if limit > len(recs) {
		limit = len(recs)
	}

	samples := make([]Sample, len(recs))
	queue := limit
	if cfg.TraceSendFor > 0 {
		queue = 1
	}
	jobs := make(chan int, queue)
	var wg sync.WaitGroup
	start := time.Now()
	dispatchCtx := ctx
	if cfg.Control != nil {
		ctx = cfg.Control.requests
		dispatchCtx = cfg.Control.dispatch
	}
	if cfg.TraceSendFor > 0 {
		var stopDispatch context.CancelFunc
		dispatchCtx, stopDispatch = context.WithTimeout(ctx, cfg.TraceSendFor)
		defer stopDispatch()
	}
	makeSpec := func(rec TraceRecord) reqSpec {
		return traceSpec(rec, start)
	}
	// Only HTTP workers and one pacing timer remain live, independent of trace
	// length. FIFO dispatch preserves scheduled times and records overload lag.
	for worker := 0; worker < limit; worker++ {
		wg.Go(func() {
			for index := range jobs {
				spec := makeSpec(recs[index])
				if cfg.Control != nil {
					at, granted := cfg.Control.grant(spec.TraceIndex)
					if !granted {
						samples[index] = controlNotDispatched(cfg, spec)
					} else {
						samples[index] = doRequestWith(ctx, client, cfg, spec)
						cfg.Control.terminal(&samples[index], at)
						if cfg.LifecycleSink.terminal(samples[index]) != nil {
							cfg.Control.controlFailure("lifecycle_write_failed")
						}
						cfg.ResponseEvidence.publish(samples[index])
						if cfg.ResponseEvidence.failure() != nil {
							cfg.Control.controlFailure("response_evidence_index_failed")
						}
					}
				} else if cfg.TraceSendFor > 0 && time.Since(start) >= cfg.TraceSendFor && ctx.Err() == nil {
					samples[index] = outsideSendWindowSample(cfg, spec)
				} else if ctx.Err() != nil {
					samples[index] = cancelledTraceSample(cfg, spec)
				} else {
					samples[index] = doRequestWith(ctx, client, cfg, spec)
				}
				cfg.LiveSink.write(samples[index])
			}
		})
	}
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	next := 0
dispatch:
	for next < len(recs) {
		due := start.Add(time.Duration(recs[next].AtMS) * time.Millisecond)
		if wait := time.Until(due); wait > 0 {
			timer.Reset(wait)
			select {
			case <-dispatchCtx.Done():
				break dispatch
			case <-timer.C:
			}
		}
		select {
		case <-dispatchCtx.Done():
			break dispatch
		case jobs <- next:
			next++
		}
	}
	close(jobs)
	for index := next; index < len(recs); index++ {
		if cfg.Control != nil {
			samples[index] = controlNotDispatched(cfg, makeSpec(recs[index]))
		} else if cfg.TraceSendFor > 0 && ctx.Err() == nil {
			samples[index] = outsideSendWindowSample(cfg, makeSpec(recs[index]))
		} else {
			samples[index] = cancelledTraceSample(cfg, makeSpec(recs[index]))
		}
		cfg.LiveSink.write(samples[index])
	}
	wg.Wait()
	if cfg.Control != nil {
		cfg.Control.finishReplay(samples)
	}

	// 按轨迹序号排序，使 CSV 能与轨迹文件逐行对照。
	sort.Slice(samples, func(a, b int) bool { return samples[a].TraceIndex < samples[b].TraceIndex })
	return samples
}

// traceSpec builds the frozen request identity for one trace record.
//
// The correctness markers travel with the record: they are the only source of
// "what this request should receive". start is the replay clock origin.
func traceSpec(rec TraceRecord, start time.Time) reqSpec {
	return reqSpec{
		Index:       rec.I,
		TraceIndex:  rec.I,
		Warmup:      rec.Warmup,
		Kind:        rec.Kind,
		System:      rec.System,
		Prompt:      rec.Prompt,
		MaxTokens:   rec.MaxTokens,
		LengthTier:  rec.LengthTier,
		Stream:      rec.Stream,
		ScheduledAt: start.Add(time.Duration(rec.AtMS) * time.Millisecond),
		DispatchLag: 0,
		Pick: promptPick{
			Prompt:           rec.Prompt,
			IntentID:         rec.IntentID,
			ExpectedL3Hit:    rec.ExpectedL3Hit,
			ExpectedAnswerID: rec.ExpectedAnswerID,
			RewriteKind:      rec.RewriteKind,
			Mutation:         rec.Mutation,
			ChangedSlots:     rec.ChangedSlots,
		},
	}
}

// runShardedTraceReplay is the frozen closed-loop scheduler.
//
// Record position p belongs to worker p % workers, so every worker's input
// sequence is a deterministic function of the trace and the concurrency level:
// worker w receives positions w, w+workers, w+2*workers, ... in that order.
// At most one request per worker is in flight, so the actual HTTP concurrency
// can never exceed the configured worker count. Dispatch stops at the send
// window; records not reached are kept as outside_send_window samples.
func runShardedTraceReplay(ctx context.Context, cfg Config, client *http.Client, recs []TraceRecord) []Sample {
	workers := cfg.Concurrency
	if workers < 1 {
		workers = 1
	}
	if workers > len(recs) {
		workers = len(recs)
	}
	samples := make([]Sample, len(recs))
	start := time.Now()
	requestCtx := ctx
	if cfg.Control != nil {
		requestCtx = cfg.Control.requests
	}
	window := cfg.TraceSendFor
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Go(func() {
			for position := worker; position < len(recs); position += workers {
				spec := traceSpec(recs[position], start)
				spec.WorkerIndex = worker + 1
				if time.Since(start) >= window {
					samples[position] = outsideSendWindowSample(cfg, spec)
					cfg.LiveSink.write(samples[position])
					continue
				}
				if cfg.Control != nil {
					at, granted := cfg.Control.grant(spec.TraceIndex)
					if !granted {
						samples[position] = controlNotDispatched(cfg, spec)
					} else {
						samples[position] = doRequestWith(requestCtx, client, cfg, spec)
						cfg.Control.terminal(&samples[position], at)
						if cfg.LifecycleSink.terminal(samples[position]) != nil {
							cfg.Control.controlFailure("lifecycle_write_failed")
						}
						cfg.ResponseEvidence.publish(samples[position])
						if cfg.ResponseEvidence.failure() != nil {
							cfg.Control.controlFailure("response_evidence_index_failed")
						}
					}
				} else if requestCtx.Err() != nil {
					samples[position] = cancelledTraceSample(cfg, spec)
				} else {
					samples[position] = doRequestWith(requestCtx, client, cfg, spec)
				}
				cfg.LiveSink.write(samples[position])
			}
		})
	}
	wg.Wait()
	if cfg.Control != nil {
		cfg.Control.finishReplay(samples)
	}
	sort.Slice(samples, func(a, b int) bool { return samples[a].TraceIndex < samples[b].TraceIndex })
	return samples
}

// RunTrace 回放一份固定轨迹并汇总。
//
// 与 Run 的差别：
//   - 不做"按 -duration 截断窗口"这件事，轨迹跑完为止；
//   - 因此 in_flight 只可能来自 -trace-timeout 兜底（请求真的挂死），
//     而不是窗口边界；
//   - offered rate 按轨迹的**计划跨度**计算，而不是按 -duration，
//     这样"这个面是否撑住了额定供给速率"才有明确基准。
func RunTrace(ctx context.Context, cfg Config, quiet bool) (*Result, error) {
	recs, err := readTrace(cfg.TracePath)
	if err != nil {
		return nil, err
	}

	// 计划跨度 = 第一条与最后一条**计量**记录的计划时刻之差。
	//
	// 为什么用计量段而不是整条轨迹：预热段也被排除在统计之外，
	// 若跨度里含预热，供给速率会被系统性低估。
	//
	// 为什么是 (n-1) 而不是 n 个间隔：第一条记录在 t=0，它前面没有间隔。
	// 40 条 0.5s 间隔的轨迹跨度为 19.5s，用 n/跨度 会算成 1.54 req/s
	// 而不是真实的 2.00 req/s，并让 rate_ok 假报警。
	planned := time.Duration(0)
	measured := 0
	firstAt, lastAt := int64(-1), int64(0)
	for _, r := range recs {
		if r.Warmup {
			continue
		}
		if firstAt < 0 {
			firstAt = r.AtMS
		}
		lastAt = r.AtMS
		measured++
	}
	if firstAt >= 0 && lastAt > firstAt {
		planned = time.Duration(lastAt-firstAt) * time.Millisecond
	}

	runCfg := cfg
	// 档位表随轨迹一起回放：命令行没重复写 -length-mix 时，从轨迹还原
	// （否则按档统计会静默变空表，见 lengthMixFromTrace 的说明）。
	if runCfg.LengthMix == nil {
		if mix := lengthMixFromTrace(recs); mix != nil {
			runCfg.LengthMix = mix
			runCfg.LengthMixSpec = mix.Spec
			if !quiet {
				fmt.Printf("轨迹自带输出长度档位：%d 档（上限 %s），按档统计已启用\n",
					len(mix.Tiers), lengthCeilingList(mix))
			}
		}
	}
	if planned > 0 {
		runCfg.Duration = planned
	}
	// 轨迹自带速率：从完整计划跨度反推平均间隔。
	//
	// 免得"忘了传 -rps"就让 rate_ok 与模式标签失真——轨迹本身就是供给计划，
	// 速率应当从计划里读出来，而不是再从命令行重复声明一次。
	if rate := plannedTraceRPS(recs); rate > 0 {
		runCfg.TargetRPS = rate
	}
	runCfg.TraceMode = true
	if runCfg.TraceTimeout <= 0 {
		runCfg.TraceTimeout = 30 * time.Minute
	}
	if err := prepareProtocol(&runCfg, recs); err != nil {
		return nil, err
	}

	timeout := cfg.TraceTimeout
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	if cfg.TraceSendFor > 0 {
		drain := cfg.Drain
		if drain <= 0 {
			drain = 30 * time.Second
		}
		window := cfg.TraceSendFor + drain
		if window < timeout {
			timeout = window
		}
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if cfg.Control != nil {
		watch := context.AfterFunc(rctx, func() { cfg.Control.stop("trace_timeout_or_parent_cancel") })
		defer watch()
	}

	if !quiet {
		fmt.Printf("回放轨迹 %s：%d 条（预热 %d + 计量 %d），计划跨度 %s\n",
			cfg.TracePath, len(recs), len(recs)-measured, measured, planned)
	}

	client := newProtocolHTTPClient(cfg)
	if err := warmTraceConnections(rctx, client, runCfg); err != nil {
		return nil, err
	}
	samples := runTraceReplay(rctx, runCfg, client, recs)

	// 统计窗口的终点取"全部跑完"的时刻：轨迹模式下没有人为截断，
	// 因此总吞吐（QPS）反映的是真实完工时间。
	res := summarize(runCfg, samples, time.Now())
	res.Control = cfg.Control
	res.TracePath = cfg.TracePath
	res.PlannedSpan = planned
	return res, nil
}
