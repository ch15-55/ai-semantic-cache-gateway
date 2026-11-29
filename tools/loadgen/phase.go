// 模块边界声明
// 职责 发压阶段、节拍与并发控制。
// 接口文档 docs/interfaces/tooling.md

package main

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Run 执行一次压测。
func Run(ctx context.Context, cfg Config, quiet bool) (*Result, error) {
	dataset := buildDataset(cfg)
	systemPrompts := buildSystemPrompts(cfg)

	if err := prepareProtocol(&cfg, nil); err != nil {
		return nil, err
	}
	client := newProtocolHTTPClient(cfg)

	// 预热：让连接池建立、实例信号收敛、缓存填充。
	// 预热数据全部丢弃。
	//
	// 两个 context 的分工（这是修复"窗口边界取消请求"的关键）：
	//
	//	dispatchCtx 只控制"还能不能派发新请求"，到点即结束；
	//	reqCtx      是请求自身的生命周期，比 dispatchCtx 多留 Drain 宽限，
	//	            使窗口结束时**在途请求自然跑完**。
	//
	// 曾经两者是同一个 context：窗口一到，所有在途请求被取消，
	// 网关侧看到的是客户端断开。若网关把它记成后端失败，
	// 每次窗口边界都会给后端投 5~10 票失败，足以熔断健康实例。
	if cfg.Warmup > 0 {
		if !quiet {
			fmt.Printf("预热 %s ...\n", cfg.Warmup)
		}
		warmDispatch, cancelWarm := context.WithTimeout(ctx, cfg.Warmup)
		warmReq, cancelWarmReq := context.WithTimeout(ctx, cfg.Warmup+cfg.Drain)
		runPhase(warmDispatch, warmReq, cfg, client, dataset, systemPrompts, true)
		cancelWarmReq()
		cancelWarm()
	}

	if !quiet {
		if cfg.TargetRPS > 0 {
			fmt.Printf("正式压测 %s【开环】总速率 %.1f req/s（%d workers 共同分摊，重复请求占比 %.0f%%）...\n",
				cfg.Duration, cfg.TargetRPS, cfg.Concurrency, cfg.RepeatRatio*100)
		} else {
			fmt.Printf("正式压测 %s【闭环】并发 %d（重复请求占比 %.0f%%）...\n",
				cfg.Duration, cfg.Concurrency, cfg.RepeatRatio*100)
		}
	}

	deadline := time.Now().Add(cfg.Duration)
	runDispatch, cancelRun := context.WithDeadline(ctx, deadline)
	// 请求 context 额外留出 Drain：窗口结束前发出的请求要能跑完，
	// 否则它们既丢失了有效样本，又会在网关侧制造一批假故障。
	runReq, cancelRunReq := context.WithDeadline(ctx, deadline.Add(cfg.Drain))
	defer cancelRunReq()

	samples := runPhase(runDispatch, runReq, cfg, client, dataset, systemPrompts, false)
	cancelRun()
	return summarize(cfg, samples, deadline), nil
}

// paceOpenLoop 的计时器只负责唤醒，累计名额按单调时钟的真实经过时间
// 计算。漏拍不丢额度；有界 credits 队列满时阻塞，派发窗口结束即停止。
func paceOpenLoop(ctx context.Context, credits chan<- struct{}, targetRPS float64) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	paceOpenLoopWithClock(ctx, credits, targetRPS, ticker.C, time.Now)
}

func paceOpenLoopWithClock(ctx context.Context, credits chan<- struct{}, targetRPS float64, ticks <-chan time.Time, now func() time.Time) {
	start := now()
	var issued int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			// 不使用 ticker 携带的时间戳：队列阻塞后该时间戳可能已过期。
			due := int64(now().Sub(start).Seconds() * targetRPS)
			for issued < due {
				if ctx.Err() != nil {
					return
				}
				select {
				case credits <- struct{}{}:
					issued++
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

// runPhase 执行一个阶段的并发请求。
//
// 两个 context 参数的分工：
//
//	dispatchCtx 决定"还能不能派发新请求"，到点即停止派发；
//	reqCtx      是每个请求自身的生命周期，通常比 dispatchCtx 多留一段
//	            宽限，使阶段结束时在途请求能自然跑完（drain）。
//
// 分成两个而不是共用一个：共用时窗口一到就会取消在途请求，
// 网关会把这种"客户端离开"误判成后端故障并投熔断票。
//
// 两种负载模式：
//
//	闭环（cfg.TargetRPS == 0）：每个 worker 一拿到响应就发下一个请求。
//	    实际速率由系统速度决定。适合测"最大吞吐能力"。
//
//	开环（cfg.TargetRPS > 0）：用一个统一节拍器按固定速率派发请求，
//	    每个 worker 发完一个请求后回到节拍器等待下一个节拍。
//	    实际速率由节拍器决定，与系统快慢无关。
//	    适合测"额定负载下的延迟"，也是对照实验应当采用的方式。
func runPhase(
	dispatchCtx context.Context,
	reqCtx context.Context,
	cfg Config,
	client *http.Client,
	dataset []string,
	systemPrompts []string,
	discard bool,
) []Sample {
	var (
		mu      sync.Mutex
		samples []Sample
		counter atomic.Int64
		wg      sync.WaitGroup
	)

	// 构造统一节拍器。
	//
	// 名额是全局的：所有 worker 从同一个 channel 取。1ms 唤醒后补齐
	// 真实经过时间内的计划名额，总速率不依赖计时器的实际唤醒次数。
	//
	// 曾经写成"每个 worker 一个 ticker"的等价形式（共享 channel 但按
	// per-worker 速率计算周期），结果是所有 worker 抢同一个 channel，
	// 每个节拍只有一个 worker 拿到 → 实际速率只有设定的 1/N。
	//
	// 抖动把同一毫秒放行的那一批摊开。真实流量不是同时起步的。
	var pace <-chan struct{}
	var jitterMax time.Duration
	if cfg.TargetRPS > 0 {
		interval := time.Duration(float64(time.Second) / cfg.TargetRPS)
		if interval < time.Microsecond {
			interval = time.Microsecond
		}
		credits := make(chan struct{}, cfg.Concurrency)
		pace = credits
		go paceOpenLoop(dispatchCtx, credits, cfg.TargetRPS)

		// 抖动幅度至少 20ms。5000 req/s 时一个节拍只有 0.2ms，
		// 赶拍放行的一批请求会在同一毫秒撞上每实例并发上限。
		// 抖动在计时开始之前，不进入 TTFT。
		if !cfg.DisableJitter {
			jitterMax = interval
			if jitterMax < 20*time.Millisecond {
				jitterMax = 20 * time.Millisecond
			}
		}
	}

	// 每个 worker 用独立随机源：共享一个 rand 会有锁竞争，
	// 而锁竞争会污染延迟测量——测出来的可能是压测工具自己的开销。
	for w := 0; w < cfg.Concurrency; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(time.Now().UnixNano() + int64(worker)*7919))
			local := make([]Sample, 0, 256)

			for {
				if dispatchCtx.Err() != nil {
					break
				}

				// 开环模式：等待下一个节拍，再加一点抖动。
				//
				// 抖动的作用是把"同时释放 N 个请求"摊开成随机分布，
				// 与真实流量一致。不加抖动时 ticker 会把所有 worker 同步，
				// 形成周期性突发——那是压测工具的人为产物，不是真实形态。
				//
				// 高速率下抖动有 20ms 下限，期望约 10ms，用来拆开赶拍形成的突发。
				// 它发生在请求计时之前，不计入 TTFT。
				if pace != nil {
					select {
					case <-dispatchCtx.Done():
						break
					case <-pace:
					}
					if dispatchCtx.Err() != nil {
						break
					}
					if jitterMax > 0 {
						select {
						case <-dispatchCtx.Done():
							break
						case <-time.After(time.Duration(rnd.Int63n(int64(jitterMax)))):
						}
						if dispatchCtx.Err() != nil {
							break
						}
					}
				}
				idx := int(counter.Add(1))
				pick := pickPrompt(cfg, dataset, rnd)

				// 每个请求独立挑一个前缀。
				//
				// 前缀分布是"前缀亲和"有没有可优化对象的前提：
				// 多个前缀时，请求随机落点会让每个前缀分散到多个实例，
				// 亲和的价值才体现得出来。单前缀时所有实例都记住了它，
				// 亲和的效果恒为零——那样的实验无法证明任何结论。
				sysPrompt := ""
				if len(systemPrompts) > 0 {
					sysPrompt = systemPrompts[rnd.Intn(len(systemPrompts))]
				}

				// 请求用 reqCtx：它与派发窗口解耦，
				// 因此在窗口结束时仍能跑完，而不是被取消。
				// 取消会在网关侧被记成一次后端故障（见 Config.Drain）。
				//
				// 长度档位按**全局序号**挑（不是按 worker 本地随机数）：
				// 混合长度必须与"哪个 worker 发"无关，否则同一批参数在两台机器上
				// 得到的档位构成会不同，按档统计的分母就不再可比。
				tierName, maxTok := cfg.requestLength(idx)
				s := doRequest(reqCtx, client, cfg, sysPrompt, pick, pick.Kind, idx, tierName, maxTok, discard)
				s.Warmup = discard
				cfg.LiveSink.write(s)
				local = append(local, s)
			}

			if discard {
				return
			}
			mu.Lock()
			samples = append(samples, local...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()

	return samples
}
