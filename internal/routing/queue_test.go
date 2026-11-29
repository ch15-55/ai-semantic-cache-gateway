package routing

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"testing"
	"time"
)

// ---- 测试辅助 ----

// queueCfg 返回一份启用了排队的配置。
func queueCfg(mutate func(*QueueConfig)) QueueConfig {
	qc := DefaultQueueConfig()
	qc.Enabled = true
	if mutate != nil {
		mutate(&qc)
	}
	return qc
}

// newBareQueue 构造一个**不起调度循环**的队列，用于精确控制入队顺序。
//
// 测试放行顺序时必须绕开 loop：它会立刻放行第一个等待者，
// 手工构造的"长请求先入队、短请求后入队"这类场景根本摆不出来。
func newBareQueue(cfg QueueConfig) *Queue {
	cfg = normalizeQueueConfig(cfg)
	return &Queue{
		cfg:  cfg,
		stop: make(chan struct{}),
		wake: make(chan struct{}, 1),
	}
}

// enqueue 把一个等待者放进指定队列，返回它的 channel。
func enqueue(q *Queue, lane QueryLane) chan error {
	w := &queueWaiter{lane: lane, ch: make(chan error, 1), enqueuedAt: time.Now()}
	if lane == LaneLong {
		q.long = append(q.long, w)
		return w.ch
	}
	q.short = append(q.short, w)
	return w.ch
}

// drainGrantOrder 依次放行直到队列为空，返回放行顺序（按档位）。
func drainGrantOrder(q *Queue) []QueryLane {
	var order []QueryLane
	for q.grantOne() {
		if q.lastGranted == LaneLong {
			order = append(order, LaneLong)
		} else {
			order = append(order, LaneShort)
		}
	}
	return order
}

// waitUntil 轮询等待条件成立，用于等待后台 goroutine 完成入队。
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("等待超时: %s", what)
}

// ------------------------------------------------------------------
// 一、默认值与配置兜底
// ------------------------------------------------------------------

// TestQueueDefaultsDisabled 锁定默认值与各参数。
//
// 默认关闭是"关闭时路由行为与改动前逐位一致"的配置层证据。
func TestQueueDefaultsDisabled(t *testing.T) {
	qc := DefaultQueueConfig()
	if qc.Enabled {
		t.Error("网关排队默认必须关闭：开启它会改变过载时的请求路径")
	}
	if qc.ShortCapacity != 256 || qc.LongCapacity != 64 {
		t.Errorf("默认队列容量必须是 256 / 64，实际 %d / %d", qc.ShortCapacity, qc.LongCapacity)
	}
	if qc.LongReservedShare != 0.2 {
		t.Errorf("默认长请求保留份额必须是 0.2，实际 %v", qc.LongReservedShare)
	}
	if qc.MaxWaitMS != 2000 {
		t.Errorf("默认等待上限必须是 2000ms，实际 %d", qc.MaxWaitMS)
	}
	if qc.TokenRatePerInstance != 0 {
		t.Errorf("默认不限制 Token 速率（0），实际 %v", qc.TokenRatePerInstance)
	}
}

// TestQueueNormalizeDefaults 验证 0 值被默认值接管、越界值被收敛。
func TestQueueNormalizeDefaults(t *testing.T) {
	got := normalizeQueueConfig(QueueConfig{Enabled: true})
	if got.ShortCapacity != 256 || got.LongCapacity != 64 ||
		got.LongReservedShare != 0.2 || got.MaxWaitMS != 2000 || got.RetryIntervalMS != 50 {
		t.Fatalf("0 值必须被默认值接管，实际 %+v", got)
	}
	// 份额配成 1 会让长请求完全独占放行（与"短请求优先"相反），必须收敛。
	if v := normalizeQueueConfig(QueueConfig{LongReservedShare: 1}).LongReservedShare; v != 0.2 {
		t.Fatalf("份额 >= 1 必须被收敛到默认值，实际 %v", v)
	}
	// 突发额度未配置时按 rate × 1s 推导。
	if v := normalizeQueueConfig(QueueConfig{TokenRatePerInstance: 500}).TokenBurstPerInstance; v != 500 {
		t.Fatalf("突发额度应按 rate×1s 推导为 500，实际 %d", v)
	}
}

// TestQueueDisabledWait 验证未启用时 Wait 明确报"未启用"。
func TestQueueDisabledWait(t *testing.T) {
	var q *Queue
	if err := q.Wait(context.Background(), OutputClassShort); !errors.Is(err, ErrQueueDisabled) {
		t.Fatalf("nil 队列必须返回 ErrQueueDisabled，实际 %v", err)
	}
	off := NewQueue(QueueConfig{})
	defer off.Close()
	if off.Enabled() {
		t.Fatal("未启用时 Enabled() 必须为 false")
	}
	if err := off.Wait(context.Background(), OutputClassShort); !errors.Is(err, ErrQueueDisabled) {
		t.Fatalf("未启用时必须返回 ErrQueueDisabled，实际 %v", err)
	}
}

// TestQueueLaneOfOutputClass 锁定档位到队列的映射。
//
// 边界必须与 output_pools 的档位口径同源：short/medium 是短队列，
// long/xlong 是长队列。档位分类是纯函数，与分池开关无关。
func TestQueueLaneOfOutputClass(t *testing.T) {
	cases := map[OutputClass]QueryLane{
		OutputClassShort:  LaneShort,
		OutputClassMedium: LaneShort,
		OutputClassLong:   LaneLong,
		OutputClassXLong:  LaneLong,
	}
	for class, want := range cases {
		if got := LaneOf(class); got != want {
			t.Errorf("LaneOf(%s) = %s，期望 %s", class, got, want)
		}
	}
	// M11 从 Decision.OutputClass（字符串）取回枚举的路径也必须一致。
	for _, name := range OutputClassNames {
		class, ok := ParseOutputClass(name)
		if !ok {
			t.Fatalf("ParseOutputClass(%q) 必须成功", name)
		}
		if class.String() != name {
			t.Errorf("ParseOutputClass(%q) 往返得到 %q", name, class.String())
		}
	}
	if _, ok := ParseOutputClass("nonsense"); ok {
		t.Error("未识别的档位名必须返回 ok=false")
	}
	if v := queueCfg(nil); v.RetryIntervalMS != DefaultQueueRetryIntervalMS {
		t.Errorf("默认放行间隔应为 %d，实际 %d", DefaultQueueRetryIntervalMS, v.RetryIntervalMS)
	}
}

// ------------------------------------------------------------------
// 二、放行顺序：短优先 + 长请求保留最低份额
// ------------------------------------------------------------------

// TestQueueShortFirstWithLongReservedShare 是第 6 项「短请求可优先，
// 但给长请求保留最低份额」这条要求的直接断言。
//
// 份额 0.2 表示"每 5 次放行至少留 1 次给长请求"。构造 1 个长请求与
// 5 个短请求同时等待，放行序列必须是 **4 短 → 1 长 → 1 短**：
// 既证明了短优先（长请求不是第一个被放行），又证明了保留份额真的存在
// （长请求没有排到最后）。
func TestQueueShortFirstWithLongReservedShare(t *testing.T) {
	q := newBareQueue(queueCfg(func(qc *QueueConfig) {
		qc.LongReservedShare = 0.2
		qc.ShortCapacity = 64
		qc.LongCapacity = 64
	}))
	defer q.Close()

	enqueue(q, LaneLong) // 长请求**先**入队
	for i := 0; i < 5; i++ {
		enqueue(q, LaneShort)
	}

	order := drainGrantOrder(q)
	want := []QueryLane{LaneShort, LaneShort, LaneShort, LaneShort, LaneLong, LaneShort}
	if len(order) != len(want) {
		t.Fatalf("放行次数应为 %d，实际 %d（%v）", len(want), len(order), order)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("放行顺序错：\n实际 %v\n期望 %v", order, want)
		}
	}
}

// TestQueueLongGetsShareEvenUnderShortFlood 验证份额是**长期**成立的：
// 长请求排在大量短请求之后仍然能定期被放行，不会被饿死。
func TestQueueLongGetsShareEvenUnderShortFlood(t *testing.T) {
	q := newBareQueue(queueCfg(func(qc *QueueConfig) {
		qc.LongReservedShare = 0.25 // 每 4 次留 1 次
		qc.ShortCapacity = 64
		qc.LongCapacity = 64
	}))
	defer q.Close()

	for i := 0; i < 8; i++ {
		enqueue(q, LaneLong)
	}
	for i := 0; i < 24; i++ {
		enqueue(q, LaneShort)
	}
	order := drainGrantOrder(q)

	// 前 8 次放行里长请求必须出现；否则"保留份额"名存实亡。
	longInFirst8 := 0
	for i := 0; i < 8 && i < len(order); i++ {
		if order[i] == LaneLong {
			longInFirst8++
		}
	}
	if longInFirst8 == 0 {
		t.Fatalf("长请求在 24 个短请求的洪峰下也必须被放行，实际前 8 次全是短请求：%v", order[:8])
	}

	total, long := len(order), 0
	for _, l := range order {
		if l == LaneLong {
			long++
		}
	}
	if long != 8 {
		t.Fatalf("8 个长请求应全部被放行，实际 %d", long)
	}
	// 份额的意义是"最低保障"：长请求占比不得明显低于配置份额。
	if got := float64(long) / float64(total); got < 0.2 {
		t.Fatalf("长请求放行占比 %.2f 明显低于配置份额 0.25", got)
	}
}

// TestQueueShortDrainedFirstWhenLongIdle 验证长队列为空时短请求不受份额限制。
func TestQueueShortDrainedFirstWhenLongIdle(t *testing.T) {
	q := newBareQueue(queueCfg(func(qc *QueueConfig) { qc.LongReservedShare = 0.5 }))
	defer q.Close()
	for i := 0; i < 6; i++ {
		enqueue(q, LaneShort)
	}
	order := drainGrantOrder(q)
	if len(order) != 6 {
		t.Fatalf("长队列为空时短请求应全部被放行，实际 %d 次", len(order))
	}
	for _, l := range order {
		if l != LaneShort {
			t.Fatalf("长队列为空时不得放行长请求，实际 %v", order)
		}
	}
}

// ------------------------------------------------------------------
// 三、容量、等待上限与关闭
// ------------------------------------------------------------------

// TestQueueFullReturnsErrQueueFull 验证等待队列装满后**立刻**拒绝。
//
// 这是 429 的判定点：请求连排队的位置都没有，客户端退避后重试即可恢复。
//
// 用不启动调度循环的队列（newBareQueue）来构造满队列：真实 loop 会立刻
// 放行第一个等待者，队列永远回不到"满"的状态，那样根本测不出容量上限。
// 容量检查发生在**入队时**，与是否已被放行无关，因此这样测的是同一段逻辑。
func TestQueueFullReturnsErrQueueFull(t *testing.T) {
	q := newBareQueue(queueCfg(func(qc *QueueConfig) {
		qc.ShortCapacity = 1
		qc.LongCapacity = 1
		qc.MaxWaitMS = 50
	}))
	defer q.Close()

	enqueue(q, LaneShort) // 占满短队列
	if err := q.Wait(context.Background(), OutputClassShort); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("短队列满时必须返回 ErrQueueFull，实际 %v", err)
	}
	if got := q.Stats().RejectedFull; got != 1 {
		t.Fatalf("满队列拒绝次数应为 1，实际 %d", got)
	}

	// 长队列是**独立**容量：短队列满不影响长请求排队。
	enqueue(q, LaneLong)
	if err := q.Wait(context.Background(), OutputClassXLong); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("长队列满时必须返回 ErrQueueFull，实际 %v", err)
	}
}

// TestQueueWaitRespectsContextDeadline 验证等待上限由调用方的 context 控制，
// 超时后等待者被摘出队列（不会继续占着等待位）。
func TestQueueWaitRespectsContextDeadline(t *testing.T) {
	q := newBareQueue(queueCfg(func(qc *QueueConfig) { qc.ShortCapacity = 4 }))
	defer q.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := q.Wait(ctx, OutputClassShort)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("超时必须返回 DeadlineExceeded，实际 %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("超时应立即返回，实际耗时 %v", elapsed)
	}
	if got := q.Depth(LaneShort); got != 0 {
		t.Fatalf("超时后等待者必须被摘出队列，实际深度 %d", got)
	}
	if got := q.Stats().Canceled; got != 1 {
		t.Fatalf("取消计数应为 1，实际 %d", got)
	}
}

// TestQueueCloseWakesWaiters 验证 Close 会唤醒全部等待者，而不是让它们
// 一直挂到等待上限。残留的等待者会让优雅退出检查失效。
func TestQueueCloseWakesWaiters(t *testing.T) {
	q := newBareQueue(queueCfg(func(qc *QueueConfig) {
		qc.ShortCapacity = 4
		qc.LongCapacity = 4
	}))
	results := make(chan error, 2)
	go func() { results <- q.Wait(context.Background(), OutputClassShort) }()
	go func() { results <- q.Wait(context.Background(), OutputClassXLong) }()
	waitUntil(t, "两个等待者入队", func() bool {
		return q.Depth(LaneShort) == 1 && q.Depth(LaneLong) == 1
	})

	q.Close()
	for i := 0; i < 2; i++ {
		select {
		case err := <-results:
			if !errors.Is(err, ErrQueueClosed) {
				t.Fatalf("Close 后等待者应收到 ErrQueueClosed，实际 %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close 必须唤醒等待者")
		}
	}
	// 幂等：重复 Close 不得 panic。
	q.Close()
	if err := q.Wait(context.Background(), OutputClassShort); !errors.Is(err, ErrQueueClosed) {
		t.Fatalf("已关闭的队列必须返回 ErrQueueClosed，实际 %v", err)
	}
}

// TestQueueGrantsWaiter 验证正常路径：入队 → 被放行 → 拿到 nil。
func TestQueueGrantsWaiter(t *testing.T) {
	q := NewQueue(queueCfg(func(qc *QueueConfig) { qc.RetryIntervalMS = 1 }))
	defer q.Close()

	done := make(chan error, 1)
	go func() { done <- q.Wait(context.Background(), OutputClassShort) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("被放行时应返回 nil，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("等待者必须被放行")
	}
	if got := q.Stats().Granted; got == 0 {
		t.Fatal("放行次数必须被记录")
	}
}

// TestQueueDescription 验证一句话描述能反映开关状态。
func TestQueueDescription(t *testing.T) {
	if got := DefaultQueueConfig().QueueDescription(); got != "off" {
		t.Fatalf("关闭时描述应为 off，实际 %q", got)
	}
	if got := queueCfg(nil).QueueDescription(); got == "off" || got == "" {
		t.Fatalf("开启时描述不得为 off/空，实际 %q", got)
	}
}

// ------------------------------------------------------------------
// 四、每实例 Token 速率限制
// ------------------------------------------------------------------

// TestTokenRateLimitsDispatch 验证每实例 Token 速率限制确实拦住了持续灌入。
//
// 构造：单实例、速率 1 Token/s、突发 1 Token。第一次派发把突发额度用光，
// 紧接着的第二次派发必须被拒——并且给出的原因是 `ReasonTokenRate`
// 而不是并发或 Token 预算（三者必须能区分，否则"该扩并发还是该削峰"无法回答）。
func TestTokenRateLimitsDispatch(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Queue = queueCfg(func(qc *QueueConfig) {
			qc.TokenRatePerInstance = 1 // 1 Token/s
			qc.TokenBurstPerInstance = 1
		})
	})

	_, _, lease, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if err != nil {
		t.Fatalf("第一次派发应成功（突发额度是满的），实际 %v", err)
	}
	if lease != nil {
		lease.Cancel()
	}

	_, dec, _, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
	if !errors.Is(err, ErrAllAtCapacity) {
		t.Fatalf("速率桶空后应返回 ErrAllAtCapacity（忙，可重试），实际 %v", err)
	}
	if len(dec.Rejected) == 0 || dec.Rejected[0].Reason != ReasonTokenRate {
		t.Fatalf("剔除原因必须是 %q，实际 %+v", ReasonTokenRate, dec.Rejected)
	}
	// 速率限制属于"忙"族：全部候选都被它剔除时必须是 503 而不是 502。
	if !blockedByCapacity(dec.Rejected) {
		t.Fatalf("ReasonTokenRate 必须计入 blockedByCapacity（否则会误报成 502 故障）")
	}
}

// TestTokenRateNotAppliedWhenQueueDisabled 验证速率限制跟随排队开关。
//
// 这是向后兼容的一部分：`routing.queue.enabled` 为 false 时，即使配置里
// 填了速率，也**一次都不参与**判定。
func TestTokenRateNotAppliedWhenQueueDisabled(t *testing.T) {
	reg := buildRegistry(t, 32768, "e1")
	s := newSchedWith(t, reg, 100, func(c *Config) {
		c.Queue = QueueConfig{
			Enabled:               false, // 关键：开关是关的
			TokenRatePerInstance:  1,
			TokenBurstPerInstance: 1,
		}
	})
	for i := 0; i < 3; i++ {
		_, dec, lease, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
		if err != nil {
			t.Fatalf("第 %d 次派发不应因速率被拒（开关关闭），实际 %v", i+1, err)
		}
		if lease != nil {
			lease.Cancel()
		}
		for _, r := range dec.Rejected {
			if r.Reason == ReasonTokenRate {
				t.Fatalf("开关关闭时不得产生速率类剔除，实际 %+v", r)
			}
		}
	}
}

// TestTokenBucketRefills 验证速率桶会随时间补充（否则速率限制会退化成
// "每个实例一辈子只能服务一批请求"）。
func TestTokenBucketRefills(t *testing.T) {
	s, _ := decodePressureCase(t, 1.0, nil)
	now := time.Now()
	if !s.reservationShard("e1").allowTokenRate("e1", 100, 1000, 100, now) {
		t.Fatal("空桶起步应为满桶，第一次必须通过")
	}
	if s.reservationShard("e1").allowTokenRate("e1", 100, 1000, 100, now) {
		t.Fatal("桶被取空后立即再取必须失败")
	}
	// 100ms × 1000 Token/s = 100 Token，正好够一次。
	if !s.reservationShard("e1").allowTokenRate("e1", 100, 1000, 100, now.Add(100*time.Millisecond)) {
		t.Fatal("经过 100ms 后必须补充出 100 Token")
	}
	// 超过桶容量的一次请求按桶容量消耗，而不是被永久拒绝。
	if !s.reservationShard("e1").allowTokenRate("e1", 100000, 1000, 100, now.Add(10*time.Second)) {
		t.Fatal("单次需求超过桶容量时不得永久拒绝")
	}
	if s.reservationShard("e1").allowTokenRate("e1", 1, 1000, 100, now.Add(10*time.Second)) {
		t.Fatal("大请求应把桶一次取空")
	}
}

// ------------------------------------------------------------------
// 五、向后兼容
// ------------------------------------------------------------------

// TestQueueOffKeepsPickBitIdentical 是第 6 项**向后兼容**的核心断言。
//
// 关闭时选点与成本分必须逐位一致。测试刻意在关闭状态下塞入
// "如果被读到就一定会改变结果"的配置：速率 1 Token/s、突发 1 Token ——
// 只要读到它，第二次派发（以及被 rate 判定影响的候选排序）就会变化。
func TestQueueOffKeepsPickBitIdentical(t *testing.T) {
	pick := func(withQueueCfg bool) (string, float64, []ScoreBreakdown) {
		reg := buildRegistry(t, 32768, "e1", "e2")
		seedTTFTAndTPOT(reg, "e1", 100, 10)
		seedTTFTAndTPOT(reg, "e2", 200, 10)

		s := newSchedWith(t, reg, 100, func(c *Config) {
			if withQueueCfg {
				c.Queue = QueueConfig{
					Enabled:               false,
					ShortCapacity:         1,
					LongCapacity:          1,
					LongReservedShare:     0.9,
					MaxWaitMS:             1,
					RetryIntervalMS:       1,
					TokenRatePerInstance:  1,
					TokenBurstPerInstance: 1,
				}
			}
		})
		// **随机源固定下来**（本用例的既有缺陷，本轮排查时实测出 12/40 概率失败）。
		//
		// e1（TTFT 100）与 e2（TTFT 400/200）的成本分差落在 tie 阈值
		// `routing.tie_epsilon`（默认 0.02）之内 ⇒ 走的是
		// `pickRandomAmongTies` **按优势加权随机**那条路，而不是"最低分必胜"。
		// 于是本用例原来比较的是**两次独立随机抽签**的结果，断言
		// "选点必须一致"在实现上根本不成立——它是一条概率性通过的守卫。
		//
		// 固定随机源之后，两次抽签用同一条随机序列，断言重新变成确定性的，
		// 而且**强度不变**：仍然要求选点与成本分逐位一致。
		// （没有放宽任何判据：阈值、epsilon、权重一律未动。）
		s.rnd = rand.New(rand.NewSource(1))
		_, dec, lease, err := s.Pick("m1", []byte(`{"max_tokens":64}`))
		if err != nil {
			t.Fatalf("Pick 失败: %v", err)
		}
		if lease != nil {
			lease.Cancel()
		}
		return dec.Chosen, dec.Cost, dec.Candidates
	}

	plainChosen, plainCost, plainCands := pick(false)
	cfgChosen, cfgCost, cfgCands := pick(true)

	if plainChosen != cfgChosen {
		t.Fatalf("排队关闭时选点不得改变：前 %s，后 %s", plainChosen, cfgChosen)
	}
	if math.Float64bits(plainCost) != math.Float64bits(cfgCost) {
		t.Fatalf("排队关闭时成本分必须逐位一致：前 %v，后 %v", plainCost, cfgCost)
	}
	if len(plainCands) != len(cfgCands) {
		t.Fatalf("排队关闭时候选数应一致：前 %d，后 %d", len(plainCands), len(cfgCands))
	}
	for i := range plainCands {
		if math.Float64bits(plainCands[i].Cost) != math.Float64bits(cfgCands[i].Cost) {
			t.Errorf("候选 %s 的成本分必须逐位一致：前 %v，后 %v",
				plainCands[i].InstanceID, plainCands[i].Cost, cfgCands[i].Cost)
		}
	}
}

// TestSchedulerQueueDefaultsDisabled 验证调度器默认配置里排队是关闭的，
// 且 Scheduler.Queue() 返回一个可用但未启用的队列。
func TestSchedulerQueueDefaultsDisabled(t *testing.T) {
	if DefaultConfig().Queue.Enabled {
		t.Error("DefaultConfig 里的排队必须默认关闭")
	}
	s, _ := decodePressureCase(t, 1.0, nil)
	defer s.Close()
	q := s.Queue()
	if q == nil || q.Enabled() {
		t.Fatalf("默认配置下 Queue() 必须返回未启用的队列，实际 %v", q)
	}
	// 关闭时 Close 是空操作、幂等。
	s.Close()
	var nilSched *Scheduler
	nilSched.Close()
}

// TestSchedulerQueueEnabledStartsLoopAndCloses 验证启用时队列真的在工作，
// 且 Close 之后不再有 goroutine 残留（等待者被唤醒）。
func TestSchedulerQueueEnabledStartsLoopAndCloses(t *testing.T) {
	s, _ := decodePressureCase(t, 1.0, func(c *Config) {
		c.Queue = queueCfg(func(qc *QueueConfig) { qc.RetryIntervalMS = 1 })
	})
	q := s.Queue()
	if q == nil || !q.Enabled() {
		t.Fatal("启用配置下 Queue() 必须返回已启用的队列")
	}
	done := make(chan error, 1)
	go func() { done <- q.Wait(context.Background(), OutputClassShort) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("排队应被放行，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("调度器持有的队列必须真的在工作")
	}
	s.Close()
}

func TestQueueModelBacklogIncludesBothLanes(t *testing.T) {
	q := newBareQueue(queueCfg(nil))
	q.short = append(q.short, &queueWaiter{model: "short"})
	q.long = append(q.long, &queueWaiter{model: "long"})
	for _, model := range []string{"short", "long"} {
		if !q.HasWaitingModel(model) {
			t.Fatalf("missing backlog for %q", model)
		}
	}
	if q.HasWaitingModel("unrelated") || q.HasWaitingModel("") {
		t.Fatal("unrelated model inherited another lane's backlog")
	}
}
