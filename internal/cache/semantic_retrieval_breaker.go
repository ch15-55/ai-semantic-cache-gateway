package cache

import (
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// 第二阶段的准入与故障开放（有界并发、预算门、熔断）
// ---------------------------------------------------------------------------

// SemanticTuningOptions 是 L3 请求路径的准入参数（不由 M0 提供时必须显式设置）。
type SemanticTuningOptions struct {
	// MaxConcurrentQueries 是 L3 查询的并发上限。没有它，一次压测会把 embedding
	// 与重排服务打爆，反过来把每一条未命中请求（包括不做 L3 的那些）都拖慢。
	MaxConcurrentQueries int
	// AcquireTimeout 是「等一个并发槽位」的上限。拿不到就回源：未命中路径本身是
	// 两百毫秒量级，为一次缓存查询排队等待是纯粹的净损失。
	AcquireTimeout time.Duration
	// MinStage2Budget 是进入第二阶段前要求客户端剩余的时间。小于它意味着这次
	// 查询几乎必然超时，此时回源比「等一个注定超时的查询」更好。
	MinStage2Budget time.Duration
	// Breaker 是依赖故障时的快速降级参数。
	Breaker SemanticBreakerOptions
	// AnswerDriftCapacity 是「回放答案摘要 vs 回源答案摘要」的比对记忆容量。
	AnswerDriftCapacity int
	// FPSampleCapacity 是 false positive 脱敏样本环的容量。
	FPSampleCapacity int
}

// DefaultSemanticTuning 给出准入参数的缺省值。
func DefaultSemanticTuning() SemanticTuningOptions {
	return SemanticTuningOptions{
		MaxConcurrentQueries: 16,
		AcquireTimeout:       2 * time.Millisecond,
		MinStage2Budget:      20 * time.Millisecond,
		Breaker:              DefaultSemanticBreakerOptions(),
		AnswerDriftCapacity:  2048,
		FPSampleCapacity:     64,
	}
}

// SemanticBreakerOptions 是 L3 依赖熔断的参数。
//
// 为什么 L3 需要自己的熔断：L3 是 failure-open 的，依赖挂掉不会影响正确性，
// 但**每一条**未命中请求都会去付满一次 timeout（开发档实测配置是 3 秒）。
// 「不影响正确性」不等于「不影响性能」——故障期的命中损失必须被快速止损，
// 并且必须留下计数，否则「缓存没效果」会被误读成「缓存没用」。
type SemanticBreakerOptions struct {
	FailureThreshold int
	Open             time.Duration
}

// DefaultSemanticBreakerOptions 给出默认熔断参数。
func DefaultSemanticBreakerOptions() SemanticBreakerOptions {
	return SemanticBreakerOptions{FailureThreshold: 5, Open: 3 * time.Second}
}

// semanticBreaker 是一个最小三态门（闭 / 开 / 半开）。
//
// 注意边界：它守的是 M8 的 embedding 和向量库依赖，
// 不是 M4 的实例熔断。若上级认为这类依赖也应纳入 M4 的能力，须按铁律 4 在
// registry.md 登记需求，而不是把 M4 的逻辑复制到这里。
type semanticBreaker struct {
	mu          sync.Mutex
	consecutive int
	openedUntil time.Time
	retrieval   [2]semanticRetrievalTimeouts
}

type semanticRetrievalStage int

const (
	semanticEmbeddingStage semanticRetrievalStage = iota
	semanticVectorStage
)

type semanticRetrievalTimeouts struct {
	consecutive  int
	firstTimeout time.Time
	lastSuccess  time.Time
}

func (b *semanticBreaker) retrievalSucceeded(stage semanticRetrievalStage) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.retrieval[stage] = semanticRetrievalTimeouts{lastSuccess: time.Now()}
}

func (b *semanticBreaker) retrievalTimedOut(stage semanticRetrievalStage, started, now time.Time, opts SemanticBreakerOptions) {
	if opts.FailureThreshold <= 0 || opts.Open <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if now.Before(b.openedUntil) {
		return
	}
	evidence := &b.retrieval[stage]
	// Success from this dependency invalidates pending votes from older work.
	// After the first timeout, only newly started work can confirm a stall.
	if started.Before(evidence.lastSuccess) || started.Before(evidence.firstTimeout) {
		return
	}
	if evidence.consecutive == 0 {
		evidence.firstTimeout = now
	}
	evidence.consecutive++
	if evidence.consecutive >= opts.FailureThreshold {
		b.openedUntil = now.Add(opts.Open)
		*evidence = semanticRetrievalTimeouts{lastSuccess: now}
	}
}

func (b *semanticBreaker) allow(now time.Time, opts SemanticBreakerOptions) bool {
	if b == nil || opts.FailureThreshold <= 0 || opts.Open <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return !now.Before(b.openedUntil)
}

func (b *semanticBreaker) fail(now time.Time, opts SemanticBreakerOptions) {
	if b == nil || opts.FailureThreshold <= 0 || opts.Open <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.consecutive++
	if b.consecutive >= opts.FailureThreshold {
		b.openedUntil = now.Add(opts.Open)
		b.consecutive = 0
	}
}

func (b *semanticBreaker) succeed() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.consecutive = 0
	b.mu.Unlock()
}

// state 返回 0（闭）或 1（开）。半开在实现上是「打开到点后的第一次放行」。
func (b *semanticBreaker) state(now time.Time) int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if now.Before(b.openedUntil) {
		return 1
	}
	return 0
}

func (b *semanticBreaker) reset() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.consecutive = 0
	b.openedUntil = time.Time{}
	clear(b.retrieval[:])
	b.mu.Unlock()
}
