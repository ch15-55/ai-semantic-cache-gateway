package cache

import (
	"sort"
	"sync"
	"sync/atomic"
)

// ---------------------------------------------------------------------------
// 分阶段延迟与「跳过 L3」的计数
//
// 这一节是「没测到被当成通过」的工程化对策：任何一条**没有执行** L3 的路径
// 都必须留下自己的计数器。否则「跳过」会与「判定为非命中」在统计上无法区分，
// 而后者是结论、前者只是没测。
// ---------------------------------------------------------------------------

type semanticSkips struct {
	guardQuestionTooLong atomic.Int64
	// budget 是剩余 deadline 不足而跳过；**100% 是潜在漏召回**。
	budget atomic.Int64
	// busy 是并发槽位拿不到而跳过；负载相关的系统性漏召回。
	busy atomic.Int64
	// breakerOpen 是依赖熔断打开而跳过；故障期的系统性漏召回。
	breakerOpen        atomic.Int64
	rerankBreakerOpen  atomic.Int64
	rerankPreRPCBudget atomic.Int64
	// shadowUnsampled 是 shadow 抽样之外；「没测」的规模必须可见。
	shadowUnsampled atomic.Int64
	// repeatMiss 是负缓存命中而跳过。
	repeatMiss atomic.Int64
}

type semanticStageStats struct {
	// 第一阶段
	definiteMiss atomic.Int64
	indexCold    atomic.Int64
	tooBroad     atomic.Int64
	localBudget  atomic.Int64
	// 第二阶段
	stage2Runs           atomic.Int64
	narrowed             atomic.Int64
	unnarrowed           atomic.Int64
	speculationStarted   atomic.Int64
	speculationReused    atomic.Int64
	speculationDiscarded atomic.Int64
	// 分阶段延迟（有界样本，单位：微秒 / 毫秒）
	stage1US                                      []int64
	embedMS                                       []int64
	vectorMS                                      []int64
	rerankMS                                      []int64
	stage1Next, embedNext, vectorNext, rerankNext int
	mu                                            sync.Mutex
}

const semanticLatencySamples = 2048

func observeRing(ring *[]int64, next *int, v int64) {
	if len(*ring) == semanticLatencySamples {
		(*ring)[*next] = v
		*next = (*next + 1) % semanticLatencySamples
		return
	}
	*ring = append(*ring, v)
}

func p95Of(ring []int64) int64 {
	if len(ring) == 0 {
		return 0
	}
	values := append([]int64(nil), ring...)
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	return values[(len(values)*95+99)/100-1]
}
