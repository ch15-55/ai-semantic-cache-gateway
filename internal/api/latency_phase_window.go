package api

import (
	"sync"
	"time"
)

// ---------------------------------------------------------------------------
// 样本环形缓冲
// ---------------------------------------------------------------------------

// phaseSample 是一条请求的分段样本。
type phaseSample struct {
	ttftMS    float64
	ttftValid bool
	tpotMS    float64
	tpotValid bool
	instance  string

	values []phaseValue

	// stragglerRatio 是本请求的纯解码 TPOT 与该实例 TPOT 基线之比。
	stragglerRatio float64
	stragglerValid bool
}

// phaseStats 保存有界的分段样本并给出聚合视图。
//
// 有界环形缓冲而不是全量保留：分段样本的用途是回答"最近的尾巴由哪段贡献"，
// 不是做长期趋势分析。保留最近 N 条让内存占用与并发量级脱钩。
type phaseStats struct {
	mu           sync.Mutex
	capacity     int
	slowFraction float64
	next         int
	full         bool
	samples      []phaseSample

	// windows 记录每个实例上最近若干条请求的 TTFT 窗口 [start, end]。
	//
	// 用途是识别"我的解码窗口里，同实例上还有别的请求正在跑 TTFT"——
	// 那是 prefill 插队的代理信号。保留窗口而不是保留事件流，
	// 是因为重叠计算只需要区间。
	windows map[string][]phaseWindow
}

type phaseWindow struct {
	start time.Time
	end   time.Time
}

func newPhaseStats(capacity int, slowFraction float64) *phaseStats {
	if capacity <= 0 {
		capacity = 4096
	}
	if slowFraction <= 0 || slowFraction > 1 {
		slowFraction = 0.01
	}
	return &phaseStats{
		capacity:     capacity,
		slowFraction: slowFraction,
		samples:      make([]phaseSample, capacity),
		windows:      map[string][]phaseWindow{},
	}
}

func (p *phaseStats) add(sample phaseSample) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.samples[p.next] = sample
	p.next = (p.next + 1) % p.capacity
	if p.next == 0 {
		p.full = true
	}
	p.mu.Unlock()
}

// noteWindow 记录一条请求在某实例上的 TTFT 窗口。
func (p *phaseStats) noteWindow(instance string, start, end time.Time) {
	if p == nil || instance == "" || start.IsZero() || end.IsZero() || !end.After(start) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	list := append(p.windows[instance], phaseWindow{start: start, end: end})
	// 只保留最近的若干条：重叠判断只需要近期窗口，
	// 留着几小时前的窗口只会让"曾经很忙"看起来像"现在很忙"。
	if len(list) > 256 {
		list = list[len(list)-256:]
	}
	p.windows[instance] = list
}

// overlapWithOtherRequests 计算本请求解码窗口与同实例其它请求 TTFT 窗口的重叠时长。
//
// 这是 prefill 插队的**代理量**：网关看不见上游内部有没有在跑 prefill，
// 只能看见"在我解码的这段时间里，同一台机器上还有别的请求处在 TTFT 阶段"。
// 重叠越长，说明这台机器越可能在抢我的解码步。
//
// 返回值是下界：别的请求处在 TTFT 窗口内不代表它一定在 prefill
// （也可能在等队列或刚拿到首字），因此这个量只用于**比较**。
func (p *phaseStats) overlapWithOtherRequests(instance string, from, to time.Time) float64 {
	if p == nil || instance == "" || from.IsZero() || to.IsZero() || !to.After(from) {
		return 0
	}
	p.mu.Lock()
	list := p.windows[instance]
	p.mu.Unlock()
	var overlap time.Duration
	for _, w := range list {
		// 只统计与本请求解码窗口有交集的区间。
		start := w.start
		if start.Before(from) {
			start = from
		}
		end := w.end
		if end.After(to) {
			end = to
		}
		if end.After(start) {
			overlap += end.Sub(start)
		}
	}
	return float64(overlap.Nanoseconds()) / 1e6
}

// snapshot 给出分段聚合视图。
func (p *phaseStats) snapshot() map[string]any {
	if p == nil {
		return map[string]any{"enabled": false}
	}
	p.mu.Lock()
	n := p.next
	if p.full {
		n = p.capacity
	}
	copied := make([]phaseSample, 0, n)
	if p.full {
		copied = append(copied, p.samples[p.next:]...)
		copied = append(copied, p.samples[:p.next]...)
	} else {
		copied = append(copied, p.samples[:p.next]...)
	}
	slowFraction := p.slowFraction
	p.mu.Unlock()

	return map[string]any{
		"enabled":       true,
		"samples":       len(copied),
		"slow_fraction": slowFraction,
		"ttft":          summarizeTTFT(copied, slowFraction),
		"tpot":          summarizeTPOT(copied, slowFraction),
		"notes": []string{
			"所有分段都在网关进程内用单调时钟测量，不做跨进程相减。",
			"未观测到的段不计入占比，也不以 0 充数；coverage 给出已计入部分占 TTFT 的比例。",
			"TTFT 的构成是可加的；conn_wait / backend_queue / prefill 是 upstream_headers 的子段，单独列在 upstream_breakdown。",
			"TPOT 侧的 batch_wait 与 prefill_interference 是解码窗口的子集（彼此可能重叠），报的是占窗口的比例。",
			"batch_wait 与 prefill_interference 是代理量，只用于横向比较，不是上游内部耗时。",
		},
	}
}
