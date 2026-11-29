package api

import (
	"context"
	"errors"
	"math"
	"net/http"
	"sync"

	"maas-smart-gateway/internal/backend"
	"maas-smart-gateway/internal/registry"
	"maas-smart-gateway/internal/routing"
)

// 跨节点重试：一次请求在某个实例上失败后，换一个实例再试一次。
//
// 为什么值得做：单实例的偶发失败（进程刚重启、连接被重置、瞬时 503）
// 对客户端表现为一次彻底失败，而实际上另一个实例完全健康。
// 重试把这类失败从"用户可见的错误"变成"多花一点时间"。
//
// 但重试是**放大器**：故障节点会让失败率翻倍，重试风暴会把一个局部问题
// 变成全局问题。因此规则必须收得很紧，且每一条都有明确的理由：
//
//  1. **最多一次**。第二次重试的边际收益极低，而放大风险倍增。
//  2. **排除已失败的实例**。在同一个坏节点上重试只是把延迟翻倍。
//  3. **只重试幂等意义上的"没发生"**：网络错误、502/503/504。
//     这几种情况下后端要么没接到请求，要么明确表示自己不可用。
//  4. **4xx 不重试**。请求本身有问题，换节点结果一样。
//  5. **客户端已取消不重试**。客户端已经走了，重试只是白烧 GPU。
//  6. **流式响应一旦开始写就不能重试**。字节已经发给客户端，
//     再发一遍会造成内容重复或损坏——这比失败更糟。
//  7. **全局预算**。重试量不超过请求量的 5%，防止故障期重试风暴。
//     预算用令牌桶而不是硬比例：硬比例在低流量下会退化成"永远不许重试"
//     （10 个请求的 5% 是 0.5 个），令牌桶则可以攒够一个再用。

// retryBudget 是重试预算（令牌桶）。
//
// 每个请求补充 ratio 个令牌，桶容量为 burst。
// 稳态下"重试数 / 请求数 ≤ ratio"自动成立，同时允许短暂的突发重试
// （例如一次后端重启之后的几十个失败请求）。
type retryBudget struct {
	mu     sync.Mutex
	tokens float64
	ratio  float64
	burst  float64
}

func newRetryBudget(ratio, burst float64) *retryBudget {
	if ratio <= 0 {
		ratio = 0.05
	}
	if burst <= 0 {
		burst = 5
	}
	// 初始给满一桶：服务刚启动时没有任何历史请求，
	// 此时若桶是空的，一次后端故障会完全无法重试。
	return &retryBudget{tokens: burst, ratio: ratio, burst: burst}
}

// onRequest 在每次请求进入时补充令牌。
func (b *retryBudget) onRequest() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.tokens = math.Min(b.burst, b.tokens+b.ratio)
	b.mu.Unlock()
}

// tryConsume 尝试消费一个令牌。返回 false 表示预算已用尽，本次不得重试。
func (b *retryBudget) tryConsume() bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

// Snapshot 返回当前令牌数，供诊断与测试观察。
func (b *retryBudget) Snapshot() float64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tokens
}

// retryableStatus 判断上游状态码是否值得换一个实例重试。
//
// 只包含"后端明确表示自己此刻不可用"的三种：
//
//	502 Bad Gateway     —— 后端不可达或返回了非法响应
//	503 Service Unavailable —— 后端过载/正在启动
//	504 Gateway Timeout —— 后端超时
//
// 刻意**不包含** 500：500 是"请求被处理了但出错了"，换节点重放同一个
// 请求可能产生副作用（对带工具调用的请求尤其如此），而且它通常意味着
// 请求本身触发了后端的某个缺陷，重试只是让另一个实例也踩一遍。
func retryableStatus(code int) bool {
	switch code {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func (s *Server) retryableStatus(code int) bool {
	cfg := s.cfg.Load()
	return retryableStatus(code) || cfg != nil && cfg.Retry.RetryUpstream5xx && code >= 500 && code < 600
}

// shouldRetry 判定一次失败是否应当重试。
//
// 参数说明：
//
//	attempt     已经尝试过的次数（0 表示这是第一次失败）
//	r           本次推理的请求，用于判断是否仍在等待
//	attempted   已经尝试过的实例集合，用于排除
//	remaining   剩余候选实例数；为 0 时重试没有意义
//	err         适配器返回的错误；nil 表示是状态码失败
//	status      上游状态码；err != nil 时无意义
//
// 返回非 nil 的 error 时附带"为什么不重试"的原因，直接写进访问日志——
// 排查"为什么这次没有重试"时，这个原因比结果本身更重要。
func (s *Server) shouldRetry(
	attempt int,
	r *http.Request,
	attempted map[string]bool,
	remaining int,
	err error,
	status int,
) error {
	if s.retryBudget == nil {
		return errors.New("重试未启用")
	}
	if attempt >= maxRetries {
		return errors.New("已达重试次数上限")
	}
	// 没有参与者继续等待时不重试。
	if r.Context().Err() != nil {
		return errors.New("客户端已取消")
	}
	if errors.Is(err, errFirstChunkAfterHeadersTimeout) {
		return errFirstChunkAfterHeadersTimeout
	}
	if backend.IsLocalResourceError(err) {
		return errors.New("网关本机连接资源耗尽")
	}
	if remaining <= 0 {
		return errors.New("没有其它可用实例")
	}

	// 先判定"这次失败在语义上是否可重放"，再判定预算——
	// 顺序不能反：预算判定会**消耗**令牌，若先扣令牌再发现这次失败
	// 本来就不可重试，令牌就被白白吃掉了。
	if err == nil && !s.retryableStatus(status) {
		// 4xx 与 500 之类的"确定性失败"：换节点结果一样，
		// 或者请求可能已经产生了副作用。
		return errors.New("状态码不可重试: " + http.StatusText(status))
	}
	// err != nil 时是网络层错误（连接被拒绝/重置、DNS 失败等）：
	// 请求大概率没有到达后端，重放是安全的。

	// 最后才消费预算。所有重试路径（网络错误与可重试状态码）都必须经过
	// 这里，否则网络类重试会绕过 5% 的全局上限——而那正是故障期
	// 数量最多的一类。
	if !s.retryBudget.tryConsume() {
		return errors.New("重试预算已用尽")
	}
	return nil
}

// maxRetries 是单次请求允许的重试次数。
//
// 固定为 1：第二次重试的边际收益极低（要么是同一个坏节点，
// 要么是系统性问题），但对故障的放大是成倍的。
const maxRetries = 1

// instancesRemaining 返回"还没试过的可用实例数"。
//
// 用于判断重试是否有意义：全部实例都试过了还重试，
// 只会把同一个失败再经历一遍。这里只统计**健康**实例——
// 熔断打开或已被摘除的实例不该被算作"还可以试"。
func (s *Server) instancesRemaining(model string, attempted map[string]bool, baseline bool, pool routing.PDPool) int {
	if baseline {
		n := 0
		for _, candidate := range s.candidatesFor(model) {
			if !attempted[candidate.ID] {
				n++
			}
		}
		return n
	}
	if s.reg == nil {
		return 0
	}
	n := 0
	for _, v := range s.reg.Instances(model) {
		if attempted[v.ID] || !v.Healthy || v.Breaker == registry.BreakerOpen || !pool.Matches(v.Role) {
			continue
		}
		n++
	}
	return n
}

// pickForRetry 为一次重试重新选点，排除已经失败过的实例。
//
// 同时覆盖两条调度路径：
//   - P1 动态调度（s.sched 非空）：走 PickExcluding，并返回新租约；
//   - P0 加权轮询基线：在候选列表里做同样的排除。
//
// 返回的租约由调用方按生产顺序使用（OnRequestStart → Commit），
// 与首次选点完全一致，避免"重试路径少了一层准入"这种不对称。
func (s *Server) pickForRetry(
	ctx context.Context,
	model string,
	body []byte,
	attempted map[string]bool,
	dynamic bool,
	pool routing.PDPool,
) (routing.Candidate, *registry.Instance, *routing.Decision, *routing.Lease, error) {
	if dynamic {
		view, dec, l, perr := s.sched.PickWithQueueSLO(ctx, model, body, pool, attempted)
		if perr != nil {
			// 重试路径的剔除同样要计量（计量缺陷修复）：这条路径此前
			// 与主路径的失败一样完全不记录拒绝指标，于是"所有候选都忙"
			// 这类拒绝在 /metrics 上是不可见的，只能从访问日志里读文本。
			s.recordRejections(model, dec)
			return routing.Candidate{}, nil, dec, nil, perr
		}
		return routing.Candidate{ID: view.ID, URL: view.URL, APIKey: view.APIKey()}, s.reg.Get(view.ID), dec, l, nil
	}

	// P0 路径：加权轮询。
	candidates := s.candidatesFor(model)
	kept := make([]routing.Candidate, 0, len(candidates))
	for _, c := range candidates {
		if attempted[c.ID] {
			continue
		}
		kept = append(kept, c)
	}
	if len(kept) == 0 {
		return routing.Candidate{}, nil, nil, nil, routing.ErrNoEndpoint
	}
	picked, _, perr := s.selector.Pick(model, kept)
	if perr != nil {
		return routing.Candidate{}, nil, nil, nil, perr
	}
	return picked, nil, nil, nil, nil
}
