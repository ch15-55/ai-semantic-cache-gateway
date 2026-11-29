// Package routing 负责为请求挑选后端实例。
//
// P0 阶段只实现"硬过滤 + 加权轮询"这一最小可用选择器，目的是先把接入链路
// 打通并保证可解释性。P1 阶段将按任务书 8.1 替换为两阶段调度：
//
//	第一阶段 HardFilter：剔除模型/版本不匹配、健康检查失败、熔断打开、
//	                     上下文容量不足、已达并发上限的实例；
//	第二阶段 Cost 评分：Cost(i)=w1·GPU+w2·并发+w3·EWMA_TTFT+w4·队列
//	                     +w5·上下文不匹配−w6·前缀亲和，取最低分，
//	                     分差极小时用加权随机打散。
//
// 之所以保留 Selector 接口，是为了让 P1 的调度器可以整体替换而不改动接入层。
package routing

import (
	"errors"
	"sort"
	"sync"

	"maas-smart-gateway/internal/config"
)

// ErrNoEndpoint 表示候选实例集为空。
var ErrNoEndpoint = errors.New("没有可用的后端实例")

// ErrContextLengthExceeded means every routing candidate exceeded its context limit.
var ErrContextLengthExceeded = errors.New("请求超过候选实例的上下文硬上限")

// ErrAllAtCapacity 表示所有实例都因**并发已达上限**被剔除。
//
// 与 ErrNoEndpoint 分成两个错误，是因为两者的语义与处置完全不同：
//
//	ErrNoEndpoint     所有实例不健康 / 已熔断 → 后端坏了，5xx 合理
//	ErrAllAtCapacity  所有实例都只是**忙**     → 系统没坏，是过载
//
// 合并成一个错误的实测后果：压测中 50 req/s 且缓存关闭时，
// 两个实例各自达到并发上限，网关返回 502「没有可用后端实例」，
// 把一次正常的背压拒绝报成了网关故障。客户端看到 502 会当成硬失败，
// 而实际情况是"等一下再来就能成功"——正确的表达是 503/429 + Retry-After。
//
// 这条区分在容量规划上也很关键：502 意味着要修后端，503 意味着要扩容或限流。
var ErrAllAtCapacity = errors.New("所有实例的并发均已达到上限")

// Candidate 是一个候选后端实例。
type Candidate struct {
	ID     string
	URL    string
	Weight int
	APIKey string `json:"-"`
}

// Selector 为某个模型挑选一个后端实例。
//
// 返回的第二个值用于表达"为什么选它"，会写入决策日志。
// P0 的实现返回简单原因；P1 会返回完整的分项得分明细。
type Selector interface {
	Pick(model string, candidates []Candidate) (Candidate, string, error)
}

// weightedRR 是加权轮询选择器（Nginx smooth weighted round-robin 算法）。
//
// 选择它的原因：实现简单、无锁竞争热点可控、分布严格按权重且不会产生
// 突发抖动。它不作为最终方案，只作为 P0 的基线，用来对比后续动态调度。
type weightedRR struct {
	mu      sync.Mutex
	current map[string][]int // 模型名 -> 每个候选的当前累计权重
}

// NewWeightedRoundRobin 创建加权轮询选择器。
func NewWeightedRoundRobin() Selector {
	return &weightedRR{current: make(map[string][]int)}
}

// Pick 按权重平滑地挑选实例。
func (s *weightedRR) Pick(model string, candidates []Candidate) (Candidate, string, error) {
	if len(candidates) == 0 {
		return Candidate{}, "", ErrNoEndpoint
	}
	if len(candidates) == 1 {
		return candidates[0], "only_one_candidate", nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	cur, ok := s.current[model]
	if !ok || len(cur) != len(candidates) {
		cur = make([]int, len(candidates))
		s.current[model] = cur
	}

	total := 0
	best := 0
	for i, c := range candidates {
		w := c.Weight
		if w <= 0 {
			w = 1
		}
		cur[i] += w
		total += w
		if cur[i] > cur[best] {
			best = i
		}
	}
	cur[best] -= total

	return candidates[best], "weighted_round_robin", nil
}

// CandidatesFrom 把配置中的实例列表转换为候选列表，并按 ID 排序。
// 排序的意义：保证同一份配置下选择序列可复现，便于压测对照与问题复现。
func CandidatesFrom(m *config.ModelConfig) []Candidate {
	out := make([]Candidate, 0, len(m.Endpoints))
	for _, e := range m.Endpoints {
		w := e.Weight
		if w <= 0 {
			w = 1
		}
		out = append(out, Candidate{ID: e.ID, URL: e.URL, Weight: w, APIKey: e.APIKey})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
