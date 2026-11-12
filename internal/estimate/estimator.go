// --- 模块边界声明 ---
// 模块: M6 上下文估算 (internal/estimate/)
// 职责: 用启发式方法估算请求上下文长度（token 量级）与文本字节数，
//       为容量门控与资源计量提供输入。不做真实分词。
// 允许修改: 本文件、internal/estimate/ 下的文件。
// 禁止修改: 其他模块不得自行实现第二套估算逻辑，必须复用本包。
// 接口文档: docs/interfaces/estimate.md
// 改接口时必须同步: docs/interfaces/estimate.md
// ---

// Package estimate 估算请求所需的上下文长度。
//
// 为什么需要估算而不是真实分词：
//
//	网关要判断"这个请求会不会超出实例的上下文容量"，以及"该请求把多少
//	容量资源占走了"。这两件事都只需要量级准确，不需要精确 tokenizer。
//	为此在每个请求上跑一次真实分词（尤其 Qwen 的 tiktoken 类分词器）
//	会带来毫秒级开销，直接影响 KPI-04「未命中网关开销 P50 ≤10ms」。
//
// 估算口径（保守偏大，宁可高估）：
//
//	中日韩字符按 1 字符 ≈ 1 token（实际约 0.6~0.7，此处偏保守）；
//	其他字符按 4 字符 ≈ 1 token；
//	每条消息加固定包装开销（角色标签、分隔符）。
//
// 高估的后果是更早触发容量保护（安全方向），
// 低估的后果是把超长请求发给装不下的实例导致失败（危险方向），
// 因此宁可高估。
package estimate

import (
	"crypto/sha256"
	"encoding/json"
	"sync"
)

// Estimator 提供上下文长度估算。
type Estimator struct {
	// PerMessageOverhead 是每条消息的固定开销（角色标签、分隔符等）。
	PerMessageOverhead int
	// SystemPromptOverhead 是对话模板的整体开销。
	SystemPromptOverhead int
	// MaxTextBytes 是单个请求体文本部分的大小上限，超过后停止累加以防
	// 恶意超大请求消耗 CPU。按字符遍历 8MiB 文本约需数毫秒，需要设防。
	MaxTextBytes int

	mu           sync.Mutex
	cache        map[[32]byte]int
	contentCache map[[32]byte]contentEstimate
	// cacheSize 是估算结果缓存容量。
	// 之所以缓存：压测中 50% 是重复请求，同一请求体会被反复估算，
	// 缓存避免重复 JSON 解码与文本估算；key 覆盖完整请求体身份。
	cacheSize int
}

// New 创建估算器。
func New() *Estimator {
	return &Estimator{
		PerMessageOverhead:   4,
		SystemPromptOverhead: 3,
		MaxTextBytes:         8 << 20,
		cache:                make(map[[32]byte]int),
		cacheSize:            512,
	}
}

// chatRequest 只解析估算需要的字段。
type chatRequest struct {
	Messages []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
	// Tools 与 response_format 也会占用上下文，一并计入。
	Tools          json.RawMessage `json:"tools"`
	ResponseFormat json.RawMessage `json:"response_format"`
}

// EstimateContextTokens 估算请求体所需的上下文 Token 数。
//
// 解析失败时返回一个保守的默认值而不是 0：返回 0 会让容量校验形同虚设，
// 一个畸形但体积巨大的请求会被放行到容量不足的实例上。
func (e *Estimator) EstimateContextTokens(model string, body []byte) int {
	if len(body) == 0 {
		return 0
	}

	if e.cacheSize <= 0 {
		return e.compute(body)
	}

	key := cacheKey(body)

	e.mu.Lock()
	if v, ok := e.cache[key]; ok {
		e.mu.Unlock()
		return v
	}
	e.mu.Unlock()

	est := e.compute(body)

	e.mu.Lock()
	if len(e.cache) >= e.cacheSize {
		// 简单的清空策略：估算缓存的价值在于"同一批压测流量内复用"，
		// 不需要严格的 LRU 语义，整体清空即可，避免引入额外复杂度。
		e.cache = make(map[[32]byte]int, e.cacheSize)
	}
	e.cache[key] = est
	e.mu.Unlock()

	return est
}

// compute 执行实际估算。
func (e *Estimator) compute(body []byte) int {
	var req chatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		// 解析失败：按体积给一个保守估计。
		// 1 字节 ≈ 0.5 token 是常见中英混排的上界，宁可高估。
		return len(body)/2 + 1
	}

	total := e.SystemPromptOverhead
	budget := e.MaxTextBytes

	for _, m := range req.Messages {
		total += e.PerMessageOverhead
		t, used := e.estimateContent(m.Content, budget)
		total += t
		budget -= used
		if budget <= 0 {
			// 已经足够大，足以触发容量保护。
			return total
		}
	}

	// tools 定义通常很长（JSON Schema），按体积估算。
	if len(req.Tools) > 0 {
		total += len(req.Tools)/4 + 1
	}
	if len(req.ResponseFormat) > 0 {
		total += len(req.ResponseFormat)/4 + 1
	}

	return total
}

type contentEstimate struct {
	tokens int
	used   int
}

// estimateContent 估算一条消息 content 的 token 数。
// content 可能是字符串，也可能是多模态数组。
//
// 压测里每条请求都带同一段很长的系统提示，请求体末尾的标记又每次不同，
// 整包缓存因此打不中。内容本身是纯函数：没有被预算截断时可以按原文复用，
// 截断过的结果依赖当次剩余预算，不能复用。
func (e *Estimator) estimateContent(raw json.RawMessage, budget int) (int, int) {
	if len(raw) == 0 {
		return 0, 0
	}
	var key [32]byte
	cacheable := len(raw) >= 256
	if cacheable {
		key = sha256.Sum256(raw)
		e.mu.Lock()
		if e.contentCache != nil {
			if v, ok := e.contentCache[key]; ok && v.used <= budget {
				e.mu.Unlock()
				return v.tokens, v.used
			}
		}
		e.mu.Unlock()
	}
	tokens, used := e.estimateContentSlow(raw, budget)
	if cacheable && used < budget {
		e.mu.Lock()
		if e.contentCache == nil {
			e.contentCache = make(map[[32]byte]contentEstimate, 64)
		}
		if len(e.contentCache) < 64 {
			e.contentCache[key] = contentEstimate{tokens: tokens, used: used}
		}
		e.mu.Unlock()
	}
	return tokens, used
}

func (e *Estimator) estimateContentSlow(raw json.RawMessage, budget int) (int, int) {

	// 先尝试字符串形式（最常见）。
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if len(s) > budget {
			s = s[:budget]
		}
		return estimateText(s), len(s)
	}

	// 多模态数组形式。
	var parts []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		ImageURL any    `json:"image_url"`
	}
	if err := json.Unmarshal(raw, &parts); err != nil {
		return len(raw)/4 + 1, len(raw)
	}

	total := 0
	used := 0
	for _, p := range parts {
		if p.Text != "" && used < budget {
			text := p.Text
			remaining := budget - used
			if len(text) > remaining {
				text = text[:remaining]
			}
			total += estimateText(text)
			used += len(text)
		}
		if p.ImageURL != nil {
			// 图像按固定开销计入。真实开销取决于分辨率与视觉编码器，
			// 这里取一个常见量级用于容量保护，不做精确建模。
			total += 256
		}
	}
	return total, used
}

// estimateText 按字符类别估算 token 数。
func estimateText(s string) int {
	if s == "" {
		return 0
	}
	cjk, other := 0, 0
	for _, r := range s {
		if r > 0x2E80 {
			cjk++
		} else {
			other++
		}
	}
	// 中日韩字符按 1:1，其他按 4:1；至少返回 1。
	n := cjk + other/4
	if n < 1 {
		n = 1
	}
	return n
}

// cacheKey covers the complete body: estimates participate in capacity
// admission, so attacker-controlled unsampled content must not share a key.
func cacheKey(body []byte) [32]byte {
	return sha256.Sum256(body)
}
