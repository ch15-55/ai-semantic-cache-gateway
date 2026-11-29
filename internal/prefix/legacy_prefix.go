package prefix

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// message 是规范化后的单条消息（字段由 cache 包的规范化逻辑保证顺序）。
type message struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

// ExtractPrefix 从规范化 messages 中提取"可共享的前缀"并返回其哈希。
//
// 提取规则（保守，只取确定能共享的部分）：
//   - 连续的 system 消息全部纳入前缀；
//   - 其后按顺序纳入完整的 user/assistant 轮次，直到达到 token 上限；
//   - **不纳入最后一条 user 消息**——它是本次问题本身，几乎不与他人共享，
//     把它算进前缀只会让哈希几乎不可能相同，亲和永远命中不了。
//
// 这条"排除最后一条 user 消息"的规则是本函数最关键的一点：
// 前缀缓存的复用对象是"对话的历史部分"，而不是"当前这个问题"。
//
// 返回空字符串表示该请求没有可共享的前缀（例如只有一轮对话且没有 system）。
func ExtractPrefix(normalizedMessages []byte) string {
	prefix, _ := shareablePrefix(normalizedMessages)
	if len(prefix) == 0 {
		return ""
	}
	raw, err := json.Marshal(prefix)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// ShareablePrefixTokens estimates the same messages that ExtractPrefix hashes.
func ShareablePrefixTokens(normalizedMessages []byte) int {
	_, tokens := shareablePrefix(normalizedMessages)
	return tokens
}

func shareablePrefix(normalizedMessages []byte) ([]message, int) {
	msgs, ok := parseMessages(normalizedMessages)
	if !ok || len(msgs) == 0 {
		return nil, 0
	}

	// 找出最后一条 user 消息的位置，前缀只取它之前的内容。
	lastUserIdx := -1
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == "user" {
			lastUserIdx = i
			break
		}
	}
	// 没有 user 消息（异常请求）或它就在开头（无可共享历史）时，
	// 只保留 system 部分。
	end := lastUserIdx
	if end < 0 {
		end = len(msgs)
	}

	prefix := make([]message, 0, end)
	budget := MaxPrefixTokens
	for i := 0; i < end; i++ {
		cost := estimateMessageTokens(msgs[i])
		if budget-cost < 0 && len(prefix) > 0 {
			break
		}
		prefix = append(prefix, msgs[i])
		budget -= cost
	}

	// 只有 system 消息且极短时，不值得做亲和：几乎所有请求都共享同一段
	// 短系统提示词，亲和退化成"总是命中"，反而会破坏负载均衡。
	if len(prefix) == 1 && estimateMessageTokens(prefix[0]) < 16 {
		return nil, 0
	}
	return prefix, MaxPrefixTokens - budget
}

// PrefixTokens 返回前缀的估算 token 数，供日志与统计使用。
func PrefixTokens(normalizedMessages []byte) int {
	msgs, ok := parseMessages(normalizedMessages)
	if !ok {
		return 0
	}
	total := 0
	for _, m := range msgs {
		if m.Role == "user" {
			break
		}
		total += estimateMessageTokens(m)
	}
	return total
}

// parseMessages 解析规范化后的 messages。
func parseMessages(raw []byte) ([]message, bool) {
	if len(raw) == 0 {
		return nil, false
	}
	var msgs []message
	if err := json.Unmarshal(raw, &msgs); err != nil {
		return nil, false
	}
	return msgs, true
}

// estimateMessageTokens 估算一条消息的 token 数。
//
// 与 estimate 包的口径保持一致（中日韩 1:1、其他 4:1）。
// 这里只需要量级准确，因此内联一份轻量实现，避免为前缀提取引入
// 跨包依赖与额外的错误处理分支。
func estimateMessageTokens(m message) int {
	text := string(m.Content)
	cjk, other := 0, 0
	for _, r := range text {
		if r > 0x2E80 {
			cjk++
		} else {
			other++
		}
	}
	// +4 是角色标签等包装开销。
	n := cjk + other/4 + 4
	if n < 1 {
		n = 1
	}
	return n
}
