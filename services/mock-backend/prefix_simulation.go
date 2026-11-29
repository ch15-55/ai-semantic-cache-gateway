// 模块边界声明
// 职责 前缀块命中与负载模拟。
// 接口文档 docs/interfaces/mock-backend.md

package main

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/prefix"
)

// prefixOf 提取请求的"可复用前缀"，并判断它是否已在本实例的 KV 缓存里。
//
// 返回 (前缀标识, 是否命中)。前缀定义为**除最后一条用户消息之外**的全部内容
// ——与网关侧 prefix.ExtractPrefix 的口径一致。真实引擎复用的正是这段：
// 多轮对话里前面几轮的内容不变，只有最新的提问是新的。
//
// 实现上用 FIFO 近似 LRU：真实引擎的换出策略受显存压力影响，
// 但对"容量有限、会被换出"这一行为而言，FIFO 已经足够表达，
// 而且行为比 LRU 更可预测，便于复现实验。
func (e *Engine) prefixOf(msgs []chatMessage) (string, bool) {
	if e.prefixCapacity <= 0 {
		return "", false
	}

	// 只取最后一条消息之前的内容作为前缀。
	var b strings.Builder
	limit := len(msgs) - 1
	if limit < 0 {
		limit = 0
	}
	for i := 0; i < limit; i++ {
		if s, ok := msgs[i].Content.(string); ok {
			b.WriteString(s)
		}
		b.WriteByte('\n')
	}
	key := b.String()
	if key == "" {
		return "", false
	}
	// 前缀可能很长（实测 system prompt 有 30 段重复），做一次哈希压缩，
	// 避免在 map 里存放大字符串。
	sum := sha256.Sum256([]byte(key))
	h := hex.EncodeToString(sum[:16])

	e.prefixQueries.Add(1)

	e.prefixMu.Lock()
	defer e.prefixMu.Unlock()
	if e.prefixLRU == nil {
		e.prefixLRU = make(map[string]struct{}, e.prefixCapacity)
	}
	if _, ok := e.prefixLRU[h]; ok {
		e.cacheHits.Add(1)
		return h, true
	}
	// 未命中：登记该前缀；容量满时按 FIFO 淘汰最旧的。
	if len(e.prefixOrder) >= e.prefixCapacity {
		old := e.prefixOrder[0]
		e.prefixOrder = e.prefixOrder[1:]
		delete(e.prefixLRU, old)
	}
	e.prefixLRU[h] = struct{}{}
	e.prefixOrder = append(e.prefixOrder, h)
	return h, false
}

func (e *Engine) requestPrefixBlocks(body []byte, model string) []string {
	if e.prefixCapacity <= 0 {
		return nil
	}
	return prefix.BuildBlockChain(normalizedPrefixMessages(body), model, e.prefixCacheBlockRunes).Keys()
}

func normalizedPrefixMessages(body []byte) []byte {
	var request struct {
		Messages json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(body, &request); err != nil {
		return nil
	}
	normalized, err := cache.NormalizeMessages(request.Messages)
	if err != nil {
		return nil
	}
	return normalized
}

func (e *Engine) storeAssistantPrefix(ctx context.Context, request *chatRequest, reply string) {
	if len(request.prefixMessages) == 0 || ctx.Err() != nil || request.finishReason() != "stop" {
		return
	}
	messages := prefix.ExtendMessages(request.prefixMessages, cache.NormalizeAssistantTurn(reply))
	e.storePrefixBlocks(request.Model, prefix.BuildBlockChain(messages, request.Model, e.prefixCacheBlockRunes).Keys())
}

func (e *Engine) cachedPrefixBlocks(keys []string) int {
	e.prefixMu.Lock()
	defer e.prefixMu.Unlock()

	hits := 0
	for _, key := range keys {
		entry := e.prefixBlockEntries[key]
		if entry == nil {
			break
		}
		e.prefixBlockLRU.MoveToFront(entry)
		hits++
	}
	e.prefixQueries.Add(int64(len(keys)))
	e.cacheHits.Add(int64(hits))
	return hits
}

func (e *Engine) prefixBlockCapacity() int {
	const blocksPerPrefix = 16
	const maxStoredBlocks = 65536
	if e.prefixCacheBlockRunes <= 0 || e.prefixCapacity <= 0 {
		return 0
	}
	return min(e.prefixCapacity, maxStoredBlocks/blocksPerPrefix) * blocksPerPrefix
}

func (e *Engine) storePrefixBlocks(model string, keys []string) {
	capacity := e.prefixBlockCapacity()
	if capacity == 0 {
		return
	}

	e.prefixMu.Lock()
	defer e.prefixMu.Unlock()
	if e.prefixBlockEntries == nil {
		e.prefixBlockEntries = make(map[string]*list.Element)
	}
	var stored []string
	var removed map[string][]string
	// Retain a usable prefix when a single request exceeds the pool capacity.
	for _, key := range keys[:min(len(keys), capacity)] {
		if entry := e.prefixBlockEntries[key]; entry != nil {
			e.prefixBlockLRU.MoveToFront(entry)
			continue
		}
		if len(e.prefixBlockEntries) == capacity {
			oldest := e.prefixBlockLRU.Back()
			oldKey := oldest.Value.(string)
			delete(e.prefixBlockEntries, oldKey)
			e.prefixBlockLRU.Remove(oldest)
			if e.kvEvents != nil {
				if removed == nil {
					removed = make(map[string][]string)
				}
				owner := e.kvEvents.owners[oldKey]
				removed[owner] = append(removed[owner], oldKey)
				delete(e.kvEvents.owners, oldKey)
			}
		}
		e.prefixBlockEntries[key] = e.prefixBlockLRU.PushFront(key)
		if e.kvEvents != nil {
			e.kvEvents.owners[key] = model
			stored = append(stored, key)
		}
	}
	for owner, keys := range removed {
		e.emitKVEventLocked(prefix.BlockRemoved, owner, keys)
	}
	if len(stored) != 0 {
		e.emitKVEventLocked(prefix.BlockStored, model, stored)
	}
}

// tpotForCurrentLoad 返回当前应使用的每 Token 耗时。
//
// This applies the selected Mock sensitivity curve to whole-request inflight.
// The count includes queue, prefill, and decode; it is not a decode-only batch
// size measurement. The curve is an experimental assumption, not a calibrated
// model of a real inference engine.
//
//	inflight ≤ threshold → TPOT = base TPOT
//	inflight > threshold → TPOT grows linearly, up to the configured multiplier
func (e *Engine) tpotForCurrentLoad() time.Duration {
	cfg := e.runtimeConfig()
	if cfg.tpot <= 0 {
		return 0
	}
	if e.tpotBatchThreshold <= 0 || e.tpotBatchSlope <= 0 {
		// 未配置批处理效应：退化为恒定 TPOT（与旧版本行为一致）。
		return cfg.tpot
	}

	inflight := e.inflight.Load()
	if inflight <= int64(e.tpotBatchThreshold) {
		return cfg.tpot
	}

	extra := float64(inflight - int64(e.tpotBatchThreshold))
	multiple := 1.0 + extra*e.tpotBatchSlope
	if e.tpotMaxMultiple > 0 && multiple > e.tpotMaxMultiple {
		multiple = e.tpotMaxMultiple
	}
	return time.Duration(float64(cfg.tpot) * multiple)
}

// estimatePromptTokens 用近似方式估算输入 Token 数。
//
// 刻意不做真实分词：Mock 的目的是复现时延与并发行为，不是复现 tokenizer。
// 估算规则为 中文按 1 字 ≈ 1 token、英文按 4 字符 ≈ 1 token，量级足够用于
// 上下文长度分桶与日志。
func estimatePromptTokens(msgs []chatMessage) int {
	total := 0
	for _, m := range msgs {
		s := ""
		switch c := m.Content.(type) {
		case string:
			s = c
		case []any:
			// 多模态内容：只统计文本片段，图片按固定 256 token 计。
			for _, part := range c {
				if pm, ok := part.(map[string]any); ok {
					if t, ok := pm["text"].(string); ok {
						s += t
					}
					if pm["type"] == "image_url" {
						total += 256
					}
				}
			}
		}
		for _, r := range s {
			if r > 0x2E80 { // CJK 及全角区
				total++
			} else {
				total += 1
			}
		}
		total += 4 // 每条消息的固定包装开销
	}
	// 英文按字符数折半近似（真实 tokenizer 约 4 字符/token，此处取保守值）。
	return total/2 + 1
}
