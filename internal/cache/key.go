// --- 模块边界声明 ---
// 模块: M8 多级缓存 (internal/cache/)
// 职责: 缓存键构造、可缓存性门控、L1 内存 / L2 Redis 读写、SingleFlight 合并。
// 允许修改: 本文件、internal/cache/ 下的文件、config/*.yaml 中的 cache 段。
// 禁止修改: 键格式（命名空间 + 摘要算法）是对外契约——跨副本共享 L2 依赖它；
//           其他模块不得自行拼接缓存键，必须调用本包的键构造函数。
// 接口文档: docs/interfaces/cache.md
// 改接口时必须同步: docs/interfaces/cache.md 与 docs/interfaces/prefix.md（共享键前缀）
// ---

// Package cache 实现多级缓存。
//
// 赛题要求"针对重复的系统提示词（System Prompt）或高频问答，设计一套应用层
// 或推理层的前缀缓存（Prefix Cache）机制，以减少重复计算"。本包负责应用层
// 部分，按离请求的距离分三层：
//
//	L1 本机热缓存  : 进程内 LRU + TTL + TinyLFU 准入，保护 L2
//	L2 分布式缓存  : 跨网关副本共享，默认内嵌实现，装了 Redis 可切换
//	L3 语义缓存    : ECHO-32 证据约束的向量/稀疏检索与重排，可选能力
//	推理层 Prefix  : 由 vLLM 管理 KV 状态，网关负责亲和路由（P3 接入）
//
// 一个贯穿全包的设计原则：**缓存必须默认保守**。
// 任何无法确定是否安全的请求都应当绕过缓存，而不是赌它安全。
// 缓存的收益是可选的，但一次错误的缓存命中会直接输出错误答案，
// 在评分标准里属于一票否决级的问题。
package cache

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// KeyInput 是构造缓存键所需的全部信息。
//
// 为什么需要这么多字段：任何一个能改变模型输出的因素都必须进入键，
// 否则会串答案。这是缓存正确性的第一道也是最重要的一道防线。
type KeyInput struct {
	// TenantID 租户标识。必须入键，否则跨租户串答案。
	TenantID string

	// Model 是对外模型名（不是后端模型名）。
	// 用对外名而非后端名：同一对外模型可能因扩缩容切换到不同后端实例，
	// 若用后端名，扩容后缓存会全部失效。
	Model string

	// ModelRevision 模型版本/权重版本。换版本必须换命名空间。
	ModelRevision string

	// NormalizedMessages 是规范化后的 messages 字节。
	NormalizedMessages []byte

	// Parameters 是全部影响输出的生成参数。
	Parameters GenerationParams

	// Extra 是额外的命名空间维度，例如知识库版本、安全策略版本。
	Extra map[string]string
	tags  *tagBinding
}

// GenerationParams 是影响生成结果的参数集合。
//
// 每一项都必须参与缓存键。哪怕只漏掉一个 top_p，两条请求就可能返回
// 不同的答案却共享同一份缓存，形成最难排查的一类错误。
type GenerationParams struct {
	Temperature      *float64
	TopP             *float64
	MaxTokens        *int
	Stop             []string
	PresencePenalty  *float64
	FrequencyPenalty *float64
	Seed             *int64
	// Tools 与 ResponseFormat 按规范化后的字节参与键计算。
	Tools          []byte
	ResponseFormat []byte
	// N 是候选数量，会影响返回结构。
	N *int
	// LogitBias 等长尾参数按原始字节参与，避免遗漏。
	Extra []byte
}

// HasToolChoice checks presence, including null, without changing the cache key.
func (p GenerationParams) HasToolChoice() bool {
	if !bytes.Contains(p.Extra, []byte(`"tool_choice":`)) {
		return false
	}
	var extra map[string]json.RawMessage
	err := json.Unmarshal(p.Extra, &extra)
	_, present := extra["tool_choice"]
	return err != nil || present
}

// Key 是缓存键的最终形态。
type Key struct {
	readOnlyToolScope bool
	tags              *tagBinding
	// Hash 是完整键的 SHA-256 十六进制值。
	Hash string
	// Namespace 是版本化命名空间，用于批量失效。
	Namespace string
	// PromptHash 仅基于规范化提示词，供前缀亲和目录复用。
	PromptHash string
	// ModelScope 标识一个对外模型，用于版本围栏的定向 L1 失效。
	// 它不参与最终存储键，也不暴露租户或模型原文。
	ModelScope string
	// VersionScope 标识 ModelRevision 对应的版本围栏。
	// Store 与 Lookup 会用它拒绝已被切换掉的旧版本请求。
	VersionScope string
}

// String 返回可直接用作缓存键的字符串。
func (k Key) String() string {
	return k.Namespace + ":" + k.Hash
}

// BuildKey 构造缓存键。
//
// 实现上刻意选择"把各维度拼成确定性 JSON 再哈希"，而不是手工拼接字符串：
// 手工拼接极易产生歧义（例如字段值里含分隔符时 "a:b" + "c" 与 "a" + "b:c"
// 会撞键），而 JSON 的引号与转义天然消除了这种歧义。
func BuildKey(in KeyInput) (Key, error) {
	// 参数按固定字段顺序写入，保证同样的参数总是产生同样的字节序列。
	paramDoc := struct {
		Temperature      *float64        `json:"temperature,omitempty"`
		TopP             *float64        `json:"top_p,omitempty"`
		MaxTokens        *int            `json:"max_tokens,omitempty"`
		Stop             []string        `json:"stop,omitempty"`
		PresencePenalty  *float64        `json:"presence_penalty,omitempty"`
		FrequencyPenalty *float64        `json:"frequency_penalty,omitempty"`
		Seed             *int64          `json:"seed,omitempty"`
		N                *int            `json:"n,omitempty"`
		Tools            json.RawMessage `json:"tools,omitempty"`
		ResponseFormat   json.RawMessage `json:"response_format,omitempty"`
		Extra            json.RawMessage `json:"extra,omitempty"`
	}{
		Temperature:      in.Parameters.Temperature,
		TopP:             in.Parameters.TopP,
		MaxTokens:        in.Parameters.MaxTokens,
		Stop:             in.Parameters.Stop,
		PresencePenalty:  in.Parameters.PresencePenalty,
		FrequencyPenalty: in.Parameters.FrequencyPenalty,
		Seed:             in.Parameters.Seed,
		N:                in.Parameters.N,
	}
	// 空切片与 nil 必须产生相同的表示，否则同一请求两次调用会算出不同的键。
	if len(in.Parameters.Tools) > 0 {
		paramDoc.Tools = json.RawMessage(in.Parameters.Tools)
	}
	if len(in.Parameters.ResponseFormat) > 0 {
		paramDoc.ResponseFormat = json.RawMessage(in.Parameters.ResponseFormat)
	}
	if len(in.Parameters.Extra) > 0 {
		paramDoc.Extra = json.RawMessage(in.Parameters.Extra)
	}

	paramBytes, err := json.Marshal(paramDoc)
	if err != nil {
		return Key{}, fmt.Errorf("序列化生成参数失败: %w", err)
	}

	// Extra 命名空间维度按键名排序，保证 map 遍历顺序不影响结果。
	extraKeys := make([]string, 0, len(in.Extra))
	for k := range in.Extra {
		extraKeys = append(extraKeys, k)
	}
	sort.Strings(extraKeys)
	extraPairs := make([][2]string, 0, len(extraKeys))
	for _, k := range extraKeys {
		extraPairs = append(extraPairs, [2]string{k, in.Extra[k]})
	}

	doc := struct {
		V        int             `json:"v"`
		Tenant   string          `json:"tenant"`
		Model    string          `json:"model"`
		Revision string          `json:"revision"`
		Messages json.RawMessage `json:"messages"`
		Params   json.RawMessage `json:"params"`
		Extra    [][2]string     `json:"extra,omitempty"`
	}{
		// 键格式版本号：未来若调整键结构，改这个值即可让全部旧缓存自然失效，
		// 不需要手动清理。
		V:        1,
		Tenant:   in.TenantID,
		Model:    in.Model,
		Revision: in.ModelRevision,
		Messages: json.RawMessage(in.NormalizedMessages),
		Params:   paramBytes,
		Extra:    extraPairs,
	}

	raw, err := json.Marshal(doc)
	if err != nil {
		return Key{}, fmt.Errorf("序列化缓存键失败: %w", err)
	}

	sum := sha256.Sum256(raw)
	promptSum := sha256.Sum256(doc.Messages)

	return Key{
		tags:              in.tags,
		readOnlyToolScope: in.Extra[exactReadOnlyToolScope] == "v1",
		Hash:              hex.EncodeToString(sum[:]),
		Namespace:         buildNamespace(in.TenantID, in.Model, in.ModelRevision),
		PromptHash:        hex.EncodeToString(promptSum[:]),
		ModelScope:        modelScope(in.Model),
		VersionScope:      versionScope(in.Model, in.ModelRevision),
	}, nil
}

// modelScope 与 versionScope 仅用于进程内版本围栏和跨副本失效消息。
// 两者使用稳定哈希，避免把模型名或版本原文带入 Redis Pub/Sub 通道。
func modelScope(model string) string {
	return "m:" + shortHash(model, 32)
}

func versionScope(model, revision string) string {
	return "v:" + shortHash(model+"\x00"+revision, 32)
}

// buildNamespace 构造版本化命名空间。
//
// 命名空间的作用：模型版本、知识库版本变化时，只需切换命名空间即可让
// 旧缓存整体失效，无需全量扫描删除（对应任务书 9.2 的一致性策略）。
func buildNamespace(tenant, model, revision string) string {
	// 命名空间只用短哈希，避免键过长；同时保留可读前缀便于排查。
	h := sha256.Sum256([]byte(tenant + "\x00" + model + "\x00" + revision))
	return "rc:" + shortHash(tenant+"|"+model+"|"+revision, 8) + ":" + hex.EncodeToString(h[:])[:8]
}

// ShortHash 生成短哈希，供租户标识等需要固定长度前缀的场景使用。
func ShortHash(s string, n int) string {
	return shortHash(s, n)
}

// shortHash 生成用于可读前缀的短哈希。
func shortHash(s string, n int) string {
	sum := sha256.Sum256([]byte(s))
	h := hex.EncodeToString(sum[:])
	if n > len(h) {
		n = len(h)
	}
	return h[:n]
}

// NormalizeMessages 规范化 messages 数组，使语义相同但书写不同的请求
// 产生相同的字节序列，从而共享缓存。
//
// 规范化范围刻意保持"最小且安全"：
//   - 字段按固定顺序重排、key 排序；
//   - 去除无意义的空白差异（首尾空白、多余空行）；
//   - **不**做改写、同义替换、大小写折叠等激进行为。
//
// 之所以保守：过度规范化会让"看起来一样但实际不同"的请求撞键，
// 例如把大小写折叠会改变代码类问题的答案。缓存正确性优先于命中率。
func NormalizeMessages(raw []byte) ([]byte, error) {
	var msgs []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &msgs); err != nil {
		return nil, fmt.Errorf("messages 不是合法数组: %w", err)
	}

	// 需要保留的字段，按固定顺序排列。
	// 顺序固定是必须的：JSON 对象在 Go 中是无序 map，
	// 每次序列化若顺序不同，哈希就会不同，缓存将全部失效。
	fieldOrder := []string{
		"role", "content", "name", "tool_call_id", "tool_calls", "function_call", "refusal",
	}

	out := make([]byte, 0, len(raw))
	out = append(out, '[')
	for i, m := range msgs {
		if i > 0 {
			out = append(out, ',')
		}
		out = appendNormalizedMessage(out, m, fieldOrder)
	}
	out = append(out, ']')
	// Keep encoding/json's compaction and HTML escaping for raw fields.
	return json.Marshal(json.RawMessage(out))
}

// NormalizeAssistantTurn matches the role/content representation in NormalizeMessages.
func NormalizeAssistantTurn(reply string) []byte {
	reply = trimConservative(reply)
	if reply == "" {
		return nil
	}
	out, _ := json.Marshal([1]struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	}{{Role: "assistant", Content: reply}})
	return out
}

func appendNormalizedMessage(out []byte, m map[string]json.RawMessage, fieldOrder []string) []byte {
	out = append(out, '{')
	first := true
	for _, key := range fieldOrder {
		v, ok := m[key]
		if !ok {
			continue
		}
		if !first {
			out = append(out, ',')
		}
		first = false
		out = append(out, '"')
		out = append(out, key...)
		out = append(out, '"', ':')
		if key == "content" {
			out = appendNormalizedContent(out, v)
		} else {
			out = append(out, v...)
		}
	}

	var rest []string
	for k := range m {
		if !containsString(fieldOrder, k) {
			rest = append(rest, k)
		}
	}
	sort.Strings(rest)
	for _, k := range rest {
		if !first {
			out = append(out, ',')
		}
		first = false
		kb, _ := json.Marshal(k)
		out = append(out, kb...)
		out = append(out, ':')
		out = append(out, m[k]...)
	}
	return append(out, '}')
}

func appendNormalizedContent(out []byte, v json.RawMessage) []byte {
	// RawMessage came from a successful unmarshal of the enclosing object.
	switch v[0] {
	case '"':
		var text string
		_ = json.Unmarshal(v, &text)
		encoded, _ := json.Marshal(trimConservative(text))
		return append(out, encoded...)
	case 'n':
		// Decoding null into the legacy string target produced an empty string.
		return append(out, '"', '"')
	case '[':
		var parts []map[string]json.RawMessage
		if json.Unmarshal(v, &parts) == nil {
			out = append(out, '[')
			for i, part := range parts {
				if i > 0 {
					out = append(out, ',')
				}
				if image, ok := part["image_url"]; ok && toolText(part["type"]) == "image_url" {
					part["image_url"] = normalizeImageURL(image)
				}
				out = appendNormalizedMessage(out, part, []string{"type", "text", "image_url"})
			}
			return append(out, ']')
		}
	}
	return append(out, v...)
}

// trimConservative 只做安全的空白规范化。
//
// 只去掉每行行尾空白与首尾整体空白，**不**合并行内空白：
// 行内空白在代码、表格、对齐文本里是有语义的，合并会改变答案。
func trimConservative(s string) string {
	s = strings.TrimSpace(s)
	if !strings.Contains(s, "\n") {
		return s
	}
	lines := strings.Split(s, "\n")
	for i, line := range lines {
		lines[i] = strings.TrimRight(line, " \t\r")
	}
	return strings.TrimSpace(strings.Join(lines, "\n"))
}

// containsString 判断切片中是否包含某字符串。
func containsString(xs []string, target string) bool {
	for _, x := range xs {
		if x == target {
			return true
		}
	}
	return false
}

// ExtractParams 从原始请求体中提取影响生成的参数。
func ExtractParams(body []byte) (GenerationParams, error) {
	var raw map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber() // 保留数字精度，避免大整数被转成浮点后失真
	if err := dec.Decode(&raw); err != nil {
		return GenerationParams{}, fmt.Errorf("解析请求体失败: %w", err)
	}
	return ExtractParamsFromFields(raw)
}

// ExtractParamsFromFields decodes generation parameters from validated raw JSON object fields.
// The returned parameters own all the bytes they retain.
func ExtractParamsFromFields(raw map[string]json.RawMessage) (GenerationParams, error) {
	var p GenerationParams

	// Discarding an invalid known field would give it the same cache identity
	// as an omitted field, even though the original body reaches the backend.
	// Decode optional pointers so JSON null remains equivalent to omission.
	for _, field := range []struct {
		name   string
		target any
	}{
		{"temperature", &p.Temperature}, {"top_p", &p.TopP},
		{"presence_penalty", &p.PresencePenalty}, {"frequency_penalty", &p.FrequencyPenalty},
		{"max_tokens", &p.MaxTokens}, {"n", &p.N}, {"seed", &p.Seed},
	} {
		if value, ok := raw[field.name]; ok {
			if err := json.Unmarshal(value, field.target); err != nil {
				return GenerationParams{}, fmt.Errorf("生成参数 %s 类型无效: %w", field.name, err)
			}
		}
	}
	if v, ok := raw["stop"]; ok {
		var stops []*string
		if err := json.Unmarshal(v, &stops); err == nil {
			for _, stop := range stops {
				if stop == nil {
					return GenerationParams{}, fmt.Errorf("生成参数 stop 数组只能包含字符串")
				}
				p.Stop = append(p.Stop, *stop)
			}
			// stop 的顺序不影响语义，排序后参与键计算，
			// 避免 ["a","b"] 与 ["b","a"] 被当成不同请求。
			sort.Strings(p.Stop)
		} else {
			// 也可能是单个字符串形式。
			var one string
			if err := json.Unmarshal(v, &one); err == nil {
				p.Stop = []string{one}
			} else {
				return GenerationParams{}, fmt.Errorf("生成参数 stop 必须是字符串或字符串数组: %w", err)
			}
		}
	}
	if v, ok := raw["tools"]; ok {
		norm, err := canonicalJSON(v)
		if err != nil {
			return GenerationParams{}, err
		}
		p.Tools = norm
	}
	if v, ok := raw["response_format"]; ok {
		norm, err := canonicalJSON(v)
		if err != nil {
			return GenerationParams{}, err
		}
		p.ResponseFormat = norm
	}

	// 长尾参数：收集所有已知参数之外、可能影响输出的字段。
	// 宁可多算进键里（降低命中率），也不要漏算（产生错误答案）。
	known := map[string]bool{
		"model": true, "messages": true, "stream": true, "stream_options": true,
		"temperature": true, "top_p": true, "max_tokens": true, "n": true,
		"seed": true, "stop": true, "tools": true, "response_format": true,
		"presence_penalty": true, "frequency_penalty": true,
		// user 字段只是调用方标识，不影响生成结果，排除它可提升命中率。
		"user": true,
	}
	rest := make(map[string]json.RawMessage)
	for k, v := range raw {
		if !known[k] {
			rest[k] = v
		}
	}
	if len(rest) > 0 {
		norm, err := canonicalJSONMap(rest)
		if err != nil {
			return GenerationParams{}, err
		}
		p.Extra = norm
	}

	return p, nil
}

// canonicalJSON 生成确定性的 JSON 表示（对象键排序）。
//
// 直接 json.Marshal 一个 map 在 Go 中其实已经按键排序，但嵌套结构中的
// 数字表示（1 vs 1.0）和空白仍可能不同，因此统一走一遍解码-重编码。
func canonicalJSON(raw json.RawMessage) ([]byte, error) {
	var v any
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("规范化 JSON 失败: %w", err)
	}
	return json.Marshal(v)
}

// canonicalJSONMap 规范化 map[string]RawMessage。
func canonicalJSONMap(m map[string]json.RawMessage) ([]byte, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var sb strings.Builder
	sb.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			sb.WriteByte(',')
		}
		kb, err := json.Marshal(k)
		if err != nil {
			return nil, err
		}
		sb.Write(kb)
		sb.WriteByte(':')
		norm, err := canonicalJSON(m[k])
		if err != nil {
			return nil, err
		}
		sb.Write(norm)
	}
	sb.WriteByte('}')
	return []byte(sb.String()), nil
}
