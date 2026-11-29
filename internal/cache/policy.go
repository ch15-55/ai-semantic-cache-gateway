package cache

import (
	"regexp"
	"strings"
)

// Decision 表示一次可缓存性判定的结果。
type Decision struct {
	// Allowed 为 true 才允许写入/读取缓存。
	Allowed bool
	// Reason 说明判定依据，会写入访问日志。
	// 这个字段是刻意设计的：缓存为什么没命中，是排查性能问题时的第一个问题。
	Reason string
	// Sensitive 标记是否命中了敏感内容规则。
	Sensitive bool
	// BypassOnly 表示"只读不写"：允许用已有缓存，但不写入新条目。
	// 用于时效性内容——命中旧缓存总比完全不缓存好，但不能把旧答案固化下来。
	BypassOnly  bool
	ToolOutcome ToolPolicyOutcome
}

// Policy 是可缓存性门控规则。
//
// 为什么必须有这层门控：整答缓存的收益很大，但一旦命中错误答案是
// 不可挽回的（客户端已经拿到错误内容）。因此必须有一处集中的、可审计的
// 规则来决定"什么能缓存"，而不是散落在各处的 if 判断。
type Policy struct {
	RequireExplicitTemperature bool
	// Enabled 总开关。
	Enabled bool
	// AllowNonZeroTemperature 允许缓存 temperature>0 的请求。
	// 默认 false：省略 temperature 时后端默认值未知，temperature>0 时期望随机性，
	// 返回缓存结果是语义错误，不只是性能取舍。
	AllowNonZeroTemperature bool
	// TemperatureThreshold 是允许缓存的最大 temperature（含）。
	// 仅在 AllowNonZeroTemperature 为 true 时生效。
	TemperatureThreshold float64
	// DenyTools 禁止缓存带工具调用的请求。默认 true：
	// 工具调用结果依赖外部状态，复用会导致调用方拿到过期的工具结果。
	DenyTools                     bool
	ReadOnlyTools                 []string
	AutoDetectReadonlyAnnotations bool
	// DenyResponseFormat 禁止缓存要求结构化输出的请求。
	// 默认 false：JSON 输出同样是确定性的，缓存是安全的。
	DenyResponseFormat bool
	// SensitivePatterns 是敏感内容正则，命中即不缓存。
	SensitivePatterns []*regexp.Regexp
	// SensitiveBypassOnly 为 true 时，命中敏感规则的请求只读不写。
	SensitiveBypassOnly bool
	// DenyStream 禁止缓存流式请求。
	//
	// 默认 false，但要注意：流式响应的"完整内容"需要收集所有 chunk 才能
	// 写入缓存，这会引入额外的内存与延迟。当前实现收集并以非流式形式回放——
	// 命中时直接一次性返回完整内容（客户端仍能用 stream 语义解析）。
	DenyStream bool
	// MaxCacheableTokens 超过该上下文长度的请求不缓存。0 表示不限制。
	// 理由：超长请求的响应体很大，缓存它们会快速挤占内存与带宽，
	// 而这类请求本身重复率低，缓存收益不划算。
	MaxCacheableTokens int
}

// DefaultPolicy 返回默认门控策略。
//
// 默认值一律偏保守：宁可少缓存，不可缓存错。
func DefaultPolicy() Policy {
	return Policy{
		Enabled:                 true,
		AllowNonZeroTemperature: false,
		TemperatureThreshold:    0,
		DenyTools:               true,
		DenyResponseFormat:      false,
		SensitivePatterns:       defaultSensitivePatterns(),
		SensitiveBypassOnly:     false,
		DenyStream:              false,
		MaxCacheableTokens:      0,
	}
}

// defaultSensitivePatterns 返回默认的敏感内容识别规则。
//
// 这些规则的目的是"宁可误判也不缓存"。误判的代价是该请求没走缓存（只损失性能），
// 漏判的代价是敏感数据被写进跨租户共享的缓存（安全事件）。
// 因此规则刻意偏宽松，且只需要粗粒度识别，不追求精确。
func defaultSensitivePatterns() []*regexp.Regexp {
	patterns := defaultSensitivePatternText

	out := make([]*regexp.Regexp, 0, len(patterns))
	for _, p := range patterns {
		// 编译失败说明正则写错，属于开发期问题；跳过并保持其余规则生效，
		// 比整个策略构造失败更合理。
		if re, err := regexp.Compile(p); err == nil {
			out = append(out, re)
		}
	}
	return out
}

// Check 判定一条请求是否可缓存。
//
// 判定顺序按"代价从低到高、命中率影响从大到小"排列，
// 使最常见的拒绝原因能最快返回，日志里的 reason 也更有信息量。
func (p Policy) Check(in CheckInput) Decision {
	if !p.Enabled {
		return Decision{Allowed: false, Reason: "缓存总开关已关闭"}
	}
	tool := p.checkToolPolicy(in)
	decision := p.check(in, tool)
	decision.ToolOutcome = tool
	return decision
}

func (p Policy) check(in CheckInput, tool ToolPolicyOutcome) Decision {
	// --- 1. 参数层面的确定性 ---
	// An omitted value delegates to the backend's possibly random default.
	if p.RequireExplicitTemperature && in.Temperature == nil {
		return Decision{Reason: "temperature must be explicit for caching"}
	}
	if in.Temperature == nil || *in.Temperature > 0 {
		if !p.AllowNonZeroTemperature {
			return Decision{
				Allowed: false,
				Reason:  "temperature>0 的请求具有随机性，缓存会改变语义",
			}
		}
		if in.Temperature != nil && *in.Temperature > p.TemperatureThreshold {
			return Decision{
				Allowed: false,
				Reason:  "temperature 超过可缓存阈值",
			}
		}
	}

	// --- 2. 工具调用 ---
	if tool != "" && tool != ToolAllowedReadOnly {
		return Decision{
			Allowed: false,
			Reason:  "请求包含工具调用，结果依赖外部状态，不可跨请求复用",
		}
	}

	if p.DenyResponseFormat && len(in.ResponseFormat) > 0 {
		return Decision{
			Allowed: false,
			Reason:  "策略禁止缓存结构化输出请求",
		}
	}

	// --- 3. 流式 ---
	if p.DenyStream && in.Stream {
		return Decision{
			Allowed: false,
			Reason:  "策略禁止缓存流式请求",
		}
	}

	// --- 4. 上下文长度 ---
	if p.MaxCacheableTokens > 0 && in.EstimatedTokens > p.MaxCacheableTokens {
		return Decision{
			Allowed: false,
			Reason:  "上下文长度超过可缓存上限，响应体过大且重复率低",
		}
	}

	// --- 5. 显式绕过标记 ---
	// 调用方可以通过 header 显式要求绕过缓存（例如前端"重新生成"按钮）。
	if in.ForceBypass {
		return Decision{
			Allowed: false,
			Reason:  "调用方显式要求绕过缓存",
		}
	}

	// --- 6. 敏感内容 ---
	// 放在最后，因为它需要扫描文本，是开销最高的一项。
	// 默认规则先做必要条件预筛：没有触发字节时正则一定不匹配。
	// 自定义规则无法证明预筛完备，仍逐条匹配。
	if len(p.SensitivePatterns) > 0 && len(in.Text) > 0 &&
		(!defaultSensitiveSet(p.SensitivePatterns) || sensitivePatternMayMatch(in.Text)) {
		for _, re := range p.SensitivePatterns {
			if re.MatchString(in.Text) {
				if p.SensitiveBypassOnly {
					return Decision{
						Allowed:    true,
						BypassOnly: true,
						Sensitive:  true,
						Reason:     "命中敏感内容规则，仅允许读取已有缓存，不写入新条目",
					}
				}
				return Decision{
					Allowed:   false,
					Sensitive: true,
					Reason:    "命中敏感内容规则，禁止缓存以避免敏感数据跨请求留存",
				}
			}
		}
	}

	return Decision{Allowed: true, Reason: "可缓存"}
}

func hasTools(tools []byte) bool {
	switch strings.TrimSpace(string(tools)) {
	case "", "[]", "null":
		return false
	default:
		return true
	}
}

// CheckInput 是可缓存性判定所需的输入。
type CheckInput struct {
	Temperature     *float64
	Tools           []byte
	HasToolChoice   bool
	ToolChoice      []byte
	Messages        []byte
	legacyTools     bool
	ResponseFormat  []byte
	Stream          bool
	EstimatedTokens int
	ForceBypass     bool
	// Text 是所有待扫描的文本内容（提示词拼接）。
	Text string
}

var defaultSensitivePatternText = []string{
	`(?i)\b(sk|pk|api[_-]?key|secret|token|password|passwd|pwd)\s*[:=]\s*\S{8,}`,
	`(?i)\bbearer\s+[A-Za-z0-9\-._~+/]{16,}`,
	`(?i)-----BEGIN\s+(RSA|EC|OPENSSH|PGP)?\s*PRIVATE KEY-----`,
	`\b[1-9]\d{5}(19|20)\d{2}(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])\d{3}[\dXx]\b`,
	`\b1[3-9]\d{9}\b`,
	`\b\d{16,19}\b`,
	`\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b`,
}

func defaultSensitiveSet(ps []*regexp.Regexp) bool {
	if len(ps) != len(defaultSensitivePatternText) {
		return false
	}
	for i, re := range ps {
		if re == nil || re.String() != defaultSensitivePatternText[i] {
			return false
		}
	}
	return true
}

// sensitivePatternMayMatch reports whether defaultSensitivePatterns can match.
// It is a necessary condition only: a true result still runs the real regex.
// A false result means every default pattern misses, so the scan can be skipped.
func sensitivePatternMayMatch(text string) bool {
	// Scan bytes once. Only a possible word start needs a bounded comparison;
	// repeated full-text scans and Unicode decoding dominate long prompts.
	digits := 0
	for i := 0; i < len(text); i++ {
		c := text[i]
		if c >= '0' && c <= '9' {
			digits++
			if digits >= 11 {
				return true
			}
		} else {
			digits = 0
		}
		// The original regex handles Unicode simple folds of ASCII K and S.
		if c == '@' || c == 0xe2 && strings.HasPrefix(text[i:], "K") || c == 0xc5 && strings.HasPrefix(text[i:], "ſ") {
			return true
		}
		switch c | 0x20 {
		case 'b':
			if hasFoldASCIIPrefix(text[i:], "bearer") {
				return true
			}
		case 'p':
			for _, word := range [...]string{"private key", "password", "passwd", "pwd", "pk"} {
				if hasFoldASCIIPrefix(text[i:], word) {
					return true
				}
			}
		case 'a':
			for _, word := range [...]string{"apikey", "api_key", "api-key"} {
				if hasFoldASCIIPrefix(text[i:], word) {
					return true
				}
			}
		case 's':
			if hasFoldASCIIPrefix(text[i:], "secret") || hasFoldASCIIPrefix(text[i:], "sk") {
				return true
			}
		case 't':
			if hasFoldASCIIPrefix(text[i:], "token") {
				return true
			}
		}
	}
	return false
}

func hasFoldASCIIPrefix(text, lower string) bool {
	if len(text) < len(lower) {
		return false
	}
	return containsFoldASCII(text[:len(lower)], lower)
}

func hasDigitRun(text string, n int) bool {
	run := 0
	for i := 0; i < len(text); i++ {
		c := text[i]
		if c >= '0' && c <= '9' {
			run++
			if run >= n {
				return true
			}
			continue
		}
		run = 0
	}
	return false
}

func containsFoldASCII(text, lower string) bool {
	n := len(lower)
	if n == 0 || len(text) < n {
		return false
	}
	for i := 0; i+n <= len(text); i++ {
		matched := true
		for j := 0; j < n; j++ {
			c := text[i+j]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != lower[j] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

// CollectText 把 messages 中的文本内容拼起来，供敏感内容扫描使用。
//
// 只提取文本，不包含图片等二进制内容：图片无法用正则识别敏感信息，
// 且真实场景中图片本身通常不含密钥。
func CollectText(normalizedMessages []byte) string {
	var sb strings.Builder
	sb.Grow(len(normalizedMessages))
	sb.Write(normalizedMessages)
	return sb.String()
}
