package estimate

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestEstimateSimpleStringMessage(t *testing.T) {
	e := New()
	body, _ := json.Marshal(map[string]any{
		"model": "m1",
		"messages": []map[string]string{
			{"role": "user", "content": "hello world"},
		},
	})
	got := e.EstimateContextTokens("m1", body)
	if got <= 0 {
		t.Fatalf("估算值应大于 0，实际 %d", got)
	}
}

// TestEstimateChineseHigherThanEnglish 验证中文被计为更多 token。
//
// 中文信息密度高但 token 效率低，同样字符数下中文消耗的 token 更多。
// 若两者按同一比例估算，长中文请求的容量判断会严重偏低。
func TestEstimateChineseHigherThanEnglish(t *testing.T) {
	zh := strings.Repeat("中", 100)
	en := strings.Repeat("a", 100)

	zhTokens := TextTokens(zh)
	enTokens := TextTokens(en)

	if zhTokens <= enTokens {
		t.Errorf("100 个中文字符应比 100 个英文字符估算出更多 token：中文 %d，英文 %d",
			zhTokens, enTokens)
	}
}

// TestEstimateEmptyBody 验证空请求体返回 0。
func TestEstimateEmptyBody(t *testing.T) {
	e := New()
	if got := e.EstimateContextTokens("m1", nil); got != 0 {
		t.Errorf("空请求体应返回 0，实际 %d", got)
	}
}

// TestEstimateMalformedJSONIsConservative 验证畸形 JSON 返回保守估计而非 0。
//
// 返回 0 会让容量校验形同虚设：一个畸形但体积巨大的请求会被放行到
// 容量不足的实例上，直接导致后端失败。
func TestEstimateMalformedJSONIsConservative(t *testing.T) {
	e := New()
	body := []byte(strings.Repeat("x", 4000)) // 不是合法 JSON
	got := e.EstimateContextTokens("m1", body)
	if got <= 0 {
		t.Fatalf("畸形 JSON 应返回保守估计而非 0，实际 %d", got)
	}
	// 4KB 数据至少应估算出上百 token 的量级。
	if got < 100 {
		t.Errorf("保守估计偏低：4KB 数据只估出 %d token", got)
	}
}

// TestEstimateLongerTextIsLarger 验证估算值随文本长度单调增长。
func TestEstimateLongerTextIsLarger(t *testing.T) {
	e := New()

	makeBody := func(n int) []byte {
		body, _ := json.Marshal(map[string]any{
			"model":    "m1",
			"messages": []map[string]string{{"role": "user", "content": strings.Repeat("a", n)}},
		})
		return body
	}

	small := e.EstimateContextTokens("m1", makeBody(100))
	large := e.EstimateContextTokens("m1", makeBody(10000))

	if large <= small {
		t.Errorf("更长的文本应估算出更多 token：%d vs %d", large, small)
	}
}

// TestEstimateMultipleMessagesAccumulate 验证多条消息的估算值累加。
func TestEstimateMultipleMessagesAccumulate(t *testing.T) {
	e := New()

	one, _ := json.Marshal(map[string]any{
		"messages": []map[string]string{{"role": "user", "content": strings.Repeat("a", 400)}},
	})
	many, _ := json.Marshal(map[string]any{
		"messages": []map[string]string{
			{"role": "system", "content": strings.Repeat("a", 400)},
			{"role": "user", "content": strings.Repeat("a", 400)},
			{"role": "assistant", "content": strings.Repeat("a", 400)},
		},
	})

	oneEst := e.EstimateContextTokens("m1", one)
	manyEst := e.EstimateContextTokens("m1", many)

	if manyEst <= oneEst {
		t.Errorf("三条消息的估算值应大于一条：%d vs %d", manyEst, oneEst)
	}
}

// TestMaxTextBytesIsAccountedInBytes guards the byte/token unit boundary.
// ASCII text estimates at roughly four bytes per token, so consuming the
// token count from a byte budget would silently permit far more than the
// configured text volume across multiple messages.
func TestMaxTextBytesIsAccountedInBytes(t *testing.T) {
	e := New()
	e.MaxTextBytes = 8
	body := []byte(`{"messages":[{"role":"system","content":"abcdefgh"},{"role":"user","content":"ijklmnop"}]}`)

	got := e.EstimateContextTokens("m1", body)
	// System overhead 3 + first message overhead 4 + 8 ASCII bytes ≈ 2 tokens.
	// The second message is not inspected after the byte budget is exhausted.
	if got != 9 {
		t.Fatalf("8 字节预算应只估算首条消息，实际 %d", got)
	}
}

// TestEstimateToolsCounted 验证 tools 定义被计入上下文。
//
// 工具定义（JSON Schema）通常很长，若不计入会低估上下文占用，
// 导致带大量工具的请求被送到容量不足的实例上。
func TestEstimateToolsCounted(t *testing.T) {
	e := New()

	withoutTools, _ := json.Marshal(map[string]any{
		"messages": []map[string]string{{"role": "user", "content": "hi"}},
	})
	withTools, _ := json.Marshal(map[string]any{
		"messages": []map[string]string{{"role": "user", "content": "hi"}},
		"tools": []map[string]any{{
			"type": "function",
			"function": map[string]any{
				"name":        "get_weather",
				"description": strings.Repeat("detailed description ", 50),
			},
		}},
	})

	a := e.EstimateContextTokens("m1", withoutTools)
	b := e.EstimateContextTokens("m1", withTools)

	if b <= a {
		t.Errorf("带 tools 的请求应估算出更多 token：%d vs %d", b, a)
	}
}

// TestEstimateMultimodalContent 验证多模态内容不会导致估算崩溃。
func TestEstimateMultimodalContent(t *testing.T) {
	e := New()
	body := []byte(`{
		"messages": [{
			"role": "user",
			"content": [
				{"type": "text", "text": "这张图里有什么？"},
				{"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}
			]
		}]
	}`)
	got := e.EstimateContextTokens("m1", body)
	if got <= 0 {
		t.Fatalf("多模态内容应估算出大于 0 的值，实际 %d", got)
	}
	// 图像应贡献固定开销（256），因此总量应明显大于纯文本部分。
	if got < 256 {
		t.Errorf("图像应至少贡献 256 token 的开销，实际总量 %d", got)
	}
}

// TestCacheReturnsSameResult 验证缓存命中返回一致结果。
//
// 缓存的意义：压测中 50% 是重复请求，同一请求体会被反复估算，
// 缓存可把这部分 CPU 开销降到接近零。但缓存绝不能改变结果。
func TestCacheReturnsSameResult(t *testing.T) {
	e := New()
	body, _ := json.Marshal(map[string]any{
		"messages": []map[string]string{{"role": "user", "content": strings.Repeat("测试内容", 50)}},
	})

	first := e.EstimateContextTokens("m1", body)
	for i := 0; i < 10; i++ {
		if got := e.EstimateContextTokens("m1", body); got != first {
			t.Fatalf("缓存命中返回了不同结果：第 %d 次 %d，首次 %d", i, got, first)
		}
	}
}

// TestCacheBounded 验证缓存不会无限增长。
func TestCacheBounded(t *testing.T) {
	e := New()
	e.cacheSize = 8

	for i := 0; i < 100; i++ {
		body := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("x", i+1) + `"}]}`)
		e.EstimateContextTokens("m1", body)
	}

	e.mu.Lock()
	size := len(e.cache)
	e.mu.Unlock()

	if size > e.cacheSize {
		t.Errorf("缓存大小应在 %d 以内，实际 %d", e.cacheSize, size)
	}
}

// TestEstimatePerMessageOverhead 验证每条消息的固定开销被计入。
func TestEstimatePerMessageOverhead(t *testing.T) {
	e := New()
	// 空内容的单条消息也应产生非零估算（角色标签等包装开销）。
	body := []byte(`{"messages":[{"role":"user","content":""}]}`)
	if got := e.EstimateContextTokens("m1", body); got <= 0 {
		t.Errorf("即使内容为空，也应有包装开销，实际 %d", got)
	}
}
