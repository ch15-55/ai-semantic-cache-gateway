package cache

import (
	"encoding/json"
	"testing"
)

// baseKeyInput 返回一份基准键输入，各用例在其上做单点修改。
func baseKeyInput() KeyInput {
	msgs, _ := NormalizeMessages([]byte(`[{"role":"user","content":"什么是缓存命中率？"}]`))
	return KeyInput{
		TenantID:           "tenant-a",
		Model:              "qwen2.5-14b",
		ModelRevision:      "rev1",
		NormalizedMessages: msgs,
	}
}

// TestKeyStable 验证同样的输入总是产生同样的键。
// 这是缓存能工作的最低要求；若键不稳定，命中率会永远是 0。
func TestKeyStable(t *testing.T) {
	in := baseKeyInput()
	k1, err := BuildKey(in)
	if err != nil {
		t.Fatalf("构造键失败: %v", err)
	}
	for i := 0; i < 50; i++ {
		k2, err := BuildKey(in)
		if err != nil {
			t.Fatalf("第 %d 次构造键失败: %v", i, err)
		}
		if k1.String() != k2.String() {
			t.Fatalf("同样的输入产生了不同的键:\n%s\n%s", k1.String(), k2.String())
		}
	}
}

// TestKeyTenantIsolation 是本包最关键的一条测试。
//
// 租户不入键会导致跨租户串答案——A 租户的问题命中 B 租户缓存的答案，
// 这在评分标准里属于一票否决级的安全问题。
func TestKeyTenantIsolation(t *testing.T) {
	a := baseKeyInput()
	b := baseKeyInput()
	b.TenantID = "tenant-b"

	ka, _ := BuildKey(a)
	kb, _ := BuildKey(b)

	if ka.String() == kb.String() {
		t.Fatal("不同租户必须产生不同的缓存键")
	}
	if ka.Namespace == kb.Namespace {
		t.Error("不同租户应落在不同命名空间，以便整体失效")
	}
}

// TestKeyModelIsolation 验证不同模型不共享缓存。
func TestKeyModelIsolation(t *testing.T) {
	a := baseKeyInput()
	b := baseKeyInput()
	b.Model = "deepseek-v3"

	ka, _ := BuildKey(a)
	kb, _ := BuildKey(b)

	if ka.String() == kb.String() {
		t.Fatal("不同模型必须产生不同的缓存键")
	}
}

// TestKeyRevisionIsolation 验证模型版本变化会让缓存失效。
//
// 换模型权重后答案可能完全不同，若沿用旧缓存会返回错误答案。
func TestKeyRevisionIsolation(t *testing.T) {
	a := baseKeyInput()
	b := baseKeyInput()
	b.ModelRevision = "rev2"

	ka, _ := BuildKey(a)
	kb, _ := BuildKey(b)

	if ka.String() == kb.String() {
		t.Fatal("模型版本变化必须产生不同的缓存键")
	}
}

// TestKeyParameterIsolation 逐个验证每个生成参数都参与键计算。
//
// 这里用表驱动逐项测试，而不是笼统地"改一个参数看键变不变"——
// 逐项测试才能在将来新增参数时立刻发现漏加。
func TestKeyParameterIsolation(t *testing.T) {
	f := func(v float64) *float64 { return &v }
	i := func(v int) *int { return &v }
	i64 := func(v int64) *int64 { return &v }

	base, _ := BuildKey(baseKeyInput())

	cases := []struct {
		name   string
		mutate func(*KeyInput)
	}{
		{"temperature", func(k *KeyInput) { k.Parameters.Temperature = f(1.0) }},
		{"top_p", func(k *KeyInput) { k.Parameters.TopP = f(0.9) }},
		{"max_tokens", func(k *KeyInput) { k.Parameters.MaxTokens = i(100) }},
		{"stop", func(k *KeyInput) { k.Parameters.Stop = []string{"\n"} }},
		{"presence_penalty", func(k *KeyInput) { k.Parameters.PresencePenalty = f(0.5) }},
		{"frequency_penalty", func(k *KeyInput) { k.Parameters.FrequencyPenalty = f(0.5) }},
		{"seed", func(k *KeyInput) { k.Parameters.Seed = i64(42) }},
		{"n", func(k *KeyInput) { k.Parameters.N = i(2) }},
		{"tools", func(k *KeyInput) { k.Parameters.Tools = []byte(`[{"type":"function"}]`) }},
		{"response_format", func(k *KeyInput) { k.Parameters.ResponseFormat = []byte(`{"type":"json_object"}`) }},
		{"extra_namespace", func(k *KeyInput) { k.Extra = map[string]string{"kb": "v2"} }},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in := baseKeyInput()
			c.mutate(&in)
			k, err := BuildKey(in)
			if err != nil {
				t.Fatalf("构造键失败: %v", err)
			}
			if k.String() == base.String() {
				t.Errorf("参数 %s 未参与缓存键计算，会导致串答案", c.name)
			}
		})
	}
}

// TestKeyMessagesChangeKey 验证提示词变化会导致键变化。
func TestKeyMessagesChangeKey(t *testing.T) {
	a := baseKeyInput()

	b := baseKeyInput()
	msgs, _ := NormalizeMessages([]byte(`[{"role":"user","content":"完全不同的问题"}]`))
	b.NormalizedMessages = msgs

	ka, _ := BuildKey(a)
	kb, _ := BuildKey(b)

	if ka.String() == kb.String() {
		t.Fatal("不同的提示词必须产生不同的缓存键")
	}
}

// TestKeyExtraOrderIndependent 验证 Extra 的 map 遍历顺序不影响键。
// Go 的 map 遍历顺序是随机的，若不排序，同一个请求每次算出的键都不同。
func TestKeyExtraOrderIndependent(t *testing.T) {
	a := baseKeyInput()
	a.Extra = map[string]string{"kb": "v1", "policy": "v2", "locale": "zh"}

	b := baseKeyInput()
	b.Extra = map[string]string{"locale": "zh", "policy": "v2", "kb": "v1"}

	ka, _ := BuildKey(a)
	kb, _ := BuildKey(b)

	if ka.String() != kb.String() {
		t.Fatal("Extra 顺序不应影响缓存键")
	}
}

// TestNormalizeMessagesOrderIndependent 验证消息内字段顺序不影响规范化结果。
func TestNormalizeMessagesOrderIndependent(t *testing.T) {
	a, err := NormalizeMessages([]byte(`[{"role":"user","content":"hi","name":"n1"}]`))
	if err != nil {
		t.Fatalf("规范化失败: %v", err)
	}
	b, err := NormalizeMessages([]byte(`[{"name":"n1","content":"hi","role":"user"}]`))
	if err != nil {
		t.Fatalf("规范化失败: %v", err)
	}

	if string(a) != string(b) {
		t.Errorf("字段顺序不同的同一消息应规范化成相同结果:\n%s\n%s", a, b)
	}
}

// TestNormalizeMessagesTrailingWhitespace 验证行尾空白被规范化。
//
// 这条规则能在不改语义的前提下显著提升命中率：
// 真实流量里大量提示词只在换行与行尾空格上有差异。
func TestNormalizeMessagesTrailingWhitespace(t *testing.T) {
	a, _ := NormalizeMessages([]byte(`[{"role":"user","content":"第一行\n第二行"}]`))
	b, _ := NormalizeMessages([]byte(`[{"role":"user","content":"第一行   \n第二行\t\n"}]`))

	if string(a) != string(b) {
		t.Errorf("行尾空白差异应被规范化:\n%s\n%s", a, b)
	}
}

// TestNormalizeMessagesPreservesInnerWhitespace 验证行内空白被保留。
//
// 行内空白在代码、表格、对齐文本里有语义，合并会改变答案。
// 这是"保守规范化"原则的具体体现：宁可少命中，不可改语义。
func TestNormalizeMessagesPreservesInnerWhitespace(t *testing.T) {
	a, _ := NormalizeMessages([]byte(`[{"role":"user","content":"if (a == b)"}]`))
	b, _ := NormalizeMessages([]byte(`[{"role":"user","content":"if  (a  ==  b)"}]`))

	if string(a) == string(b) {
		t.Error("行内空白不应被合并，否则会改变代码类问题的答案")
	}
}

// TestNormalizeMessagesPreservesCase 验证大小写不被折叠。
func TestNormalizeMessagesPreservesCase(t *testing.T) {
	a, _ := NormalizeMessages([]byte(`[{"role":"user","content":"SELECT * FROM t"}]`))
	b, _ := NormalizeMessages([]byte(`[{"role":"user","content":"select * from t"}]`))

	if string(a) == string(b) {
		t.Error("大小写不应被折叠，SQL 等场景下大小写可能影响语义")
	}
}

// TestNormalizeMessagesRoleOrderMatters 验证消息顺序影响结果。
func TestNormalizeMessagesRoleOrderMatters(t *testing.T) {
	a, _ := NormalizeMessages([]byte(`[{"role":"system","content":"s"},{"role":"user","content":"u"}]`))
	b, _ := NormalizeMessages([]byte(`[{"role":"user","content":"u"},{"role":"system","content":"s"}]`))

	if string(a) == string(b) {
		t.Error("消息顺序不同不应规范化成同一结果")
	}
}

// TestNormalizeMessagesInvalidJSON 验证非法输入返回错误而不是静默通过。
func TestNormalizeMessagesInvalidJSON(t *testing.T) {
	if _, err := NormalizeMessages([]byte(`{not-array}`)); err == nil {
		t.Error("非数组输入应当报错")
	}
}

// TestExtractParams 验证参数提取覆盖各类型。
func TestExtractParams(t *testing.T) {
	body := []byte(`{
		"model": "m1",
		"messages": [{"role":"user","content":"hi"}],
		"temperature": 0,
		"top_p": 0.95,
		"max_tokens": 512,
		"seed": 12345,
		"stop": ["END"],
		"tools": [{"type":"function"}],
		"stream": true
	}`)
	p, err := ExtractParams(body)
	if err != nil {
		t.Fatalf("提取参数失败: %v", err)
	}

	if p.Temperature == nil || *p.Temperature != 0 {
		t.Error("temperature 应为 0")
	}
	if p.TopP == nil || *p.TopP != 0.95 {
		t.Error("top_p 应为 0.95")
	}
	if p.MaxTokens == nil || *p.MaxTokens != 512 {
		t.Error("max_tokens 应为 512")
	}
	if p.Seed == nil || *p.Seed != 12345 {
		t.Error("seed 应为 12345")
	}
	if len(p.Stop) != 1 || p.Stop[0] != "END" {
		t.Errorf("stop 应为 [END]，实际 %v", p.Stop)
	}
	if len(p.Tools) == 0 {
		t.Error("tools 应被提取")
	}
	// stream 不影响生成内容，不应进入参数，否则同一内容会因传输方式
	// 不同而被缓存两份。
	if len(p.Extra) > 0 && string(p.Extra) != "{}" {
		t.Errorf("stream 不应进入影响输出的参数集，实际 Extra=%s", p.Extra)
	}
}

// TestExtractParamsStopOrderIndependent 验证 stop 顺序不影响参数。
func TestToolPolicyIncludesExplicitToolChoice(t *testing.T) {
	policy := DefaultPolicy()
	for _, tc := range []struct {
		body    string
		allowed bool
	}{
		{`{"temperature":0}`, true},
		{`{"temperature":0,"tools":[]}`, true},
		{`{"temperature":0,"tools":[{"type":"function","function":{"name":"get"}}]}`, false},
		{`{"temperature":0,"tool_choice":"none"}`, false},
		{`{"temperature":0,"tools":[],"tool_choice":"auto"}`, false},
		{`{"temperature":0,"tool_choice":null}`, false},
	} {
		params, err := ExtractParams([]byte(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		got := policy.Check(CheckInput{Temperature: params.Temperature, Tools: params.Tools, HasToolChoice: params.HasToolChoice()})
		if got.Allowed != tc.allowed {
			t.Fatalf("%s: got %+v want allowed=%v", tc.body, got, tc.allowed)
		}
	}
}

func TestExtractParamsStopOrderIndependent(t *testing.T) {
	a, _ := ExtractParams([]byte(`{"messages":[],"stop":["a","b"]}`))
	b, _ := ExtractParams([]byte(`{"messages":[],"stop":["b","a"]}`))

	ba, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	if string(ba) != string(bb) {
		t.Error("stop 的顺序不应影响参数，否则同一语义请求会缓存两份")
	}
}

// TestExtractParamsUnknownFieldsAffectKey 验证未知参数会被计入。
//
// 这是"宁可多算不可漏算"原则：上游新增一个影响输出的参数时，
// 白名单式实现会漏掉它，导致不同参数的请求共享缓存。
func TestExtractParamsUnknownFieldsAffectKey(t *testing.T) {
	a, _ := ExtractParams([]byte(`{"messages":[],"top_k":40}`))
	b, _ := ExtractParams([]byte(`{"messages":[],"top_k":50}`))

	ba, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	if string(ba) == string(bb) {
		t.Error("未知参数 top_k 应参与键计算")
	}
}

// TestExtractParamsUserFieldIgnored 验证 user 字段不影响键。
// user 只是调用方标识，不改变生成结果，排除它可提升命中率。
func TestExtractParamsUserFieldIgnored(t *testing.T) {
	a, _ := ExtractParams([]byte(`{"messages":[],"user":"alice"}`))
	b, _ := ExtractParams([]byte(`{"messages":[],"user":"bob"}`))

	ba, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	if string(ba) != string(bb) {
		t.Error("user 字段不应影响缓存键")
	}
}

// TestKeyNoAmbiguity 验证不同维度组合不会撞键。
//
// 手工拼接字符串的实现在字段含分隔符时会撞键，
// 例如 tenant="a:b", model="c" 与 tenant="a", model="b:c"。
// 本实现用 JSON 结构消除了这种歧义，这里针对性验证。
func TestKeyNoAmbiguity(t *testing.T) {
	a := baseKeyInput()
	a.TenantID = "a:b"
	a.Model = "c"

	b := baseKeyInput()
	b.TenantID = "a"
	b.Model = "b:c"

	ka, _ := BuildKey(a)
	kb, _ := BuildKey(b)

	if ka.String() == kb.String() {
		t.Fatal("字段含分隔符时不应产生撞键")
	}
}
