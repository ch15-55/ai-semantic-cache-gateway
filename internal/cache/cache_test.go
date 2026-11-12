package cache

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- 可缓存性门控 ----

// TestPolicyRejectsNonZeroTemperature 是默认策略最重要的行为。
//
// temperature>0 表示调用方期望随机性。返回缓存结果会让"重新生成"永远
// 得到同一个答案——这不是性能取舍，是语义错误。
func TestPolicyRejectsNonZeroTemperature(t *testing.T) {
	p := DefaultPolicy()
	temp := 0.7
	d := p.Check(CheckInput{Temperature: &temp})
	if d.Allowed {
		t.Fatal("temperature>0 默认不应允许缓存")
	}
	if !strings.Contains(d.Reason, "temperature") {
		t.Errorf("拒绝原因应说明是 temperature 导致，实际: %s", d.Reason)
	}
}

// TestPolicyAllowsZeroTemperature 验证 temperature=0 可缓存。
func TestPolicyAllowsZeroTemperature(t *testing.T) {
	p := DefaultPolicy()
	temp := 0.0
	if d := p.Check(CheckInput{Temperature: &temp}); !d.Allowed {
		t.Fatalf("temperature=0 应可缓存，拒绝原因: %s", d.Reason)
	}
}

func TestPolicyMissingTemperatureRequiresExplicitOptIn(t *testing.T) {
	p := DefaultPolicy()
	if d := p.Check(CheckInput{Temperature: nil}); d.Allowed {
		t.Fatal("omitted temperature delegates to an unknown backend default and must bypass by default")
	}
	p.AllowNonZeroTemperature = true
	if d := p.Check(CheckInput{Temperature: nil}); !d.Allowed {
		t.Fatal("explicit nonzero-temperature cache opt-in must retain omitted-temperature compatibility")
	}
}

// TestPolicyAllowsNonZeroWhenConfigured 验证放开阈值后可缓存。
func TestPolicyAllowsNonZeroWhenConfigured(t *testing.T) {
	p := DefaultPolicy()
	p.AllowNonZeroTemperature = true
	p.TemperatureThreshold = 0.5

	low := 0.3
	if d := p.Check(CheckInput{Temperature: &low}); !d.Allowed {
		t.Errorf("0.3 未超过阈值 0.5，应可缓存，原因: %s", d.Reason)
	}
	high := 0.9
	if d := p.Check(CheckInput{Temperature: &high}); d.Allowed {
		t.Error("0.9 超过阈值 0.5，不应可缓存")
	}
}

// TestPolicyRejectsTools 验证带工具调用的请求不缓存。
//
// 工具调用结果依赖外部状态（时间、数据库、库存），复用会返回过期结果。
func TestPolicyRejectsTools(t *testing.T) {
	p := DefaultPolicy()
	d := p.Check(CheckInput{Temperature: &zeroTemp, Tools: []byte(`[{"type":"function"}]`)})
	if d.Allowed {
		t.Fatal("带工具调用的请求默认不应缓存")
	}
}

// TestPolicySensitiveDetection 验证敏感内容被识别。
//
// 用表驱动覆盖各类敏感信息。这些规则宁可误判也不放过：
// 误判只是损失一次命中，漏判是敏感数据进入共享缓存。
func TestPolicySensitiveDetection(t *testing.T) {
	p := DefaultPolicy()

	cases := []struct {
		name string
		text string
	}{
		{"OpenAI 风格密钥", `请使用 api_key=sk-abcdefghijklmnop 调用`},
		{"带 Bearer 的令牌", `Authorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9`},
		{"私钥块", "-----BEGIN RSA PRIVATE KEY-----\nMIIE..."},
		{"身份证号", `我的身份证是 110101199003071234`},
		{"手机号", `联系电话 13812345678`},
		{"银行卡号", `卡号 6222021234567890123`},
		{"邮箱", `发到 zhangsan@example.com`},
		{"密码赋值", `password: hunter2hunter2`},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := p.Check(CheckInput{Temperature: &zeroTemp, Text: c.text})
			if d.Allowed {
				t.Errorf("应识别为敏感内容并拒绝缓存: %s", c.text)
			}
			if !d.Sensitive {
				t.Error("应标记 Sensitive=true")
			}
		})
	}
}

// TestPolicyCleanTextAllowed 验证正常文本不会被误判。
//
// 敏感规则若过于激进，会导致缓存几乎不命中，收益归零。
// 这条测试守住另一侧：普通业务问答应当可缓存。
func TestPolicyCleanTextAllowed(t *testing.T) {
	p := DefaultPolicy()
	clean := []string{
		`请解释一下什么是 MaaS 网关`,
		`用 Go 写一个快速排序`,
		`这段代码的时间复杂度是多少？`,
		`总结一下多级缓存的设计要点`,
	}
	for _, text := range clean {
		if d := p.Check(CheckInput{Temperature: &zeroTemp, Text: text}); !d.Allowed {
			t.Errorf("正常文本应可缓存，实际被拒: %q 原因: %s", text, d.Reason)
		}
	}
}

// TestSensitivePrefilterAgrees 确认预筛没有放行默认规则能命中的文本，
// 也没有让自定义规则被跳过。
func TestSensitivePrefilterAgrees(t *testing.T) {
	p := DefaultPolicy()
	if !defaultSensitiveSet(p.SensitivePatterns) {
		t.Fatal("默认规则应启用预筛")
	}
	prefix := strings.Repeat("规范要求：回答需结构清晰、先给结论再展开、避免冗余表述。\n", 40)
	texts := []string{
		prefix,
		prefix + "请解释一下什么是 MaaS 网关",
		prefix + "任务号 q1a2b3c4。",
		prefix + "联系电话 13812345678",
		prefix + "卡号 6222021234567890123",
		prefix + "身份证 11010119900307123X",
		prefix + "发到 zhangsan@example.com",
		prefix + "password: hunter2hunter2",
		prefix + "Authorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9",
		"TOKEN = abcdefghijklmnop",
		"请使用 api_key=sk-abcdefghijklmnop 调用",
		"这段话里有 token 这个词，但没有赋值",
		"ask me about the task",
	}
	for _, text := range texts {
		got := p.Check(CheckInput{Temperature: &zeroTemp, Text: text})
		wantSensitive := false
		for _, re := range p.SensitivePatterns {
			if re.MatchString(text) {
				wantSensitive = true
				break
			}
		}
		if got.Sensitive != wantSensitive || got.Allowed == wantSensitive {
			t.Fatalf("text %q sensitive=%v allowed=%v wantSensitive=%v", text[:min(40, len(text))], got.Sensitive, got.Allowed, wantSensitive)
		}
	}

	custom := DefaultPolicy()
	custom.SensitivePatterns = []*regexp.Regexp{regexp.MustCompile(`hello`)}
	if d := custom.Check(CheckInput{Temperature: &zeroTemp, Text: "say hello"}); d.Allowed || !d.Sensitive {
		t.Fatalf("自定义规则应仍命中: %+v", d)
	}
}

// TestPolicySensitiveBypassOnly 验证"只读不写"模式。
func TestPolicySensitiveBypassOnly(t *testing.T) {
	p := DefaultPolicy()
	p.SensitiveBypassOnly = true

	d := p.Check(CheckInput{Temperature: &zeroTemp, Text: `电话 13812345678`})
	if !d.Allowed {
		t.Fatal("BypassOnly 模式下应允许读取缓存")
	}
	if !d.BypassOnly {
		t.Error("应标记 BypassOnly=true")
	}
	if !d.Sensitive {
		t.Error("应标记 Sensitive=true")
	}
}

// TestPolicyForceBypass 验证调用方可显式绕过。
func TestPolicyForceBypass(t *testing.T) {
	p := DefaultPolicy()
	if d := p.Check(CheckInput{Temperature: &zeroTemp, ForceBypass: true}); d.Allowed {
		t.Fatal("显式绕过时不应使用缓存")
	}
}

// TestPolicyMaxTokens 验证超长请求不缓存。
func TestPolicyMaxTokens(t *testing.T) {
	p := DefaultPolicy()
	p.MaxCacheableTokens = 1000

	if d := p.Check(CheckInput{Temperature: &zeroTemp, EstimatedTokens: 500}); !d.Allowed {
		t.Errorf("未超限应可缓存: %s", d.Reason)
	}
	if d := p.Check(CheckInput{Temperature: &zeroTemp, EstimatedTokens: 5000}); d.Allowed {
		t.Error("超过上限不应缓存")
	}
}

// TestPolicyDisabled 验证总开关。
func TestPolicyDisabled(t *testing.T) {
	p := DefaultPolicy()
	p.Enabled = false
	if d := p.Check(CheckInput{Temperature: &zeroTemp}); d.Allowed {
		t.Error("总开关关闭时不应可缓存")
	}
}

// TestPolicyDenyStream 验证可配置禁止缓存流式请求。
func TestPolicyDenyStream(t *testing.T) {
	p := DefaultPolicy()
	p.DenyStream = true
	if d := p.Check(CheckInput{Temperature: &zeroTemp, Stream: true}); d.Allowed {
		t.Error("配置禁止流式缓存时应拒绝")
	}
}

// ---- L1 LRU ----

func TestLRUStoreBasic(t *testing.T) {
	s := NewLRUStore(10, time.Minute)
	e := &Entry{Value: []byte("v1"), StoredAt: time.Now()}

	if _, ok := s.Get("k1"); ok {
		t.Fatal("空缓存不应命中")
	}
	if err := s.Set("k1", e); err != nil {
		t.Fatalf("写入失败: %v", err)
	}
	got, ok := s.Get("k1")
	if !ok {
		t.Fatal("写入后应命中")
	}
	if string(got.Value) != "v1" {
		t.Errorf("值不匹配: %s", got.Value)
	}
}

// TestLRUStoreTTLExpiry 验证过期条目不再命中。
func TestLRUStoreTTLExpiry(t *testing.T) {
	s := NewLRUStore(10, 30*time.Millisecond)
	_ = s.Set("k1", &Entry{Value: []byte("v"), StoredAt: time.Now()})

	if _, ok := s.Get("k1"); !ok {
		t.Fatal("未过期时应命中")
	}
	time.Sleep(50 * time.Millisecond)
	if _, ok := s.Get("k1"); ok {
		t.Fatal("过期后不应命中")
	}
}

// TestLRUStoreEviction 验证容量上限触发淘汰，且淘汰最久未使用的条目。
func TestLRUStoreEviction(t *testing.T) {
	s := NewLRUStore(3, time.Minute)
	now := time.Now()

	for _, k := range []string{"a", "b", "c"} {
		_ = s.Set(k, &Entry{Value: []byte(k), StoredAt: now})
	}
	// 访问 a，使 b 成为最久未使用。
	_, _ = s.Get("a")
	// 插入 d，应淘汰 b。
	_ = s.Set("d", &Entry{Value: []byte("d"), StoredAt: now})

	if _, ok := s.Get("b"); ok {
		t.Error("最久未使用的 b 应被淘汰")
	}
	if _, ok := s.Get("a"); !ok {
		t.Error("刚访问过的 a 不应被淘汰")
	}
	if _, ok := s.Get("d"); !ok {
		t.Error("新写入的 d 应存在")
	}
}

// TestLRUStoreStats 验证统计计数正确。
func TestLRUStoreStats(t *testing.T) {
	s := NewLRUStore(10, time.Minute)
	_ = s.Set("k1", &Entry{Value: []byte("v"), StoredAt: time.Now()})

	_, _ = s.Get("k1")
	_, _ = s.Get("k1")
	_, _ = s.Get("no")

	st := s.Stats()
	if st.Hits != 2 {
		t.Errorf("命中数应为 2，实际 %d", st.Hits)
	}
	if st.Misses != 1 {
		t.Errorf("未命中数应为 1，实际 %d", st.Misses)
	}
	if st.Entries != 1 {
		t.Errorf("条目数应为 1，实际 %d", st.Entries)
	}
	if st.HitRate() < 0.66 || st.HitRate() > 0.67 {
		t.Errorf("命中率应约为 0.667，实际 %v", st.HitRate())
	}
}

func TestLRUStoreDelete(t *testing.T) {
	s := NewLRUStore(10, time.Minute)
	_ = s.Set("k1", &Entry{Value: []byte("v"), StoredAt: time.Now()})
	_ = s.Delete("k1")
	if _, ok := s.Get("k1"); ok {
		t.Error("删除后不应命中")
	}
}

// TestLRUStorePurgeExpired 验证主动清理。
func TestLRUStorePurgeExpired(t *testing.T) {
	lru := NewLRUStore(100, 20*time.Millisecond).(*lruStore)
	now := time.Now()
	for i := 0; i < 10; i++ {
		_ = lru.Set(string(rune('a'+i)), &Entry{Value: []byte("v"), StoredAt: now})
	}
	time.Sleep(40 * time.Millisecond)
	if removed := lru.PurgeExpired(); removed != 10 {
		t.Errorf("应清理 10 条，实际 %d", removed)
	}
	if lru.Stats().Entries != 0 {
		t.Errorf("清理后条目数应为 0，实际 %d", lru.Stats().Entries)
	}
}

// ---- L2 ----

func TestMemoryStoreBasic(t *testing.T) {
	s := NewMemoryStore(10, time.Minute)
	_ = s.Set("k", &Entry{Value: []byte("v"), StoredAt: time.Now()})
	got, ok := s.Get("k")
	if !ok || string(got.Value) != "v" {
		t.Fatal("L2 基本读写失败")
	}
}

func TestMemoryStoreTTL(t *testing.T) {
	s := NewMemoryStore(10, 25*time.Millisecond)
	_ = s.Set("k", &Entry{Value: []byte("v"), StoredAt: time.Now()})
	time.Sleep(45 * time.Millisecond)
	if _, ok := s.Get("k"); ok {
		t.Error("过期后不应命中")
	}
}

func TestMemoryStoreCapacity(t *testing.T) {
	s := NewMemoryStore(3, time.Minute)
	now := time.Now()
	for _, k := range []string{"a", "b", "c", "d", "e"} {
		_ = s.Set(k, &Entry{Value: []byte(k), StoredAt: now})
	}
	if got := s.Stats().Entries; got > 3 {
		t.Errorf("条目数应不超过 3，实际 %d", got)
	}
}

// TestNewL2StoreDriverSelection 验证驱动选择与错误处理。
//
// 本测试前身的断言是"redis 驱动应返回未实现错误"——那是 Redis L2 尚未
// 实现时的看门人，用来防止**静默降级**：若配置写了 redis 却悄悄退回内存，
// 运维会以为已经启用跨副本共享，实际仍是单机缓存，且所有指标看起来正常。
//
// Redis 实现完成后，这条断言的语义变了：现在要验证的是
// "连不上时**快速失败并说明原因**"，而不是"永远失败"。
// 保留这个测试但改写断言，比删掉它更有价值——它守护的原则没变。
func TestNewL2StoreDriverSelection(t *testing.T) {
	// 缺少地址：配置错误，必须报错而不是猜测一个默认地址。
	if _, err := NewL2Store("redis", "", 10, time.Minute); err == nil {
		t.Error("redis 驱动缺少 redis_addr 时应报错")
	}

	// 地址不可达：必须报错并给出可操作的提示，不能静默降级成内存实现。
	//
	// 用一个必然连不上的端口。若这里返回 nil 错误，说明实现偷偷降级了——
	// 那正是本测试要拦住的失效模式。
	if _, err := NewL2Store("redis", "127.0.0.1:1", 10, 300*time.Millisecond); err == nil {
		t.Error("Redis 不可达时应快速失败，而不是静默降级成单机缓存")
	}

	if _, err := NewL2Store("memory", "", 10, time.Minute); err != nil {
		t.Errorf("memory 驱动应可用: %v", err)
	}
	if _, err := NewL2Store("bogus", "", 10, time.Minute); err == nil {
		t.Error("未知驱动应报错")
	}
}

// TestMultiStoreDoesNotBypassAdmission verifies that the storage aggregate is
// not an alternate path around Orchestrator's L2 → L1 admission policy.
func TestMultiStoreDoesNotBackfill(t *testing.T) {
	l1 := NewLRUStore(10, time.Minute)
	l2 := NewMemoryStore(10, time.Minute)
	m := NewMultiStore(l1, l2)

	_ = l2.Set("k", &Entry{Value: []byte("v"), StoredAt: time.Now()})

	if _, ok := m.Get("k"); !ok {
		t.Fatal("应从 L2 命中")
	}
	if _, ok := l1.Get("k"); ok {
		t.Error("MultiStore 不应绕过编排器直接回填 L1")
	}
}

// ---- SingleFlight ----

// TestSingleFlightMergesConcurrent 是 FR-09 的核心验证：
// N 个并发相同请求只应触发一次真实计算。
func TestSingleFlightMergesConcurrent(t *testing.T) {
	g := newSingleflight()

	var calls atomic.Int64
	var leaders atomic.Int64
	const n = 100

	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _, shared := g.do(context.Background(), "same-key",
				func(ctx context.Context) (*Entry, error) {
					calls.Add(1)
					time.Sleep(30 * time.Millisecond) // 模拟推理耗时
					return &Entry{Value: []byte("computed")}, nil
				})
			if !shared {
				leaders.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Errorf("100 并发相同请求应只触发 1 次计算，实际 %d 次", got)
	}
	if got := leaders.Load(); got != 1 {
		t.Errorf("应恰好有 1 个 leader，实际 %d", got)
	}
}

// TestSingleFlightDistinctKeys 验证不同键不会被合并。
func TestSingleFlightDistinctKeys(t *testing.T) {
	g := newSingleflight()
	var calls atomic.Int64

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		key := string(rune('a' + i))
		go func() {
			defer wg.Done()
			_, _, _ = g.do(context.Background(), key,
				func(ctx context.Context) (*Entry, error) {
					calls.Add(1)
					return &Entry{Value: []byte(key)}, nil
				})
		}()
	}
	wg.Wait()

	if got := calls.Load(); got != 10 {
		t.Errorf("不同键应各自计算，期望 10 次，实际 %d", got)
	}
}

// TestSingleFlightPropagatesError 验证错误被传播给等待者。
//
// 注意区分：这里的错误是 compute 函数自己返回的业务错误，
// 不是"某个调用方超时"导致的错误。
func TestSingleFlightPropagatesError(t *testing.T) {
	g := newSingleflight()
	wantErr := errors.New("上游失败")

	_, err, _ := g.do(context.Background(), "k",
		func(ctx context.Context) (*Entry, error) { return nil, wantErr })
	if !errors.Is(err, wantErr) {
		t.Errorf("应传播原始错误，实际 %v", err)
	}
}

// TestSingleFlightCallerTimeoutDoesNotKillLeader 是本设计的核心保障。
//
// 场景：发起方自己超时离开，但推理仍在继续，且其他等待者应当拿到结果。
//
// 若实现把调用方的 context 直接传给 compute，发起方超时会导致整批合并
// 请求一起失败——并发越高、客户端超时越激进，合并的收益反而变成负的。
func TestSingleFlightCallerTimeoutDoesNotKillLeader(t *testing.T) {
	g := newSingleflight()

	computeStarted := make(chan struct{})
	computeFinished := make(chan struct{})
	const result = "推理结果"

	// 第一个调用方：200ms 后超时离开。
	shortCtx, cancelShort := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelShort()

	go func() {
		_, _, _ = g.do(shortCtx, "k", func(ctx context.Context) (*Entry, error) {
			close(computeStarted)
			// 模拟耗时推理，远长于第一个调用方的超时时间。
			time.Sleep(600 * time.Millisecond)
			close(computeFinished)
			return &Entry{Value: []byte(result)}, nil
		})
	}()

	<-computeStarted

	// 第二个调用方：耐心等待足够久。
	longCtx, cancelLong := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelLong()

	entry, err, shared := g.do(longCtx, "k", func(ctx context.Context) (*Entry, error) {
		t.Error("第二个调用方不应成为 leader")
		return nil, nil
	})

	if err != nil {
		t.Fatalf("第二个调用方应正常拿到结果，实际报错: %v", err)
	}
	if !shared {
		t.Error("第二个调用方应是等待者（shared=true）")
	}
	if entry == nil || string(entry.Value) != result {
		t.Errorf("应拿到推理结果，实际 %v", entry)
	}

	// 关键：推理必须真的跑完了，而不是被第一个调用方的超时掐断。
	select {
	case <-computeFinished:
	default:
		t.Error("推理不应被发起方的超时中断")
	}
}

// TestSingleFlightLeaderRunsToCompletion 验证无人等待时推理依然跑完。
//
// 目的：结果能被写入缓存供后续请求复用。若因调用方离开就中止，
// 大量请求会反复重算同一内容，缓存永远填不上。
func TestSingleFlightLeaderRunsToCompletion(t *testing.T) {
	g := newSingleflight()

	finished := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // 调用方立即放弃等待

	_, err, _ := g.do(ctx, "k", func(cctx context.Context) (*Entry, error) {
		select {
		case <-cctx.Done():
			t.Error("compute 的 context 不应被调用方取消")
			return nil, cctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
		close(finished)
		return &Entry{Value: []byte("done")}, nil
	})

	if !errors.Is(err, context.Canceled) {
		t.Errorf("调用方应立即得到 context.Canceled，实际 %v", err)
	}

	select {
	case <-finished:
		// 符合预期：推理跑完了
	case <-time.After(2 * time.Second):
		t.Error("无人等待时推理应当跑完以填充缓存")
	}
}

// TestSingleFlightWaiterLeaveDoesNotAffectOthers 验证个别等待者离开不影响其他等待者。
func TestSingleFlightWaiterLeaveDoesNotAffectOthers(t *testing.T) {
	g := newSingleflight()

	started := make(chan struct{})
	go func() {
		_, _, _ = g.do(context.Background(), "k", func(ctx context.Context) (*Entry, error) {
			close(started)
			time.Sleep(300 * time.Millisecond)
			return &Entry{Value: []byte("ok")}, nil
		})
	}()
	<-started

	// 一个没耐心的等待者。
	impatient, cancelImpatient := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelImpatient()

	_, err, _ := g.do(impatient, "k", func(ctx context.Context) (*Entry, error) {
		return nil, nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("没耐心的等待者应得到超时错误，实际 %v", err)
	}

	// 一个耐心的等待者：仍应拿到结果。
	patient, cancelPatient := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelPatient()

	entry, err, _ := g.do(patient, "k", func(ctx context.Context) (*Entry, error) {
		t.Error("耐心等待者不应成为 leader")
		return nil, nil
	})
	if err != nil {
		t.Fatalf("耐心等待者应拿到结果，实际 %v", err)
	}
	if entry == nil || string(entry.Value) != "ok" {
		t.Errorf("结果不匹配: %v", entry)
	}
}

// ---- 编排器 ----

func newTestOrchestrator(t *testing.T, policy Policy) *Orchestrator {
	t.Helper()
	opts := DefaultOptions()
	opts.Policy = policy
	o, err := New(opts)
	if err != nil {
		t.Fatalf("创建编排器失败: %v", err)
	}
	return o
}

func TestOrchestratorDefersFirstL2Promotion(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	in := baseKeyInput()

	res, err := o.Lookup(in, CheckInput{Temperature: &zeroTemp})
	if err != nil {
		t.Fatalf("查询失败: %v", err)
	}
	if res.Hit {
		t.Fatal("空缓存不应命中")
	}
	if !res.Cacheable {
		t.Fatalf("该请求应可缓存，原因: %s", res.Decision.Reason)
	}

	if err := o.Store(res.Key, []byte(`{"ok":true}`), "application/json", false); err != nil {
		t.Fatalf("写入失败: %v", err)
	}

	res2, err := o.Lookup(in, CheckInput{Temperature: &zeroTemp})
	if err != nil {
		t.Fatalf("查询失败: %v", err)
	}
	if !res2.Hit {
		t.Fatal("写入后应命中")
	}
	if res2.Layer != "L2" {
		t.Errorf("首次回读应命中 L2，实际 %s", res2.Layer)
	}
	if string(res2.Entry.Value) != `{"ok":true}` {
		t.Errorf("命中内容不匹配: %s", res2.Entry.Value)
	}

	// 第二次观察达到默认门槛后，L2 结果才被提升进 L1。
	res3, err := o.Lookup(in, CheckInput{Temperature: &zeroTemp})
	if err != nil {
		t.Fatalf("第三次查询失败: %v", err)
	}
	if !res3.Hit || res3.Layer != "L1" {
		t.Errorf("达到门槛后的下一次请求应命中 L1，实际 hit=%v layer=%s", res3.Hit, res3.Layer)
	}
}

// TestOrchestratorBypassNotStored 验证被门控拒绝的请求不会写入缓存。
func TestOrchestratorBypassNotStored(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	temp := 0.9
	in := baseKeyInput()

	res, err := o.Lookup(in, CheckInput{Temperature: &temp})
	if err != nil {
		t.Fatalf("查询失败: %v", err)
	}
	if res.Cacheable {
		t.Fatal("temperature>0 不应可缓存")
	}

	if err := o.Store(res.Key, []byte("v"), "application/json", res.Decision.BypassOnly); err != nil {
		t.Fatalf("写入不应报错: %v", err)
	}
	res2, _ := o.Lookup(in, CheckInput{Temperature: &temp})
	if res2.Hit {
		t.Error("被门控拒绝的请求不应命中缓存")
	}
}

// TestOrchestratorTenantIsolation 端到端验证租户隔离。
func TestOrchestratorTenantIsolation(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())

	a := baseKeyInput()
	a.TenantID = "tenant-a"
	ra, _ := o.Lookup(a, CheckInput{Temperature: &zeroTemp})
	_ = o.Store(ra.Key, []byte("A 的答案"), "application/json", false)

	b := baseKeyInput()
	b.TenantID = "tenant-b"
	rb, _ := o.Lookup(b, CheckInput{Temperature: &zeroTemp})
	if rb.Hit {
		t.Fatal("B 租户不应命中 A 租户的缓存——这是跨租户数据泄露")
	}
}

// TestOrchestratorGetOrCompute 验证合并计算路径。
func TestOrchestratorGetOrCompute(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	in := baseKeyInput()

	var calls atomic.Int64
	const n = 50

	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _, err := o.GetOrCompute(context.Background(), in, CheckInput{Temperature: &zeroTemp},
				func(ctx context.Context) ([]byte, string, error) {
					calls.Add(1)
					time.Sleep(30 * time.Millisecond)
					return []byte(`{"answer":"42"}`), "application/json", nil
				})
			if err != nil {
				t.Errorf("计算失败: %v", err)
			}
		}()
	}

	close(start)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Errorf("50 并发相同请求应只计算 1 次，实际 %d 次", got)
	}

	res, _ := o.Lookup(in, CheckInput{Temperature: &zeroTemp})
	if !res.Hit {
		t.Error("计算完成后应写入缓存并命中")
	}
}

// TestOrchestratorStats 验证统计口径。
func TestOrchestratorStats(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	in := baseKeyInput()

	_, _ = o.Lookup(in, CheckInput{Temperature: &zeroTemp}) // miss
	res, _ := o.Lookup(in, CheckInput{Temperature: &zeroTemp})
	_ = o.Store(res.Key, []byte("v"), "application/json", false)
	_, _ = o.Lookup(in, CheckInput{Temperature: &zeroTemp}) // hit

	st := o.Stats()
	if st.Lookups != 3 {
		t.Errorf("查询数应为 3，实际 %d", st.Lookups)
	}
	if st.Hits != 1 {
		t.Errorf("命中数应为 1，实际 %d", st.Hits)
	}
	if st.Stores != 1 {
		t.Errorf("写入数应为 1，实际 %d", st.Stores)
	}
	if st.HitRate < 0.33 || st.HitRate > 0.34 {
		t.Errorf("命中率应约为 0.333，实际 %v", st.HitRate)
	}
}

// TestOrchestratorBypassNotCountedAsHit 验证被绕过的请求不计入命中率分母之外。
//
// 口径很重要：把 temperature>0 的请求算进命中率分母，会让压测报告的
// 命中率看起来远低于实际能力，从而误导调优方向。
func TestOrchestratorBypassNotCountedAsHit(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	temp := 0.8

	for i := 0; i < 10; i++ {
		_, _ = o.Lookup(baseKeyInput(), CheckInput{Temperature: &temp})
	}

	st := o.Stats()
	if st.Bypassed != 10 {
		t.Errorf("应有 10 次绕过，实际 %d", st.Bypassed)
	}
	if st.Hits != 0 {
		t.Errorf("绕过不应产生命中，实际 %d", st.Hits)
	}
}

// TestOrchestratorNilSafe 验证未启用缓存的编排器不会 panic。
func TestOrchestratorNilSafe(t *testing.T) {
	var o *Orchestrator
	if o.Enabled() {
		t.Error("nil 编排器不应报告已启用")
	}
	if _, err := o.Lookup(baseKeyInput(), CheckInput{Temperature: &zeroTemp}); err != nil {
		t.Errorf("nil 编排器查询不应报错: %v", err)
	}
	if err := o.Store(Key{}, []byte("v"), "", false); err != nil {
		t.Errorf("nil 编排器写入不应报错: %v", err)
	}
	if o.PurgeExpired() != 0 {
		t.Error("nil 编排器清理应返回 0")
	}
}
