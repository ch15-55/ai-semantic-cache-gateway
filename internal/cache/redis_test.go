package cache

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 这些测试需要一个**真实 Redis**。
//
// 为什么不做成纯 mock：Redis 交互的价值恰恰在于"跨进程共享"这个语义，
// 用假实现验证只能证明我自己的接口调对了，证明不了与真实 Redis 的互操作
// （TTL 语义、SET NX 的原子性、SCAN 游标行为、Lua 脚本兼容性）。
//
// 没有 Redis 时跳过而不是失败：CI 或评审机器上不一定装了 Redis，
// 让它变成"必须装 Redis 才能跑测试"会把环境依赖带进交付物。
// 跳过会在输出里明确说明原因，不会静默通过。
const redisTestAddrEnv = "ROUTECACHE_TEST_REDIS"

func testRedisAddr(t *testing.T) string {
	t.Helper()
	addr := os.Getenv(redisTestAddrEnv)
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	store, err := NewRedisStore(RedisStoreOptions{
		Addr:      addr,
		KeyPrefix: "routecache:test:",
		TTL:       time.Minute,
	})
	if err != nil {
		t.Skipf("跳过：连不上 Redis（%s）：%v\n"+
			"  启动方式：redis-server；或设置 %s 指定地址", addr, err, redisTestAddrEnv)
	}
	t.Cleanup(func() {
		store.(*redisStore).PurgeAll()
		_ = store.(*redisStore).Close()
	})
	return addr
}

// TestRedisStoreRoundTrip 验证最基本的读写与 TTL 语义。
func TestRedisStoreRoundTrip(t *testing.T) {
	addr := testRedisAddr(t)
	store, err := NewRedisStore(RedisStoreOptions{
		Addr: addr, KeyPrefix: "routecache:test:rt:", TTL: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("创建 Redis L2 失败: %v", err)
	}
	rs := store.(*redisStore)
	defer rs.Close()
	defer rs.PurgeAll()

	key := "k1"
	payload := []byte(`{"choices":[{"message":{"content":"答案"}}]}`)
	if err := store.Set(key, &Entry{
		Value:       payload,
		ContentType: "application/json",
		StoredAt:    time.Now(),
	}); err != nil {
		t.Fatalf("写入失败: %v", err)
	}

	got, ok := store.Get(key)
	if !ok {
		t.Fatal("刚写入的条目应当命中")
	}
	if string(got.Value) != string(payload) {
		t.Errorf("值不一致：期望 %q，实际 %q", payload, got.Value)
	}
	if got.ContentType != "application/json" {
		t.Errorf("ContentType 不一致：%q", got.ContentType)
	}

	// 删除后不应命中。
	if err := store.Delete(key); err != nil {
		t.Fatalf("删除失败: %v", err)
	}
	if _, ok := store.Get(key); ok {
		t.Error("删除后不应命中")
	}
}

// TestRedisVersionInvalidationAcrossReplicas 验证版本围栏会通过 Redis
// Pub/Sub 抵达另一个副本：其旧 L1 被定向清理，且旧版本请求不再可命中。
func TestRedisVersionInvalidationAcrossReplicas(t *testing.T) {
	addr := testRedisAddr(t)
	newOrchestrator := func() *Orchestrator {
		o, err := New(Options{
			L1Capacity:  100,
			L1TTL:       time.Minute,
			L1Admission: L1AdmissionOptions{Enabled: false},
			L2Driver:    "redis",
			L2Addr:      addr,
			L2TTL:       time.Minute,
			Policy:      DefaultPolicy(),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() {
			o.Reset()
			if rs, ok := o.l2.(*redisStore); ok {
				_ = rs.Close()
			}
		})
		return o
	}

	a := newOrchestrator()
	b := newOrchestrator()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go b.RunInvalidationSubscriber(ctx)
	// Subscription establishment is asynchronous; publish an initial state and
	// give Redis one scheduling turn before filling B's L1.
	a.ActivateModelVersion("model-a", "r1")
	time.Sleep(50 * time.Millisecond)
	b.ActivateModelVersion("model-a", "r1")
	key := versionedTestKey(t, "r1")
	if err := b.Store(key, []byte("old"), "text/plain", false); err != nil {
		t.Fatalf("Store: %v", err)
	}
	if got := b.Stats().L1.Entries; got != 1 {
		t.Fatalf("准备阶段 B L1 应有一条旧数据，实际 %d", got)
	}

	a.ActivateModelVersion("model-a", "r2")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		lookup, err := b.Lookup(KeyInput{
			TenantID:           "tenant-a",
			Model:              "model-a",
			ModelRevision:      "r1",
			NormalizedMessages: []byte(`[{"role":"user","content":"hello"}]`),
		}, CheckInput{Temperature: &zeroTemp})
		if err == nil && !lookup.Hit && !lookup.Cacheable && b.Stats().L1.Entries == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("跨副本版本失效未在期限内生效")
}

// TestRedisStoreTTLIsEnforcedByServer 验证过期由 Redis 自己执行。
//
// 这条很重要：实现里刻意不自己判断过期时间，而是交给 Redis 的 PX。
// 若实现写错了 TTL（例如把秒当成毫秒），条目会立刻消失或永不过期——
// 两种都会让缓存行为与预期不符，且极难从上层察觉。
func TestRedisStoreTTLIsEnforcedByServer(t *testing.T) {
	addr := testRedisAddr(t)
	store, err := NewRedisStore(RedisStoreOptions{
		Addr: addr, KeyPrefix: "routecache:test:ttl:", TTL: 400 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("创建失败: %v", err)
	}
	rs := store.(*redisStore)
	defer rs.Close()
	defer rs.PurgeAll()

	if err := store.Set("expiring", &Entry{Value: []byte("x"), StoredAt: time.Now()}); err != nil {
		t.Fatalf("写入失败: %v", err)
	}
	if _, ok := store.Get("expiring"); !ok {
		t.Fatal("写入后应立即可读")
	}
	time.Sleep(700 * time.Millisecond)
	if _, ok := store.Get("expiring"); ok {
		t.Error("超过 TTL 后不应命中——说明 TTL 没有真正生效")
	}
}

// TestRedisStoreSharedAcrossInstances 是本项能力的核心验证。
//
// 它模拟"两个网关副本共用一份 L2"：A 写入，B 能读到。
// 内存驱动的 L2 **做不到**这一点（各存各的），因此这条测试同时
// 也是"分布式 L2 确实生效"的证据。
func TestRedisStoreSharedAcrossInstances(t *testing.T) {
	addr := testRedisAddr(t)
	opts := RedisStoreOptions{Addr: addr, KeyPrefix: "routecache:test:share:", TTL: time.Minute}

	a, err := NewRedisStore(opts)
	if err != nil {
		t.Fatalf("创建副本 A 失败: %v", err)
	}
	b, err := NewRedisStore(opts)
	if err != nil {
		t.Fatalf("创建副本 B 失败: %v", err)
	}
	ra, rb := a.(*redisStore), b.(*redisStore)
	defer ra.Close()
	defer rb.Close()
	defer ra.PurgeAll()

	payload := []byte("由副本 A 写入的答案")
	if err := a.Set("shared", &Entry{Value: payload, StoredAt: time.Now()}); err != nil {
		t.Fatalf("A 写入失败: %v", err)
	}

	got, ok := b.Get("shared")
	if !ok {
		t.Fatal("副本 B 读不到 A 写入的条目——L2 没有真正共享")
	}
	if string(got.Value) != string(payload) {
		t.Errorf("跨副本读到内容不一致：%q", got.Value)
	}

	// 反向验证"内存驱动做不到这件事"，把结论钉在测试里。
	mem := NewMemoryStore(100, time.Minute)
	if err := mem.Set("shared", &Entry{Value: payload, StoredAt: time.Now()}); err != nil {
		t.Fatalf("内存写入失败: %v", err)
	}
	other := NewMemoryStore(100, time.Minute)
	if _, ok := other.Get("shared"); ok {
		t.Error("内存驱动不应跨实例共享——若这里命中，说明测试前提写错了")
	}
}

// TestRedisStorePurgeAllOnlyTouchesOwnNamespace 验证清空不会误伤邻居。
//
// 生产上 Redis 常与其它业务共用实例，一次 FLUSHDB 就是事故。
// 本实现用 SCAN + 前缀匹配 + 分批 DEL，这条测试就是它的看门人。
func TestRedisStorePurgeAllOnlyTouchesOwnNamespace(t *testing.T) {
	addr := testRedisAddr(t)
	mine, err := NewRedisStore(RedisStoreOptions{
		Addr: addr, KeyPrefix: "routecache:test:mine:", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("创建失败: %v", err)
	}
	neighbor, err := NewRedisStore(RedisStoreOptions{
		Addr: addr, KeyPrefix: "routecache:test:neighbor:", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("创建失败: %v", err)
	}
	rm := mine.(*redisStore)
	rn := neighbor.(*redisStore)
	defer rm.Close()
	defer rn.Close()
	defer rm.PurgeAll()
	defer rn.PurgeAll()

	for i := 0; i < 20; i++ {
		_ = mine.Set(fmt.Sprintf("k%d", i), &Entry{Value: []byte("v"), StoredAt: time.Now()})
		_ = neighbor.Set(fmt.Sprintf("k%d", i), &Entry{Value: []byte("v"), StoredAt: time.Now()})
	}

	rm.PurgeAll()

	if _, ok := mine.Get("k0"); ok {
		t.Error("PurgeAll 后本命名空间应已清空")
	}
	if _, ok := neighbor.Get("k0"); !ok {
		t.Error("PurgeAll 不应影响其它命名空间——生产上与其它业务共用实例时这是事故")
	}
}

// TestRedisStoreStatsCountsEntriesOfOwnNamespace 验证条目数只统计自己的前缀。
func TestRedisStoreStatsCountsEntriesOfOwnNamespace(t *testing.T) {
	addr := testRedisAddr(t)
	s, err := NewRedisStore(RedisStoreOptions{
		Addr: addr, KeyPrefix: "routecache:test:stats:", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("创建失败: %v", err)
	}
	rs := s.(*redisStore)
	defer rs.Close()
	defer rs.PurgeAll()

	noise, err := NewRedisStore(RedisStoreOptions{
		Addr: addr, KeyPrefix: "routecache:test:statsnoise:", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("创建失败: %v", err)
	}
	nr := noise.(*redisStore)
	defer nr.Close()
	defer nr.PurgeAll()
	for i := 0; i < 50; i++ {
		_ = noise.Set(fmt.Sprintf("n%d", i), &Entry{Value: []byte("v"), StoredAt: time.Now()})
	}

	for i := 0; i < 7; i++ {
		_ = s.Set(fmt.Sprintf("k%d", i), &Entry{Value: []byte("v"), StoredAt: time.Now()})
	}
	// 命中与未命中要能被区分统计。
	if _, ok := s.Get("k0"); !ok {
		t.Fatal("k0 应命中")
	}
	if _, ok := s.Get("不存在"); ok {
		t.Fatal("不存在的键不应命中")
	}

	st := s.Stats()
	if st.Entries != 7 {
		t.Errorf("条目数应只统计本命名空间（期望 7），实际 %d——"+
			"用 DBSIZE 会把邻居的数据算进来，得出误导性的容量结论", st.Entries)
	}
	if st.Hits != 1 || st.Misses != 1 {
		t.Errorf("命中/未命中统计错误：hits=%d misses=%d", st.Hits, st.Misses)
	}
}

// TestDistributedLockMutualExclusion 验证跨副本领导权是真正的互斥。
func TestDistributedLockMutualExclusion(t *testing.T) {
	addr := testRedisAddr(t)
	s, err := NewRedisStore(RedisStoreOptions{
		Addr: addr, KeyPrefix: "routecache:test:lock:", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("创建失败: %v", err)
	}
	rs := s.(*redisStore)
	defer rs.Close()
	defer rs.PurgeAll()

	ctx := context.Background()
	lockA := newRedisLock(rs.Client(), "routecache:test:lock:", 30*time.Second)
	lockB := newRedisLock(rs.Client(), "routecache:test:lock:", 30*time.Second)

	key := "same-key"
	gotA, err := lockA.Acquire(ctx, key, "tokenA")
	if err != nil || !gotA {
		t.Fatalf("副本 A 应拿到锁：got=%v err=%v", gotA, err)
	}
	gotB, err := lockB.Acquire(ctx, key, "tokenB")
	if err != nil {
		t.Fatalf("副本 B 获取锁返回错误: %v", err)
	}
	if gotB {
		t.Fatal("副本 B 不应同时拿到同一把锁——互斥失效会导致两个副本重复推理")
	}

	// A 释放后 B 应能拿到。
	if err := lockA.Release(ctx, key, "tokenA"); err != nil {
		t.Fatalf("释放失败: %v", err)
	}
	gotB2, err := lockB.Acquire(ctx, key, "tokenB")
	if err != nil || !gotB2 {
		t.Fatalf("A 释放后 B 应能拿到锁：got=%v err=%v", gotB2, err)
	}
}

// TestDistributedLockReleaseOnlyOwnToken 验证释放只删自己的锁。
//
// 竞态场景：A 的租约到期、B 拿到锁，此时 A 才执行释放。
// 若无 token 校验，A 会把**B 的锁**删掉，于是 C 也能拿到锁，
// 出现两个副本同时执行。这类竞态在压测里偶发，在生产里会造成重复计费。
func TestDistributedLockReleaseOnlyOwnToken(t *testing.T) {
	addr := testRedisAddr(t)
	s, err := NewRedisStore(RedisStoreOptions{
		Addr: addr, KeyPrefix: "routecache:test:locktok:", TTL: time.Minute,
	})
	if err != nil {
		t.Fatalf("创建失败: %v", err)
	}
	rs := s.(*redisStore)
	defer rs.Close()
	defer rs.PurgeAll()

	ctx := context.Background()
	// 租约 1 秒，模拟"A 超时后 B 才拿到锁"。
	short := newRedisLock(rs.Client(), "routecache:test:locktok:", time.Second)
	long := newRedisLock(rs.Client(), "routecache:test:locktok:", 30*time.Second)

	key := "k"
	if ok, _ := short.Acquire(ctx, key, "tokenA"); !ok {
		t.Fatal("A 应拿到锁")
	}
	// 等租约过期。
	time.Sleep(1200 * time.Millisecond)
	if ok, _ := long.Acquire(ctx, key, "tokenB"); !ok {
		t.Fatal("租约过期后 B 应能拿到锁")
	}
	// A 此时才释放：不应删掉 B 的锁。
	if err := short.Release(ctx, key, "tokenA"); err != nil {
		t.Fatalf("释放返回错误: %v", err)
	}
	var bHeld atomic.Bool
	probe := newRedisLock(rs.Client(), "routecache:test:locktok:", time.Second)
	if ok, _ := probe.Acquire(ctx, key, "tokenC"); ok {
		bHeld.Store(false)
		_ = probe.Release(ctx, key, "tokenC")
	} else {
		bHeld.Store(true)
	}
	if !bHeld.Load() {
		t.Error("A 用旧 token 释放时删掉了 B 的锁——" +
			"无 token 校验的释放会导致两个副本同时执行同一份计算")
	}
}

// TestCrossReplicaMergeAvoidsDuplicateWork 验证跨副本合并真的省掉了重复推理。
//
// 场景：两个 Orchestrator 实例（模拟两个网关副本）共用同一个 Redis，
// 同时收到同一个未命中请求。期望只有 1 次 fn 调用，另一次通过等待 L2 结果合并。
func TestCrossReplicaMergeAvoidsDuplicateWork(t *testing.T) {
	addr := testRedisAddr(t)

	mk := func(name string) (*Orchestrator, func()) {
		o, err := New(Options{
			L1Capacity: 100,
			L1TTL:      time.Minute,
			L2Driver:   "redis",
			L2Addr:     addr,
			L2TTL:      time.Minute,
			LockTTL:    30 * time.Second,
			Policy:     DefaultPolicy(),
		})
		if err != nil {
			t.Fatalf("创建副本 %s 失败: %v", name, err)
		}
		return o, func() { o.Reset() }
	}

	repA, cleanA := mk("A")
	repB, cleanB := mk("B")
	defer cleanA()
	defer cleanB()

	if !repA.crossReplica || !repB.crossReplica {
		t.Fatal("L2=redis 时应自动启用跨副本协作")
	}

	temp := 0.0
	key, err := BuildKey(KeyInput{
		TenantID: "t1", Model: "m1",
		// 必须是合法 JSON：缓存键会把消息原文作为 json.RawMessage 序列化，
		// 传普通字符串会直接报 "invalid character looking for beginning of value"。
		NormalizedMessages: []byte(`[{"role":"user","content":"cross-replica-merge-test"}]`),
		Parameters:         GenerationParams{Temperature: &temp},
	})
	if err != nil {
		t.Fatalf("构造缓存键失败: %v", err)
	}

	var calls atomic.Int64
	payload := []byte(`{"answer":"只应计算一次的答案"}`)

	// 两个副本各自走完整的 Join → 计算 → Complete 流程。
	run := func(o *Orchestrator, start <-chan struct{}, wg *sync.WaitGroup) {
		defer wg.Done()
		<-start
		res, err := o.Join(context.Background(), key, true)
		if err != nil {
			t.Errorf("Join 失败: %v", err)
			return
		}
		switch res.Status {
		case JoinWaiter:
			if res.Entry == nil || string(res.Entry.Value) != string(payload) {
				t.Errorf("等待者拿到的结果不正确: %+v", res.Entry)
			}
		case JoinLeader:
			calls.Add(1)
			// 模拟一次推理耗时，制造出"另一个副本正在算"的时间窗。
			time.Sleep(300 * time.Millisecond)
			res.Handle.Complete(payload, "application/json", false)
		default:
			t.Errorf("意外状态: %v", res.Status)
		}
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(2)
	go run(repA, start, &wg)
	go run(repB, start, &wg)
	close(start)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Errorf("应只发生 1 次后端计算，实际 %d 次——跨副本合并未生效（重复算了 %d 次）",
			got, got-1)
	}
}
