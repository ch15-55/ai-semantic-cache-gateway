package prefix

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// 这些测试需要一个**真实 Redis**：跨副本共享的价值恰恰在于"两个进程能看到同一份
// 数据"，用假实现只能证明接口调对了，证明不了与真实 Redis 的互操作
// （哈希字段、TTL、SCAN 游标）。没有 Redis 时跳过而不是失败——
// 否则会把"必须装 Redis"这个环境依赖带进交付物。

func testShared(t *testing.T) SharedStore {
	t.Helper()
	addr := os.Getenv("ROUTECACHE_TEST_REDIS")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	s, err := NewRedisShared(RedisSharedOptions{
		Addr:      addr,
		KeyPrefix: fmt.Sprintf("routecache:test:affinity:%s:%d:", t.Name(), time.Now().UnixNano()),
		TTL:       time.Minute,
	})
	if err != nil {
		t.Skipf("跳过：连不上 Redis（%s）：%v", addr, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = clearShared(ctx, s)
		if c, ok := s.(*redisShared); ok {
			_ = c.Close()
		}
	})
	return s
}

func waitForSharedRecord(t *testing.T, store SharedStore, prefixHash, instanceID string, want bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		records, err := store.Snapshot(ctx)
		if err != nil {
			t.Fatalf("读取共享亲和目录失败: %v", err)
		}
		_, present := records[prefixHash][instanceID]
		if present == want {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("等待共享记录 %s/%s 的存在状态变为 %v 超时", prefixHash, instanceID, want)
		}
	}
}

// TestSharedAffinityVisibleAcrossReplicas 是本项能力的核心验证。
//
// 场景：副本 A 观察到"前缀 P 由实例 e1 服务过"，副本 B 此前完全不知道 P。
// 期望 B 同步之后也能看到这条记录——这正是"亲和路由的命中率不随副本数下降"
// 的前提。若做不到，4 个副本各记 1/4 流量，亲和的价值会被副本数抵消掉。
func TestSharedAffinityVisibleAcrossReplicas(t *testing.T) {
	shared := testShared(t)

	// 两个独立的目录实例，模拟两个网关副本。
	a := NewDirectory(Options{TTL: time.Minute, Shared: shared})
	b := NewDirectory(Options{TTL: time.Minute, Shared: shared})

	if !a.SharedEnabled() || !b.SharedEnabled() {
		t.Fatal("应已启用跨副本共享")
	}

	const ph = "prefix-hash-1"
	const inst = "e1"

	// 副本 B 一开始对 P 一无所知。
	if got := b.Weight(ph, inst); got != 0 {
		t.Fatalf("前置条件不成立：B 本来不该知道这个前缀，实际权重 %v", got)
	}

	// 等待异步发布真正可见，避免把固定休眠当作 Redis 同步屏障。
	a.Observe(ph, inst)
	waitForSharedRecord(t, shared, ph, inst, true)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if merged, err := b.SyncFromShared(ctx); err != nil || merged != 1 || b.Weight(ph, inst) <= 0 {
		t.Fatalf("副本 B 未合并共享记录: merged=%d, err=%v", merged, err)
	}
}

// TestSharedMergesNewerTimestamp 验证从 Redis 同步时只保留更新的时间。
func TestSharedMergesNewerTimestamp(t *testing.T) {
	shared := testShared(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	b := NewDirectory(Options{TTL: time.Minute, Shared: shared})
	const ph = "prefix-hash-2"
	const inst = "e1"
	old := time.Now().Add(-time.Second).Truncate(time.Millisecond)
	newer := old.Add(500 * time.Millisecond)
	for _, step := range []struct {
		published, expected time.Time
		merged              int
	}{{old, old, 1}, {newer, newer, 1}, {old, newer, 0}} {
		if err := shared.Publish(ctx, ph, inst, step.published); err != nil {
			t.Fatalf("发布共享时间戳失败: %v", err)
		}
		merged, err := b.SyncFromShared(ctx)
		if err != nil || merged != step.merged || !b.entries[ph][inst].Equal(step.expected) {
			t.Fatalf("同步时间戳 %v: 得到 %v，期望 %v；merged=%d，err=%v",
				step.published, b.entries[ph][inst], step.expected, merged, err)
		}
	}
}

// TestSharedDisabledIsNoop 验证未启用共享时目录行为与之前完全一致。
//
// 单副本部署不该因为"加了共享能力"而多出任何开销或行为变化。
func TestSharedDisabledIsNoop(t *testing.T) {
	d := NewDirectory(Options{TTL: time.Minute})
	if d.SharedEnabled() {
		t.Fatal("未传 Shared 时不应报告共享已启用")
	}
	// 同步应当是空操作而不是报错（否则定时同步循环会刷错误日志）。
	merged, err := d.SyncFromShared(context.Background())
	if err != nil || merged != 0 {
		t.Errorf("未启用共享时同步应为空操作，实际 merged=%d err=%v", merged, err)
	}
	// 本地行为不受影响。
	d.Observe("ph", "e1")
	if got := d.Weight("ph", "e1"); got <= 0 {
		t.Errorf("本地记录应当正常工作，实际权重 %v", got)
	}
}

// TestSharedForgetRemovesAcrossReplicas 验证实例下线时共享记录也被清除。
func TestSharedForgetRemovesAcrossReplicas(t *testing.T) {
	shared := testShared(t)
	ctx := context.Background()

	a := NewDirectory(Options{TTL: time.Minute, Shared: shared})
	b := NewDirectory(Options{TTL: time.Minute, Shared: shared})

	const ph = "prefix-hash-3"
	const inst = "e-down"

	a.Observe(ph, inst)
	waitForSharedRecord(t, shared, ph, inst, true)

	// 实例下线：A 调用 Forget。
	a.Forget(inst)
	waitForSharedRecord(t, shared, ph, inst, false)

	// B 同步后不应再看到这个已下线的实例。
	if _, err := b.SyncFromShared(ctx); err != nil {
		t.Fatalf("同步失败: %v", err)
	}
	if got := b.Weight(ph, inst); got > 0 {
		t.Errorf("已下线实例的共享记录应被清除，实际 B 仍看到权重 %v——"+
			"这会把流量持续引向一个不存在的节点", got)
	}
}

// TestSharedClearRemovesSharedState 验证 Clear 会连共享层一起清。
//
// 对照实验每一轮都调 Clear 把状态拉回起点。若只清本地，
// 下一次同步会把记录原样拉回来，表现为"reset 之后亲和立刻又有了"。
func TestSharedClearRemovesSharedState(t *testing.T) {
	shared := testShared(t)
	ctx := context.Background()

	a := NewDirectory(Options{TTL: time.Minute, Shared: shared})
	b := NewDirectory(Options{TTL: time.Minute, Shared: shared})

	const ph = "prefix-hash-4"
	a.Observe(ph, "e1")
	waitForSharedRecord(t, shared, ph, "e1", true)

	a.Clear()
	waitForSharedRecord(t, shared, ph, "e1", false)

	if _, err := b.SyncFromShared(ctx); err != nil {
		t.Fatalf("同步失败: %v", err)
	}
	if got := b.Weight(ph, "e1"); got > 0 {
		t.Errorf("Clear 之后共享层应已清空，实际 B 仍合并到权重 %v——"+
			"对照实验的起点会因此不干净", got)
	}
}

// TestSharedPublishFailureDoesNotBreakLocal 验证共享层故障不影响本地亲和。
//
// 共享是**增强**而不是单点：Redis 抖动时，本副本的亲和必须照常工作。
// 若把共享做成必需依赖，就等于给一个纯优化项引入了新的故障点。
func TestSharedPublishFailureDoesNotBreakLocal(t *testing.T) {
	// 指向一个必然连不上的地址，但绕过构造时的连通性检查，
	// 直接构造一个"连不上"的后端来模拟运行期故障。
	broken := &brokenShared{}
	d := NewDirectory(Options{TTL: time.Minute, Shared: broken})

	d.Observe("ph", "e1")
	if got := d.Weight("ph", "e1"); got <= 0 {
		t.Error("共享层故障时本地记录仍必须生效——" +
			"否则一个纯优化项会把网关的核心能力拖垮")
	}
	// 同步失败应返回错误而不是 panic，且计数被记录。
	if _, err := d.SyncFromShared(context.Background()); err == nil {
		t.Error("同步失败时应返回错误，便于上层观测")
	}
	if d.Stats().SharedErrors == 0 {
		t.Error("共享错误应被计数，否则故障是隐形的")
	}
}

// brokenShared 模拟一个持续故障的共享后端。
type brokenShared struct{}

func (brokenShared) Publish(context.Context, string, string, time.Time) error {
	return fmt.Errorf("模拟共享存储故障")
}
func (brokenShared) Snapshot(context.Context) (map[string]map[string]time.Time, error) {
	return nil, fmt.Errorf("模拟共享存储故障")
}
func (brokenShared) Forget(context.Context, string) error {
	return fmt.Errorf("模拟共享存储故障")
}
