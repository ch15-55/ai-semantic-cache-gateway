package cache

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// TestJoinHandleCompleteFailAreMutuallyExclusive 验证 Complete 与 Fail 的幂等互斥。
//
// 这是本轮修复的直接回归测试。原实现是：
//
//	if h.finished { return }
//	h.finished = true          // 普通 bool：检查与置位之间没有互斥
//	... close(c.done)
//
// 两个调用方同时通过检查时，会**都去 close 同一个 channel**，
// Go 直接 panic（close of closed channel），整个网关进程退出。
//
// 这个竞态不是理论问题：加上"提前返回兜底 Fail"之后，正常路径上的
// Complete（流式回放协程）与兜底 Fail（请求路径 defer）会天然并发出现。
func TestJoinHandleCompleteFailAreMutuallyExclusive(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())

	const rounds = 200
	for i := 0; i < rounds; i++ {
		input := baseKeyInput()
		seed := int64(i + 1)
		input.Parameters.Seed = &seed
		key, err := BuildKey(input)
		if err != nil {
			t.Fatalf("构造键失败: %v", err)
		}
		res, err := o.Join(context.Background(), key, true)
		if err != nil {
			t.Fatalf("Join 失败: %v", err)
		}
		if res.Status != JoinLeader {
			t.Fatalf("第一轮应为 leader，实际 %v", res.Status)
		}
		h := res.Handle

		// Complete 与 Fail 竞争同一次收尾。
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); h.Complete([]byte(`{"ok":1}`), "application/json", false) }()
		go func() { defer wg.Done(); h.Fail(errors.New("aborted")) }()
		wg.Wait()

		// 收尾一次之后，再调用任意一个都不应有任何副作用（幂等）。
		h.Complete([]byte(`{"late":1}`), "application/json", false)
		h.Fail(errors.New("late"))

		// 等待者列表必须被清空：残留意味着有请求会一直挂在 c.done 上。
		if n := inflightJoins(o); n != 0 {
			t.Fatalf("第 %d 轮后仍有 %d 个等待中的合并调用未清理", i, n)
		}
	}
}

// TestJoinWaiterIsReleasedOnLeaderEarlyReturn 验证 leader 提前返回时
// 等待者会被唤醒，而不是一直阻塞到超时。
//
// 对应的真实缺陷：leader 在拿到 joinHandle 之后，请求路径上还有若干条
// 提前返回的分支（选点失败、请求体改写失败、上游 4xx、客户端取消）。
// 原实现只在"适配器返回错误"与"上游 5xx"两条分支上调用 Fail，
// 其余分支直接 return——等待者只能等超时。
//
// 本测试用 defer 兜底的形式复现修复后的语义：无论 leader 走哪条分支出去，
// 等待者都会在很短的时间内被释放。
func TestJoinWaiterIsReleasedOnLeaderEarlyReturn(t *testing.T) {
	// 覆盖用户点名的四类提前返回场景。
	cases := []struct {
		name    string
		abort   func(h *JoinHandle)
		wantErr bool
	}{
		{
			name:    "选点失败",
			abort:   func(h *JoinHandle) { h.Fail(errors.New("没有可用实例")) },
			wantErr: true,
		},
		{
			name:    "请求体改写失败",
			abort:   func(h *JoinHandle) { h.Fail(errors.New("改写请求体失败")) },
			wantErr: true,
		},
		{
			name:    "上游失败（4xx 非重试）",
			abort:   func(h *JoinHandle) { h.Fail(errors.New("上游返回 HTTP 400")) },
			wantErr: true,
		},
		{
			name:    "流中断",
			abort:   func(h *JoinHandle) { h.Fail(errors.New("流式响应无法还原为完整内容")) },
			wantErr: true,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := newTestOrchestrator(t, DefaultPolicy())
			key, err := BuildKey(baseKeyInput())
			if err != nil {
				t.Fatalf("构造键失败: %v", err)
			}

			// leader 先占位。
			lead, err := o.Join(context.Background(), key, true)
			if err != nil || lead.Status != JoinLeader {
				t.Fatalf("应为 leader，实际 %v err=%v", lead.Status, err)
			}

			// 等待者在另一个 goroutine 上 Join。
			done := make(chan JoinResult, 1)
			go func() {
				r, _ := o.Join(context.Background(), key, true)
				done <- r
			}()
			// 等它真的进入等待（避免与 leader 的 join 竞争次序）。
			time.Sleep(20 * time.Millisecond)

			// leader 提前返回：兜底 Fail。
			c.abort(lead.Handle)

			select {
			case r := <-done:
				// 等待者必须被唤醒，且**不跟随** leader 的错误：
				// 它应当自行走未合并路径，而不是把偶发失败放大成一批失败。
				if r.Status != JoinNotApplicable {
					t.Errorf("等待者应回到 JoinNotApplicable 自行处理，实际 %v", r.Status)
				}
				if c.wantErr && r.Err == nil {
					t.Error("等待者应收到 leader 的错误信息用于诊断")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("leader 提前返回后等待者仍未被释放（会一直阻塞到超时）")
			}

			if n := inflightJoins(o); n != 0 {
				t.Errorf("收尾后仍有 %d 个合并调用残留，说明等待者列表没被清理", n)
			}
		})
	}
}

// TestJoinWaiterNotHarmedByLeaderSuccess 验证正常路径没有被兜底逻辑破坏。
func TestJoinWaiterNotHarmedByLeaderSuccess(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	key, err := BuildKey(baseKeyInput())
	if err != nil {
		t.Fatalf("构造键失败: %v", err)
	}

	lead, err := o.Join(context.Background(), key, true)
	if err != nil || lead.Status != JoinLeader {
		t.Fatalf("应为 leader，实际 %v err=%v", lead.Status, err)
	}

	done := make(chan JoinResult, 1)
	go func() {
		r, _ := o.Join(context.Background(), key, true)
		done <- r
	}()
	time.Sleep(20 * time.Millisecond)

	payload := []byte(`{"choices":[{"message":{"content":"hi"}}]}`)
	lead.Handle.Complete(payload, "application/json", false)

	select {
	case r := <-done:
		if r.Status != JoinWaiter {
			t.Errorf("正常完成时等待者应拿到合并结果，实际 %v", r.Status)
		}
		if r.Entry == nil || string(r.Entry.Value) != string(payload) {
			t.Errorf("等待者拿到的内容不正确: %+v", r.Entry)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leader 正常完成后等待者未被唤醒")
	}

	// 结果应当已写入缓存。
	res, err := o.Lookup(baseKeyInput(), CheckInput{Temperature: &zeroTemp})
	if err != nil {
		t.Fatalf("查询失败: %v", err)
	}
	if !res.Hit {
		t.Error("leader 完成后结果应已写入缓存")
	}
}

// TestSingleflightWaitsForLeaderRemainderThenStoredHitIsFast records the two
// distinct cache paths: a duplicate arriving late still waits for the leader,
// while the same request after completion is served from storage immediately.
func TestSingleflightWaitsForLeaderRemainderThenStoredHitIsFast(t *testing.T) {
	o := newTestOrchestrator(t, DefaultPolicy())
	key, err := BuildKey(baseKeyInput())
	if err != nil {
		t.Fatal(err)
	}
	lead, err := o.Join(context.Background(), key, true)
	if err != nil || lead.Status != JoinLeader {
		t.Fatalf("leader Join=%v err=%v", lead.Status, err)
	}

	// Model a long generation with a duplicate arriving 1.6s after dispatch.
	time.Sleep(1600 * time.Millisecond)
	waiterStarted := time.Now()
	done := make(chan JoinResult, 1)
	go func() { r, _ := o.Join(context.Background(), key, true); done <- r }()
	time.Sleep(100 * time.Millisecond) // allow Join to register as a waiter
	remaining := 250 * time.Millisecond
	time.Sleep(remaining)
	lead.Handle.Complete([]byte(`{"ok":true}`), "application/json", false)

	var merged JoinResult
	select {
	case merged = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("merge waiter did not wake on leader completion")
	}
	waitDuration := time.Since(waiterStarted)
	if merged.Status != JoinWaiter || merged.Entry == nil {
		t.Fatalf("want merge waiter with entry, got %+v", merged)
	}
	if waitDuration < remaining || waitDuration > 1200*time.Millisecond {
		t.Fatalf("merge waiter duration=%s; expected to span leader remainder (~%s), not complete instantly or wait full generation", waitDuration, remaining)
	}
	t.Logf("merge waiter arriving after 1.6s waited %s for leader remainder", waitDuration)

	storedStarted := time.Now()
	stored, err := o.Lookup(baseKeyInput(), CheckInput{Temperature: &zeroTemp})
	if err != nil || !stored.Hit {
		t.Fatalf("post-completion lookup hit=%v err=%v", stored.Hit, err)
	}
	storedDuration := time.Since(storedStarted)
	if storedDuration >= 100*time.Millisecond {
		t.Fatalf("stored hit took %s; expected fast in-memory lookup", storedDuration)
	}
	t.Logf("post-completion stored lookup took %s", storedDuration)
}

// inflightJoins 返回当前仍在等待结果的合并调用数量。
//
// 直接读内部状态而不是加一个导出方法：这个计数只对"是否有等待者被漏掉"
// 这一条测试断言有意义，没有对外暴露的价值。
func inflightJoins(o *Orchestrator) int {
	o.flight.mu.Lock()
	defer o.flight.mu.Unlock()
	return len(o.flight.calls)
}
