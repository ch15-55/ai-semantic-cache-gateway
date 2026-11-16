// --- 模块边界声明 ---
// 模块: M4 实例注册与熔断 (internal/registry/)
// 职责: 首内容与取消并发时的本地计数交接回归。
// 允许修改: internal/registry/ 下的文件。
// 接口文档: docs/interfaces/registry.md
// ---

package registry

import (
	"sync"
	"testing"
)

func TestWorkTicketConcurrentDecodeAndCancelLeavesNoLocalWork(t *testing.T) {
	for round := 0; round < 16; round++ {
		inst := &Instance{ID: "e1"}
		start := make(chan struct{})
		var workers sync.WaitGroup
		for i := 0; i < 64; i++ {
			inst.OnRequestStart()
			ticket := inst.BeginWork(128)
			workers.Add(2)
			go func() {
				defer workers.Done()
				<-start
				ticket.StartDecode()
				ticket.StartDecode()
			}()
			go func() {
				defer workers.Done()
				<-start
				inst.OnRequestEndCanceled()
				ticket.Finish()
				ticket.Finish()
			}()
		}
		close(start)
		workers.Wait()
		live := inst.LiveWorkSnapshot()
		if live.Concurrency != 0 || live.TokensInflight != 0 || live.ActiveDecode != 0 {
			t.Fatalf("round %d: concurrent cancellation leaked local work: %+v", round, live)
		}
	}
}
