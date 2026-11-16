// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 回源首字样本与独立网关排队的口径回归。
// 允许修改: internal/routing/ 下的文件。
// 接口文档: docs/interfaces/routing.md
// ---

package routing

import (
	"math"
	"testing"
)

func TestServiceObservationTTFTScopeDoesNotDoubleSubtractGatewayWait(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ttft     float64
		upstream bool
		want     float64
	}{
		{name: "legacy", ttft: 500, want: 3},
		{name: "upstream", ttft: 300, upstream: true, want: 3},
		{name: "gateway_wait_exceeds_backend", ttft: 100, upstream: true, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := serviceSched(t, nil)
			defer s.Close()
			for range 8 {
				s.ObserveDecode(ServiceObservation{
					InstanceID: "fast", Class: OutputClassShort,
					TTFTMS: tc.ttft, TTFTFromUpstreamDispatch: tc.upstream,
					QueueWaitMS: 200, PromptTokens: 100,
				})
			}
			cell, ok := s.ServiceCellFor("fast", OutputClassShort)
			if !ok || math.Abs(cell.PurePrefillMSPerToken-tc.want) > 1e-9 {
				t.Fatalf("scope=%v: cell=%+v, want prefill %v", tc.upstream, cell, tc.want)
			}
			if cell.TTFTMS != tc.ttft || cell.QueueWaitMS != 200 {
				t.Fatalf("independent observations changed: %+v", cell)
			}
		})
	}
}
