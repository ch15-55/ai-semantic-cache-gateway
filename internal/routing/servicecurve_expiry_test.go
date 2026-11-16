// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 服务曲线在无新观测时的样本保鲜期回归。
// 允许修改: internal/routing/ 下的文件。
// 接口文档: docs/interfaces/routing.md
// ---

package routing

import (
	"testing"
	"time"
)

func TestServiceCellCachedAggregateExpiresWithoutNewObservations(t *testing.T) {
	cfg := DefaultServiceCurveConfig()
	cfg.WindowSamples, cfg.WindowTTLMS, cfg.MinSamples = 4, 10000, 1
	start := time.Unix(1000, 0)
	cell := &serviceCellState{}
	cell.put(serviceSample{at: start, ttftMS: 120, tpotMS: 8, prefillMS: 1}, cfg.WindowSamples)
	cell.put(serviceSample{at: start.Add(5 * time.Second), ttftMS: 240, tpotMS: 16, prefillMS: 2}, cfg.WindowSamples)
	check := func(now time.Time, count int, ttft, tpot, prefill float64) {
		t.Helper()
		agg, ok := cell.read(now, cfg)
		if ok != (count > 0) || agg.samples != count || agg.tpotSamples != count ||
			agg.ttftMS != ttft || agg.tpotMS != tpot || agg.prefillMS != prefill {
			t.Fatalf("read at %v: ok=%v, aggregate=%+v", now.Sub(start), ok, agg)
		}
		if count == 0 && confidenceOf(agg, cfg) != ConfidenceInvalid {
			t.Fatalf("expired observations must be unknown, not fast: %+v", agg)
		}
	}
	check(start.Add(5*time.Second), 2, 180, 12, 1.5)
	check(start.Add(10*time.Second), 2, 180, 12, 1.5) // age == TTL remains valid
	check(start.Add(10*time.Second+time.Nanosecond), 1, 240, 16, 2)
	check(start.Add(15*time.Second+time.Nanosecond), 0, 0, 0, 0)
	if cell.count != 2 {
		t.Fatal("expiration must retain raw samples until ring replacement")
	}

	// The existing zero-TTL setting disables expiration, including after a
	// configuration change; cached omission must not hide the retained samples.
	cfg.WindowTTLMS = 0
	check(start.Add(time.Hour), 2, 180, 12, 1.5)
	check(start.Add(2*time.Hour), 2, 180, 12, 1.5)
}
