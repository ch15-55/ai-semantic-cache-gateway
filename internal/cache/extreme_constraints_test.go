package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestExtreme14SemanticGuard(t *testing.T) {
	for _, tc := range []struct{ name, prefix, pattern, suffix string }{
		{"digits", "138", "1", "x"}, {"separators", "", "|;:", "!"},
		{"email", "", "a", "@example.test"}, {"identity", "110101", "7", "X"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var samples []map[string]any
			for _, n := range []int{50000, 100000} {
				text := tc.prefix + strings.Repeat(tc.pattern, n/len(tc.pattern)) + tc.suffix
				start := time.Now()
				conflict := semanticEquivalenceConstraintConflict(text+" A", text+" B")
				elapsed := time.Since(start)
				samples = append(samples, map[string]any{"bytes": len(text), "guard_ms": float64(elapsed) / float64(time.Millisecond), "conflict": conflict})
				if !conflict {
					t.Error("oversized questions remained eligible for semantic comparison")
				}
				if elapsed >= 100*time.Millisecond {
					t.Errorf("semantic guard: %d bytes took %v", len(text), elapsed)
				}
			}
			raw, _ := json.Marshal(samples)
			t.Logf("EXTREME %s", raw)
		})
	}
}

func TestExtreme16DenseHardNegatives(t *testing.T) {
	legacy := legacyBenchmarkOptions(t)
	channels := []string{"信用卡", "借记卡", "电子钱包", "微信支付", "支付宝", "网上银行", "银行转账", "银联", "现金", "Apple Pay", "PayPal"}
	type pair struct {
		name, seed string
		queries    []string
	}
	pairs := []pair{
		{"numeric", "退款金额上限是 100 元。", []string{"退款金额上限是 101 元。", "退款金额上限是 1000 元。", "退款金额上限是 100 美元。"}},
		{"window", "L2 缓存是否会在 30 秒内过期？", []string{"L2 缓存是否会过期？", "L2 缓存是否会在 31 秒内过期？", "L1 缓存是否会在 30 秒内过期？"}},
		{"polarity", "该平台支持批量导出。", []string{"该平台不支持批量导出。"}},
		{"entity", "NVMe 固态盘的采购价是 420 元。", []string{"SATA 固态盘的采购价是 420 元。", "NVMe 固态盘的采购价是 420 美元。"}},
	}
	var directed int
	for i, channel := range channels {
		item := pair{fmt.Sprintf("payment_%02d", i), "已结算订单通过" + channel + "支付，退款入口在哪？", nil}
		for j, other := range channels {
			if i == j {
				continue
			}
			item.queries = append(item.queries, "已结算订单通过"+other+"支付，退款入口在哪？")
			if !legacy.constraintConflict(item.seed, item.queries[len(item.queries)-1]) {
				t.Errorf("payment channel %q collided with %q", channel, other)
			}
			directed++
		}
		pairs = append(pairs, item)
	}
	for _, p := range pairs {
		t.Run(p.name, func(t *testing.T) {
			service := semanticTestService(t)
			defer service.Close()
			o := newSemanticTestOrchestrator(t, service.URL, "enforce")
			o.semantic.opts.DomainPolicy = legacy.DomainPolicy
			o.semantic.opts.Reranker.Equivalence = true
			o.semantic.opts.RerankCandidates = 1
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stopped := make(chan struct{})
			go func() { defer close(stopped); o.RunSemantic(ctx) }()
			defer func() { cancel(); <-stopped }()
			seed := semanticTestInput("tenant-a", p.seed)
			o.StoreSemantic(seed, reuseShadowAnswer("确定性答复。"), "application/json")
			waitForSemanticStore(t, o)
			positive := o.LookupSemantic(ctx, seed)
			if !positive.Hit {
				t.Fatalf("seeded L3 positive did not hit: %+v", positive)
			}
			reasons := map[string]int{}
			for _, question := range p.queries {
				got := o.LookupSemantic(ctx, semanticTestInput("tenant-a", question))
				if got.Hit || got.Failed || got.TimedOut {
					t.Errorf("hard negative %q: %+v", question, got)
				}
				reasons[got.Reason]++
			}
			other := o.LookupSemantic(ctx, semanticTestInput("tenant-b", p.seed))
			if other.Hit || other.Failed || other.TimedOut {
				t.Errorf("cross-tenant lookup: %+v", other)
			}
			raw, _ := json.Marshal(map[string]any{"queries": len(p.queries), "reasons": reasons, "cross_tenant_probes": 1, "positive_l3_hit": positive.Hit})
			t.Logf("EXTREME %s", raw)
		})
	}
	t.Logf("EXTREME {\"ordered_payment_swaps\":%d,\"payment_channels\":%d}", directed, len(channels))
}
