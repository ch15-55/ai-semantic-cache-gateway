package cache

import (
	"context"
	"os"
	"testing"
	"time"

	"maas-smart-gateway/internal/cache/guardpolicy"
)

type guardAblationPair struct {
	subset string
	anchor string
	query  string
}

const (
	genericNegative = "generic_negative"
	domainNegative  = "domain_negative"
	monoPositive    = "same_language"
	zhEnPositive    = "zh_en"
	zhMixPositive   = "zh_mixed"
	enMixPositive   = "en_mixed"
)

var guardAblationPairs = []guardAblationPair{
	{genericNegative, "请求超时应设为 15 秒吗？", "请求超时应设为 25 秒吗？"},
	{genericNegative, "How do I set the batch quota to 12%?", "How do I set the batch quota to 22%?"},
	{genericNegative, "导出 v2.1 的配置", "导出 v2.2 的配置"},
	{genericNegative, "把响应导出为 CSV", "把响应导出为 TSV"},
	{genericNegative, "读取响应头 X-Cache-Status", "读取响应头 X-Request-Id"},
	{genericNegative, "可以重试未完成的任务吗？", "禁止重试未完成的任务吗？"},
	{genericNegative, "排队时间不超过 5 分钟", "排队时间超过 5 分钟"},
	{genericNegative, "资料：\n记录 A 的队列已关闭。\n问题：记录 A 的队列处于什么状态？", "资料：\n记录 A 的队列已开启。\n问题：记录 A 的队列处于什么状态？"},
	{domainNegative, "信用卡付款失败怎么处理？", "借记卡付款失败怎么处理？"},
	{domainNegative, "支付宝退款多久到账？", "微信支付退款多久到账？"},
	{domainNegative, "收货地址应该怎么修改？", "账单地址应该怎么修改？"},
	{domainNegative, "导出经营现金流的汇总", "导出投资现金流的汇总"},
	{domainNegative, "如何申请蓝字发票？", "如何申请红字发票？"},
	{domainNegative, "如何恢复公有云里的备份？", "如何恢复私有云里的备份？"},
	{domainNegative, "查询外箱破损时的处理流程", "查询外箱完好时的处理流程"},
	{domainNegative, "怎么核对信用卡的结算明细？", "怎么核对电子钱包的结算明细？"},
	{monoPositive, "请求超时后如何重试？", "调用超时后怎样发起重试？"},
	{monoPositive, "如何检查并发队列容量？", "并发处理时如何查询队列的容量？"},
	{monoPositive, "缓存失效时间怎样查看？", "怎么检查缓存的过期时间？"},
	{monoPositive, "How do I enable streaming for exports?", "How can I turn streaming on for exports?"},
	{monoPositive, "How do I inspect the health check result?", "How can I see whether the health check succeeded?"},
	{monoPositive, "如何查看发票的退款记录？", "怎样查询该发票的退费明细？"},
	{zhEnPositive, "How do I retry after a timeout?", "请求超时后怎样重试？"},
	{zhEnPositive, "Where is the rate limit quota configured?", "限流配额在哪里配置？"},
	{zhEnPositive, "How do I view the cache eviction policy?", "如何查看缓存淘汰策略？"},
	{zhEnPositive, "How can I inspect the prefix cache?", "如何检查前缀缓存？"},
	{zhMixPositive, "怎样查看 queue 的 concurrency？", "怎样查看队列并发？"},
	{zhMixPositive, "如何配置 retry backoff？", "重试退避怎么配置？"},
	{zhMixPositive, "怎样检查 failover 的 health check？", "故障转移的健康检查怎么查看？"},
	{zhMixPositive, "如何启用 streaming export？", "如何启用流式导出？"},
	{enMixPositive, "哪里设置 cache 的 expiry？", "Where do I set cache expiration?"},
	{enMixPositive, "如何为 read replica 启用 failover？", "How do I enable failover for a read replica?"},
	{enMixPositive, "在哪里查看退款的 invoice？", "Where can I see the refund invoice?"},
	{enMixPositive, "如何检查 batch 重复时的 deduplication？", "How do I check deduplication for a repeated batch?"},
	{enMixPositive, "API：这里怎样处理限流配额？", "Where can I configure the rate limit quota?"},
	{enMixPositive, "API 调用后如何配置缓存过期？", "How do I set the cache expiration?"},
}

func (p guardAblationPair) negative() bool {
	return p.subset == genericNegative || p.subset == domainNegative
}

type guardAblationCount struct {
	total, blocked, replayed int
}

func reportGuardAblation(t *testing.T, fixture string, scores []semanticCandidate) {
	t.Helper()
	for _, mode := range []guardpolicy.GuardMode{guardpolicy.ModelOnly, guardpolicy.GenericOnly, guardpolicy.Full} {
		options := SemanticOptions{GuardMode: mode, Score: SemanticScoreOptions{Threshold: .75, Margin: .05, minDense: .55},
			Reranker: SemanticServiceOptions{Equivalence: true}}
		if mode == guardpolicy.Full {
			options.DomainPolicy = legacyBenchmarkOptions(t).DomainPolicy
		}
		rows := make(map[string]guardAblationCount)
		for i, pair := range guardAblationPairs {
			candidate := scores[i]
			query := semanticEntry{Question: pair.query}
			query.Slots = semanticInitialSlots(query)
			candidate.entry.Slots = semanticInitialSlots(candidate.entry)
			bucket := pair.subset
			if bucket == zhEnPositive || bucket == zhMixPositive || bucket == enMixPositive {
				bucket = "cross_language"
			}
			count := rows[bucket]
			count.total++
			mismatch := func(entry semanticEntry) bool {
				return semanticTargetMismatchWith(query, entry, options)
			}
			if semanticCandidateSlotRejection(query, candidate.entry, options) != 0 || mismatch(candidate.entry) {
				count.blocked++
			} else {
				margin := semanticEquivalenceMargin([]semanticCandidate{candidate}, query, options.Score, mismatch)
				if semanticDecisionReason(candidate, margin, options.Score, false) == "accepted" {
					count.replayed++
					if mode == guardpolicy.Full && pair.negative() {
						t.Errorf("full allowed hard negative %q / %q", pair.anchor, pair.query)
					}
				}
			}
			rows[bucket] = count
		}
		for _, bucket := range []string{genericNegative, domainNegative, monoPositive, "cross_language"} {
			row := rows[bucket]
			t.Logf("GUARD_ABLATION %s %s %s total=%d blocked=%d replayed=%d",
				fixture, mode, bucket, row.total, row.blocked, row.replayed)
			if fixture == "forced_yes" && bucket == genericNegative && mode == guardpolicy.GenericOnly && row.blocked != row.total {
				t.Errorf("generic structural coverage: %+v", row)
			}
		}
	}
}

func TestSemanticGuardAblation(t *testing.T) {
	// Force the same strong judge verdict for every pair. This measures exactly
	// which contradictions each policy catches even if the judge says YES.
	scores := make([]semanticCandidate, len(guardAblationPairs))
	for i, pair := range guardAblationPairs {
		scores[i] = semanticCandidate{
			entry: semanticEntry{Question: pair.anchor}, denseScore: .90, semantic: .90,
			logit: 4, rerank: rerankProbability(4),
		}
	}
	reportGuardAblation(t, "forced_yes", scores)
}

func TestSemanticGuardSidecarAblation(t *testing.T) {
	embeddingURL, judgeURL := os.Getenv("ROUTECACHE_TEST_BGE_EMBED_URL"), os.Getenv("ROUTECACHE_TEST_EQUIV_URL")
	if embeddingURL == "" || judgeURL == "" {
		t.Skip("set both local sidecar URLs for the RTX fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	embedding := SemanticServiceOptions{Endpoint: embeddingURL, Model: "bge-small-zh-v1.5", Timeout: 10 * time.Second}
	judge := SemanticServiceOptions{Endpoint: judgeURL, Model: "qwen2.5-1.5b-instruct", Equivalence: true, Timeout: 10 * time.Second}
	scores := make([]semanticCandidate, len(guardAblationPairs))
	for i, pair := range guardAblationPairs {
		anchor, err := embed(ctx, embedding, pair.anchor)
		if err != nil {
			t.Fatalf("anchor %d: %v", i, err)
		}
		query, err := embed(ctx, embedding, pair.query)
		if err != nil {
			t.Fatalf("query %d: %v", i, err)
		}
		dense := cosine(query, anchor)
		rows := []semanticCandidate{{entry: semanticEntry{Question: pair.anchor}, denseScore: dense, semantic: dense}}
		if err := rerank(ctx, judge, pair.query, rows); err != nil {
			t.Fatalf("judge %d: %v", i, err)
		}
		scores[i] = rows[0]
		t.Logf("SIDECAR_PAIR %02d %s cosine=%.5f log_odds=%.5f", i+1, pair.subset, dense, rows[0].logit)
	}
	reportGuardAblation(t, "rtx4060_bge_qwen", scores)
}
