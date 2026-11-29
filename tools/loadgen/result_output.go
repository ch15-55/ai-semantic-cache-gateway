// 模块边界声明
// 职责 CSV、JSON 和终端汇报。
// 接口文档 docs/interfaces/tooling.md

package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
)

// writeCSV 把请求级原始数据落盘。
//
// 这是"数据可复算"的载体：报告里的每个百分比都应该能由这份 CSV
// 重新计算出来。因此字段要足够全——缺少路由实例或缓存状态，
// 就无法解释"为什么这一轮更快"。
//
// ⚠️ 列名与顺序是**对外契约**（docs/interfaces/tooling.md 的「CSV 输出契约」）：
// 前 18 列是 2026-09-24 冻结的历史列，名与序一律不得改动；新增的
// 逐请求正确性标记**只能追加在最后**（2026-09-25 追加 8 列），
// 否则会打断 tests/ 下按列名解析它的脚本。
func writeCSV(res *Result, path string) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := f.Close(); err == nil {
			err = closeErr
		}
	}()

	w := csv.NewWriter(f)
	defer w.Flush()

	header := []string{
		"label", "index", "trace_index", "kind", "request_id", "backend_id", "cache_status",
		"status_code", "ttft_ms", "tpot_ms", "total_ms",
		"prompt_tokens", "completion_tokens", "error", "in_flight", "started_at",
		"warmup", "dispatch_lag_ms",
		// --- 2026-09-25 追加（既有 18 列的名与序不变）---
		"cache_layer", "intent_id", "expected_l3_hit", "expected_answer_id",
		"rewrite_kind", "mutation", "changed_slots", "answer_fingerprint",
		// --- 2026-09-26 追加（既有 26 列的名与序不变）---
		// 长度档位与**实际发出**的 max_tokens：按档统计的分母与"上限有没有生效"
		// 的原始记录，二者必须同行才能复算（completion_tokens 是后端实际输出）。
		"length_tier", "max_tokens",
		"first_visible_content_ttft_ms",
		// 新分类列追加在末尾，保留全部历史 CSV 列顺序。
		"cache_outcome",
		"cache_join_enter_unix_ns", "cache_join_wake_unix_ns", "cache_leader_complete_unix_ns",
		"mock_decode_tpot_ms", "mock_decode_diagnostic_present", "first_visible_ttft_upper_bound",
	}
	header = append(header, protocolCSVHeader...)
	if res.Control != nil {
		header = append(header, controlCSVHeader...)
	}
	// --- 2026-11-01 追加（闭环分片调度的每 worker 序列证据；永远位于最后一列）---
	header = append(header, "worker_index")
	if err := w.Write(header); err != nil {
		return err
	}

	for _, s := range res.Samples {
		row := []string{
			res.Label,
			strconv.Itoa(s.Index),
			strconv.Itoa(s.TraceIndex),
			s.Kind,
			s.RequestID,
			s.BackendID,
			s.CacheState,
			strconv.Itoa(s.StatusCode),
			formatFloat(s.TTFTMS),
			formatFloat(s.TPOTMS),
			formatFloat(s.TotalMS),
			strconv.Itoa(s.PromptTokens),
			strconv.Itoa(s.CompletionTokens),
			s.Error,
			strconv.FormatBool(s.InFlight),
			formatStartedAt(s.StartedAt),
			strconv.FormatBool(s.Warmup),
			formatFloat(s.DispatchLagMS),

			s.CacheLayer,
			s.IntentID,
			strconv.FormatBool(s.ExpectedL3Hit),
			s.ExpectedAnswerID,
			s.RewriteKind,
			s.Mutation,
			s.ChangedSlots,
			s.AnswerFingerprint,

			s.LengthTier,
			strconv.Itoa(s.MaxTokens),
			formatFirstVisibleTTFT(s.FirstVisibleTTFTMS),
			s.CacheOutcome,
			formatOptionalInt64(s.CacheJoinEnterUnixNS), formatOptionalInt64(s.CacheJoinWakeUnixNS), formatOptionalInt64(s.CacheLeaderCompleteUnixNS),
			formatFloat(s.MockDecodeTPOTMS), strconv.FormatBool(s.MockDecodeDiagnostic), strconv.FormatBool(s.FirstVisibleTTFTUpperBound),
		}
		row = append(row, protocolCSVRow(s)...)
		if res.Control != nil {
			if s.ClientAttempts == 0 {
				row[7] = ""
			}
			row = append(row, controlCSVRow(s)...)
		}
		worker := ""
		if s.WorkerIndex > 0 {
			worker = strconv.Itoa(s.WorkerIndex)
		}
		row = append(row, worker)
		if err := w.Write(row); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

// writeSummary 把汇总结果写成 JSON。
func writeSummary(res *Result, path string) error {
	doc := map[string]any{
		"protocol":         res.Protocol,
		"protocol_audit":   protocolAuditJSON(res.Samples),
		"label":            res.Label,
		"base_url":         res.BaseURL,
		"concurrency":      res.Concurrency,
		"target_rps":       res.TargetRPS,
		"mode":             res.Mode,
		"duration_s":       res.Duration.Seconds(),
		"total":            res.Total,
		"success":          res.Success,
		"failed":           res.Failed,
		"in_flight":        res.InFlight,
		"qps":              res.QPS,
		"offered_rate":     res.OfferedRate,
		"rate_deficit_pct": res.RateDeficitPct,
		"rate_ok":          res.RateOK,
		"tokens_per_sec":   res.TokensPerSec,
		"backend_generation_work": map[string]any{
			"completed_requests": res.BackendGenerations,
			"completion_tokens":  res.BackendOutputTokens,
		},
		"ttft_ms": map[string]any{
			"mean": res.TTFTMean,
			"p50":  res.TTFTP50,
			"p95":  res.TTFTP95,
			"p99":  res.TTFTP99,
		},
		"first_visible_content_ttft_ms": map[string]any{
			"mean": res.FirstVisibleTTFTMean,
			"p50":  res.FirstVisibleTTFTP50,
			"p95":  res.FirstVisibleTTFTP95,
			"p99":  res.FirstVisibleTTFTP99,
		},
		"tpot_ms": map[string]any{
			"n":    res.TPOTCount,
			"mean": nullableTPOT(res.TPOTCount, res.TPOTMean),
			"p50":  nullableTPOT(res.TPOTCount, res.TPOTP50),
			"p99":  nullableTPOT(res.TPOTCount, res.TPOTP99),
		},
		"total_ms": map[string]any{
			"p99": res.TotalP99,
		},
		"cache": map[string]any{
			"hit":    res.CacheHits,
			"merged": res.CacheMerged,
			"miss":   res.CacheMiss,
			"bypass": res.CacheBypass,
		},
		"by_kind": map[string]any{
			"repeat_count":    res.RepeatCount,
			"new_count":       res.NewCount,
			"repeat_ttft_p99": res.RepeatTTFTP99,
			"new_ttft_p99":    res.NewTTFTP99,
		},
		// 缓存状态拆分：整体 TTFT 与"未命中 TTFT"分开报的依据。
		// NONE 表示直连后端（没有 X-Cache-Status 头）。
		"by_cache": cacheStatJSON(res.ByCache),
		"request_audit": map[string]any{
			"measured_attempts":                    res.Total,
			"success":                              res.Success,
			"failed":                               res.Failed,
			"in_flight":                            res.InFlight,
			"missing_first_visible_content":        res.MissingVisibleContent,
			"first_visible_ttft_upper_bound_count": res.FirstVisibleTTFTUpperBoundCount,
			"successful_backend_generation_expected_mock_diagnostics": res.ExpectedMockDecode,
			"mock_diagnostics_present":                                res.ObservedMockDecode,
			"mock_diagnostics_missing":                                res.ExpectedMockDecode - res.ObservedMockDecode,
		},
		"cache_outcome_counts": res.CacheOutcomeCounts,
		"cache_delivery":       cacheDeliveryJSON(res.Samples),
		// 按输出长度档位拆分：长短分池实验的全部按档结论都从这里取数。
		// 未启用 -length-mix 时 tiers 为空数组、spec 为空串。
		"length_mix": lengthMixJSON(res),
		// 逐请求正确性四象限：这是"命中能不能归因"的答案。
		"semantics": map[string]any{
			"rewrite_rows":                   res.Semantic.RewriteRows,
			"rewrite_l3_hits":                res.Semantic.RewriteL3,
			"expected_hit_rows":              res.Semantic.ExpectedTrueRows,
			"expected_hit_no_cache":          res.Semantic.ExpectedTrueNoCache,
			"unexpected_l3_hits":             res.Semantic.UnexpectedL3,
			"unexpected_l3_distinct":         res.Semantic.UnexpectedL3Distinct,
			"unexpected_l3_negative":         res.Semantic.UnexpectedL3Negative,
			"unexpected_l3_cross_intent":     res.Semantic.UnexpectedL3CrossIntent,
			"unexpected_l3_same_intent":      res.Semantic.UnexpectedL3SameIntent,
			"unexpected_l3_unattributed":     res.Semantic.UnexpectedL3Unattributed,
			"unexpected_l3_on_anchor_answer": res.Semantic.UnexpectedL3OnAnchorAnswer,
			"l3_hit_rows":                    res.Semantic.L3HitRows,
			"l3_hit_consistent":              res.Semantic.L3HitConsistent,
			"l3_hit_inconsistent":            res.Semantic.L3HitInconsistent,
			"l3_hit_unverifiable":            res.Semantic.L3HitUnverifiable,
			"fingerprint_rows":               res.Semantic.FingerprintRows,
			"negative_ratio":                 res.NegativeRatio,
			"negative_share":                 res.NegativeShare,
			"by_rewrite_kind":                kindStatJSON(res.Semantic.ByRewriteKind),
		},
		"trace": map[string]any{
			"mode":             res.TraceMode,
			"path":             res.TracePath,
			"planned_span_ms":  res.PlannedSpan.Milliseconds(),
			"warmup_excluded":  res.WarmupSamples,
			"dispatch_lag_p50": res.LagP50,
			"dispatch_lag_p95": res.LagP95,
			"dispatch_lag_p99": res.LagP99,
			"dispatch_lag_max": res.LagMax,
			"runnable_samples": res.Success + res.Failed + res.InFlight,
		},
		"version":         version,
		"source_revision": sourceRevision,
	}

	if res.Control != nil {
		r := res.Control.snapshot()
		interrupted := res.Control.interrupted()
		doc["control"] = r
		// Controlled closed-loop runs keep every planned-but-not-dispatched
		// record in the denominator; those records are only legal as
		// outside-send-window identities, which finishReplay already validates.
		// Validity therefore follows the sealed control outcome, not a zero
		// not-dispatched count. Uncontrolled runs keep the historical rule.
		doc["performance_valid"] = !interrupted && r.AccountingComplete && !r.DrainTimedOut &&
			len(r.Errors) == 0 && r.Terminals["success"] == r.Granted
		if interrupted {
			doc["rate_ok"] = false
		}
	}
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func cacheDeliveryJSON(samples []Sample) map[string]any {
	type bucket struct{ content, mergeWait []float64 }
	by := map[string]*bucket{"STORED_HIT": {}, "MERGE_WAITER": {}}
	for _, s := range samples {
		if s.Warmup || s.Error != "" || s.InFlight || s.StatusCode != http.StatusOK {
			continue
		}
		outcome := normalizedCacheOutcome(s)
		b := by[outcome]
		if b == nil {
			continue
		}
		if hasVisibleMeasurement(s) {
			b.content = append(b.content, s.FirstVisibleTTFTMS)
		}
		if outcome == "MERGE_WAITER" && s.CacheJoinEnterUnixNS > 0 && s.CacheJoinWakeUnixNS >= s.CacheJoinEnterUnixNS {
			b.mergeWait = append(b.mergeWait, float64(s.CacheJoinWakeUnixNS-s.CacheJoinEnterUnixNS)/1e6)
		}
	}
	out := map[string]any{}
	for key, b := range by {
		out[key] = map[string]any{
			"delivered_n":               len(b.content),
			"first_visible_delivery_ms": map[string]any{"p50": nullableTPOT(len(b.content), percentile(b.content, 50)), "p99": nullableTPOT(len(b.content), percentile(b.content, 99))},
			"singleflight_wait_n":       len(b.mergeWait),
			"singleflight_wait_ms":      map[string]any{"p50": nullableTPOT(len(b.mergeWait), percentile(b.mergeWait, 50)), "p99": nullableTPOT(len(b.mergeWait), percentile(b.mergeWait, 99))},
		}
	}
	return out
}

func normalizedCacheOutcome(s Sample) string {
	if o := strings.TrimSpace(s.CacheOutcome); o != "" {
		return o
	}
	switch s.CacheState {
	case "HIT":
		return "STORED_HIT"
	case "MERGED":
		return "MERGE_WAITER"
	case "MISS", "BYPASS", "DISABLED":
		return s.CacheState
	case "":
		return "NONE"
	default:
		return "UNKNOWN"
	}
}

func formatFloat(v float64) string {
	return strconv.FormatFloat(v, 'f', 3, 64)
}

func formatFirstVisibleTTFT(v float64) string {
	// Preserve nanosecond-resolution observations (1 ns = 0.000001 ms).
	return strconv.FormatFloat(v, 'f', 6, 64)
}

func parseOptionalInt64(v string) int64 {
	n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	return n
}

func formatOptionalInt64(v int64) string {
	if v == 0 {
		return ""
	}
	return strconv.FormatInt(v, 10)
}

// lengthMixJSON 把按长度档位的统计转成可序列化形式。
//
// 每档同时给出**计划**（share / ceiling）与**实测**（completion_* / pinned），
// 使"上限有没有生效、各档到底分不分得开"能由汇总 JSON 直接判定，
// 而不必回头读代码或猜 Mock 的参数。
func lengthMixJSON(res *Result) map[string]any {
	tiers := make([]map[string]any, 0, len(res.ByLengthTier))
	for _, name := range res.LengthTierOrder {
		v := res.ByLengthTier[name]
		tiers = append(tiers, map[string]any{
			"tier":       v.Tier,
			"share":      v.Share,
			"max_tokens": v.Ceiling,
			"count":      v.Count,
			"pinned":     v.Pinned,
			"completion_tokens": map[string]any{
				"min":  v.CompletionMin,
				"p50":  v.CompletionP50,
				"p95":  v.CompletionP95,
				"max":  v.CompletionMax,
				"mean": v.CompletionMean,
			},
			"ttft_ms": map[string]any{"p50": v.TTFTP50, "p99": v.TTFTP99},
			"tpot_ms": map[string]any{"n": v.TPOTCount, "mean": nullableTPOT(v.TPOTCount, v.TPOTMean)},
		})
	}
	return map[string]any{
		"spec":             res.LengthMixSpec,
		"tiers":            tiers,
		"tiers_distinct":   res.LengthTiersDistinct,
		"tier_overlap":     res.LengthTierOverlap,
		"distinct_note":    "tiers_distinct 由**实测** completion_tokens 区间判定：两档区间重叠即无法区分，按档统计的解释不成立",
		"client_cap_note":  "max_tokens 只能向下截断：档位上限 ≥ 后端 tokens-max 时不生效，≤ 后端 tokens-min 时长度被精确钉住",
		"pinned_note":      "pinned=true 表示该档实测输出长度恒等于上限",
		"length_tier_note": "未启用 -length-mix 时 length_tier 列为空、tiers 为空数组（单一长度的历史行为）",
	}
}

// cacheStatJSON 把按缓存状态拆分的统计转成可序列化形式。
func cacheStatJSON(m map[string]CacheStat) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = map[string]any{
			"count":      v.Count,
			"tpot_count": v.TPOTCount,
			"ttft_ms": map[string]any{
				"mean": v.TTFTMean,
				"p50":  v.TTFTP50,
				"p95":  v.TTFTP95,
				"p99":  v.TTFTP99,
			},
			"tpot_ms": map[string]any{
				"n":    v.TPOTCount,
				"mean": nullableTPOT(v.TPOTCount, v.TPOTMean),
				"p99":  nullableTPOT(v.TPOTCount, v.TPOTP99),
			},
		}
	}
	return out
}

func nullableTPOT(n int, value float64) any {
	if n == 0 {
		return nil
	}
	return value
}

// kindStatJSON 把按改写形态拆分的统计转成可序列化形式。
func kindStatJSON(m map[string]KindStat) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = map[string]any{
			"rows":         v.Rows,
			"l1_hits":      v.L1Hits,
			"l2_hits":      v.L2Hits,
			"l3_hits":      v.L3Hits,
			"other_hits":   v.OtherHits,
			"no_cache_hit": v.NoCacheHit,
		}
	}
	return out
}

func printClientPhases(res *Result) {
	if res == nil {
		return
	}
	var prep, wrote, header, content []float64
	for _, s := range res.Samples {
		if s.Warmup || s.Error != "" || s.PrepNS <= 0 || !s.FirstContentObserved {
			continue
		}
		prep = append(prep, float64(s.PrepNS)/1e6)
		if s.WroteRequestNS > 0 {
			wrote = append(wrote, float64(s.WroteRequestNS)/1e6)
		}
		if s.FirstResponseHeaderNS > 0 {
			header = append(header, float64(s.FirstResponseHeaderNS)/1e6)
		}
		content = append(content, float64(s.FirstContentElapsedNS)/1e6)
	}
	if len(prep) == 0 {
		return
	}
	line := func(name string, xs []float64) {
		if len(xs) == 0 {
			return
		}
		fmt.Printf("  %-13s n=%-6d P50=%8.1f  P99=%8.1f\n", name, len(xs), percentile(xs, 50), percentile(xs, 99))
	}
	fmt.Printf("\n--- 客户端分段（相对 StartedAt，毫秒）---\n")
	if n := connWriteN.Load(); n > 0 {
		fmt.Printf("  conn_write    n=%-6d mean=%6.1fms  max=%6.1fms  slow>=50ms=%d\n",
			n, float64(connWriteSum.Load())/float64(n)/1000, float64(connWriteMax.Load())/1000, connWriteSlow.Load())
	}
	line("prep", prep)
	line("wrote_request", wrote)
	line("first_header", header)
	line("first_content", content)
}

// PrintResult 输出人类可读的汇总。
func PrintResult(res *Result, quiet bool) {
	fmt.Printf("\n================ 压测结果 [%s] ================\n", res.Label)
	fmt.Printf("目标: %s\n", res.BaseURL)
	if res.TraceMode {
		fmt.Printf("模式: 固定轨迹回放（计划速率 %.2f req/s，%d workers，跑完为止）\n",
			res.TargetRPS, res.Concurrency)
	} else if res.Mode == "open" {
		fmt.Printf("模式: 开环（总速率 %.2f req/s，%d workers）\n", res.TargetRPS, res.Concurrency)
	} else {
		fmt.Printf("模式: 闭环（固定并发 %d）\n", res.Concurrency)
	}
	fmt.Printf("并发: %d   总请求: %d   成功: %d   失败: %d   窗口边界未完成: %d   发送窗口外未派发: %d\n",
		res.Concurrency, res.Total, res.Success, res.Failed, res.InFlight, res.OutsideSendWindow)
	fmt.Printf("\n--- 核心指标 ---\n")
	fmt.Printf("  TTFT  : mean=%.1fms  P50=%.1fms  P95=%.1fms  P99=%.1fms\n",
		res.TTFTMean, res.TTFTP50, res.TTFTP95, res.TTFTP99)
	if res.TPOTMean > 0 {
		fmt.Printf("  TPOT  : mean=%.2fms  P50=%.2fms  P99=%.2fms\n",
			res.TPOTMean, res.TPOTP50, res.TPOTP99)
	} else {
		fmt.Printf("  TPOT  : 无数据（需流式请求且上游返回 usage）\n")
	}
	fmt.Printf("  总耗时: P99=%.1fms\n", res.TotalP99)
	fmt.Printf("  吞吐  : %.2f req/s   %.0f tokens/s\n", res.QPS, res.TokensPerSec)
	printClientPhases(res)

	fmt.Printf("\n--- 缓存 ---\n")
	fmt.Printf("  命中=%d  合并=%d  未命中=%d  绕过=%d\n",
		res.CacheHits, res.CacheMerged, res.CacheMiss, res.CacheBypass)
	if denom := res.CacheHits + res.CacheMerged + res.CacheMiss; denom > 0 {
		fmt.Printf("  命中率（(命中+合并)/可缓存请求）= %.1f%%\n",
			100*float64(res.CacheHits+res.CacheMerged)/float64(denom))
	}

	// 按缓存状态拆分：这是"整体 TTFT"与"未命中 TTFT"能被分开解读的依据。
	// 命中请求一次性回放整段回答，TTFT 只有几毫秒，且**没有逐 Token 时间序列**
	// （因此不进 TPOT）。不拆分就会误读成"网关把 TPOT 也降低了"。
	if len(res.ByCache) > 0 {
		keys := make([]string, 0, len(res.ByCache))
		for k := range res.ByCache {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		fmt.Printf("\n--- 按缓存状态拆分（NONE=直连后端，无缓存头）---\n")
		for _, k := range keys {
			c := res.ByCache[k]
			fmt.Printf("  %-7s n=%-4d  TTFT mean=%8.1f  P50=%8.1f  P99=%9.1f   TPOT n=%-4d mean=%6.2f\n",
				k, c.Count, c.TTFTMean, c.TTFTP50, c.TTFTP99, c.TPOTCount, c.TPOTMean)
		}
	}

	if res.TraceMode {
		fmt.Printf("\n--- 轨迹回放 ---\n")
		fmt.Printf("  预热样本（不计入统计）: %d\n", res.WarmupSamples)
		fmt.Printf("  派发迟到量: P50=%.1fms  P95=%.1fms  P99=%.1fms  max=%.1fms\n",
			res.LagP50, res.LagP95, res.LagP99, res.LagMax)
		fmt.Printf("  迟到量持续接近单请求耗时 = 该面已跟不上额定供给速率（积压）\n")
	}

	fmt.Printf("\n--- 按请求类型拆分（防止缓存命中掩盖网关开销）---\n")
	fmt.Printf("  重复请求: %d 条  TTFT P99=%.1fms\n", res.RepeatCount, res.RepeatTTFTP99)
	fmt.Printf("  新请求  : %d 条  TTFT P99=%.1fms\n", res.NewCount, res.NewTTFTP99)

	// 逐请求正确性四象限。这是 kind 给不出的信息：同样的"new 命中 L3"，
	// 一次是误命中（把别人的答案返回给用户），一次是正常回源。
	printSemantics(res)
	printLengthTiers(res)
	fmt.Printf("==============================================\n")
}

// printLengthTiers 打印按输出长度档位的实测统计。
//
// 它回答的是分池实验最先要确认的两件事：① 各档实际输出长度是多少（上限有没有生效）；
// ② 各档在数据上分不分得开。两者都不成立时，后面任何"长短干扰"的结论都是假的。
func printLengthTiers(res *Result) {
	if len(res.ByLengthTier) == 0 {
		return
	}
	fmt.Printf("\n--- 按输出长度档位拆分（-length-mix %s）---\n", res.LengthMixSpec)
	fmt.Printf("  %-8s %-8s %-11s %-6s %-24s %-8s %-9s %s\n",
		"档位", "计划占比", "max_tokens", "条数", "实测输出长度 min/p50/p95/max", "钉住", "TTFT P99", "TPOT mean")
	total := 0
	for _, s := range res.ByLengthTier {
		total += s.Count
	}
	for _, name := range res.LengthTierOrder {
		v, ok := res.ByLengthTier[name]
		if !ok {
			continue
		}
		share := 0.0
		if total > 0 {
			share = float64(v.Count) / float64(total) * 100
		}
		pinned := "否"
		if v.Pinned {
			pinned = "是"
		}
		completion := "—"
		if v.Count > 0 {
			completion = fmt.Sprintf("%d / %d / %d / %d", v.CompletionMin, v.CompletionP50, v.CompletionP95, v.CompletionMax)
		}
		fmt.Printf("  %-8s %7.1f%% %-11d %-6d %-24s %-8s %8.1fms TPOT n=%-4d mean=%7.2fms\n",
			v.Tier, v.Share*100, v.Ceiling, v.Count, completion, pinned, v.TTFTP99, v.TPOTCount, v.TPOTMean)
		fmt.Printf("  %-8s 实测占比=%.2f%%（计划 %.2f%%）\n", "", share, v.Share*100)
	}
	if res.LengthTiersDistinct {
		fmt.Printf("  各档实测输出长度区间两两不重叠 → 按档统计的分母成立。\n")
	} else {
		fmt.Printf("  ⚠️ 有档位的实测输出长度区间重叠（%s）：这些档位在数据上**无法区分**，"+
			"按档统计的 TTFT/TPOT 差异不能解释为长短档差异。\n", strings.Join(res.LengthTierOverlap, "、"))
		fmt.Printf("     常见原因：后端的 -tokens-min 低于最大档上限，导致高上限档位被随机长度填满。" +
			"用 -mock-status-url 指向后端可在发压**前**查出这一点。\n")
	}
	for _, name := range res.LengthTierOrder {
		v := res.ByLengthTier[name]
		if v.Count > 0 && !v.Pinned {
			fmt.Printf("  说明: 档位 %s 的实测长度未钉在上限（min=%d max=%d，上限 %d）："+
				"上限只起到截断作用，档内长度仍由后端决定。\n",
				v.Tier, v.CompletionMin, v.CompletionMax, v.Ceiling)
			break
		}
	}
}

// printSemantics 打印语义缓存的正确性四象限与按改写形态的分布。
func printSemantics(res *Result) {
	s := res.Semantic
	if s.RewriteRows == 0 && s.L3HitRows == 0 && s.UnexpectedL3 == 0 && len(s.ByRewriteKind) == 0 {
		return
	}
	fmt.Printf("\n--- 语义正确性（口径：expected_l3_hit × X-Cache-Layer + 响应指纹）---\n")
	fmt.Printf("  1 语义重复正确命中: %d / %d 条改写命中 L3\n", s.RewriteL3, s.RewriteRows)
	fmt.Printf("  2 不该命中的误命中: %d 条（新请求 %d + 硬负样本 %d）\n",
		s.UnexpectedL3, s.UnexpectedL3Distinct, s.UnexpectedL3Negative)
	fmt.Printf("    其中跨意图（真误命中，返回了别人的答案）= %d，同意图复用（答案语义仍对）= %d，无法归因 = %d\n",
		s.UnexpectedL3CrossIntent, s.UnexpectedL3SameIntent, s.UnexpectedL3Unattributed)
	fmt.Printf("    最严重子类：命中返回了**锚点族**（正常问题）的答案 = %d\n", s.UnexpectedL3OnAnchorAnswer)
	fmt.Printf("  3 命中后答案一致/不一致/无法核对: %d / %d / %d\n",
		s.L3HitConsistent, s.L3HitInconsistent, s.L3HitUnverifiable)
	fmt.Printf("  4 期望命中却完全未命中: %d / %d 条\n", s.ExpectedTrueNoCache, s.ExpectedTrueRows)
	if s.UnexpectedL3 > 0 {
		if s.UnexpectedL3OnAnchorAnswer > 0 {
			fmt.Printf("  ⚠️ 误命中非零：有请求拿到了**别的意图**的答案，"+
				"其中 %d 条拿到的是锚点族（正常问题）的答案——这是最严重的一类。\n",
				s.UnexpectedL3OnAnchorAnswer)
		} else {
			fmt.Printf("  ⚠️ 误命中非零：有请求拿到了**别的意图**的答案，" +
				"命中率与净收益都必须按误命中拆开解读。\n")
		}
	}
	if s.FingerprintRows == 0 {
		fmt.Printf("  ⚠️ 没有任何样本带响应指纹（answer_fingerprint 全空），答案一致性无法核对。\n")
	}
	if len(s.ByRewriteKind) > 0 {
		keys := make([]string, 0, len(s.ByRewriteKind))
		for k := range s.ByRewriteKind {
			if k == "" {
				continue
			}
			keys = append(keys, k)
		}
		sort.Strings(keys)
		fmt.Printf("  --- 按改写形态（定位「哪些改写过不去」）---\n")
		for _, k := range keys {
			v := s.ByRewriteKind[k]
			fmt.Printf("    %-15s n=%-4d L3命中=%-4d L1/L2=%-4d 未命中=%-4d\n",
				k, v.Rows, v.L3Hits, v.L1Hits+v.L2Hits+v.OtherHits, v.NoCacheHit)
		}
	}
}
