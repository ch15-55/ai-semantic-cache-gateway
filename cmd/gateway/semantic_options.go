// 模块边界声明
// 职责 L3 阶段和准入参数装配。
// 接口文档 docs/interfaces/gateway.md

package main

import (
	"fmt"
	"strconv"
	"time"

	"maas-smart-gateway/internal/cache"
	"maas-smart-gateway/internal/config"
)

// l3Stage1AndTuning 把 `cache.l3` 下那 13 个准入键装配成 M8 的第一阶段参数
// （`Stage1Options`）与第二阶段准入参数（`SemanticTuningOptions`）。
//
// # 为什么需要这个函数
//
// 这 13 个键 = `stage1.enabled` / `local_budget_us` / `index_refresh_ms` /
// `index_max_entries` / `posting_fanout` / `repeat_miss_ttl_ms` /
// `repeat_miss_capacity`（7 个）+ `max_concurrent_queries` / `acquire_timeout_ms` /
// `min_stage2_budget_ms` / `fp_sample_capacity`（4 个）+ `breaker.failure_threshold` /
// `breaker.open_ms`（2 个）。它们此前**一个字段都没有被装配**：M0 解析它们、
// `Validate` 对它们做非负与跨字段校验、`config.example.yaml` 也为它们写了文档，
// 而组合根从不拷贝。结果是"配置校验通过"与"配置生效"完全无关——实测把 13 个键
// 全部设成非默认值后，运行时的生效参数逐字节不变（只有启动横幅里的配置路径不同）。
//
// # 逐字段用"配置里写了没有"覆盖，而不是从 M8 的 Default*() 出发
//
// M0 的约定是"数值键 0 = 未配置"（负数是非法值，加载即失败），因此未配置必须
// **保持 0**、由 M8 的 normalizeSemanticTuning 决定兜底结果，这样装配后的行为
// 与本次装配之前逐位一致。特别地 `stage1.index_max_entries` 的兜底是
// **上下文相关**的（0 → `opts.MaxEntries`，不是常量 10000）：预先写 10000 会把
// 既有部署的本地索引容量从 `max_entries` 悄悄改成 10000，而既有部署从未表示过
// 这个意思。同理 `stage1.enabled` 必须保留 nil 指针（nil = 交给 M8 取默认开启，
// 显式 false = 单阶段消融基线），折叠成 bool 会让这两者不可区分。
//
// 只有两处例外，都在下面单独注明：
//
//	`repeat_miss_ttl_ms`：0 是**合法取值**（关闭负缓存），因此无条件写入。
//	`min_stage2_budget_ms`：0 在 M0 里是"未配置"、`config.example.yaml` 写明
//	  "由 M8 默认值接管（20ms）"，但 M8 的判据是 `MinStage2Budget < 0`，
//	  **放过 0**，兜底因此失效；而预算门自己的判据是 `> 0`，于是生效值 0
//	  让"剩余 deadline 够不够"这道门永远处在关闭状态。所以这一项在未配置时
//	  必须显式写入 M8 的默认值（取自 DefaultSemanticTuning，不硬编码），
//	  否则"文档写 20ms、生效 0s、门从来没检查过预算"会一直成立。
func l3Stage1AndTuning(l3 *config.SemanticCacheConfig) (cache.Stage1Options, cache.SemanticTuningOptions) {
	var s1 cache.Stage1Options
	var tuning cache.SemanticTuningOptions

	// —— 第一阶段：候选规划 ——
	s1.FenceOnly = l3.Stage1.FenceOnly
	if v := l3.Stage1.Enabled; v != nil {
		s1.Enabled = v
	}
	if v := l3.Stage1.LocalBudgetUS; v > 0 {
		s1.LocalBudget = time.Duration(v) * time.Microsecond
	}
	if v := l3.Stage1.IndexRefreshMS; v > 0 {
		s1.IndexRefresh = time.Duration(v) * time.Millisecond
	}
	if v := l3.Stage1.IndexMaxEntries; v > 0 {
		s1.IndexMaxEntries = v
	}
	if v := l3.Stage1.PostingFanout; v > 0 {
		s1.PostingFanout = v
	}
	// 0 在这里是有意义的运营取值（关闭负缓存），且 M8 对它没有兜底，
	// 因此无条件写入：用 `> 0` 守卫会把它写成"永远不赋值"，两者当前恰好等价，
	// 但那样代码就不再表达"0 是运营值"这件事，下一个人会把它当成缺省。
	s1.RepeatMissTTL = time.Duration(l3.Stage1.RepeatMissTTLMS) * time.Millisecond
	if v := l3.Stage1.RepeatMissCapacity; v > 0 {
		s1.RepeatMissCapacity = v
	}

	// —— 第二阶段准入：有界并发、预算门、诊断容量（4 个键）——
	if v := l3.MaxConcurrentQueries; v > 0 {
		tuning.MaxConcurrentQueries = v
	}
	if v := l3.AcquireTimeoutMS; v > 0 {
		tuning.AcquireTimeout = time.Duration(v) * time.Millisecond
	}
	// 预算门：**这是本段唯一"0 是合法运营取值"的键**，因此 M0 用指针表达
	// 三态，而这里**不能用 `> 0` 守卫**：
	//
	//	nil  = 配置里没写 → 写 M8 的默认值（`DefaultSemanticTuning()`，20ms）
	//	&0   = 显式关闭预算门（`admitStage2` 的判据正是 `> 0`）
	//	&n>0 = 显式门槛
	//
	// 修前这里只写默认值、再按 `> 0` 覆盖，于是 `min_stage2_budget_ms: 0`
	// 与"不写"装配出**同一个值** ⇒ "关掉预算门"这个合法运行点无法从 YAML
	// 表达。M8 的归一化**特意用 `< 0` 而不是 `<= 0`**（其余准入键是 `<= 0`）
	// 就是为了保住 0 这个语义，所以"0 被吞"的根因在 M0 分不出"没写"与
	// "写了 0"，不在 M8。
	//
	// 另注：**先写默认值再按需覆盖**是必需的——M8 的 `< 0` 判据不会替 0
	// 兜底，不补默认值就等于把门永久关着。
	tuning.MinStage2Budget = cache.DefaultSemanticTuning().MinStage2Budget
	if v := l3.MinStage2BudgetMS; v != nil {
		tuning.MinStage2Budget = time.Duration(*v) * time.Millisecond
	}
	if v := l3.FPSampleCapacity; v > 0 {
		tuning.FPSampleCapacity = v
	}

	// —— L3 三个外部依赖的熔断（2 个键）——
	// `Tuning.AnswerDriftCapacity` 刻意不在这里赋值：它至今**没有 M0 键**，
	// 因此"配不上"不是缺陷；要不要给它一个键是另一个决定，不在本次范围内。
	if v := l3.Breaker.FailureThreshold; v > 0 {
		tuning.Breaker.FailureThreshold = v
	}
	if v := l3.Breaker.OpenMS; v > 0 {
		tuning.Breaker.Open = time.Duration(v) * time.Millisecond
	}

	return s1, tuning
}

// l3AdmissionDescription 把装配出来的 L3 准入参数拼成一行，供启动日志确认。
//
// 存在的理由与 `routing_strategy_mode` 里那一串 `*Description()` 相同，但这一处
// 更硬：这 13 个键此前从未被装配，而 M0 的校验与 `config.example.yaml` 的文档
// 都写着它们，"配置里写了"与"运行时长这样"在那段时间里是两件无关的事。
// 一行生效值让"配了没生效"第一次成为可观测事实，而不是要读源码才能发现。
//
// 只打印数值：endpoint / model / API Key 一概不进日志（铁律 8）。
func l3AdmissionDescription(s1 cache.Stage1Options, t cache.SemanticTuningOptions) string {
	// nil 必须与 false 分开打印：前者是"配置里没写"（M8 取默认开启），
	// 后者是显式的单阶段消融基线，把两者印成同一个字会让日志失去意义。
	enabled := "unset"
	if s1.Enabled != nil {
		enabled = strconv.FormatBool(*s1.Enabled)
	}
	return fmt.Sprintf(
		"stage1.enabled=%s stage1.local_budget=%s stage1.index_refresh=%s stage1.index_max_entries=%d stage1.posting_fanout=%d stage1.repeat_miss_ttl=%s stage1.repeat_miss_capacity=%d | max_concurrent_queries=%d acquire_timeout=%s min_stage2_budget=%s fp_sample_capacity=%d breaker.failure_threshold=%d breaker.open=%s",
		enabled, s1.LocalBudget, s1.IndexRefresh, s1.IndexMaxEntries, s1.PostingFanout,
		s1.RepeatMissTTL, s1.RepeatMissCapacity,
		t.MaxConcurrentQueries, t.AcquireTimeout, t.MinStage2Budget, t.FPSampleCapacity,
		t.Breaker.FailureThreshold, t.Breaker.Open)
}
