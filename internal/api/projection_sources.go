// 模块边界声明
// 职责 调度字段来源与口径收敛。
// 接口文档 docs/interfaces/api.md

package api

import (
	"strings"

	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/routing"
)

// ------------------------------------------------------------------ per-instance 运行量

// ---- 冻结 §8-(b) 与上级裁决 1/1c/1d：`*_source` 的语义三值词汇 ----
//
// `*_source` 存在的唯一目的是回答"**这个值是不是真的**"。那是一个**三值**
// 问题，因此取值被冻结成三个字面量（上级裁决 1）：
//
//	live         实测/真实可用（本实例的 live 读数，或由 live 输入折出的派生值）
//	config       不是本实例的实测值：配置基线、静态下界、集群兜底口径
//	unavailable  没有这个值（值键恒出现且为 nil ⇒ JSON null，**绝不写 0**）
//
// **来源名另开字段 `*_provenance`**（裁决 1），且**一律带模块前缀**
// （裁决 1c）：`m7_control` / `m4_decode_samples` / `m11_service_cell` / …
// 裸名会在 grep 上不可分辨（`service_cell` 同时是 M7 `ServiceCurveSource`
// 的取值），前缀成本为零而裸名会永久污染全树 grep 的可判读性。
//
// ⚠️ **`*_provenance` 是开放集，永远不得作为 Prometheus 标签**（高基数）。
// 真伪由封闭三值的 `*_source` 承担，标签只能用它。
const (
	sourceLive        = "live"
	sourceConfig      = "config"
	sourceUnavailable = "unavailable"
)

// deriveFrozenSource 是裁决 1d 的格序继承规则：结果的 rank = 全部输入 rank 的
// 最小值（argmin）。输入全为 live ⇒ live；任一为 config ⇒ config；任一为
// unavailable ⇒ unavailable。空输入视为 unavailable。
func deriveFrozenSource(inputs ...string) string {
	if len(inputs) == 0 {
		return sourceUnavailable
	}
	worst := sourceLive
	for _, in := range inputs {
		r, ok := sourceRank[in]
		if !ok {
			// 没登记过的取值按"没有来源"处理，而不是默默当 live。
			r = 0
		}
		if r < sourceRank[worst] {
			worst = in
			if r == 0 {
				return sourceUnavailable
			}
		}
	}
	return worst
}

// ---------------------------------------------------------------- `*_source` 的唯一计算点
//
// sourceInput 是 `*_source` 计算的**输入种类**。
//
// 为什么要有它（结构要求，来自一次真实事故）：规则是统一的（输入集 rank 最小值），
// 但第一版实现把它写成了"每个键手写一个分支"，于是**必然漏掉第 N 个**——
// `slots` 加了 `SampleCount == 0 ⇒ config` 的分支，同一批的 `baseline_age_ms`
// 与 `guard_state` 没加，零观测时它们把**配置值**标成了 `live`。
// 把一个"含糊但错"的来源名升级成"明确而错"的断言，洗白就从"标注不当"变成
// "主动作伪"。因此：**所有 `*_source` 赋值都必须经过 `sourceRankOf`**，
// 每个键只声明自己的**输入集**，不再自己写分支。
type sourceInput int

const (
	// inputControl 是 M7 控制器的只读视图：真伪由它**自己暴露的可观测性**定
	// （`SampleCount == 0` ⇒ 值是配置初值/下界 ⇒ config），不新增 M7 能力。
	inputControl sourceInput = iota
	// inputDecide 是本次决策的实时打分明细（ScoreBreakdown）⇒ live。
	inputDecide
	// inputM4Sample 是 M4 的实测样本（样本数 / 样本时刻 / 置信度）⇒ live。
	inputM4Sample
	// inputMeasured 是"这一次确实测到了"（例如 `count > 0`）⇒ live。
	inputMeasured
	// inputStatic 是配置基线、静态下界或兜底口径 ⇒ config。
	inputStatic
	// inputAbsent 是明确没有来源 ⇒ unavailable。
	inputAbsent
)

// sourceRankOf 是 `*_source` 的**唯一计算点**。
//
// 结果 = 输入集 rank 的最小值（格序 unavailable 0 < config 1 < live 2）。
// `cv` 只用于解析 `inputControl`：cv == nil ⇒ unavailable；`SampleCount == 0`
// ⇒ **config**（值是配置初值/下界，不是实测）；`SampleCount > 0` ⇒ live。
//
// 只有一个输入时就是它自己的真伪；多个输入取最保守的那个 ——
// **低估真实性是安全的，高估才是作伪**。
func sourceRankOf(cv *routing.ControlStateView, inputs ...sourceInput) string {
	kinds := make([]string, 0, len(inputs))
	for _, in := range inputs {
		kinds = append(kinds, rankOfInput(cv, in))
	}
	return deriveFrozenSource(kinds...)
}

func rankOfInput(cv *routing.ControlStateView, in sourceInput) string {
	switch in {
	case inputControl:
		if cv == nil {
			return sourceUnavailable
		}
		if cv.SampleCount <= 0 {
			return sourceConfig
		}
		return sourceLive
	case inputDecide, inputM4Sample, inputMeasured:
		return sourceLive
	case inputStatic:
		return sourceConfig
	default:
		return sourceUnavailable
	}
}

// guardStateInputs 是 `guard_state` 唯一的输入集构造点。
//
// 抽出来的理由就是本轮的结构教训：同一条规则写在两处，必然有一处先漂移。
// 现在 `guardFacts` 的写点与候选行的"补发真伪键"点共用它。
//
//	值来自本次决策明细（sb / 结构体）          ⇒ inputDecide
//	cv 存在                                    ⇒ inputControl
//	值是零值兜底 `normal` 且控制器没观测过      ⇒ inputStatic
func guardStateInputs(cv *routing.ControlStateView, state string) []sourceInput {
	ins := append(controlInputs(cv), inputDecide)
	if state == metrics.GuardStateNormal && (cv == nil || cv.SampleCount <= 0) {
		ins = append(ins, inputStatic)
	}
	return ins
}

// controlInputs 把"cv 存在时控制器的可观测性也算一路输入"表达成输入集后缀。
func controlInputs(cv *routing.ControlStateView) []sourceInput {
	if cv == nil {
		return nil
	}
	return []sourceInput{inputControl}
}

// sourceInputs 把"某一路输入是否为真"折成输入集。为假的输入**不进输入集**：
// 它没有提供任何信息，把它算进去会把 live 无理由压成 config。
func sourceInputs(cv *routing.ControlStateView, hitA bool, kindA sourceInput,
	hitB bool, kindB sourceInput) []sourceInput {
	out := make([]sourceInput, 0, 2)
	if hitA {
		out = append(out, kindA)
	}
	if hitB {
		out = append(out, kindB)
	}
	return out
}

// slotsFrozenSource 定 `slots` 的真伪——裁决 1d 格序继承的具体化，输入集
// **显式列出**（不接受"按来源名映射"）：
//
//	cv == nil / Slots <= 0            没有这个值                     unavailable
//	cv.SampleCount == 0               值是**配置初值/下界**           config
//	FloorSamples == SampleCount > 0    历次槽位全部落在地板（配置下界）  config
//	其余                              控制器按 live 信号收敛            live
//
// 后两条是"**配置下界也要算作输入**"的落地：只要有配置成分参与，按格序取
// min 就是 config。实测反例（验证者）：全新调度器、零观测、只改
// `adaptive.initial_slots` ⇒ slots 精确跟随配置，却曾被标成控制器来源。
func slotsFrozenSource(cv *routing.ControlStateView) string {
	if cv == nil || cv.Slots <= 0 {
		return sourceRankOf(nil, inputAbsent)
	}
	inputs := []sourceInput{inputControl}
	if cv.SampleCount <= 0 {
		// 控制器启用但**从未观测**：这个数完全由配置决定。
		inputs = append(inputs, inputStatic)
	}
	if cv.FloorSamples > 0 && cv.FloorSamples >= int64(cv.SampleCount) {
		// 历次样本的槽位**全部**落在下界 ⇒ 当前值同样绑定配置下界。
		inputs = append(inputs, inputStatic)
	}
	return sourceRankOf(cv, inputs...)
}

// capacityInputs 把 M7 `CapacitySourceSnapshot` 的既有五值词汇表达成输入集。
func capacityInputs(v string) []sourceInput {
	switch v {
	case "fresh", "last":
		return []sourceInput{inputMeasured}
	case "cluster", "min":
		return []sourceInput{inputStatic}
	default:
		return []sourceInput{inputAbsent}
	}
}

// ⚠️ 上面**刻意只登记 M11 自己产出的键**，不登记 M7 透传的那五个
// （`eta` / `capacity` / `waiting_requests` / `budget` / `service_curve`）。
//
// 原因是实证的：我曾把它们的值键"按语义猜"成 `eta_ms` /
// `capacity_tokens_per_second` / `capacity_work_waiting` / …，于是自洽收敛在
// 这些来源判成"没有来源"时把值清成了 `null`——而这三个键是 **pristine 既有
// 键**，契约早已存在，`keysetdiff.py` 当场看到 `float64 -> null`。
//
// 结论：**诚实性改进不得作为他人改动的副作用偷渡进来**。给**新键**（§8 的
// 三个条件键）选 `null` 编码是免费的（没有既有消费者）；给**既有键**改编码
// 是破坏已发布契约，必须走独立提案（自己的消费者普查 + 文档 + 一次显式的
// "接受破坏"决定）。那五个键的 `*_source` 仍按裁决 1 改成冻结三值，但它们的
// **值**不参与本收敛——值键靠猜，猜错就是伪造。

// enforceSourceConsistency 是 R2 / R3 / R4 三条不变量的**唯一机械保证点**：
//
//	R3  每个 `*_source` 的取值必须落在冻结三值 `{live, config, unavailable}` 内
//	R2  值键为 `null` **⟺** 真伪是"没有来源"（`unavailable` / M7 的 `none`）
//	R4  来源名非空 **⇒** 真伪不是"没有来源"
//
// 它由 `finalizeProjectionRow` 在**每一个投影面**写出去之前的最后一步调用：
// 无论上游哪个分支写歪了，这里都会当场纠正。
// 与 `sourceRankOf` 的分工：前者决定"真伪应该是什么"，后者保证"真伪与值
// 不自相矛盾"。两者合起来才让"每个键各写一个分支"不再是必需的。
//
// 三类**登记在案**的例外（都是登记表，不是形态推断）：
//
//	`sourceKeysExcludedFromConvergence`  M7 透传键：值键只能猜 ⇒ 保持排除（裁决 3）
//	`pristineValueKeysNotConverged`     既有已发布键：不得改它的编码（裁决 1）
//	候选行自己的 `candidateRowOmittedRuntimeKeys` 在这里已经不在了（构造期就排除）
func enforceSourceConsistency(row map[string]any) {
	for k := range row {
		if !strings.HasSuffix(k, "_source") {
			continue
		}
		if reason, ok := sourceKeysExcludedFromConvergence[k]; ok {
			_ = reason // 排除理由登记在表上，供审计与验证器读取
			continue
		}
		base := strings.TrimSuffix(k, "_source")
		valKey := base
		if a, ok := sourceValueAliases[base]; ok {
			valKey = a
		}
		if _, ok := pristineValueKeysNotConverged[valKey]; ok {
			// 既有已发布键：只保证来源取值合法（R3），**绝不动它的编码**。
			if src, _ := row[k].(string); src != "" {
				if _, ok := sourceRank[src]; !ok {
					row[k] = sourceUnavailable
				}
			}
			continue
		}
		src, _ := row[k].(string)
		if _, ok := sourceRank[src]; !ok {
			// 未登记取值（或空串）：按"没有来源"处理，而不是把一个非法取值
			// 留在冻结契约里。
			src = sourceUnavailable
			row[k] = src
		}
		if src == sourceUnavailable {
			if _, ok := row[valKey]; ok {
				row[valKey] = nil // R2：没有来源就不能有一个看起来像实测的值
			}
			if _, ok := row[base+"_provenance"]; ok {
				row[base+"_provenance"] = "" // R4
			}
			continue
		}
		if v, ok := row[valKey]; !ok || v == nil {
			// R2 的另一半：真伪说有来源，值却是 null ⇒ 自相矛盾，按保守的
			// 一边收敛（低估真实性是安全的）。
			row[k] = sourceUnavailable
			if _, ok := row[base+"_provenance"]; ok {
				row[base+"_provenance"] = ""
			}
		}
	}
}

// provenance 前缀登记：来源名一律"模块_机制"（裁决 1c）。
const (
	provenanceControl       = "m7_control"
	provenanceMetricsConf   = "m4_metrics_confidence"
	provenanceDecodeSample  = "m4_decode_sample"
	provenanceTTFTSample    = "m4_ttft_sample"
	provenanceDecodeAge     = "m4_decode_sample_age"
	provenanceTTFTAge       = "m4_ttft_sample_age"
	provenanceDecodeSamples = "m4_decode_samples"
	provenanceDerived       = "m11_derived_from_booleans"
	provenancePrefixSaving  = "m7_prefix_saving"
	provenanceBackendCache  = "m4_backend_prefix_cached"
	provenanceServiceCell   = "m11_service_cell"
	// provenanceDefault 是"这个键取的是本层的**有意默认值**"的来源名。
	//
	// 它与"没有来源"是两回事：默认值是**已知的定值**（例如 `guard_state` 在
	// 控制器关闭时就是 `normal`），因此真伪记 `config`、来源名写 `m11_default`，
	// 而不是写 `unavailable` + 空来源名。
	provenanceDefault = "m11_default"
)

// frozenSourceOfM7Capacity 把 M7 `CapacitySourceSnapshot` 的既有五值词汇
// 映射到冻结三值（裁决 1d 的格序：兜底口径不是实测 ⇒ config）。
//
//	fresh   本实例的实时吞吐实测            ⇒ live
//	last    本实例最近一次实测，仍在保鲜期内  ⇒ live
//	cluster 集群中位数兜底（不是本实例的实测）⇒ config
//	min     配置的静态下界                   ⇒ config
//	none    没有吞吐估计                     ⇒ unavailable
func frozenSourceOfM7Capacity(v string) string {
	return sourceRankOf(nil, capacityInputs(v)...)
}

// frozenSourceOfM7Eta 把 M7 `EtaSource` 的词汇映射到冻结三值。
//
//	ewma / instant / backend 本实例的实测或后端自报 ⇒ live
//	cluster                  集群中位数兜底        ⇒ config
//	其余（含 none / ""）     没有主信号             ⇒ unavailable
func frozenSourceOfM7Eta(v string) string {
	switch v {
	case "ewma", "instant", "backend":
		return sourceRankOf(nil, inputMeasured)
	case "cluster":
		return sourceRankOf(nil, inputStatic)
	default:
		return sourceRankOf(nil, inputAbsent)
	}
}

// frozenSourceOfM7Waiting 把 M7 `WaitingRequestsSource` 映射到冻结三值。
//
// 两路都是 live 数据：backend 是后端自报，gateway 是网关侧按 live 在途计数
// 推算（**推算 ≠ 配置**，按格序仍是 live）。
func frozenSourceOfM7Waiting(v string) string {
	switch v {
	case "backend", "gateway":
		return sourceRankOf(nil, inputMeasured)
	default:
		return sourceRankOf(nil, inputAbsent)
	}
}

// frozenSourceOfM7Budget 把 M7 `BudgetSource` 映射到冻结三值。
//
//	config      基线来自配置            ⇒ config
//	frozen      启动预热后按档冻结的 P99（是实测，只是冻住了）⇒ live
//	provisional 当前窗口 P99（低置信度但仍是实测）             ⇒ live
//	candidates  候选自身预测值的中位数（由 live 预测折出）      ⇒ live
//	none        连参考量都算不出来                             ⇒ unavailable
func frozenSourceOfM7Budget(v string) string {
	switch v {
	case "frozen", "provisional", "candidates":
		return sourceRankOf(nil, inputMeasured)
	case "config":
		return sourceRankOf(nil, inputStatic)
	default:
		return sourceRankOf(nil, inputAbsent)
	}
}

// frozenSourceOfM7ServiceCurve 把 M7 `ServiceCurveSource` 映射到冻结三值。
//
//	service_cell  来自该 {后端 × 档位} 单元格的实测聚合 ⇒ live
//	fallback_*    回退到集群/配置口径                  ⇒ config
func frozenSourceOfM7ServiceCurve(v string) string {
	switch {
	case v == "service_cell":
		return sourceRankOf(nil, inputMeasured)
	case v == "":
		return sourceRankOf(nil, inputAbsent)
	default:
		return sourceRankOf(nil, inputStatic)
	}
}

// remapPassthroughSources 把候选行里 M7 词汇的 `*_source` 就地改写成冻结三值，
// 并把 M7 的原值搬进 `<key>_provenance`。原地改写是安全的：这些键的**唯一**
// 消费者是诊断响应，M7 结构体与 M2 指标取的都是 M7 原值。
//
// ⚠️ **来源名的键名统一为 `<x>_provenance`**（`<x>` = `*_source` 去掉 `_source`），
// 而不是上一版的 `<x>_source_provenance`。
//
// 这不是化妆：一个按 `<x>_source` ⇒ `<x>_provenance` 规则推导的校验器，
// 会因为这 5 个键命名不一致而**静默跳过它们**——命名不一致正是校验器出现盲区的
// 机制。候选行里其余 8 个来源名本来就是 `<x>_provenance`，统一之后
// "每个 `*_source` 都有一个同名来源名"成为一条可机械检查的规则。
// 这 5 个键全是**新增键**（改名无向后兼容风险）。
func remapPassthroughSources(row map[string]any) {
	for _, e := range frozenPassthroughSources {
		raw, ok := row[e.key]
		if !ok {
			continue
		}
		name, _ := raw.(string)
		// ⚠️ **幂等**：取值已经是冻结三值之一 ⇒ 这一行已经映射过，直接跳过。
		//
		// 没有这一步时，对同一行调用两次会**静默把 live 变成 unavailable**：
		// 第二遍的输入是上一遍的输出（`live`），而 `live` 不在 M7 的词汇里，
		// `frozenSourceOfM7*` 的 default 分支判成"没有来源"。实测（探针）：
		// `raw "candidates" -> classify "live"` 紧接着 `raw "live" -> classify
		// "unavailable"`，于是 `budget_source` 这类键在**真有来源**时被写成
		// `unavailable`。而要命的是这五个键按裁决 3 被排除在 R2/R4 之外
		// （值键只能猜），`unavailable` 又是合法三值 ⇒ 现有断言全放行。
		//
		// M7 的词汇与本表的值域不重叠（M7 用 `fresh`/`ewma`/`cluster`/`none`/
		// `candidates`/`service_cell`…），唯一的交集是 `config`——而
		// `classify("config") == "config"`，跳过与重算结果相同，因此这个短路
		// 不改变任何合法取值的结果，只把"调用两次"从破坏性变成无害。
		if _, alreadyFrozen := sourceRank[name]; alreadyFrozen {
			continue
		}
		row[e.key] = e.classify(name)
		provKey := strings.TrimSuffix(e.key, "_source") + "_provenance"
		if name == "" {
			row[provKey] = ""
			continue
		}
		row[provKey] = e.prefix + name
	}
}
