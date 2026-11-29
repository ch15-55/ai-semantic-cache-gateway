package api

// 本文件是 M11 的**投影层**：把 M7 的调度决策字段与 M4/M7 的运行时事实
// 完整暴露到三个对外面（`/debug/instances?explain=`、访问日志、Prometheus）。
//
// --- 模块边界声明 ---
// 模块: M11 接入层 (internal/api/)
// 职责 调度诊断字段绑定和固定枚举目录。
//       本文件里没有任何"选谁"或"放不放行"的判断。
// 允许修改: 本文件、internal/api/ 下的文件。
// 禁止修改: internal/routing/（M7 的领地）、internal/cache/、internal/registry/。
// 接口文档: docs/interfaces/api.md
// 改接口时必须同步: docs/interfaces/api.md 的「对外接口」与「变更记录」
// ---
//
// # 为什么用反射做字段绑定，而不是直接写 `dec.PredictedTTFTMS`
//
// 冻结 §2 的十个字段由 **m7-signals** 在所有流里最后落地（合并顺序：
// m7-signals → m7-admit → m7-control → l3-m8 → m11-project）。在 M7 落地之前
// 直接引用这些字段名**编译不过**，而"投影代码"又必须先把字段名写死。
//
// 因此本文件把冻结的**字段名契约**做成一张绑定表（`m7DecisionBindings` /
// `m7GuardBindings`），用反射在 `Decision` / `ScoreBreakdown` /
// `ControlStateView` 上解析。这样：
//
//   ① M11 现在就能编译、能测试（缺失字段表现为"该键不存在"）；
//   ② M7 一落地，同样的代码**不改一行**就开始取到真实值；
//   ③ "字段名是否与冻结契约一致"变成一条**可执行的断言**
//      （见 `TestM7BindingNamesMatchFrozenContract`）。
//
// 反射在这里**不做任何计算**：它只按名字取值。过滤、评分、准入、队列决策
// 一行都不在 M11——这是铁律 1 与"不得新建第二套 Pick"的硬要求。

import (
	"reflect"

	"maas-smart-gateway/internal/metrics"
	"maas-smart-gateway/internal/routing"
)

// projectionKind 是被投影字段的取值种类。
//
// 按"种类"而不是"精确 Go 类型"解析：M7 很可能把
// `ViolationReason` / `SignalConfidence` 定义成具名字符串类型
// （`type ViolationReason string`），也可能直接用 `string`。
// 按种类解析对两者都成立，按类型解析会在 M7 选择具名类型时静默失效。
type projectionKind int

const (
	kindFloat projectionKind = iota
	kindInt
	kindString
	kindBool
)

// projectionBinding 把一个对外键绑定到 M7 侧的 Go 字段名。
//
// Key 是**对外统一键**：`?explain=` 的 JSON 键、访问日志字段名、
// Prometheus 的语义来源，三者用同一个字符串。三处各起一个名字是
// "同一个量在三个面上对不上账"的经典成因。
type projectionBinding struct {
	// Key 是对外键（snake_case，与冻结文件逐字一致）。
	Key string
	// GoNames 是候选 Go 字段名，按优先级排列；第一个命中的生效。
	// 多个候选是为了容忍 M7 把同一语义放在 Decision 还是 ScoreBreakdown。
	GoNames []string
	Kind    projectionKind
}

// m7DecisionBindings 是冻结 §2 的十个字段（**字段名逐字冻结，不得改**）。
//
// 每一条都带一个"同一语义的别名"候选：冻结文件写的是"`Decision` /
// `ScoreBreakdown` 新增字段"，没有指名道姓说放哪一个。M7 放在哪一侧
// 都不该让投影失效，因此每个 Key 都允许在两侧解析（见 projectCandidateFields）。
var m7DecisionBindings = []projectionBinding{
	{Key: "predicted_ttft_ms", GoNames: []string{"PredictedTTFTMS"}, Kind: kindFloat},
	{Key: "predicted_tpot_ms", GoNames: []string{"PredictedTPOTMS"}, Kind: kindFloat},
	{Key: "ttft_budget_ms", GoNames: []string{"TTFTBudgetMS"}, Kind: kindFloat},
	{Key: "tpot_budget_ms", GoNames: []string{"TPOTBudgetMS"}, Kind: kindFloat},
	{Key: "ttft_slack_ms", GoNames: []string{"TTFTSlackMS"}, Kind: kindFloat},
	{Key: "tpot_slack_ms", GoNames: []string{"TPOTSlackMS"}, Kind: kindFloat},
	{Key: "violation_reason", GoNames: []string{"ViolationReason"}, Kind: kindString},
	{Key: "signal_confidence", GoNames: []string{"SignalConfidence"}, Kind: kindString},
	{
		Key:     "prefix_saving_tokens",
		GoNames: []string{"PrefixSavingTokens", "PrefixHitTokens", "AffinityHitTokens"},
		Kind:    kindInt,
	},
	{Key: "projected_decode_load", GoNames: []string{"ProjectedDecodeLoad"}, Kind: kindFloat},
}

// m7GuardBindings 是冻结 §5 的守卫四元组（owner: m7-control）。
//
// 冻结文件只固定了对外键名（`guard_state` / `transition_reason` /
// `sample_count` / `baseline_age_ms`），没有固定 Go 字段名；因此这里给出
// 常见命名的候选，并在解析不到时**回落到 M4 的既有信号**（见 guardFacts），
// 回落来源会被写进 `baseline_age_source` / `sample_count_source`，
// 让"这个数是从哪来的"永远可判定——而不是悄悄用一个近似值。
var m7GuardBindings = []projectionBinding{
	{Key: "guard_state", GoNames: []string{"GuardState"}, Kind: kindString},
	{Key: "transition_reason", GoNames: []string{"TransitionReason", "GuardTransitionReason"}, Kind: kindString},
	{Key: "sample_count", GoNames: []string{"SampleCount", "GuardSampleCount"}, Kind: kindInt},
	{Key: "baseline_age_ms", GoNames: []string{"BaselineAgeMS", "GuardBaselineAgeMS"}, Kind: kindFloat},
}

// ------------------------------------------------------------------ 反射取值

// structField 按名字取一个结构体（或指向结构体的指针）的导出字段。
//
// 解析失败一律返回 false，不 panic、不返回零值：**"字段不存在"与
// "字段等于零"必须可区分**——前者要表现为"这个键不出现"，
// 后者要表现为"这个键等于 0"。把它们混起来正是本仓库反复强调的
// "未知 ≠ 0"。
func structField(src any, name string) (reflect.Value, bool) {
	if src == nil || name == "" {
		return reflect.Value{}, false
	}
	v := reflect.ValueOf(src)
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return reflect.Value{}, false
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return reflect.Value{}, false
	}
	f := v.FieldByName(name)
	if !f.IsValid() || !f.CanInterface() {
		return reflect.Value{}, false
	}
	return f, true
}

// resolveBinding 在 srcs 里按顺序解析一条绑定，返回第一个命中的值。
func resolveBinding(b projectionBinding, srcs ...any) (any, bool) {
	for _, src := range srcs {
		for _, name := range b.GoNames {
			f, ok := structField(src, name)
			if !ok {
				continue
			}
			if v, ok := coerceField(f, b.Kind); ok {
				return v, true
			}
		}
	}
	return nil, false
}

// coerceField 按目标种类把反射值转成具体 Go 值。
//
// 只接受**无损**转换：例如 `kindInt` 接受一切整数种类（int / int64 /
// uint32…，M7 换宽度不该让投影失效），但**不接受** float → int
// （那会把一个带小数的量悄悄截断，而截断后的数看起来完全正常）。
func coerceField(f reflect.Value, kind projectionKind) (any, bool) {
	switch kind {
	case kindFloat:
		switch f.Kind() {
		case reflect.Float32, reflect.Float64:
			return f.Float(), true
		}
	case kindInt:
		switch f.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			return f.Int(), true
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			return int64(f.Uint()), true
		}
	case kindString:
		if f.Kind() == reflect.String {
			return f.String(), true
		}
	case kindBool:
		if f.Kind() == reflect.Bool {
			return f.Bool(), true
		}
	}
	return nil, false
}

// projectBindings 把一组绑定解析成一个对外键 → 值的 map。
//
// **解析不到的键不进 map**。这是刻意的：写一个 0 会让消费者以为
// "M7 说这次的 slack 是 0"，而事实是"M7 还没有这个字段"。
func projectBindings(bindings []projectionBinding, srcs ...any) map[string]any {
	out := make(map[string]any, len(bindings))
	for _, b := range bindings {
		if v, ok := resolveBinding(b, srcs...); ok {
			out[b.Key] = v
		}
	}
	return out
}

// ------------------------------------------------------------------ §2 决策字段

// projectCandidateFields 投影**单个候选**的冻结 §2 字段。
//
// 解析顺序：候选自己的 `ScoreBreakdown` → 本次 `Decision`。
// 顺序不能反过来：这些量在语义上是"这个候选的预测/预算/slack"，
// 而 `Decision` 上的同名值是"被选中者的"；先取 Decision 会让全部候选
// 显示同一个数，看上去"所有实例完全一样"——一个极具误导性的读数。
//
// `Decision` 作为兜底是为了容忍 M7 只把它们写在 Decision 上
// （冻结文件写的是"`Decision` / `ScoreBreakdown` 新增字段"，未指名）。
func projectCandidateFields(dec *routing.Decision, b *routing.ScoreBreakdown) map[string]any {
	return projectBindings(m7DecisionBindings, b, dec)
}

// projectDecisionFields 投影**决策层**的冻结 §2 字段。
//
// 解析顺序：`Decision` → 被选中候选的 `ScoreBreakdown`。
func projectDecisionFields(dec *routing.Decision, chosen *routing.ScoreBreakdown) map[string]any {
	return projectBindings(m7DecisionBindings, dec, chosen)
}

// sourceRank 是三个取值的**格序**：unavailable(0) < config(1) < live(2)。
//
// 派生值的 `*_source` 一律按"输入的 rank 最小值"取（裁决 1d），用来防"洗白"：
// 配置默认值折一层派生就自称 live，会把诚信装置变成伪装装置。
var sourceRank = map[string]int{
	sourceUnavailable: 0,
	sourceConfig:      1,
	sourceLive:        2,
}

// frozenConditionalKeys 是冻结 §8 里"值 + 真伪 + 来源名"三件套的键名。
//
// 三键此前是**条件写**：没有来源时整个键消失 ⇒ 在"还没跑完过一次流式请求"
// 的进程上，§8 的 per-instance 运行量只有 9/12。§8 是冻结契约，其"必须包含"
// 是可判定性要求，因此改为**恒出现**（上级裁决 §8-(b)：值写 `null`，
// **不得写 0、不得省略**）。
var frozenConditionalKeys = [][3]string{
	{"slots", "slots_source", "slots_provenance"},
	{"decode_throughput_tok_s", "decode_throughput_source", "decode_throughput_provenance"},
	{"signal_ts_ms", "signal_ts_source", "signal_ts_provenance"},
}

// ---------------------------------------------------------------- 冻结枚举的发射归一化

// frozenEnumSentinels 是**冻结枚举**字符串字段在"没有来源"时发射的**合法哨兵**。
//
// 为什么需要它：`structToJSONMap(base)` 会把未解析字段的**零值 `""` 当作真实值**
// 序列化出去，从而绕过 m11 自己文档化的原则「解析不到的键不进 map」。实测：同一
// 个默认进程里有**五个**这样的键同时发空串——
//
//	violation_reason / signal_confidence / guard_state / transition_reason (+confidence)
//
// 逐个字段写归一化必然漏掉第六个（与 `*_source` 那一批是同一个教训）。因此把
// "键 → 哨兵"登记在**一张表**里，由**唯一**的 `normalizeFrozenEnums` 统一处理：
//
//	新增一个冻结枚举字符串字段时**只需在这里加一行**，不需要任何额外判断逻辑。
//
// **哨兵必须引用冻结表自己的定义**，否则只是把"非法空串"换成"合法但含糊"：
//
//	guard_state       → `normal`      （`control.go` 的 GuardStateNormal；§5 无 disabled 成员，
//	                                   因此 `normal` 本身含糊，由 `config` 真伪消解）
//	transition_reason → `none`        （`control.go` 的 ControlTransitionNone，语义 = **无迁移**）
//	violation_reason  → `none`        （`sched_projection.go` 的 ViolationNone）
//	signal_confidence → `invalid`     （`sched_projection.go` 的 ConfidenceInvalid，
//	                                   语义 = **无样本或 stale** ⇒ 正好是"未知"）
//	confidence        → `invalid`     （候选行上它是 `signal_confidence` 的 §4 别名，
//	                                   因此与它同一个哨兵；见下）
//
// ⚠️ `confidence` 在**候选行**上原来是**排除在本表之外**的（上一版按 D3 把它读成
// §8 的 M4 浮点、不可用时写 `null`）。裁决 1 已裁定这一处：`confidence` 与
// `metrics_confidence` 是**两个不同的键、两种不同的类型**——
//
//	候选行    `confidence` = §4 的**枚举字符串**（与 `signal_confidence` 同源）
//	signals 面 `confidence` = D3 的 **M4 0..1 可空浮点**；`metrics_confidence`
//	          是那个面上既有的同量浮点键，保持既有编码（裁决 1）
//
// 判据是**冻结表自己的定义行**（FROZEN-INTERFACES.md §4）：
//
//	`high`（样本 ≥ 配置下限且非 stale）/ `medium` / `low` / `invalid`（无样本或 stale）
//
// 即 `invalid` 的语义**逐字就是"无样本或 stale"**，正是"这个值不可用"的
// **合法编码**。因此候选行不可用时发 `invalid`——发 `null` 会让一个冻结枚举
// 字段违反它自己的类型，而 §4 在**同一个句子里**已经给出了不可用时该发什么。
//
// 本表按**键名**匹配，且只把**字符串**空串换成哨兵：`instances[].signals` 面上
// 的 `confidence` 是浮点或 `null`，类型断言直接失败 ⇒ 那一面不受影响。
var frozenEnumSentinels = []struct {
	key      string
	sentinel string
}{
	{"guard_state", routing.GuardStateNormal},
	{"transition_reason", routing.ControlTransitionNone},
	{"violation_reason", metrics.ViolationNone},
	{"signal_confidence", metrics.ConfidenceInvalid},
	{"confidence", metrics.ConfidenceInvalid},
}

// normalizeFrozenEnums 是冻结枚举字符串字段的**唯一**归一化点。
//
// 只把**空串**换成哨兵：非空取值一律原样保留（合法性由 M7 自己保证，M11 不越权
// 改写它的判断）。这一步与 `*_source` 的 `enforceSourceConsistency` 分工一致——
// 前者管"值必须是合法枚举"，后者管"值与真伪必须自洽"。
func normalizeFrozenEnums(row map[string]any) {
	for _, e := range frozenEnumSentinels {
		if s, ok := row[e.key].(string); ok && s == "" {
			row[e.key] = e.sentinel
		}
	}
}

// sourceValueAliases 是"来源键前缀 → 值键"的**显式别名表**。
//
// **不靠后缀猜配对**：`baseline_age_source` 的值键是 `baseline_age_ms`、
// `decode_throughput_source` 的是 `decode_throughput_tok_s`、
// `signal_ts_source` 的是 `signal_ts_ms`。按后缀剥离会配到一个不存在的键，
// 从而报出**假缺陷**（独立验证者自己更正过这一条）。
//
// ⚠️ 这里**不得**再登记 `"metrics_confidence": "confidence"`（已移除）。
//
// 那条别名把 `metrics_confidence_source` 指向了另一个面上的**同名不同义**键：
//
//	候选行    `confidence` 是 §4 的**字符串枚举**（high/medium/low/invalid）
//	signals 面 `confidence` 是 D3 的 **M4 0..1 可空浮点**，`metrics_confidence`
//	          才是那个面上**既有**的同量浮点键
//
// 于是自洽收敛在候选行上把一个合法枚举（`confidence` 的 §4 别名）清成了
// `null`——正是"一个值键被另一个面上的来源键改写"。这与我们在
// `knee_concurrency`、`service_cell` 上反复裁过的是同一个缺陷类。
var sourceValueAliases = map[string]string{
	"baseline_age":      "baseline_age_ms",
	"decode_throughput": "decode_throughput_tok_s",
	"signal_ts":         "signal_ts_ms",
}

// sourceKeysExcludedFromConvergence 是**登记在案**的、不参与自洽收敛的
// `*_source` 键（裁决 3 / R1）。
//
// # 前提核查（先确认**仲裁语料本身**存在，再谈"表里有没有"）
//
// 裁决规则是"以冻结投影表声明的 Kind 为唯一仲裁；表里没有的，该键保持在排除之外"。
// **"某文件里没有"≠"不存在这样的声明"**，因此先做存在性核查（2026-09-27，仓库 +
// `_b14` 全范围）：
//
//	① 没有任何文件以"冻结投影表 / 投影表 / 冻结字段表"为名或为标题；
//	② 唯一带 `Kind` 列的产物是**本仓库实现自己的**登记表
//	   （`projectionBinding{Key, GoNames, Kind}`，13 条，来自 m11 补丁）；
//	③ `verify/frozen8_check.py` 只有三张**键名清单**（§2 十字段 / §5 四元组 /
//	   §8 per-instance），**没有值键的 Kind 列**；它输出表里的"JSON 类型"列取自
//	   **运行期观测**（探针的 `CANDIDATE_KINDS`），不是冻结声明；
//	④ `_b14/l3/audit-*.json` 里的 `kind` 是**语料行的类别**，与投影键无关
//	   （那 100 处命中全是红鲱鱼）；`docs/interfaces/metrics.md` 里的 `kind` 是
//	   Prometheus 标签名——同样无关。
//
// **⇒ 结论：被点名的独立"冻结投影表"在仓库与 `_b14` 范围内不存在。** 排除的
// 依据因此从"`FROZEN-INTERFACES.md` §2 没有"**升级为"仲裁语料不存在"**——
// 只有后者是可以长期挂着的表述（前者只是"我查了某一个文件"）。
//
// ⚠️ **自指警告**：退一步说，即使把②那张实现自己的 `Kind` 登记表当作仲裁语料，
// 它**也不能**用于仲裁本处——同一个文件既是规则的**语料**又是规则的**消费者**，
// 用它仲裁等于"判据期望值取自被测实现"，正是本会话立下的禁令。**而且**它同样
// **没有**声明这五个键（`budget` 只命中 `ttft_budget_ms` / `tpot_budget_ms`
// 这两个**另外的**键）。
//
// # 逐条比对（若将来语料被补齐，这张表就是要比对的对象）
//
//	`eta` / `eta_ms`            冻结表**未出现**（§2 的十字段表里没有这一项）
//	`capacity_tokens_per_second` 冻结表**未出现**
//	`capacity_work_waiting`      冻结表**未出现**
//	`waiting_requests`           冻结表**未出现**
//	`capacity`                   只出现在 §6 的 `capacity-release` **事件契约**与 §7 的
//	                             `routecache_capacity_release_wakeups_total` 指标名里，
//	                             **不是**本处 `capacity_source` 的值键
//	`budget`                     只作为 `ttft_budget_ms` / `tpot_budget_ms`（§2 第 62/63 行，
//	                             那是**另外两个已经纳入收敛的键**）与 §3 枚举里的
//	                             `admission_*_budget` 出现，**不是**本处 `budget_source` 的值键
//	`service_curve`              只出现在 §0 的 owner 行与 §2 第 61/69 行的**语义描述**里
//	                             （"来自 `service_curve`"），**没有**把 `service_curve`
//	                             声明为某个投影面上的值键
//	`Kind` 列/属性                冻结表**根本没有**（唯一的 `kind` 是 §7 的 Prometheus
//	                             标签名 `kind ∈ {ttft, tpot}`，与投影键的类型无关）
//
// 因此排除的依据**不是"猜不出来"，而是"冻结表没有声明"**——前者是能力问题，
// 后者是授权问题，而只有后者才是可以长期挂着的理由。**任何纳入都必须先改冻结表**
// （由 owner 统一改并广播），本模块不得自行补一个映射。
//
// # 历史的代价（为什么不能"猜一个先用着"）
//
// 一条猜出来的别名表曾把 `eta_ms` / `capacity_tokens_per_second` /
// `capacity_work_waiting` 三个 **pristine 既有键**在"来源判成没有"时清成了
// `null`，`keysetdiff.py` 当场看到 `float64 -> null`。**猜错的代价由已发布契约承担。**
//
// 这五个键的 `*_source` 仍按裁决 1 映射成冻结三值（见 `frozenPassthroughSources`），
// 只是**值**不参与 R2/R4 收敛。
//
// ⚠️ **残留风险（不得弱化）**：它们的自洽**只靠构造保证**（重映射调用点唯一 +
// `remapPassthroughSources` 幂等），**不靠任何机械判据**；机械防线只有两条用例，
// 覆盖的是构造出来的输入、不是不变量。实测代价见 `docs/interfaces/api.md` 的
// "`remapPassthroughSources` 被施加两次"条：五个键在真有来源时被写成
// `unavailable`，而 R2/R3/R4 **全绿**。
var sourceKeysExcludedFromConvergence = map[string]string{
	"eta_source":              "无仲裁语料（独立的「冻结投影表」不存在）且 FROZEN-INTERFACES.md 未声明 eta/eta_ms ⇒ 保持排除（Ruling 3 后续）",
	"capacity_source":         "无仲裁语料（独立的「冻结投影表」不存在）且 FROZEN-INTERFACES.md 未声明 capacity_tokens_per_second / capacity_work_* ⇒ 保持排除（Ruling 3 后续）",
	"waiting_requests_source": "无仲裁语料（独立的「冻结投影表」不存在）且 FROZEN-INTERFACES.md 未声明 waiting_requests ⇒ 保持排除（Ruling 3 后续）",
	"budget_source":           "无仲裁语料（独立的「冻结投影表」不存在）且 FROZEN-INTERFACES.md 未声明 budget（§2 的 ttft_budget_ms / tpot_budget_ms 是另外两个已纳入的键）⇒ 保持排除（Ruling 3 后续）",
	"service_curve_source":    "无仲裁语料（独立的「冻结投影表」不存在）且 FROZEN-INTERFACES.md 未声明 service_curve 为值键（它只出现在 §0 owner 行与 §2 的语义描述里）⇒ 保持排除（Ruling 3 后续）",
}

// pristineValueKeysNotConverged 是**既有已发布键**里不参与 R2 值层收敛的键
// （裁决 1：新键可以有诚实编码，既有键保持既有编码）。
//
// 目前只有 `metrics_confidence`：它是 `instances[].signals` 面上的**既有**
// 0..1 浮点，历史上不可用时编码成 `0`。把它改成 `null` 属于**改一个已发布键
// 的类型/编码**，必须走独立提案（自己的消费者普查 + 文档 + 一次显式的
// "接受破坏"决定）——诚实性改进不得作为他人改动的副作用偷渡进来。
//
// 它的**诚实编码由同面的新键承担**：D3 的 `confidence`（`*float64`，
// 不可用时显式 `null`）。两者同源（都是 M4 的 MetricsConfidence），
// 因此"这个数到底有没有来源"在响应里是可判定的；`metrics_confidence`
// 保留的 `0` 是既有语义，不是本次要修的东西。
//
// ⚠️ 这一条**必须与验证器共享**：按 `<x>_source` ⇒ `<x>` 的基名规则做 R2 的
// 检查器会把 (`metrics_confidence = 0`, `metrics_confidence_source =
// "unavailable"`) 判成违约——那是**探针的盲区**，不是实现的错。判据是本节。
var pristineValueKeysNotConverged = map[string]string{
	"metrics_confidence": "既有已发布键：不可用时编码 0 是既有语义；诚实编码由同面的 confidence(D3, 可空浮点)承担（裁决 1）",
}

// candidateRowOmittedRuntimeKeys 是**登记**的"不进候选行"的运行时事实键。
//
// 判据是结构性的：候选行里没有这些键的**值键**，因此它们的真伪键与来源名
// 留在候选行上只会给一个不存在的值键作证——"来源键悬空"（E3）。
//
// 为什么不写成一条"凡值键不存在就删来源键"的通用规则：M7 的五个透传键
// （`eta_source` / `capacity_source` / `waiting_requests_source` / `budget_source`
// / `service_curve_source`）在候选行上正是"没有同名值键"的形态，而它们是
// **裁决 3 明确要求保持排除**的。一条通用规则会顺手删掉五个不必删的键。
// 因此这里按面**逐个登记**，而不是按形态推断。
var candidateRowOmittedRuntimeKeys = map[string]string{
	"metrics_confidence_source":     "候选行没有 metrics_confidence 值键（§8 的 M4 0..1 浮点只出现在 instances[].signals 面上）；§4 的 confidence 是候选行自己的字符串枚举，两者同名不同义（裁决 1）",
	"metrics_confidence_provenance": "同上：来源名与真伪键成对出现，值键不在这一面就一起不进",
	"confidence":                    "候选行的 confidence 是 §4 的**枚举字符串**（见 candidateRowEnumAliases），不是 signals 面 D3 的那个可空浮点；让浮点面的 nil 落进来会把一个冻结枚举字段写成 null（裁决 1）",
}

// ---------------------------------------------------------------- 投影面的唯一收口点

// 投影面名。**每一面在写出去之前都必须经过 `finalizeProjectionRow`。**
//
// 为什么要有面名而不是直接调 `enforceSourceConsistency`：E2 的教训是
// "规则统一了，实现也必须结构上统一"。上一个版本把保证点接在**候选行**的分支里，
// 于是 `/debug/instances` 的两个面（`instances[]` 与 `instances[].signals`）
// **完全没有** R2/R3/R4 保证——裁决范围写的是"每一个投影面"，实现只覆盖了三分之一。
// 面名让"这个面到底有没有被保证点覆盖"变成可枚举、可断言的事实。
const (
	faceExplainCandidate = "explain.candidates[]"
	faceInstancesEntry   = "instances[]"
	faceInstancesSignals = "instances[].signals"
)

// projectionFace 是一个投影面的登记项。
type projectionFace struct {
	name string
	// candidateSemantics 表示这一面用**候选行语义**：冻结枚举哨兵归一化、
	// §8 三个条件键的三件套、M7 透传来源映射。`instances[]` 与
	// `instances[].signals` 不是候选行，只做 `*_source` 自洽收敛。
	candidateSemantics bool
}

// projectionFaces 是**全部**投影面的登记表。
//
// 新增一个面时**必须在这里登记**（并传入 `finalizeProjectionRow`），
// 否则 `TestEveryProjectionFaceIsRegisteredAndConsistent` 会因为响应里出现了
// 未登记的面而失败。这是"新增一个面、不写额外接线代码会不会自动被覆盖"的
// 可判定答案：不会自动，但**会被测试拦住**，而不是靠人记得。
var projectionFaces = []projectionFace{
	{name: faceExplainCandidate, candidateSemantics: true},
	{name: faceInstancesEntry, candidateSemantics: false},
	{name: faceInstancesSignals, candidateSemantics: false},
}

// candidateRowEnumAliases 是候选行上"同一物理量的两个键名"的**登记表**。
//
// ⚠️ 这是裁决 1 允许的**唯一**形态：两个键、**两种类型**，各自取自己的合法编码。
//
//	候选行    `confidence` = §4 的**枚举字符串**（`signal_confidence` 的别名）
//	signals 面 `confidence` = D3 的 **M4 0..1 可空浮点**；`metrics_confidence`
//	          才是那个面上既有的同量浮点键（保持既有编码，见
//	          `pristineValueKeysNotConverged`）
//
// 为什么别名要在**候选行**这一面重建：D3 删掉了"把 `signal_confidence` 拷进
// `confidence`"的赋值，理由是"一个键两个语义"。裁决 1 已把这件事裁清楚——
// 在候选行上 `confidence` **就是** §4 的枚举（不是 §8 的浮点），因此那个拷贝
// 在候选行上是**定义**而不是污染；污染只发生在把 signals 面的可空浮点塞进
// 候选行时（现在由 `candidateRowOmittedRuntimeKeys` 挡住）。
//
// 哨兵与 `signal_confidence` **同一个**（都来自 §4）：不可用时发 `invalid`，
// 它是"无样本或 stale"的合法编码，而不是 `null`。
var candidateRowEnumAliases = []struct {
	alias    string
	source   string
	sentinel string
}{
	{alias: "confidence", source: "signal_confidence", sentinel: metrics.ConfidenceInvalid},
}

// frozenPassthroughSources 是 **M7 拥有取值词汇**的 `*_source` 键在 M11 投影
// 边界上的映射表：键 → (映射函数, 来源名前缀)。
//
// 为什么要在 M11 这一层映射：`*_source` 的语义三值是**字段名的语义**（"这值
// 是不是真的"），而 M7 的那几个取值是"用了哪一套口径"（`fresh` / `ewma` /
// `frozen` …）。两者不是同一个问题，因此不能共用一套词汇——否则同一个响应里
// 会出现两个同名不同词汇的 `*_source`。映射后 M7 的原值**不丢**：它整体搬进
// `*_provenance`（带 `m7_` 前缀，裁决 1c）。
//
// 这**不改动 M7 的任何代码或契约**：M7 的结构体字段与 `routing.md` 的枚举
// 一字未动，M2 侧 `routecache_instance_capacity_source` 标签取的仍是 M7 原值。
var frozenPassthroughSources = []struct {
	key      string
	prefix   string
	classify func(string) string
}{
	{"eta_source", "m7_eta_", frozenSourceOfM7Eta},
	{"capacity_source", "m7_capacity_", frozenSourceOfM7Capacity},
	{"waiting_requests_source", "m7_waiting_", frozenSourceOfM7Waiting},
	{"budget_source", "m7_budget_", frozenSourceOfM7Budget},
	{"service_curve_source", "m7_service_curve_", frozenSourceOfM7ServiceCurve},
}

// ------------------------------------------------------------------ 投影到访问日志

// projectionKeys 是三个对外面共用的**决策键**顺序表。
//
// 顺序固定只为可读性与测试断言方便；map 的语义不依赖它。
var projectionKeys = []string{
	"predicted_ttft_ms",
	"predicted_tpot_ms",
	"ttft_budget_ms",
	"tpot_budget_ms",
	"ttft_slack_ms",
	"tpot_slack_ms",
	"violation_reason",
	"signal_confidence",
	"prefix_saving_tokens",
	"projected_decode_load",
}
