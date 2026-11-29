// --- 模块边界声明 ---
// 模块: M7 调度 (internal/routing/)
// 职责: 「前缀缓存与负载的**联合**决策」——记录每个实例**实际命中**的
//       prefix token、把前缀节省折算成毫秒并与当前 decode 压力放在同一量纲上
//       比较、给热点前缀加"份额上限 / 软归属"，从而既保住前缀复用收益，
//       又不让同一个热点前缀把流量长期压在一个实例上。
// 允许修改: 本文件、internal/routing/ 下的文件。
// 禁止修改: 不重写 affinity_override.go 的判据；不新增第二套 Pick/队列/准入；
//           不新增 M0 配置键（份额余量复用 routing.cumulative_share_margin）。
// 接口文档: docs/interfaces/routing.md
// 改接口时必须同步: docs/interfaces/routing.md
// ---

package routing

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"maas-smart-gateway/internal/registry"
)

// ---------------------------------------------------------------- 常量

// prefixShareDecay 是热点前缀派发份额的指数衰减系数。
//
// 与 `dispatchDecay`（0.995）同值同源：两者回答的是同一类问题——
// "近期流量偏向哪一侧"，只是作用域一个是全实例、一个是单前缀。
// 用**指数衰减**而不是固定窗口：固定窗口在每个边界清零，清零后份额在
// 重新积累到可用样本之前不可信，形成周期性盲区。
const prefixShareDecay = 0.995

// prefixShareMinSamples 是热点份额可用的最小有效样本量。
//
// 衰减计数的有效样本量约为 1/(1-0.995) = 200。取 8 而不是复用
// `dispatchMinSamples`（30）：单前缀的派发计数比全实例稀疏得多——
// 赛题压测里 50% 是重复请求，若要求 30 次该前缀的派发才敢判定"份额超标"，
// 那么在这之前热点已经在一个实例上形成了自增强的亲和闭环，而门控正是
// 为了打断它。8 次足以让"某实例拿走 7/8 = 87.5%"这种偏斜被识别出来。
//
// 门槛也不能更低：取 2 时"两次都命中同一个实例"就会被判定为超标，
// 而两实例集群里这有 50% 的概率自然发生。
const prefixShareMinSamples = 8.0

// prefixSavingBreakEven 是"前缀节省足以抵偿 decode 压力"的盈亏平衡比值。
//
// 比值 = prefix_saving_ms / decode_pressure_ms，语义是
//
//	"多压给这个实例 1 毫秒的 decode 积压，能换回几毫秒的 prefill 节省"
//
// 取 1.0：只有换回的时间不少于压进去的时间，才认为这笔亲和是划算的。
// 取小于 1 会让亲和轻易压过压力判据（净亏也留着亲和），取大于 1 则相反。
const prefixSavingBreakEven = 1.0

// DefaultPrefixSpilloverTokens 是"一次前缀命中最多能抵掉多少 prefill token"
// 的兜底值（前缀 token 上限，与 M9 的 `MaxPrefixTokens` 同量级）。
//
// 它**不是**一个控制参数，只用于给"命中 token 数"一个上界做报告核对：
// 单次请求的前缀命中不可能超过前缀本身。取 2048 与 M9 的常量一致——
// 同一个系统里不该有两个互相矛盾的"前缀有多长"的定义。
const DefaultPrefixSpilloverTokens = 2048

// ---------------------------------------------------------------- 实际命中

// prefixBenefitState 是一个实例的「前缀命中收益」状态。
//
// **为什么必须记录"实际命中"而不是"我们以为命中了"**：网关只能推测
// "这个实例大概还记得这个前缀"（M9 的 `Weight`），而引擎侧的前缀缓存会
// 在显存/`--cache-ram` 压力下被换出。M4 从后端自报的
// `BackendPrefixCachedTokens`（llama.cpp 的 `llamacpp:prompt_tokens_cached_total`）
// 拿到的才是**事实**。
//
// **只有能减少 prefill 的命中才计入收益**：这一条的机制依据是——
// 引擎侧的前缀缓存位于 `--cache-ram` 里，与 **slot 的 KV 池分离**，
// 命中一个前缀在 slot 池里**只占 1 个 token**。因此
//
//	"命中 tokens" 减少的是 **prefill 计算量**（这是收益）
//	"命中 tokens" 占用的 **KV 池** 却只有 1 token（几乎没有代价）
//
// 两条合起来才是正确的收益口径：收益按命中 token 数算 prefill 时间，
// 代价按 1 token 算 KV 占用。**不得**把命中 token 数当成 KV 占用去算压力
// （那会高估亲和 3 个数量级），也不得把"目录里记着"当成命中（那不是事实）。
type prefixBenefitState struct {
	// lastHits / lastQueries 是上一次读到的后端累计计数器。
	lastHits    int64
	lastQueries int64
	lastAt      time.Time
	// primed 表示已经有过一次基线读数（首次读数只能建立基线，不产生增量）。
	primed bool

	// hitTokensDelta 是最近一个观测区间的**实际命中 token 增量**。
	hitTokensDelta int64
	// cachedTokensDelta 是最新区间的缓存查询 token 增量，用于校验命中率。
	cachedTokensDelta int64
	// hitTokensTotal 是本进程生命周期内累计计入收益的命中 token。
	hitTokensTotal int64
	// samples 是有过有效读数（增量可用）的次数。
	samples int64
	// lastSavingMS 是最近一次折算出的 prefill 节省（毫秒）。
	lastSavingMS float64
	// lastPressureMS 是折算时该实例的 decode 压力（毫秒）。
	lastPressureMS float64
	// lastRatio 是 saving / pressure（压力为 0 时取 0 并置 valid=false）。
	lastRatio float64
	ratioVal  bool
	// softenedTotal 是"收益闸"累计生效次数（压力判据被前缀收益撤销）。
	//
	// 用**累计次数**而不是当次布尔量：当次结论挂在候选明细上，而候选明细
	// 是 M7 的 `ScoreBreakdown`——它的新增字段归 **m7-signals** 所有
	// （B15 §0）。在字段所有权冻结期间，M7 用自己拥有的累计计数保留归因，
	// 避免"软化发生了但看在眼里什么都没有"。
	softenedTotal int64
}

// prefixBenefit 是一次前缀收益读数的只读结果。
type prefixBenefit struct {
	// HitTokens 是最近区间内**实际命中**的前缀 token 数。
	HitTokens int64
	// HitTokensTotal 是累计命中 token 数。
	HitTokensTotal int64
	// SavingMS 是命中折算出的 prefill 节省（毫秒）。
	//
	//	prefix_saving_ms = hit_tokens × prefill_ms_per_token
	//
	// prefill_ms_per_token 只从**边际**样本取（逐请求 `prompt_n >= 下限`
	// 或 M12 注入的聚合边际单价），见 `prefillUnitMSFor`。
	// ⚠️ **不取 `Signals.EWMAPrefillMSPerToken`**：它是 TTFT / 全量 prompt
	// token，在几乎全命中的负载上把命中 token 也计进分母 ⇒ 单价被摊薄
	// 一个数量级；而逐请求的 `prompt_ms / prompt_n` 在 `prompt_n = 1`
	// 时又高估 44 倍（实测 1889 × 30.048 = 56,761 ms，诚实值 ≈ 590 ms）。
	SavingMS float64
	// DecodePressureMS 是同一时刻该实例的 decode 压力（毫秒）
	// = effective_tokens_inflight × TPOT，与 `instance_decode_pressure_seconds`
	// 同一口径（既有 `decodePressureOf`）。
	DecodePressureMS float64
	// Ratio 是 SavingMS / DecodePressureMS。
	Ratio float64
	// Valid 为 false 表示这个比值算不出来（没有命中样本 / 没有 prefill 样本 /
	// 压力算不出）。**此时不得据此削弱压力判据**。
	Valid bool
	// Samples 是有效读数次数。
	Samples int64
}

// observePrefixBenefit 读一次后端自报的前缀缓存计数器，并算出本区间的增量。
//
// 纯观测：它**不参与任何打分**，只把事实记下来供联合决策与诊断使用。
// 因此它在"开关关闭"时照常运行也不会改变路由行为（没有任何判分路径读它，
// 除非 `routing.affinity_override.enabled` 为真）。
//
// 计数器的三条边界必须处理：
//
//	首次读数        只建立基线（没有前值就无法算增量）
//	计数器回绕/重置  增量变负 ⇒ 丢弃本区间，不产生"负收益"
//	同源有效位缺失   两个计数器必须成对有效，否则命中率没有分母
func (s *Scheduler) observePrefixBenefit(v registry.InstanceView, now time.Time) {
	sig := v.Signals

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.prefixBenefit == nil {
		s.prefixBenefit = make(map[string]*prefixBenefitState, 4)
	}
	st, ok := s.prefixBenefit[v.ID]
	if !ok {
		st = &prefixBenefitState{}
		s.prefixBenefit[v.ID] = st
	}

	if !sig.BackendPrefixCachedTokensVal {
		// 后端不暴露该计数（本机 Mock 就是这种情况）：保持上一次的读数，
		// **不把缺失当成 0**——那会把"不知道"变成"没有任何前缀收益"，
		// 从而把一个本来划算的亲和判成不划算。
		return
	}

	hits := sig.BackendPrefixCachedTokens
	var queries int64
	var queriesValid bool
	if sig.BackendPrefixCacheQueriesVal {
		queries, queriesValid = sig.BackendPrefixCacheQueries, true
	}

	if !st.primed {
		st.lastHits, st.lastQueries = hits, queries
		st.lastAt, st.primed = now, true
		return
	}
	if hits < st.lastHits || (queriesValid && queries < st.lastQueries) {
		// 计数器被重置（引擎重启 / 拓扑变更）⇒ 重新建立基线，
		// 不产生一个负的增量。
		//
		// ⚠️ **必须同时把本区间的增量清零**：否则诊断面会把上一区间的
		// 命中数继续当作"本区间"报出去，读起来像"重置之后又命中了 300"。
		st.lastHits, st.lastQueries = hits, queries
		st.lastAt = now
		st.hitTokensDelta = 0
		st.cachedTokensDelta = 0
		return
	}

	st.hitTokensDelta = hits - st.lastHits
	st.cachedTokensDelta = 0
	if queriesValid {
		st.cachedTokensDelta = queries - st.lastQueries
	}
	st.lastHits, st.lastQueries = hits, queries
	st.lastAt = now
	st.hitTokensTotal += st.hitTokensDelta
	st.samples++
}

// prefixHitReading 是一次**通过了单价策略**的逐请求 prefill 边际单价。
//
// 它存在的唯一理由：把"单价从哪来"从"随便哪个信号"收敛成**一个可判定的
// 来源**。候选来源只有两个，且都不允许塌缩：
//
//	① 逐请求样本的边际单价（`prompt_ms / prompt_n`），且要求
//	   `prompt_n >= TimingPolicy.MinPromptTokensForUnitRate`
//	② M12 注入的**聚合边际单价**（要求 AggregateSamples > 0）
//
// `prompt_n = 1` 时 `prompt_ms` 几乎全是"每请求固定开销"，把它当边际价格
// 会夸大 44 倍（实测 1889 × 30.048 = 56,761 ms），而 `SavingMS` 是要与
// 毫秒级 decode 压力相比的量 ⇒ `ratio ≥ 1` 恒成立 ⇒ 收益闸撤销每一次
// 亲和打破。**拒绝读数**（`Valid=false`）才是正确产出：与"未知 ≠ 0"同源。
type prefixHitReading struct {
	// marginalMS 是**边际**单价（毫秒 / 输入 token）。
	marginalMS float64
	// promptN / cacheN 是这次样本的未命中 / 命中 token 数（诊断用）。
	promptN int64
	cacheN  int64
	// cacheNOk 表示命中量有真值（`timings.cache_n` 或 usage 的 cached_tokens）。
	cacheNOk bool
	// source 记录单价来自哪一条规则（`prompt_per_token_ms` / `prompt_ms/prompt_n`）。
	source string
	at     time.Time
}

// normalizeTimingPolicy 把"配置里没写"的策略替换成默认策略。
//
// 逐字段兜底，理由与 normalizeQueueConfig 相同：只配了聚合单价的部署
// 不应该因此丢掉下限。
func normalizeTimingPolicy(p TimingPolicy) TimingPolicy {
	d := DefaultTimingPolicy()
	if p.MinPromptTokensForUnitRate <= 0 {
		p.MinPromptTokensForUnitRate = d.MinPromptTokensForUnitRate
	}
	if p.AggregateSamples < 0 {
		p.AggregateSamples = 0
	}
	if p.AggregateUnitMS < 0 {
		p.AggregateUnitMS = 0
	}
	return p
}

// TimingPolicy 返回当前生效的单价策略（只读快照）。
func (s *Scheduler) TimingPolicy() TimingPolicy {
	if s == nil {
		return DefaultTimingPolicy()
	}
	return s.timing
}

// ObservePrefixHit 接收一次**逐请求**的前缀命中计时（M11 流式收尾时上报）。
//
// 入参是 M11 从响应体里解出的 `timings` 块（`routing.ParsePerRequestTimings`），
// 因此 M7 **不自己解析**、也不做第二处折算：单价的除法只发生在
// `PerRequestTimings.PromptMSPerTokenWith` 里。
//
// 返回值 `(unitMS, ok)`：
//
//	ok=true  单价已被采纳为 `prefixBenefit` 的单价来源
//	ok=false 单价不可估计（`prompt_n` 低于下限且无聚合单价）⇒ **不记录**，
//	         读数退化为 `unavailable`。**绝不退化成 0 或塌缩值**。
//
// 只有 `cache_n > 0` 的样本才被记录：一次没有命中的请求不携带任何
// "命中值多少钱"的信息。
func (s *Scheduler) ObservePrefixHit(instanceID string, tt PerRequestTimings) (float64, bool) {
	if s == nil || instanceID == "" || tt.CacheN <= 0 {
		return 0, false
	}
	pol := s.TimingPolicy()
	unit, ok := tt.PromptMSPerTokenWith(pol)
	if !ok || unit <= 0 || math.IsNaN(unit) || math.IsInf(unit, 0) {
		// 单价不可估计：**清掉**上一次的读数。
		//
		// 为什么是清掉而不是保留旧值：旧的边际单价配上**这一次**的命中量
		// 是一个混合口径（两次观测来自不同的批次规模）。保留它会让
		// "拒绝读数"在一次成功之后永久失效。
		s.mu.Lock()
		delete(s.prefixHit, instanceID)
		s.mu.Unlock()
		return 0, false
	}
	src := "prompt_ms/prompt_n"
	if tt.PromptPerTokenMSOk {
		src = "prompt_per_token_ms"
	}
	r := prefixHitReading{
		marginalMS: unit, promptN: tt.PromptN, cacheN: tt.CacheN,
		cacheNOk: tt.CacheNOk, source: src, at: time.Now(),
	}
	s.mu.Lock()
	if s.prefixHit == nil {
		s.prefixHit = make(map[string]prefixHitReading, 4)
	}
	s.prefixHit[instanceID] = r
	s.mu.Unlock()
	return unit, true
}

// prefillUnitMSFor 返回某实例本次可用的 prefill **边际**单价。
//
// 取值顺序（顺序本身是契约）：
//
//	① 逐请求边际单价（`ObservePrefixHit` 采纳过、且未因后续样本失效而清掉）
//	② 聚合边际单价（`Config.Timing.AggregateUnitMS`，要求 AggregateSamples > 0；
//	   它由 M12 从配置注入，M7 **不自己采样**——请求路径的观测归 M11/M4）
//	③ 不可估计 ⇒ `ok=false`
//
// ⚠️ **M4 的 `EWMAPrefillMSPerToken`（= TTFT / 全量 prompt token）
// 不在候选里**：它的分母含命中 token，在几乎全命中的负载上系统性低估
// （实测方向：把 0.5187 ms/token 摊成 0.02 ms/token 量级）。
// 低估方向虽然"安全"，但它与逐请求单价混用会让 `prefix_saving_ms`
// 时而高估 44 倍、时而低估 25 倍，读数不可复核。
// 宁可 `unavailable`（收益闸不软化 ⇒ 打破照常生效），也不要一个错口径的数。
func (s *Scheduler) prefillUnitMSFor(instanceID string) (float64, string, bool) {
	var (
		r   prefixHitReading
		has bool
		agg TimingPolicy
	)
	s.mu.Lock()
	r, has = s.prefixHit[instanceID]
	agg = s.timing
	s.mu.Unlock()

	if has && r.marginalMS > 0 && !math.IsNaN(r.marginalMS) && !math.IsInf(r.marginalMS, 0) {
		return r.marginalMS, "per_request:" + r.source, true
	}
	if agg.AggregateSamples > 0 && agg.AggregateUnitMS > 0 &&
		!math.IsNaN(agg.AggregateUnitMS) && !math.IsInf(agg.AggregateUnitMS, 0) {
		return agg.AggregateUnitMS, "aggregate", true
	}
	return 0, "", false
}

// prefixBenefitOf 返回某实例本次的前缀收益读数。
//
// 它做三件事，缺一不可：
//
//	① 把"命中 token"折算成 **prefill 毫秒**（用实例自己的 prefill 速率）
//	② 取同一时刻的 **decode 压力毫秒**（既有 `decodePressureOf`，同口径）
//	③ 给出二者的**比值**——这就是"这笔亲和划不划算"的完整答案
//
// 任何一步算不出来都返回 Valid=false。**不允许用默认值补齐**：
// 拿一个猜出来的比值去削弱压力保护，与"把未知当成 0"是同一类错误。
func (s *Scheduler) prefixBenefitOf(
	v registry.InstanceView,
	stats registry.ClusterStats,
	now time.Time,
	advance bool,
) prefixBenefit {
	s.mu.Lock()
	st := s.prefixBenefit[v.ID]
	var (
		hitTokens int64
		total     int64
		samples   int64
	)
	if st != nil {
		hitTokens, total, samples = st.hitTokensDelta, st.hitTokensTotal, st.samples
	}
	s.mu.Unlock()

	out := prefixBenefit{HitTokens: hitTokens, HitTokensTotal: total, Samples: samples}
	if samples <= 0 {
		return out
	}

	// 单价（毫秒 / 输入 token）必须来自**可估计的边际样本**。
	//
	// 这里刻意**不再**读 `sig.EWMAPrefillMSPerToken`：它的分母是全量 prompt
	// token（含命中部分），在几乎全命中的负载上把单价摊薄一个数量级；
	// 而逐请求的 `prompt_ms / prompt_n` 在 `prompt_n = 1` 时又高估 44 倍
	// （实测 1889 × 30.048 = 56,761 ms vs 诚实 ≈ 590 ms）。两条都不可用，
	// 因此单价只从通过 `TimingPolicy` 判定的样本取；取不到就**拒绝读数**。
	//
	// 拒绝（`Valid=false`）的语义是"没有这个量"，不是"收益为 0"：
	// `prefixBenefitSoftensPressure` 在不 Valid 时返回 false ⇒ 压力判据的
	// 打破**照常生效**。这正是缺陷 A4 能被观测到的前提——若这里用塌缩
	// 单价，`ratio ≥ 1` 几乎恒成立，收益闸会把每一次打破都撤销。
	unit, _, unitOK := s.prefillUnitMSFor(v.ID)
	if !unitOK {
		return out
	}
	// 单次请求的前缀命中不可能超过前缀本身，超过说明计数器口径不一致
	// （例如把查询 token 当成了命中 token）⇒ 不产生读数，而不是照单全收。
	if hitTokens < 0 || hitTokens > DefaultPrefixSpilloverTokens*64 {
		return out
	}
	out.SavingMS = float64(hitTokens) * unit

	pressure, ok := s.decodePressureOf(v, stats)
	if !ok {
		return out
	}
	out.DecodePressureMS = pressure
	if pressure <= 0 {
		// 压力为 0（实例完全空闲）：比值没有意义，但**不是"不划算"**。
		// 压力判据本来就不会在压力为 0 时打破亲和，因此这里无需干预。
		out.Valid = false
		return out
	}
	out.Ratio = out.SavingMS / pressure
	out.Valid = true

	if advance {
		s.mu.Lock()
		if cur := s.prefixBenefit[v.ID]; cur != nil {
			cur.lastSavingMS = out.SavingMS
			cur.lastPressureMS = pressure
			cur.lastRatio = out.Ratio
			cur.ratioVal = true
		}
		s.mu.Unlock()
	}
	return out
}

// ---------------------------------------------------------------- 热点治理

// prefixShareSlot 发布一个前缀的衰减派发份额。
//
// 它回答的问题是："这个前缀的请求最近都去了哪几个实例，各占多少"。
//
// **为什么必须有它**：前缀亲和会形成自增强闭环——某实例因为持有前缀而
// 持续被选中，被选中又让它继续持有前缀。集群里只要有一个**热点前缀**
// （赛题压测里 50% 是重复请求，热点前缀高度集中），闭环就会把该前缀的
// 全部流量长期压在一个实例上，把它的 decode 压力推高。既有机制只看
// "这个实例整体忙不忙"（`AffinityGate`）与"它的 decode 压力相对集群多高"
// （`AffinityOverride`），两者都**看不出"同一个前缀的份额过度集中"**——
// 实例可能整体不忙、压力也不高，却已经把某个热点前缀吃成了独占。
type prefixShareSlot struct {
	mu       sync.Mutex
	snapshot atomic.Pointer[dispatchSnapshot]
}

// commitPrefixShare 记录一次**真实派发**（前缀 → 实例）。
//
// 只在派发成功时调用（与 `dispatches` 的记录点同处）：计入被拒绝的尝试
// 会让份额反映"尝试次数"而不是实际流量，门控据此做出的判断没有意义。
//
// 与 `dispatches` 一样用指数衰减：固定窗口在每个边界清零，清零后份额在
// 重新积累到足够样本之前不可用，形成周期性盲区。
func (s *Scheduler) commitPrefixShare(prefixKey, instanceID string) {
	if prefixKey == "" || instanceID == "" {
		return
	}
	value, ok := s.prefixShare.Load(prefixKey)
	if !ok {
		value, _ = s.prefixShare.LoadOrStore(prefixKey, &prefixShareSlot{})
	}
	slot := value.(*prefixShareSlot)
	slot.mu.Lock()
	defer slot.mu.Unlock()
	slot.snapshot.Store(slot.snapshot.Load().recorded(instanceID, prefixShareDecay))
}

// prefixShareOf 返回某实例在某前缀上的衰减派发份额与有效位。
//
// `clusterSize` 是本次决策的**候选实例数**，用于把"份额上限"表达成
// "公平份额的 (1 + margin) 倍"——与既有的 `dispatchShare` 门控同一公式、
// 同一配置键（`routing.cumulative_share_margin`），只是作用域从"全实例"
// 收窄到"单前缀"。两处共用同一个余量的理由：它们回答的是同一个问题
// "某一侧是不是长期拿走了大部分流量"，只是分母不同；给两处各配一个余量
// 只会多出一种配错的方式。
func (s *Scheduler) prefixShareOf(prefixKey, instanceID string, clusterSize int) (float64, bool) {
	if prefixKey == "" || instanceID == "" || clusterSize <= 0 {
		return 0, false
	}
	value, ok := s.prefixShare.Load(prefixKey)
	if !ok {
		return 0, false
	}
	st := value.(*prefixShareSlot).snapshot.Load()
	if st == nil || st.total < prefixShareMinSamples {
		return 0, false
	}
	return st.counts[instanceID] / st.total, true
}

// prefixHotShareFactor 返回热点前缀的**软归属**惩罚系数。
//
// 判据与落点：
//
//	cap    = (1 / clusterSize) × (1 + cumulative_share_margin)
//	share  = 该实例在该前缀上的衰减派发份额
//	factor = 1                          份额 ≤ cap（未被认出倾斜）
//	factor = clamp01(cap / share)       份额 > cap
//
// **为什么是"软归属"而不是"硬上限"**：硬上限（超过就完全不给亲和）会在
// 阈值处翻转，而翻转的代价是"前缀缓存白算一次"——比轻微倾斜更贵。
// 连续衰减的系数让超发越多惩罚越重，同时保留"它确实是持有者"这一事实。
//
// **为什么下界不是 0**：降到 0 等价于"这个实例没有这个前缀"，于是当它是
// 唯一候选时亲和收益完全丢掉。`cap/share > 0` 恒成立，系数天然有正下界，
// 无需额外夹取。
//
// 未启用（`Enabled=false`）时**精确返回 1.0** 且不读任何份额状态，
// 因此 `AffinityNorm` 与引入本项之前逐位一致。
func (s *Scheduler) prefixHotShareFactor(
	prefixKey, instanceID string,
	clusterSize int,
	margin float64,
) (factor, share float64, valid bool) {
	if prefixKey == "" || instanceID == "" || clusterSize <= 0 {
		return 1, 0, false
	}
	share, ok := s.prefixShareOf(prefixKey, instanceID, clusterSize)
	if !ok {
		return 1, share, false
	}
	f, _, ok := hotShareFactorFor(share, clusterSize, margin)
	return f, share, ok
}

// prefixBenefitSoftensPressure 判断"前缀节省是否足以抵偿 decode 压力"。
//
// 返回 true 的含义是：**压力判据不应据此打破亲和**——这笔命中换回的
// prefill 时间不少于它压进去的 decode 积压。此时压力判据的结论
// （`break` / `reduce`）被**软化到 keep（系数 1.0）**。
//
// 为什么"不足时不软化"而不是"按比例软化"：按比例软化会让
// `mode=break` 与 `factor=0` 这条既有的不变式失效（诊断面上"打破了"
// 却还留着亲和），而那条不变式是既有单测与 M2 标签口径共同依赖的。
// 因此本层只做一个**二值闸门**：要么今天的行为原样生效，要么整笔保留。
// 归因由 `prefix_benefit_softened` 这个纯新增布尔字段承担。
//
// 算不出比值（Valid=false）时不软化：拿一个猜出来的收益去削弱压力保护，
// 与"把未知当成 0"是同一类错误。
func prefixBenefitSoftensPressure(b prefixBenefit) bool {
	if !b.Valid {
		return false
	}
	return b.Ratio >= prefixSavingBreakEven
}

// noteBenefitSoftened 记一次"收益闸"生效（压力判据被前缀收益撤销）。
//
// 只有在前缀联合层启用时才会被调用（调用点在 `scoreWith` 的开关分支内），
// 因此关闭时不会创建任何状态。
func (s *Scheduler) noteBenefitSoftened(instanceID string) {
	if s == nil || instanceID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.prefixBenefit == nil {
		s.prefixBenefit = make(map[string]*prefixBenefitState, 4)
	}
	st, ok := s.prefixBenefit[instanceID]
	if !ok {
		st = &prefixBenefitState{}
		s.prefixBenefit[instanceID] = st
	}
	st.softenedTotal++
}

// ---------------------------------------------------------------- 诊断

// PrefixControlView 是一个实例的前缀收益与热点份额的只读视图。
//
// **它必须能回答三个问题**（只看一个数字都答不了）：
//
//	① 这个实例**实际**命中了多少前缀 token？          → HitTokens*
//	② 这些命中换回了多少 prefill 时间，相对它当前的
//	   decode 压力划不划算？                          → SavingMS / DecodePressureMS / Ratio
//	③ 有没有哪个热点前缀把它吃成了独占？              → MaxShare / MaxSharePrefixes
type PrefixControlView struct {
	// HitTokens 是最近区间实际命中的前缀 token 数。
	HitTokens int64
	// HitTokensTotal 是累计实际命中的前缀 token 数。
	HitTokensTotal int64
	// SavingMS 是命中折算出的 prefill 节省（毫秒）。
	SavingMS float64
	// DecodePressureMS 是同口径的 decode 压力（毫秒）。
	DecodePressureMS float64
	// SavingPressureRatio 是二者之比。
	SavingPressureRatio float64
	// RatioValid 为 false 表示比值算不出来。
	RatioValid bool
	// Samples 是有效读数次数。
	Samples int64
	// TrackedPrefixes 是当前被跟踪份额的前缀总数。
	TrackedPrefixes int
	// MaxShare 是该实例在所有被跟踪前缀上的最大份额（0 表示没有可用份额）。
	MaxShare float64
	// MaxSharePrefix 是取得该最大份额的前缀**哈希前缀**（截断，脱敏）。
	//
	// 只放哈希的前 8 位：完整前缀哈希属于"动态内容"，进标签会破坏基数约束
	// （B15 §7），而诊断面只需要"是不是同一个前缀"这一可比较性。
	MaxSharePrefix string
	// HotShareFactor 是该实例在**最不利于它**的那个前缀上生效的软归属系数
	// （1 表示没有超发；越小表示超发越严重）。
	//
	// 取最小值而不是取平均：诊断要回答的是"它有没有被份额上限削到"，
	// 而削到的那一次就是那个最小值——平均值会把一次严重的超发稀释掉。
	HotShareFactor float64
	// HotSharePrefix 是产生上述最小系数的前缀短哈希。
	HotSharePrefix string
	// BenefitSoftenedTotal 是"收益闸"累计生效次数。
	BenefitSoftenedTotal int64
}

// PrefixControlSnapshot 返回各实例的前缀收益 / 热点份额视图。
//
// 与 `ControlSnapshot` 同一用途：把"联合决策到底看到了什么"读出来。
// 没有它，"亲和收益被谁吃掉了"只能在日志里逐条翻。
func (s *Scheduler) PrefixControlSnapshot() map[string]PrefixControlView {
	s.mu.Lock()
	out := make(map[string]PrefixControlView, len(s.prefixBenefit))
	for id, st := range s.prefixBenefit {
		if st == nil {
			continue
		}
		out[id] = PrefixControlView{
			HitTokens:            st.hitTokensDelta,
			HitTokensTotal:       st.hitTokensTotal,
			SavingMS:             st.lastSavingMS,
			DecodePressureMS:     st.lastPressureMS,
			SavingPressureRatio:  st.lastRatio,
			RatioValid:           st.ratioVal,
			Samples:              st.samples,
			BenefitSoftenedTotal: st.softenedTotal,
			HotShareFactor:       1,
		}
	}
	s.mu.Unlock()
	shares := make(map[string]*dispatchSnapshot)
	s.prefixShare.Range(func(key, value any) bool {
		shares[key.(string)] = value.(*prefixShareSlot).snapshot.Load()
		return true
	})
	// 份额上限的分母需要"候选实例数"。诊断面没有一次具体决策，因此用
	// **当前被跟踪的实例数**（即曾出现在份额统计里的实例数）作分母——
	// 它与决策时的候选数在稳定期一致，在扩缩容瞬间可能差一两个实例；
	// 这一点在接口文档里写明，避免把诊断值当成决策值。
	clusterSize := 0
	for _, sh := range shares {
		if sh == nil || sh.total <= 0 {
			continue
		}
		if n := len(sh.counts); n > clusterSize {
			clusterSize = n
		}
	}
	for prefixKey, sh := range shares {
		if sh == nil || sh.total <= 0 {
			continue
		}
		for id, c := range sh.counts {
			v := out[id]
			share := c / sh.total
			if share > v.MaxShare {
				v.MaxShare = share
				v.MaxSharePrefix = shortPrefixKey(prefixKey)
			}
			if f, _, ok := hotShareFactorFor(share, clusterSize, s.cfg.CumulativeShareMargin); ok && f < v.HotShareFactor {
				v.HotShareFactor = f
				v.HotSharePrefix = shortPrefixKey(prefixKey)
			}
			out[id] = v
		}
	}
	tracked := len(shares)
	for id, v := range out {
		v.TrackedPrefixes = tracked
		if v.HotShareFactor <= 0 {
			v.HotShareFactor = 1
		}
		out[id] = v
	}
	return out
}

// hotShareFactorFor 是 `prefixHotShareFactor` 的纯函数内核（不含状态读取）。
//
// 单独抽出来有两个理由：
//
//	① 诊断快照与打分路径**必须用同一个公式**，否则页面上的系数与真正
//	   生效的系数不是同一个数；
//	② 纯函数可被直接单测（簇大小 / 余量 / 份额三个输入的边界）。
func hotShareFactorFor(share float64, clusterSize int, margin float64) (factor, cap float64, valid bool) {
	if clusterSize <= 0 {
		return 1, 0, false
	}
	fair := 1.0 / float64(clusterSize)
	cap = fair * (1 + margin)
	if cap <= 0 || cap >= 1 || math.IsNaN(cap) {
		return 1, cap, false
	}
	if share <= cap {
		return 1, cap, true
	}
	return clamp01(cap / share), cap, true
}

// shortPrefixKey 返回前缀哈希的脱敏短形式（前 8 位；不足则原样）。
func shortPrefixKey(key string) string {
	const n = 8
	if len(key) <= n {
		return key
	}
	return key[:n]
}

// PrefixControlDescription 返回一句话描述联合决策的生效形态，供启动日志确认。
func (s *Scheduler) PrefixControlDescription() string {
	margin := s.cfg.CumulativeShareMargin
	return fmt.Sprintf(
		"prefix-joint(on, share_decay=%.3f, share_min_samples=%.0f, share_margin=%.2f, break_even=%.2f)",
		prefixShareDecay, prefixShareMinSamples, margin, prefixSavingBreakEven)
}

// ResetPrefixControlForTest 清空前缀收益 / 份额状态（仅供对照实验与测试）。
func (s *Scheduler) ResetPrefixControlForTest() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.prefixBenefit = nil
	s.prefixShare.Clear()
	s.mu.Unlock()
}
