// --- 模块边界声明 ---
// 模块: M8 多级缓存 (internal/cache/)
// 职责: L3 第一阶段——纯本地候选规划（廉价键 + 关键词 + 槽位 + metadata 过滤）。
// 允许修改: 本文件、internal/cache/ 下的文件。
// 禁止修改: 本文件**不得发起任何网络调用**；不得放宽既有槽位硬门口径；
//           不得用第一阶段的结果直接回放答案（第一阶段只产出候选 id）。
// 接口文档: docs/interfaces/cache.md（新增对外行为必须同步「对外接口」「变更记录」）
// ---

package cache

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
)

// Stage1Options 是 L3 第一阶段（本地候选规划）的参数。
//
// 为什么第一阶段必须存在：L3 现行的判定顺序是「先付三次网络往返（embedding、
// 向量检索、重排），再用槽位硬门做判定」。而槽位硬门——这套系统里唯一被实测
// 证明有效的安全机制（见 semantic.go 的 Typed key slots 段）——根本不需要网络。
// 于是「注定被拒」的候选也要先花掉 embedding 与重排的钱（上级实测约 27ms）。
// 把顺序反过来：本地先做「有没有兼容候选」的判断，只有真的可能有候选时才联网。
type Stage1Options struct {
	// Enabled=false 是**单阶段消融基线**：第一阶段不否决任何请求，行为与改造前
	// 的单阶段实现完全一致。A/B 验收必须靠它来证明「两阶段没有偷走召回」。
	//
	// **指针语义**（与 M0 的 cache.l1_admission.enabled 同一约定，见
	// docs/interfaces/config.md）：nil = 尚未表态，采用 M8 的默认策略（开启）；
	// 显式 &false = 关闭。用普通 bool 的话，「没配」与「显式关闭」无法区分，
	// 而这两者的正确行为恰好相反。
	Enabled *bool
	// IndexRefresh 是本地索引的新鲜度窗口。超过它未刷新即不再允许「确定无候选」
	// 的判定，改为升级到第二阶段（保守方向）。它同时是**多副本写入可见性**的上界。
	IndexRefresh time.Duration
	// IndexMaxEntries 是本地索引的条目上限。
	IndexMaxEntries int
	// PostingFanout 是关键词候选集的上限：超过它说明索引粒度不足，本地剪枝只会
	// 变成另一份「近似检索」，不如交回第二阶段。
	PostingFanout int
	// LocalBudget 是第一阶段的本地计算预算。它是「本地阶段不许变成新瓶颈」的硬上界：
	// 超预算即升级到第二阶段，绝不因为省网络而把 CPU 花在请求路径上。
	LocalBudget time.Duration
	// RepeatMissTTL 是「同一围栏 + 同一问题刚判过不命中」的负缓存时长。
	// **默认 0（关闭）**：它天然是漏召回的来源（期间新写入的条目本可命中），
	// 只有在 A/B 逐条蕴含验收通过后才允许打开。
	RepeatMissTTL time.Duration
	// RepeatMissCapacity 是负缓存容量。
	RepeatMissCapacity int
}

// DefaultStage1Options 给出第一阶段的默认值。
//
// 铁律 6：可调参数只能从 config.Config 读；本函数只提供**缺省语义**，
// 生产环境应由 M0 的 cache.l3.stage1.* 覆盖（见 docs/interfaces/cache.md）。
func DefaultStage1Options() Stage1Options {
	enabled := true
	return Stage1Options{
		Enabled:            &enabled,
		IndexRefresh:       30 * time.Second,
		IndexMaxEntries:    10000,
		PostingFanout:      64,
		LocalBudget:        2 * time.Millisecond,
		RepeatMissTTL:      0,
		RepeatMissCapacity: 4096,
	}
}

// stage1Enabled 解析指针语义：nil（没表态）取默认值——开启。
func (o Stage1Options) stage1Enabled() bool {
	if o.Enabled == nil {
		return true
	}
	return *o.Enabled
}

// stage1Verdict 是第一阶段的三种结论。
//
// escalate 的存在是这套设计能保住召回的原因：本地**判不了**的时候（索引冷、
// 候选太宽、本地超预算）必须退回单阶段行为，而不是猜一个「不命中」。
type stage1Verdict int

const (
	// stage1Escalate 表示本地判不了，交回第二阶段按原逻辑处理。
	stage1Escalate stage1Verdict = iota
	// stage1DefiniteMiss 表示本地可以证明「第二阶段也一条都不会回放」。
	stage1DefiniteMiss
	// stage1Candidates 表示本地已筛出候选集，第二阶段只需在这个集合内判定。
	stage1Candidates
)

// stage1Plan 不含答案或向量；唯一候选可携带供第二阶段重排的文本元数据。
type stage1Plan struct {
	Verdict stage1Verdict
	// Reason 是 definite_miss 的终结原因（对应 SemanticStats.Rejections 的键）。
	Reason string
	// ReasonCode 是同一个原因的数组下标，供 semanticRejections 计数。
	ReasonCode int
	// CandidateIDs 是第二阶段的候选收窄集合（可为空 = 不限制）。
	CandidateIDs   []string
	RerankDocument *semanticEntry
	// Elapsed 是第一阶段的本地耗时，用于分阶段延迟统计。
	Elapsed time.Duration
}

type indexedEntry struct {
	id              string
	fence           string
	slots           map[string]string
	keys            map[string]struct{}
	question        string
	evidence        string
	taskContextFree bool
	sourceDigest    [32]byte
}

type stage1FirstSlotGroup struct {
	fence, negation string
}

type stage1FirstSlotCounts struct {
	total, present int
}

// semanticIndex 是 L3 第一阶段的本地索引：**只保存键、关键词、槽位与 metadata**，
// 不保存向量、不保存答案。它必然是有界的：entries 与各倒排表都由 IndexMaxEntries
// 与条目的关键词数量上界约束。
type semanticIndex struct {
	mu                  sync.RWMutex
	opts                Stage1Options
	ready               bool
	refreshedAt         time.Time
	entries             map[string]indexedEntry
	byFence             map[string]map[string]struct{}
	byKey               map[string]map[string]struct{}
	bySlot              map[string]map[string]struct{}
	firstSlots          map[stage1FirstSlotGroup]stage1FirstSlotCounts
	order               []string
	generation          uint64
	guardedIntegerProof bool
}

func newSemanticIndex(opts Stage1Options, guardedInteger ...bool) *semanticIndex {
	return &semanticIndex{
		guardedIntegerProof: len(guardedInteger) != 0 && guardedInteger[0],
		opts:                opts,
		entries:             make(map[string]indexedEntry),
		byFence:             make(map[string]map[string]struct{}),
		byKey:               make(map[string]map[string]struct{}),
		bySlot:              make(map[string]map[string]struct{}),
		firstSlots:          make(map[stage1FirstSlotGroup]stage1FirstSlotCounts),
	}
}

// semanticFenceKey 把 7 个围栏维度拼成一个稳定的分桶键。
//
// 维度与顺序必须与 sameSemanticFence（semantic.go）以及 Qdrant 服务端 filter
// （8 个 must 条件里的 7 个 scope 字段）**逐字对应**；这里少一个维度就等于让
// 第一阶段跨围栏找候选，是错答级缺陷。
func semanticFenceKey(e semanticEntry) string {
	return strings.Join([]string{
		e.TenantScope, e.ModelScope, e.RevisionScope, e.KnowledgeScope,
		e.ConstraintScope, e.ExtraScope, e.PromptScope,
	}, "\x00")
}

// stage1IndexKeys 生成第一阶段的「关键词」。
//
// 为什么不直接用 tokenSet（semantic.go 里既有的词法相似度实现）：tokenSet 只在
// 空白与标点处切分，中文整句会塌缩成极少数几个词元，两个真改写之间经常零重叠
// ——那样「零重叠 ⇒ 无候选」这条否决会把召回打穿。这里对 CJK 用**二元字符组**：
// 只要两句共享任意一个两字片段就算有共同关键词，「零重叠」才真正意味着
// 「没有任何共同字面片段」。ASCII 词元沿用 tokenSet 的口径（长度 ≥2）。
func stage1IndexKeys(text string) map[string]struct{} {
	out := make(map[string]struct{})
	var ascii strings.Builder
	flushASCII := func() {
		if ascii.Len() >= 2 {
			out["w:"+ascii.String()] = struct{}{}
		}
		ascii.Reset()
	}
	var prev rune
	havePrev := false
	for _, r := range strings.ToLower(text) {
		switch {
		case unicode.Is(unicode.Han, r):
			flushASCII()
			if havePrev {
				out["c:"+string([]rune{prev, r})] = struct{}{}
			}
			prev, havePrev = r, true
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			havePrev = false
			ascii.WriteRune(r)
		default:
			flushASCII()
			havePrev = false
		}
	}
	flushASCII()
	return out
}

// stage1RestrictKinds 列出「查询侧一旦有值，存活候选就必须逐字同值」的槽位类型。
//
// 判据直接来自 semanticSlotRules（semantic.go）：oneSided（任一侧缺失即冲突）与
// oneSidedQuery（查询侧有值而条目侧缺失即冲突）。两者都蕴含「存活者必须有该值」，
// 因此按值取交集**不会**丢掉任何本可回放的条目（见 L3-DESIGN.md §2.3 的证明）。
//
// 语境修饰（magnitude / rate）刻意不入列：两侧缺失并不冲突，按值取交集会把
// 真改写全部打掉——这正是文档里记过的那条代价。
var stage1RestrictKinds = func() map[string]bool {
	out := map[string]bool{string(slotNegation): true}
	for _, rule := range semanticSlotRules {
		if rule.oneSided || rule.oneSidedQuery {
			out[string(rule.kind)] = true
		}
	}
	return out
}()

func stage1SlotFingerprint(kind, value string) string { return kind + "=" + value }

// stage1RestrictKindOrder 是取交集时的**固定顺序**。
//
// 顺序必须确定，否则「哪一个槽位先把候选集打成空」会随 map 迭代顺序变化，于是
// 同一份语料每次跑出来的 rejections 归因都不一样——归因不可复现就等于没有归因。
// negation 排第一，与 semanticSlotMismatch 的优先级一致（极性相反时报「取值不同」
// 会把排查方向带偏）。
var stage1RestrictKindOrder = func() []string {
	out := []string{string(slotNegation)}
	seen := map[string]bool{string(slotNegation): true}
	for _, rule := range semanticSlotRules {
		kind := string(rule.kind)
		if !stage1RestrictKinds[kind] || seen[kind] {
			continue
		}
		seen[kind] = true
		out = append(out, kind)
	}
	return out
}()

func stage1AddTo(index map[string]map[string]struct{}, key, id string) {
	set, ok := index[key]
	if !ok {
		set = make(map[string]struct{}, 1)
		index[key] = set
	}
	set[id] = struct{}{}
}

func stage1RemoveFrom(index map[string]map[string]struct{}, key, id string) {
	set, ok := index[key]
	if !ok {
		return
	}
	delete(set, id)
	if len(set) == 0 {
		delete(index, key)
	}
}

// add 把一个已写入向量库的条目登记进本地索引。它由 profile() 在 Put 成功后调用，
// 因此**本进程写进去的条目一定在索引里**；跨副本/历史条目由 load 负责补齐。
func (x *semanticIndex) add(e semanticEntry) {
	if x == nil || e.ID == "" {
		return
	}
	e.guardedIntegerProof = x.guardedIntegerProof
	entry := semanticIndexedEntry(e)
	x.mu.Lock()
	defer x.mu.Unlock()
	x.addIndexedLocked(entry)
}

func semanticIndexSourceDigest(e semanticEntry) [32]byte {
	session := sha256.Sum256([]byte(e.Session))
	if e.Session == "" && e.indexSessionDigest != ([32]byte{}) {
		session = e.indexSessionDigest
	}
	// Frame every derivation input. Metadata readers hash the original session
	// here before dropping its private text from the index input.
	value, _ := json.Marshal(struct {
		Fences             [7]string
		Question, Evidence string
		Session            [32]byte
		ContextFree        bool
		Slots              map[string]string
	}{[7]string{e.TenantScope, e.ModelScope, e.RevisionScope, e.KnowledgeScope,
		e.ConstraintScope, e.ExtraScope, e.PromptScope}, e.Question, e.Evidence, session,
		e.taskContextFree, e.Slots})
	return sha256.Sum256(value)
}

func semanticIndexedEntry(e semanticEntry) indexedEntry {
	return indexedEntry{
		id:              e.ID,
		fence:           semanticFenceKey(e),
		slots:           cloneStringMap(semanticEntryQuestionFactSlots(e)),
		keys:            stage1IndexKeys(e.Question + "\n" + e.Evidence),
		question:        e.Question,
		evidence:        e.Evidence,
		taskContextFree: e.taskContextFree && e.Session == "" && e.Evidence == "",
		sourceDigest:    semanticIndexSourceDigest(e),
	}
}

func (x *semanticIndex) addIndexedLocked(entry indexedEntry) {
	x.removeLocked(entry.id)
	limit := x.opts.IndexMaxEntries
	if limit > 0 && len(x.entries) >= limit && len(x.order) > 0 {
		oldest := x.order[0]
		x.order = x.order[1:]
		x.removeLocked(oldest)
		// The vector store still contains the evicted entry. This index can no
		// longer prove that no compatible candidate exists.
		x.ready = false
	}
	x.entries[entry.id] = entry
	x.updateFirstSlotCounts(entry, 1)
	x.order = append(x.order, entry.id)
	stage1AddTo(x.byFence, entry.fence, entry.id)
	for k := range entry.keys {
		stage1AddTo(x.byKey, k, entry.id)
	}
	for kind, value := range entry.slots {
		if stage1RestrictKinds[kind] {
			stage1AddTo(x.bySlot, stage1SlotFingerprint(kind, value), entry.id)
		}
	}
	// A local write neither completes a cold/truncated snapshot nor refreshes
	// the age of observations made by other replicas.
}

func (x *semanticIndex) forget(ids []string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	removed := make(map[string]bool, len(ids))
	for _, id := range ids {
		x.removeLocked(id)
		removed[id] = true
	}
	order := x.order[:0]
	for _, id := range x.order {
		if !removed[id] {
			order = append(order, id)
		}
	}
	x.order = order
	x.generation++
}

func (x *semanticIndex) removeLocked(id string) {
	entry, ok := x.entries[id]
	if !ok {
		return
	}
	delete(x.entries, id)
	x.updateFirstSlotCounts(entry, -1)
	for i, v := range x.order {
		if v == id {
			x.order = append(x.order[:i], x.order[i+1:]...)
			break
		}
	}
	stage1RemoveFrom(x.byFence, entry.fence, id)
	for k := range entry.keys {
		stage1RemoveFrom(x.byKey, k, id)
	}
	for kind, value := range entry.slots {
		if stage1RestrictKinds[kind] {
			stage1RemoveFrom(x.bySlot, stage1SlotFingerprint(kind, value), id)
		}
	}
}

// These counts cover only the first slot rule, before any other slot can
// determine semanticSlotMismatch. Later intersections keep the original scan.
func (x *semanticIndex) updateFirstSlotCounts(entry indexedEntry, delta int) {
	if len(semanticSlotRules) == 0 {
		return
	}
	group := stage1FirstSlotGroup{entry.fence, entry.slots[string(slotNegation)]}
	counts := x.firstSlots[group]
	counts.total += delta
	if _, present := entry.slots[string(semanticSlotRules[0].kind)]; present {
		counts.present += delta
	}
	if counts.total == 0 {
		delete(x.firstSlots, group)
	} else {
		x.firstSlots[group] = counts
	}
}

// load 用一份完整快照替换索引内容。它由启动期与周期刷新调用（见 semanticStore
// 的可选 Load 能力）。失败时**不**改变 ready：宁可让第一阶段持续升级到第二阶段，
// 也不能用一份不完整的索引去判「确定无候选」。
func (x *semanticIndex) load(entries []semanticEntry) {
	x.loadContext(context.Background(), entries, nil)
}

func semanticIndexBuildStopped(ctx context.Context, stop <-chan struct{}) bool {
	if ctx.Err() != nil {
		return true
	}
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

func (x *semanticIndex) loadContext(ctx context.Context, entries []semanticEntry, stop <-chan struct{}) bool {
	return x.loadContextGeneration(ctx, entries, stop, x.epoch())
}

func (x *semanticIndex) epoch() uint64 {
	if x == nil {
		return 0
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	return x.generation
}

// The token may precede metadata I/O; an old RPC must not acquire a new Reset
// generation merely because its CPU build has not started yet.
func (x *semanticIndex) loadContextGeneration(ctx context.Context, entries []semanticEntry, stop <-chan struct{}, generation uint64) bool {
	if x == nil {
		return false
	}
	// Build off the request path's lock, then publish one complete snapshot.
	// Queries retain the old snapshot until every new posting is available.
	x.mu.RLock()
	if x.generation != generation {
		x.mu.RUnlock()
		return false
	}
	previous := make(map[string]indexedEntry, len(x.entries))
	for id, entry := range x.entries {
		if semanticIndexBuildStopped(ctx, stop) {
			x.mu.RUnlock()
			return false
		}
		previous[id] = entry // published entry maps are immutable
	}
	x.mu.RUnlock()
	next := newSemanticIndex(x.opts, x.guardedIntegerProof)
	for _, e := range entries {
		e.guardedIntegerProof = x.guardedIntegerProof
		if semanticIndexBuildStopped(ctx, stop) {
			return false
		}
		entry, unchanged := previous[e.ID]
		if !unchanged || entry.sourceDigest != semanticIndexSourceDigest(e) {
			entry = semanticIndexedEntry(e)
		}
		if entry.id != "" {
			next.addIndexedLocked(entry)
		}
	}
	// A full page can be a truncated store snapshot. Without proof that all
	// entries were loaded, escalation is the only safe plan.
	next.ready = x.opts.IndexMaxEntries <= 0 || len(entries) < x.opts.IndexMaxEntries
	next.refreshedAt = time.Now()
	x.mu.Lock()
	defer x.mu.Unlock()
	if semanticIndexBuildStopped(ctx, stop) || x.generation != generation {
		return false
	}
	x.entries, x.byFence, x.byKey, x.bySlot = next.entries, next.byFence, next.byKey, next.bySlot
	x.firstSlots = next.firstSlots
	x.order, x.ready, x.refreshedAt = next.order, next.ready, next.refreshedAt
	return true
}

func (x *semanticIndex) reset() {
	if x == nil {
		return
	}
	x.mu.Lock()
	x.generation++
	x.entries = make(map[string]indexedEntry)
	x.byFence = make(map[string]map[string]struct{})
	x.byKey = make(map[string]map[string]struct{})
	x.bySlot = make(map[string]map[string]struct{})
	x.firstSlots = make(map[stage1FirstSlotGroup]stage1FirstSlotCounts)
	x.order = nil
	x.ready = false
	x.refreshedAt = time.Time{}
	x.mu.Unlock()
}

type semanticIndexStats struct {
	Ready   bool  `json:"ready"`
	Entries int   `json:"entries"`
	Keys    int   `json:"keys"`
	AgeMS   int64 `json:"age_ms"`
}

func (x *semanticIndex) stats() semanticIndexStats {
	if x == nil {
		return semanticIndexStats{}
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	out := semanticIndexStats{Ready: x.ready, Entries: len(x.entries), Keys: len(x.byKey)}
	if !x.refreshedAt.IsZero() {
		out.AgeMS = time.Since(x.refreshedAt).Milliseconds()
	}
	return out
}

// plan 是第一阶段的决策本体。**本条路径上不允许出现任何网络调用。**
//
// 判定顺序（每一步的理由都在 L3-DESIGN.md §2.3）：
//  1. 索引就绪且新鲜？否则升级（index_cold）。
//  2. 围栏桶为空？⇒ 确定无候选（no_fence_entries）。
//  3. 关键词并集 ∩ 围栏桶为空？⇒ 确定无候选（no_key_overlap）。
//  4. 并集过宽？⇒ 升级（too_broad）。
//  5. 用**既有**的 semanticSlotMismatch 对候选集做硬门；全被丢掉 ⇒ 确定无候选。
func (x *semanticIndex) plan(q semanticEntry) stage1Plan {
	start := time.Now()
	if x == nil || !x.opts.stage1Enabled() {
		return stage1Plan{Verdict: stage1Escalate, Reason: "stage1_disabled"}
	}
	if q.guardedIntegerProof != x.guardedIntegerProof {
		q.guardedIntegerProof = x.guardedIntegerProof
		q.Slots = semanticEntryQuestionFactSlots(q)
	}
	x.mu.RLock()
	defer x.mu.RUnlock()
	if !x.ready || time.Since(x.refreshedAt) > x.opts.IndexRefresh {
		return stage1Plan{Verdict: stage1Escalate, Reason: "index_cold", Elapsed: time.Since(start)}
	}

	bucket := x.byFence[semanticFenceKey(q)]
	if len(bucket) == 0 {
		return stage1Plan{Verdict: stage1DefiniteMiss, Reason: "no_fence_entries", ReasonCode: semanticReasonNoFenceEntries, Elapsed: time.Since(start)}
	}

	// 槽位交集（需求 4 的零网络硬拒绝）。
	//
	// 查询侧一旦出现某个 oneSided / oneSidedQuery 槽位的取值 V，存活条目就**必须**
	// 也断言 V（证明见 semanticSlotMismatch 的三种口径）。因此「没有任何条目断言 V」
	// 就等于「所有条目都会被硬门拒掉」——这是一个可以在本地、在毫秒内、
	// 不碰网络地得到证明的结论。数字、日期、金额、单位、版本、实体、否定与
	// 缓存层级这几类硬拒绝全部走这条路径。
	restricted, exhausted := x.quantityRestriction(q, bucket, start)
	if exhausted {
		return stage1Plan{Verdict: stage1Escalate, Reason: "local_budget", Elapsed: time.Since(start)}
	}
	if len(restricted) == 0 {
		restricted = bucket
	}
	for _, kind := range stage1RestrictKindOrder {
		value, ok := q.Slots[kind]
		if !ok {
			continue
		}
		ids := x.bySlot[stage1SlotFingerprint(kind, value)]
		if len(ids) == 0 {
			code := x.emptySlotReason(restricted, q, kind, start)
			return stage1Plan{Verdict: stage1DefiniteMiss, Reason: semanticReasonNames[code], ReasonCode: code, Elapsed: time.Since(start)}
		}
		// The maintained polarity count proves the entire fence already matches.
		// Keep the read-only fence bucket instead of copying it on every lookup.
		if kind == string(slotNegation) && (value == "false" || value == "true") &&
			x.firstSlots[stage1FirstSlotGroup{semanticFenceKey(q), value}].total == len(bucket) {
			if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
				return stage1Plan{Verdict: stage1Escalate, Reason: "local_budget", Elapsed: time.Since(start)}
			}
			continue
		}
		small, large := ids, restricted
		if len(small) > len(large) {
			small, large = large, small
		}
		next := make(map[string]struct{}, len(small))
		for id := range small {
			if _, ok := large[id]; ok {
				next[id] = struct{}{}
			}
		}
		if len(next) == 0 {
			code := x.emptySlotReason(restricted, q, kind, start)
			return stage1Plan{Verdict: stage1DefiniteMiss, Reason: semanticReasonNames[code], ReasonCode: code, Elapsed: time.Since(start)}
		}
		restricted = next
		if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
			return stage1Plan{Verdict: stage1Escalate, Reason: "local_budget", Elapsed: time.Since(start)}
		}
	}

	hits := make(map[string]struct{})
	for key := range stage1IndexKeys(q.Question + "\n" + q.Evidence) {
		ids := x.byKey[key]
		if len(ids) == 0 {
			continue
		}
		small, large := ids, restricted
		if len(small) > len(large) {
			small, large = large, small
		}
		for id := range small {
			if _, ok := large[id]; ok {
				hits[id] = struct{}{}
			}
		}
		if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
			return stage1Plan{Verdict: stage1Escalate, Reason: "local_budget", Elapsed: time.Since(start)}
		}
	}
	if len(hits) == 0 {
		return stage1Plan{Verdict: stage1DefiniteMiss, Reason: "no_key_overlap", ReasonCode: semanticReasonNoKeyOverlap, Elapsed: time.Since(start)}
	}
	if x.opts.PostingFanout > 0 && len(hits) > x.opts.PostingFanout {
		return stage1Plan{Verdict: stage1Escalate, Reason: "too_broad", Elapsed: time.Since(start)}
	}

	keep := make([]string, 0, len(hits))
	var tally [semanticReasonCount]int
	for id := range hits {
		entry, ok := x.entries[id]
		if !ok {
			continue
		}
		switch semanticSlotMismatch(q.Slots, entry.slots) {
		case semanticSlotValueConflict:
			tally[semanticReasonSlotConflict]++
		case semanticSlotMissing:
			tally[semanticReasonMissingSlot]++
		case semanticSlotNegationConflict:
			tally[semanticReasonNegationConflict]++
		default:
			keep = append(keep, id)
		}
	}
	if len(keep) == 0 {
		code := dominantRejectReason(tally)
		return stage1Plan{Verdict: stage1DefiniteMiss, Reason: semanticReasonNames[code], ReasonCode: code, Elapsed: time.Since(start)}
	}
	// 候选顺序必须确定：map 迭代顺序随机，会污染可复现的对比实验。
	sort.Strings(keep)
	plan := stage1Plan{Verdict: stage1Candidates, CandidateIDs: keep}
	if len(keep) == 1 {
		entry := x.entries[keep[0]]
		plan.RerankDocument = &semanticEntry{ID: entry.id, Question: entry.question, Evidence: entry.evidence, taskContextFree: entry.taskContextFree, guardedIntegerProof: x.guardedIntegerProof, TenantScope: q.TenantScope, ModelScope: q.ModelScope, RevisionScope: q.RevisionScope, KnowledgeScope: q.KnowledgeScope, ConstraintScope: q.ConstraintScope, ExtraScope: q.ExtraScope, PromptScope: q.PromptScope}
	}
	if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
		return stage1Plan{Verdict: stage1Escalate, Reason: "local_budget", Elapsed: time.Since(start)}
	}
	plan.Elapsed = time.Since(start)
	return plan
}

// A selective quantity posting avoids copying a broad polarity/slot prefix.
// Use it only after proving the complete hard intersection is nonempty: then
// every original prefix is nonempty and the fixed-order rejection attribution
// is unchanged. Empty/absent/nonselective seeds retain the original path.
// The caller holds RLock and still applies every original gate afterwards.
func (x *semanticIndex) quantityRestriction(q semanticEntry, bucket map[string]struct{}, start time.Time) (map[string]struct{}, bool) {
	value, ok := q.Slots[string(slotQuantity)]
	if !ok {
		return nil, false
	}
	quantity := x.bySlot[stage1SlotFingerprint(string(slotQuantity), value)]
	if len(quantity) == 0 || len(quantity) >= len(bucket) {
		return nil, false
	}
	postings := make([]map[string]struct{}, 0, len(stage1RestrictKindOrder))
	for _, kind := range stage1RestrictKindOrder {
		if value, ok := q.Slots[kind]; ok {
			ids := x.bySlot[stage1SlotFingerprint(kind, value)]
			if len(ids) == 0 {
				return nil, false
			}
			postings = append(postings, ids)
		}
	}
	var restricted map[string]struct{}
	for id := range quantity {
		_, matches := bucket[id]
		for _, ids := range postings {
			if !matches {
				break
			}
			_, matches = ids[id]
		}
		if matches {
			if restricted == nil {
				restricted = make(map[string]struct{}, len(quantity))
			}
			restricted[id] = struct{}{}
		}
		if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
			return nil, true
		}
	}
	return restricted, false
}

func (x *semanticIndex) emptySlotReason(set map[string]struct{}, q semanticEntry, kind string, start time.Time) int {
	negation := q.Slots[string(slotNegation)]
	if len(semanticSlotRules) > 0 && kind == string(semanticSlotRules[0].kind) && semanticSlotRules[0].oneSided && negation != "" {
		// This intersection is already proven empty. Negation is the sole
		// preceding restriction, so every surviving entry either lacks this
		// first slot or asserts a different value. Count both causes exactly.
		counts := x.firstSlots[stage1FirstSlotGroup{semanticFenceKey(q), negation}]
		if counts.total == len(set) && counts.total > 0 {
			var tally [semanticReasonCount]int
			tally[semanticReasonSlotConflict] = counts.present
			tally[semanticReasonMissingSlot] = counts.total - counts.present
			return dominantRejectReason(tally)
		}
	}
	return x.dominantSlotReason(set, q, start)
}

// dominantSlotReason 在「交集已被某个槽位打成空」时，对上一轮存活集合给出
// **占多数**的终结原因，使计数与既有 rejections 的口径（取值不同 / 一侧缺失 /
// 极性相反三类分开）保持一致。
//
// 扫描是有界的：集合最多是围栏桶的大小，且每一步都在本地预算内完成。
func (x *semanticIndex) dominantSlotReason(set map[string]struct{}, q semanticEntry, start time.Time) int {
	var tally [semanticReasonCount]int
	for id := range set {
		entry, ok := x.entries[id]
		if !ok {
			continue
		}
		switch semanticSlotMismatch(q.Slots, entry.slots) {
		case semanticSlotValueConflict:
			tally[semanticReasonSlotConflict]++
		case semanticSlotMissing:
			tally[semanticReasonMissingSlot]++
		case semanticSlotNegationConflict:
			tally[semanticReasonNegationConflict]++
		}
		if x.opts.LocalBudget > 0 && time.Since(start) > x.opts.LocalBudget {
			break
		}
	}
	return dominantRejectReason(tally)
}

// ---------------------------------------------------------------------------
// 第二阶段的准入与故障开放（有界并发、预算门、熔断）
// ---------------------------------------------------------------------------

// SemanticTuningOptions 是 L3 请求路径的准入参数（不由 M0 提供时必须显式设置）。
type SemanticTuningOptions struct {
	// MaxConcurrentQueries 是 L3 查询的并发上限。没有它，一次压测会把 embedding
	// 与重排服务打爆，反过来把每一条未命中请求（包括不做 L3 的那些）都拖慢。
	MaxConcurrentQueries int
	// AcquireTimeout 是「等一个并发槽位」的上限。拿不到就回源：未命中路径本身是
	// 两百毫秒量级，为一次缓存查询排队等待是纯粹的净损失。
	AcquireTimeout time.Duration
	// MinStage2Budget 是进入第二阶段前要求客户端剩余的时间。小于它意味着这次
	// 查询几乎必然超时，此时回源比「等一个注定超时的查询」更好。
	MinStage2Budget time.Duration
	// Breaker 是依赖故障时的快速降级参数。
	Breaker SemanticBreakerOptions
	// AnswerDriftCapacity 是「回放答案摘要 vs 回源答案摘要」的比对记忆容量。
	AnswerDriftCapacity int
	// FPSampleCapacity 是 false positive 脱敏样本环的容量。
	FPSampleCapacity int
}

// DefaultSemanticTuning 给出准入参数的缺省值。
func DefaultSemanticTuning() SemanticTuningOptions {
	return SemanticTuningOptions{
		MaxConcurrentQueries: 16,
		AcquireTimeout:       2 * time.Millisecond,
		MinStage2Budget:      20 * time.Millisecond,
		Breaker:              DefaultSemanticBreakerOptions(),
		AnswerDriftCapacity:  2048,
		FPSampleCapacity:     64,
	}
}

// SemanticBreakerOptions 是 L3 依赖熔断的参数。
//
// 为什么 L3 需要自己的熔断：L3 是 failure-open 的，依赖挂掉不会影响正确性，
// 但**每一条**未命中请求都会去付满一次 timeout（开发档实测配置是 3 秒）。
// 「不影响正确性」不等于「不影响性能」——故障期的命中损失必须被快速止损，
// 并且必须留下计数，否则「缓存没效果」会被误读成「缓存没用」。
type SemanticBreakerOptions struct {
	FailureThreshold int
	Open             time.Duration
}

// DefaultSemanticBreakerOptions 给出默认熔断参数。
func DefaultSemanticBreakerOptions() SemanticBreakerOptions {
	return SemanticBreakerOptions{FailureThreshold: 5, Open: 3 * time.Second}
}

// semanticBreaker 是一个最小三态门（闭 / 开 / 半开）。
//
// 注意边界：它守的是 **M8 自己的三个外部依赖**（embedding、向量库、重排），
// 不是 M4 的实例熔断。若上级认为这类依赖也应纳入 M4 的能力，须按铁律 4 在
// registry.md 登记需求，而不是把 M4 的逻辑复制到这里。
type semanticBreaker struct {
	mu          sync.Mutex
	consecutive int
	openedUntil time.Time
}

func (b *semanticBreaker) allow(now time.Time, opts SemanticBreakerOptions) bool {
	if b == nil || opts.FailureThreshold <= 0 || opts.Open <= 0 {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return !now.Before(b.openedUntil)
}

func (b *semanticBreaker) fail(now time.Time, opts SemanticBreakerOptions) {
	if b == nil || opts.FailureThreshold <= 0 || opts.Open <= 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.consecutive++
	if b.consecutive >= opts.FailureThreshold {
		b.openedUntil = now.Add(opts.Open)
		b.consecutive = 0
	}
}

func (b *semanticBreaker) succeed() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.consecutive = 0
	b.mu.Unlock()
}

// state 返回 0（闭）或 1（开）。半开在实现上是「打开到点后的第一次放行」。
func (b *semanticBreaker) state(now time.Time) int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if now.Before(b.openedUntil) {
		return 1
	}
	return 0
}

func (b *semanticBreaker) reset() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.consecutive = 0
	b.openedUntil = time.Time{}
	b.mu.Unlock()
}

// ---------------------------------------------------------------------------
// 分阶段延迟与「跳过 L3」的计数
//
// 这一节是「没测到被当成通过」的工程化对策：任何一条**没有执行** L3 的路径
// 都必须留下自己的计数器。否则「跳过」会与「判定为非命中」在统计上无法区分，
// 而后者是结论、前者只是没测。
// ---------------------------------------------------------------------------

type semanticSkips struct {
	// budget 是剩余 deadline 不足而跳过；**100% 是潜在漏召回**。
	budget atomic.Int64
	// busy 是并发槽位拿不到而跳过；负载相关的系统性漏召回。
	busy atomic.Int64
	// breakerOpen 是依赖熔断打开而跳过；故障期的系统性漏召回。
	breakerOpen atomic.Int64
	// shadowUnsampled 是 shadow 抽样之外；「没测」的规模必须可见。
	shadowUnsampled atomic.Int64
	// repeatMiss 是负缓存命中而跳过。
	repeatMiss atomic.Int64
}

type semanticStageStats struct {
	// 第一阶段
	definiteMiss atomic.Int64
	indexCold    atomic.Int64
	tooBroad     atomic.Int64
	localBudget  atomic.Int64
	// 第二阶段
	stage2Runs           atomic.Int64
	narrowed             atomic.Int64
	unnarrowed           atomic.Int64
	speculationStarted   atomic.Int64
	speculationReused    atomic.Int64
	speculationDiscarded atomic.Int64
	// 分阶段延迟（有界样本，单位：微秒 / 毫秒）
	stage1US                                      []int64
	embedMS                                       []int64
	vectorMS                                      []int64
	rerankMS                                      []int64
	stage1Next, embedNext, vectorNext, rerankNext int
	mu                                            sync.Mutex
}

const semanticLatencySamples = 2048

func observeRing(ring *[]int64, next *int, v int64) {
	if len(*ring) == semanticLatencySamples {
		(*ring)[*next] = v
		*next = (*next + 1) % semanticLatencySamples
		return
	}
	*ring = append(*ring, v)
}

func p95Of(ring []int64) int64 {
	if len(ring) == 0 {
		return 0
	}
	values := append([]int64(nil), ring...)
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	return values[(len(values)*95+99)/100-1]
}

// ---------------------------------------------------------------------------
// 回放答案与回源答案的一致性（M8 侧唯一可自证的「答案正确性」信号）
// ---------------------------------------------------------------------------

// answerDrift 记住「同一围栏、同一问题」最近一次答案的摘要，并区分它来自
// 回放还是回源。若先回放过 D1、随后同一问题回源得到 D2≠D1，那么这两份答案
// 至少有一份是错的——这是一次**可自证的 false positive**，不需要任何外部标注。
//
// 局限必须写明：它只能发现「同一问题两次得到不同答案」，发现不了
// 「一直稳定地返回同一个错误答案」；后者只能由离线验收集（内容层复核）承担。
type answerDrift struct {
	mu    sync.Mutex
	cap   int
	order []string
	seen  map[string]driftRecord
}

type driftRecord struct {
	digest     string
	fromReplay bool
}

func newAnswerDrift(capacity int) *answerDrift {
	if capacity <= 0 {
		capacity = DefaultSemanticTuning().AnswerDriftCapacity
	}
	return &answerDrift{cap: capacity, seen: make(map[string]driftRecord)}
}

func answerDigest(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])[:16]
}

// observe 返回 (是否发现漂移, 先前那次的摘要)。第二个返回值让调用方能把
// 「回放的摘要」与「回源的摘要」一起留档——只留一个就说不清是谁不一致。
func (d *answerDrift) observe(key, digest string, fromReplay bool) (bool, string) {
	if d == nil || key == "" || digest == "" {
		return false, ""
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	prev, ok := d.seen[key]
	if ok && prev.fromReplay && !fromReplay && prev.digest != digest {
		d.seen[key] = driftRecord{digest: digest, fromReplay: false}
		return true, prev.digest
	}
	if !ok {
		if len(d.order) >= d.cap && len(d.order) > 0 {
			oldest := d.order[0]
			d.order = d.order[1:]
			delete(d.seen, oldest)
		}
		d.order = append(d.order, key)
	}
	d.seen[key] = driftRecord{digest: digest, fromReplay: fromReplay}
	return false, ""
}

func (d *answerDrift) reset() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.seen = make(map[string]driftRecord)
	d.order = nil
	d.mu.Unlock()
}

// SemanticSample 是 false positive 的**脱敏**留档。
//
// 铁律 8：只含围栏作用域哈希、问题作用域哈希与答案摘要，**绝不含**提示词原文、
// 答案原文、租户标识或服务地址。它能回答「哪一类围栏、哪一个问题、什么分数」，
// 不能反推出用户问了什么。
type SemanticSample struct {
	FenceScope    string  `json:"fence_scope"`
	QuestionScope string  `json:"question_scope"`
	ReplayDigest  string  `json:"replay_digest"`
	OriginDigest  string  `json:"origin_digest"`
	Score         float64 `json:"score"`
	Margin        float64 `json:"margin"`
	AtUnixMS      int64   `json:"at_unix_ms"`
}
