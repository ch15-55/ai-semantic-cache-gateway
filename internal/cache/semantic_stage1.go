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
	"encoding/json"
	"strings"
	"sync"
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
	disableTaskAST bool
	// Enabled=false 是**单阶段消融基线**：第一阶段不否决任何请求，行为与改造前
	// 的单阶段实现完全一致。A/B 验收必须靠它来证明「两阶段没有偷走召回」。
	//
	// **指针语义**（与 M0 的 cache.l1_admission.enabled 同一约定，见
	// docs/interfaces/config.md）：nil = 尚未表态，采用 M8 的默认策略（开启）；
	// 显式 &false = 关闭。用普通 bool 的话，「没配」与「显式关闭」无法区分，
	// 而这两者的正确行为恰好相反。
	Enabled *bool
	// FenceOnly uses an authoritative Redis Stack fence check in the lookup.
	FenceOnly bool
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
	tagRefs         tagSet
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
	tags                *tagIndex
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
		tags:                &tagIndex{},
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
	e.disableTaskAST = x.opts.disableTaskAST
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
		tagRefs:         e.tagRefs,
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
	x.tags.add(entry.id, entry.tagRefs)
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
	removed := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		removed[id] = struct{}{}
	}
	x.forgetLocked(removed)
}

func (x *semanticIndex) forgetTags(tags tagSet) {
	if x == nil {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.forgetLocked(x.tags.members(tags))
}

func (x *semanticIndex) forgetLocked(removed map[string]struct{}) {
	x.generation++
	if len(removed) == 0 {
		return
	}
	for id := range removed {
		x.removePostingsLocked(id)
	}
	order := x.order[:0]
	for _, id := range x.order {
		if _, gone := removed[id]; !gone {
			order = append(order, id)
		}
	}
	clear(x.order[len(order):])
	x.order = order
}

func (x *semanticIndex) removeLocked(id string) {
	if _, ok := x.entries[id]; !ok {
		return
	}
	x.removePostingsLocked(id)
	for i, v := range x.order {
		if v == id {
			x.order = append(x.order[:i], x.order[i+1:]...)
			break
		}
	}
}

func (x *semanticIndex) removePostingsLocked(id string) {
	entry, ok := x.entries[id]
	if !ok {
		return
	}
	delete(x.entries, id)
	x.tags.remove(id, entry.tagRefs)
	x.updateFirstSlotCounts(entry, -1)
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
		e.disableTaskAST = x.opts.disableTaskAST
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
	x.tags = next.tags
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
	x.tags.clear()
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
