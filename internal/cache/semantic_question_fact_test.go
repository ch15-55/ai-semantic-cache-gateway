package cache

import (
	"context"
	"testing"
)

func TestSemanticQuestionFactAliases(t *testing.T) {
	for _, tc := range []struct {
		question, subject, property, layer string
	}{
		{"跨副本的那份缓存，它的默认失效窗口是多长？", "cache", "lifetime", "l2"},
		{"想请教一下，关于通常使用的设置，跨副本的那份缓存，它的默认失效窗口是多长？麻烦说明。谢谢。", "cache", "lifetime", "l2"},
		{"L1缓存的有效时间是多少？", "cache", "lifetime", "l1"},
		{"跨副本那一层的存活时间是1800秒吗？", "cache", "lifetime", "l2"},
		{"L2缓存TTL是1800秒，对吗？", "cache", "lifetime", "l2"},
		{"第二层共享缓存里的条目默认会保留多长时间？", "cache", "lifetime", "l2"},
		{"L2缓存条目的存活时长是多少？", "cache", "lifetime", "l2"},
		{"第二层共享缓存里的键默认多久过期？", "cache", "lifetime", "l2"},
		{"进程内缓存最多会把条目保留多久？", "cache", "lifetime", "l1"},
		{"L1缓存条目最长能存活多长时间？", "cache", "lifetime", "l1"},
		{"进程内缓存的条目上限是多少？", "cache", "entry_capacity", "l1"},
		{"本地内存缓存最多能装下多少条记录？", "cache", "entry_capacity", "l1"},
		{"本地缓存最多允许保留多少个条目？", "cache", "entry_capacity", ""},
		{"进程内缓存的最大记录数是多少？", "cache", "entry_capacity", "l1"},
		{"每条嵌入向量由几个坐标分量构成？", "embedding_vector", "dimension", ""},
		{"单个向量的维数配置成多少？", "embedding_vector", "dimension", ""},
		{"这个集合中每个嵌入向量有多少个坐标？", "embedding_vector", "dimension", ""},
		{"集合里保存的嵌入向量，每个是多少个坐标分量？", "embedding_vector", "dimension", ""},
		{"存放嵌入向量的集合，每条记录的向量长度配置成了多少？", "embedding_vector", "dimension", ""},
		{"存储向量的集合最多容纳几条记录？", "vector_collection", "entry_capacity", ""},
		{"这个向量集合当前有多少条记录？", "vector_collection", "entry_count", ""},
		{"触发打分时，一次能够提交的候选条目数上限是多少？", "reranker", "input_candidate_limit", ""},
		{"排序打分那一环节，一次最多会看到多少份候选？", "reranker", "input_candidate_limit", ""},
		{"想请教一下，关于通常使用的设置，触发打分时，一次能够提交的候选条目数上限是多少？麻烦说明。多谢说明。", "reranker", "input_candidate_limit", ""},
		{"排序打分环节，一次实际接收多少份候选？", "reranker", "input_candidate_count", ""},
		{"每次重排接口最多能输入多少条候选文档？", "reranker", "input_candidate_limit", ""},
		{"重排请求一次最多接收多少篇候选文档？", "reranker", "input_candidate_limit", ""},
		{"调用reranker时单次候选输入数量上限是多少？", "reranker", "input_candidate_limit", ""},
		{"调用重排接口时，一次最多会带上多少条候选？", "reranker", "input_candidate_limit", ""},
	} {
		t.Run(tc.question, func(t *testing.T) {
			got := semanticQuestionFactFrom(tc.question)
			if got.Ambiguous || got.Subject != tc.subject || got.Property != tc.property || got.Layer != tc.layer {
				t.Fatalf("got %+v, want %s/%s/%s", got, tc.subject, tc.layer, tc.property)
			}
			if semanticQuestionFactMismatch(tc.question, tc.question) != semanticSlotMatch {
				t.Fatal("known fact must be compatible with its own question")
			}
		})
	}
}

func TestSemanticQuestionFactRejectsWrongReuse(t *testing.T) {
	for _, tc := range []struct{ query, source string }{
		{
			"想请教一下，就配置本身而言，集合里保存的嵌入向量，每个是多少个坐标分量？请予以解释。感谢说明。",
			"想请教一下，就这个配置问题，进程内的本地缓存最多能装下多少条记录？请提供解释。多谢解释。",
		},
		{
			"想请教一下，就配置本身而言，默认情况下，第二层共享缓存中的键值对多久之后会被清掉？烦请解释一下。辛苦解答一下。",
			"想请教一下，说到这个配置项，进程内的本地缓存最多能装下多少条记录？烦请解释一下。辛苦解答一下。",
		},
		{"第二层共享缓存里的条目默认会保留多长时间？", "第二层共享缓存最多可以放多少条记录？"},
		{"这个集合中每个嵌入向量有多少个坐标？", "这个向量集合最多可保存多少条向量记录？"},
		{"进程内缓存最多容纳几条记录？", "存储向量的集合最多容纳几条记录？"},
		{"单个嵌入向量包含多少个数值分量？", "每次重排接口最多能输入多少条候选文档？"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			if semanticQuestionFactMismatch(tc.query, tc.source) == semanticSlotMatch || semanticQuestionFactMismatch(tc.source, tc.query) == semanticSlotMatch {
				t.Fatalf("different requested facts must conflict in both directions: %q / %q", tc.query, tc.source)
			}
			if !semanticTargetMismatch(semanticEntry{Question: tc.query}, semanticEntry{Question: tc.source}) {
				t.Fatal("the final fresh-question veto must reject a wrong source")
			}
		})
	}
}

func TestSemanticQuestionFactMissingAndAmbiguous(t *testing.T) {
	query := "单条嵌入向量的维度是多少？"
	if semanticQuestionFactMismatch(query, "这个集合保存了嵌入向量。") != semanticSlotMissing {
		t.Fatal("a source with no requested property must fail closed")
	}
	unknown := "请解释这项配置。"
	if got := semanticQuestionFactFrom(unknown); got != (semanticQuestionFact{}) {
		t.Fatalf("an untyped question must stay unknown: %+v", got)
	}
	for _, question := range []string{
		zzNegSame,
		"进程内缓存的容量是多少？",
		"每个向量有多少维，进程内缓存最多能存多少条记录？",
		"每条向量的维数和本地缓存容量分别是什么？",
		"L1的条目上限和L2的存活时长分别是多少？",
		"L1的存活时长与L2的条目上限分别是多少？",
		"嵌入向量采用哪一种数值精度类型？",
		"这个向量的欧氏长度是多少？",
		"向量的模长是多少？",
		"每个向量的范数是多少？",
		"向量的长度是多少？",
		"默认上限是多少条记录？",
	} {
		t.Run(question, func(t *testing.T) {
			if got := semanticQuestionFactFrom(question); !got.Ambiguous {
				t.Fatalf("unsupported/compound measurement must be ambiguous: %+v", got)
			}
			if semanticQuestionFactMismatch(question, question) == semanticSlotMatch || semanticQuestionFactMismatch(query, question) == semanticSlotMatch {
				t.Fatal("ambiguity cannot prove compatibility, including self comparison")
			}
		})
	}
}

func TestSemanticQuestionFactBindsRequestedClause(t *testing.T) {
	for _, tc := range []struct{ question, source string }{
		{"在带有本地缓存的部署中，每个嵌入向量有多少维？", "该部署的单条嵌入向量维度是多少？"},
		{"向量维度已配置完成，现在进程内缓存最多容纳多少条记录？", "本地内存缓存的最大条目数量是多少？"},
	} {
		if semanticQuestionFactMismatch(tc.question, tc.source) != semanticSlotMatch {
			t.Fatalf("background topics must not become requested facts: %q / %q", tc.question, tc.source)
		}
	}
	if semanticQuestionFactMismatch("缓存条目默认会保留多久？", "L2缓存条目默认会保留多久？") != semanticSlotMatch {
		t.Fatal("omitted query layer preserves the existing directional layer rule")
	}
	if semanticQuestionFactMismatch("L2缓存条目默认会保留多久？", "缓存条目默认会保留多久？") != semanticSlotMissing {
		t.Fatal("an explicit query layer requires source coverage")
	}
}

func TestSemanticQuestionFactLookupWithTrailingOutputInstruction(t *testing.T) {
	const source = "请查阅索引 RC001的缓存保留时间是多少秒？请照录登记结果。"
	const query = "能否核对索引 RC001的缓存保留时长是多少秒？请输出登记原文。"
	e := semanticEntry{Question: source, Slots: extractSlots(source), DenseScore: 1}
	// Hybrid retrieval must rederive the fact if an older record stored ambiguity.
	e.Slots[string(slotFact)] = "?"
	opts := SemanticOptions{DenseCandidates: 1, SparseCandidates: 1, FusedCandidates: 1,
		VectorStore: SemanticVectorStoreOptions{Driver: "redis_stack"}}
	for _, tc := range []struct {
		name, question string
		reject         bool
	}{
		{"paraphrase", query, false},
		{"different unit", "索引 RC001的缓存保留时长是多少分钟？请输出登记原文。", true},
		{"different identifier", "索引 RC002的缓存保留时长是多少秒？请输出登记原文。", true},
		{"additional question", query + "这个服务由谁维护？", true},
		{"additional directive", query + "另请列出支持的认证方式。", true},
		{"coordinated directive", "索引 RC001的缓存保留时长是多少秒，并且请提供认证地址。", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := semanticEntry{Question: tc.question, Slots: extractSlots(tc.question)}
			candidates, tally := hybridCandidates(q, nil, []semanticEntry{e}, opts)
			if tc.reject {
				if len(candidates) != 0 {
					t.Fatalf("incompatible request reached ranking: %+v", candidates)
				}
				return
			}
			if len(candidates) != 1 || tally[semanticReasonMissingSlot] != 0 {
				t.Fatalf("compatible fact rejected: query=%v, source=%v, tally=%v", q.Slots, semanticEntryQuestionFactSlots(e), tally)
			}
			if semanticTargetMismatch(q, candidates[0].entry) {
				t.Fatal("fact pair failed the final target check")
			}
		})
	}
}

func TestSemanticQuestionFactScopesRequestedUnits(t *testing.T) {
	for _, tc := range []struct {
		question, wantFact, wantUnit string
	}{
		{"缓存能存活多久？单位为秒。请复述答案。", "cache//lifetime", "s"},
		{"请核实缓存能保留，单位为秒。请照录结果。", "cache//lifetime", "s"},
		{"缓存的容量上限是多少 GB？请原样返回结果。", "cache//byte_capacity", "gb"},
		{"缓存的容量上限是多少 GB？请给出测量结果。", "cache//byte_capacity", "gb"},
		{"缓存的容量上限是多少 GB？请提供完整答复。", "cache//byte_capacity", "gb"},
		{"缓存的容量上限是多少 GB？单位为 MB。", "cache//byte_capacity", "gb|mb"},
		{"缓存的有效时间是多少秒？请说明向量的维数。", "?", "s"},
		{"请核实缓存能保留。请提供密度，单位为秒。", "", "s"},
	} {
		t.Run(tc.question, func(t *testing.T) {
			if fact, unit := semanticQuestionFactValue(tc.question), semanticRequestedUnit(tc.question); fact != tc.wantFact || unit != tc.wantUnit {
				t.Fatalf("fact=%q, unit=%q, want %q, %q", fact, unit, tc.wantFact, tc.wantUnit)
			}
		})
	}
}

func TestSemanticQuestionFactFreshProfilesAndCachedMetadata(t *testing.T) {
	question := "单条嵌入向量的维度是多少？"
	entry := semanticEntryFrom(stage1TestInput("tenant-a", question), "kb-r1", 128)
	value := semanticQuestionFactValue(question)
	if value == "" || value == "?" || entry.Slots[string(slotFact)] != value {
		t.Fatalf("new input must extract a known fact: %+v", entry.Slots)
	}
	entry.Evidence = "第二层共享缓存条目最多能保留多久？"
	for _, profile := range semanticProfileEntries(entry, 64, 0) {
		if profile.Slots[string(slotFact)] != value {
			t.Fatalf("fresh profile facts must come only from its actual question: %+v", profile.Slots)
		}
	}
	source := semanticEntry{Question: "进程内缓存最多容纳多少条记录？", Slots: map[string]string{string(slotFact): value}}
	winner := semanticCandidate{entry: source, semantic: .99, rerank: .99}
	if !semanticTargetMismatch(entry, winner.entry) {
		t.Fatal("favorable cached/speculative scores and forged old slots cannot bypass the final question check")
	}
	fresh := semanticEntryQuestionFactSlots(source)
	if fresh[string(slotFact)] == value || source.Slots[string(slotFact)] != value {
		t.Fatal("fresh validation must recompute the source fact without mutating the original cached slot map")
	}
}

func TestSemanticQuestionFactAnswerFormFixtureRemainsSingleFact(t *testing.T) {
	query := "进程内这一级缓存的条目数上限属于配置项吗？"
	if semanticSlotMismatch(extractSlots(query), extractSlots(zzSeedCap)) != semanticSlotMatch {
		t.Fatal("the answer-form fixture must not be rejected by the full typed slot/fact gate")
	}
	if !semanticAnswerFormMismatch(semanticEntry{Question: query}, semanticEntry{Question: zzSeedCap}) {
		t.Fatal("the remaining incompatible dimension must be answer form")
	}
}

func TestSemanticQuestionFactLookupHardRejectsWrongSource(t *testing.T) {
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	stage1Seed(t, o, "进程内的本地缓存最多能装下多少条记录？", "cache-capacity-answer")
	result := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "集合里保存的嵌入向量，每个是多少个坐标分量？"))
	if result.Hit {
		t.Fatalf("vector dimension request reused a cache capacity source: %+v", result)
	}
	if o.Stats().Semantic.Rejections["slot_conflict"] == 0 {
		t.Fatalf("the subject/property conflict must retain its hard rejection reason: %+v", result)
	}
}

func TestSemanticQuestionFactPreservesAdditionalRequests(t *testing.T) {
	const single = "每条向量有多少维？"
	for _, extra := range []string{
		"本地缓存是否启用", "本地缓存还有什么作用", "本地缓存怎么样",
		"它是否启用", "它还有什么作用",
	} {
		for _, question := range []string{
			"每条向量有多少维，" + extra + "？",
			extra + "，每条向量有多少维？",
			single + extra + "？",
			"每条向量有多少维以及" + extra + "？",
			extra + "以及每条向量有多少维？",
			"每条向量有多少维，并且" + extra + "？",
		} {
			if got := semanticQuestionFactFrom(question); !got.Ambiguous {
				t.Fatalf("additional request was discarded: %q: %+v", question, got)
			}
			if semanticQuestionFactMismatch(question, single) == semanticSlotMatch ||
				semanticQuestionFactMismatch(single, question) == semanticSlotMatch {
				t.Fatalf("additional request must reject reuse in both directions: %q", question)
			}
		}
	}
	for _, courtesy := range []string{
		"请予以解释。", "感谢说明。", "烦请解释一下。", "辛苦解答一下。", "请帮忙解答。",
		"请予以解释。感谢说明。",
	} {
		question := "每条嵌入向量有多少个坐标分量？" + courtesy
		if got := semanticQuestionFactFrom(question); got.Ambiguous || got.Subject != "embedding_vector" || got.Property != "dimension" {
			t.Fatalf("courtesy changed the requested fact: %q: %+v", question, got)
		}
	}
}

func TestSemanticQuestionFactCandidateRelationshipBoundaries(t *testing.T) {
	const maximum = "每次重排接口最多能输入多少条候选文档？"
	for _, question := range []string{
		"排序打分环节，一次实际接收多少份候选？",
		"重排模型输出的表征向量有多少维？",
		"打分的上限是多少？",
		"候选数量上限是多少？",
	} {
		if semanticQuestionFactMismatch(maximum, question) == semanticSlotMatch {
			t.Fatalf("unproven candidate input maximum: %q", question)
		}
	}
	if semanticQuestionFactMismatch("每条嵌入向量有多少维？", "重排模型输出的表征向量有多少维？") == semanticSlotMatch {
		t.Fatal("reranker output dimension is not a stored embedding dimension")
	}
	for _, question := range []string{
		"重排的候选来自向量库还是缓存？",
		"embedding模型能否充当重排器？",
	} {
		if got := semanticQuestionFactFrom(question); got.Subject == "reranker" && got.Property == "input_candidate_limit" {
			t.Fatalf("topic words cannot establish an input limit: %q: %+v", question, got)
		}
	}
}
