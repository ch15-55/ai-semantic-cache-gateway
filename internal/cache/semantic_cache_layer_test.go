package cache

import (
	"context"
	"fmt"
	"reflect"
	"testing"
)

func TestSemanticCacheLayerOrdinalAliases(t *testing.T) {
	for i, numeral := range []string{"一", "二", "三", "四"} {
		t.Run(numeral, func(t *testing.T) {
			want := map[string]string{"cache_layer": fmt.Sprintf("l%d", i+1), "negation": "false"}
			for _, text := range []string{"第" + numeral + "层缓存", "第" + numeral + "级缓存", fmt.Sprintf("L%d 缓存", i+1)} {
				if got := extractSlots(text); !reflect.DeepEqual(got, want) {
					t.Fatalf("%q: got %+v, want %+v without an ordinal quantity/unit", text, got, want)
				}
			}
		})
	}
}

func TestSemanticCacheLayerCardinalAliases(t *testing.T) {
	for i, numeral := range []string{"一", "二", "三", "四"} {
		for _, modifier := range []string{"", "共享", "本地", "内存", "语义"} {
			text := numeral + "级" + modifier + "缓存"
			want := map[string]string{"cache_layer": fmt.Sprintf("l%d", i+1), "negation": "false"}
			if got := extractSlots(text); !reflect.DeepEqual(got, want) {
				t.Errorf("%q: got %+v, want %+v", text, got, want)
			}
		}
	}
	for _, text := range []string{"二级审批缓存", "缓存需要二级审批", "二级审批后访问缓存", "二级", "两道缓存审批"} {
		got := extractSlots(text)
		if got["tier"] != "二级" || got["cache_layer"] != "" {
			t.Errorf("an unrelated cache mention must not rebind approval tier: %q -> %+v", text, got)
		}
	}
	got := extractSlots("一级缓存需要二级审批")
	if got["cache_layer"] != "l1" || got["tier"] != "二级" {
		t.Fatalf("each level must bind to its adjacent noun: %+v", got)
	}
	for _, tc := range []struct {
		query, source string
		want          int
	}{
		{"一级缓存", "L1缓存", semanticSlotMatch},
		{"二级共享缓存", "跨副本缓存", semanticSlotMatch},
		{"一级缓存", "L2缓存", semanticSlotValueConflict},
		{"二级共享缓存", "缓存", semanticSlotMissing},
		{"先一级缓存再二级缓存", "先L2缓存再L1缓存", semanticSlotValueConflict},
		{"二级审批", "三级审批", semanticSlotValueConflict},
	} {
		if got := semanticSlotMismatch(extractSlots(tc.query), extractSlots(tc.source)); got != tc.want {
			t.Errorf("query=%q source=%q got %d want %d", tc.query, tc.source, got, tc.want)
		}
	}
}

func TestSemanticCacheLayerCardinalDoesNotTruncateNumerals(t *testing.T) {
	for _, tc := range []struct{ level, suffix string }{
		{"十一级", "L1"}, {"二十一级", "L1"}, {"第十一级", "L1"},
		{"十二级", "L2"}, {"十三级", "L3"}, {"二十四级", "L4"},
		{"〇一级", "L1"},
	} {
		for _, noun := range []string{"缓存", "共享缓存", "本地缓存"} {
			query, source := tc.level+noun+"的有效期是多少？", tc.suffix+"缓存的有效期是多少？"
			q, s := extractSlots(query), extractSlots(source)
			if q["cache_layer"] == s["cache_layer"] {
				t.Errorf("compound numeral was truncated: %q -> %+v", query, q)
			}
			if semanticSlotMismatch(q, s) == semanticSlotMatch && !semanticTargetMismatch(semanticEntry{Question: query}, semanticEntry{Question: source}) {
				t.Errorf("unsupported level must not reuse a one-digit layer: %q / %q", query, source)
			}
		}
	}
}

func TestSemanticCacheLayerUnknownLevelFailsClosed(t *testing.T) {
	for _, level := range []string{"十一级", "二十一级", "第十一级", "廿一级", "卅二级", "卌三级", "壹拾一级", "貳拾肆级", "两级", "1级", "11级", "某一级", "任意一级", "每一级", "高一级", "一层", "十一层"} {
		for _, noun := range []string{"缓存", "共享缓存", "内存缓存"} {
			for _, tail := range []string{"通过一级审批。", "通过一级审批，默认有效期是多少？"} {
				query, source := level+noun+tail, "L1缓存"+tail
				q, s := extractSlots(query), extractSlots(source)
				if semanticSlotMismatch(q, s) == semanticSlotMatch {
					t.Errorf("unknown cache level must fail closed despite matching approval tier: %q -> %+v", query, q)
				}
				if semanticSlotMismatch(q, q) == semanticSlotMatch {
					t.Errorf("an unsupported level cannot establish semantic compatibility even with itself: %q", query)
				}
				if !semanticTargetMismatch(semanticEntry{Question: query}, semanticEntry{Question: source}) {
					t.Errorf("fresh-question check must reject unknown layers even with stale serialized slots: %q", query)
				}
			}
		}
	}
	first, second := extractSlots("十一级缓存有效期是多少？"), extractSlots("二十一级缓存有效期是多少？")
	if semanticSlotMismatch(first, second) == semanticSlotMatch || semanticSlotMismatch(second, first) == semanticSlotMatch {
		t.Fatal("different compound levels must not collapse to a common suffix tier")
	}
}

func TestSemanticCacheLayerRelativeAndDeicticContext(t *testing.T) {
	for _, level := range []string{"前一级", "后一级", "次一级", "另一级", "这一级", "那一级", "本一级", "前面一级", "后面一级", "另外一级", "上述一级"} {
		for _, noun := range []string{"缓存", "共享缓存"} {
			query, source := level+noun+"默认有效期是多少？", "L1缓存默认有效期是多少？"
			if semanticSlotMismatch(extractSlots(query), extractSlots(source)) == semanticSlotMatch || !semanticTargetMismatch(semanticEntry{Question: query}, semanticEntry{Question: source}) {
				t.Errorf("unresolved relative/deictic level reused an absolute source: %q", query)
			}
		}
	}
	for _, query := range []string{"进程内前一级缓存默认有效期是多少？", "前一级缓存，与进程内缓存无关，默认有效期是多少？", "这一级缓存。进程内缓存已配置完成。"} {
		if semanticSlotMismatch(extractSlots(query), extractSlots("L1缓存默认有效期是多少？")) == semanticSlotMatch {
			t.Errorf("an unrelated absolute scope must not resolve a relative/deictic level: %q", query)
		}
	}
	for _, tc := range []struct{ question, layer string }{
		{"进程内那一级缓存默认有效期是多少？", "l1"},
		{"本地内存的这一级缓存默认有效期是多少？", "l1"},
		{"跨副本那一级缓存默认有效期是多少？", "l2"},
		{"跨实例的那一层共享缓存默认有效期是多少？", "l2"},
	} {
		if got := extractSlots(tc.question); got["cache_layer"] != tc.layer {
			t.Errorf("an adjacent explicit context must resolve its deictic reference: %q -> %+v", tc.question, got)
		}
	}
}

func TestSemanticCacheLayerOrdinalConflicts(t *testing.T) {
	for _, query := range []string{"第一层缓存", "第二层缓存", "第三层缓存", "第四层缓存"} {
		for _, profile := range []string{"第一级缓存", "第二级缓存", "第三级缓存", "第四级缓存"} {
			q, p := extractSlots(query), extractSlots(profile)
			want := semanticSlotMatch
			if q["cache_layer"] != p["cache_layer"] {
				want = semanticSlotValueConflict
			}
			if got := semanticSlotMismatch(q, p); got != want {
				t.Errorf("query=%q profile=%q: mismatch=%d, want %d", query, profile, got, want)
			}
		}
	}
	for _, tc := range []struct {
		name, query, profile string
		want                 int
	}{
		{"query_requires_layer", "第二层缓存", "缓存", semanticSlotMissing},
		{"query_can_omit_layer", "缓存", "第二层缓存", semanticSlotMatch},
		{"neither_specifies_layer", "缓存", "缓存", semanticSlotMatch},
		{"shared_alias", "第二层共享缓存", "跨副本缓存", semanticSlotMatch},
		{"local_alias", "第一层缓存", "进程内缓存", semanticSlotMatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := semanticSlotMismatch(extractSlots(tc.query), extractSlots(tc.profile)); got != tc.want {
				t.Fatalf("mismatch=%d, want %d", got, tc.want)
			}
		})
	}
}

func TestSemanticCacheLayerOrdinalKeepsTierAndOrder(t *testing.T) {
	for _, text := range []string{"二级审批", "两道审批"} {
		got := extractSlots(text)
		if got["tier"] != "二级" || got["cache_layer"] != "" || got["quantity"] != "" {
			t.Fatalf("approval tier must remain separate: %q -> %+v", text, got)
		}
	}
	query := extractSlots("先第一层缓存再第二层缓存")
	alias := extractSlots("先第一级缓存再第二级缓存")
	reverse := extractSlots("先第二层缓存再第一层缓存")
	if query["layer_order"] != "l1>l2" || reverse["layer_order"] != "l2>l1" {
		t.Fatalf("layer order was lost: query=%+v reverse=%+v", query, reverse)
	}
	if semanticSlotMismatch(query, alias) != semanticSlotMatch || semanticSlotMismatch(query, reverse) != semanticSlotValueConflict {
		t.Fatalf("ordinal aliases must preserve order conflicts: query=%+v alias=%+v reverse=%+v", query, alias, reverse)
	}
}

func TestSemanticLookupRejectsOrdinalCacheLayerWrongReuse(t *testing.T) {
	// Keep the actual failed pair: shared-cache lifetime cannot reuse a local-cache capacity answer.
	query := "想请教一下，就配置本身而言，默认情况下，第二层共享缓存中的键值对多久之后会被清掉？烦请解释一下。辛苦解答一下。"
	profile := "想请教一下，说到这个配置项，进程内的本地缓存最多能装下多少条记录？烦请解释一下。辛苦解答一下。"
	svc := newStage1CountingService(t)
	defer svc.Close()
	store := newStage1FakeStore()
	o := newStage1TestCache(t, svc, store)
	stage1Seed(t, o, profile, "local-cache-capacity-answer")
	result := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", query))
	if result.Hit {
		t.Fatalf("shared-cache lifetime reused local-cache capacity: %+v", result)
	}
	stats := o.Stats().Semantic
	if stats.Rejections["slot_conflict"] != 1 || stats.Stage.Stage1DefiniteMiss != 1 || stats.Stage.Stage2Runs != 0 {
		t.Fatalf("must reject the layer conflict in stage1: %+v", stats)
	}
	if embed, rerank := svc.calls(); embed != 0 || rerank != 0 {
		t.Fatalf("layer rejection must precede network work: embed=%d rerank=%d", embed, rerank)
	}
	if search, narrow, _ := store.counts(); search != 0 || narrow != 0 {
		t.Fatalf("layer rejection must precede vector search: search=%d narrow=%d", search, narrow)
	}
}

func TestSemanticLookupAcceptsOrdinalCacheLayerAliases(t *testing.T) {
	for _, numeral := range []string{"一", "二", "三", "四"} {
		t.Run(numeral, func(t *testing.T) {
			svc := newStage1CountingService(t)
			defer svc.Close()
			store := newStage1FakeStore()
			o := newStage1TestCache(t, svc, store)
			stage1Seed(t, o, "第"+numeral+"级缓存的有效期是多少？", "cache-lifetime-answer")
			result := o.LookupSemantic(context.Background(), stage1TestInput("tenant-a", "第"+numeral+"层缓存的有效期是多少？"))
			if !result.Hit || result.Entry == nil || string(result.Entry.Value) != "cache-lifetime-answer" {
				t.Fatalf("equivalent ordinal aliases must still hit: %+v", result)
			}
		})
	}
}
