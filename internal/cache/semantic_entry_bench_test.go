package cache

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"
)

var benchmarkSemanticEntrySink semanticEntry

func BenchmarkSemanticEntryFrom(b *testing.B) {
	benchmarkSemanticEntryFrom(b, false)
}

func BenchmarkSemanticEntryFromFreshPrepared(b *testing.B) {
	benchmarkSemanticEntryFrom(b, true)
}

func benchmarkSemanticEntryFrom(b *testing.B, fresh bool) {
	prefix := func(text string, runes int) string {
		r := []rune(strings.Repeat(text, (runes+utf8.RuneCountInString(text)-1)/utf8.RuneCountInString(text)))
		return string(r[:runes])
	}
	for _, tc := range []struct {
		name, system, question string
	}{
		{"ChineseShort", "服务目录。仅返回请求对应的编号。", "同一家门诊缴费后还未看诊，去哪里补印缴费收据？"},
		{"EnglishShort", "Use the verified service catalog.", "Retrieve the maintenance restart procedure for the read-only replica."},
		{"Prefix2048", prefix("业务目录只读。请按目标实体及条件筛选。\n", 2048), "在 CSV 导出前对联系人手机号只遮蔽中间四位。"},
		{"Prefix4096", prefix("Use the verified tenant knowledge base. Each answer depends on every supplied condition.\n", 4096), "Can I restart my account if I suspend service for three months?"},
		{"NumericTimeEntities", "Routing service and billing facts.", "读取 EU-WEST-3 的 Qwen2.5-7B：2026-11-27 周五 12:34，返回 /v1/cache 路径下 120ms、3GB、25% 或 USD 1200 对应的缓存项。"},
	} {
		sys, user := tc.system, tc.question
		messages, err := json.Marshal([]map[string]string{{"role": "system", "content": sys}, {"role": "user", "content": user}})
		if err != nil {
			b.Fatal(err)
		}
		normalized, err := NormalizeMessages(messages)
		if err != nil {
			b.Fatal(err)
		}
		input := SemanticInputFromKeyInput(KeyInput{
			TenantID: "tenant-a", Model: "qwen27b", ModelRevision: "r2",
			NormalizedMessages: normalized,
			Extra:              map[string]string{"capability": "openai"},
		})
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				in := input
				if fresh {
					in.prepared = &semanticPreparedDialogue{digest: input.prepared.digest, dialogue: input.prepared.dialogue}
				}
				benchmarkSemanticEntrySink = semanticEntryFrom(in, "kb-r1", 32768)
			}
		})
	}
}
