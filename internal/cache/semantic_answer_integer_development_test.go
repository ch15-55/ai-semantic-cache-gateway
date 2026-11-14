package cache

import (
	"encoding/json"
	"strings"
	"testing"
)

// Independent development cases: explicit physical output unit plus a final
// integer directive. These are not read from the sealed terminal workload.
func TestDevelopmentGuardRectangleIntegerContract(t *testing.T) {
	opts := SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}
	for _, tc := range []struct{ name, question, good, wrong, unitful string }{
		{"area", "矩形长14厘米、宽9厘米，求面积，以平方厘米为单位。仅输出一个整数。", "126", "127", "面积为 126 平方厘米。"},
		{"perimeter", "矩形长13厘米、宽7厘米，求周长，以厘米为单位。只返回整数。", "40", "41", "周长为 40 厘米。"},
		{"mixed_units", "矩形长1.6米、宽25厘米，求面积，以平方厘米为单位。仅输出整数。", "4000", "4001", "面积为 4000 平方厘米。"},
		{"diagonal_squared", "矩形长8厘米、宽15厘米，求对角线平方，以平方厘米为单位。只输出一个整数。", "289", "290", "对角线平方为 289 平方厘米。"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := func(question string) SemanticInput {
				messages, _ := json.Marshal([]map[string]string{{"role": "user", "content": question}})
				return SemanticInput{TenantID: "independent-development", Model: "demo", ModelRevision: "r1", NormalizedMessages: messages}
			}
			in := input(tc.question)
			t.Run("unitful_control", func(t *testing.T) {
				q := semanticEntryFrom(input(strings.SplitN(tc.question, "。", 2)[0]+"。"), "dev-r1", 32768)
				e := q
				e.Value = reuseShadowAnswer(tc.unitful)
				got := semanticCheckAnswer(q, e, opts)
				t.Logf("decision=%+v context_free=%v session_present=%v", got, q.taskContextFree, q.Session != "")
				if !got.Allowed || !got.MathVerified {
					t.Errorf("unitful control failed: %+v", got)
				}
			})
			q := semanticEntryFrom(in, "dev-r1", 32768)
			for _, answer := range []struct {
				name, text string
				allowed    bool
			}{
				{"valid", tc.good, true}, {"wrong_math", tc.wrong, false},
				{"explanation", "答案是" + tc.good, false}, {"echo", tc.question, false},
			} {
				t.Run(answer.name, func(t *testing.T) {
					e := q
					e.Value = reuseShadowAnswer(answer.text)
					got := semanticCheckAnswer(q, e, opts)
					t.Logf("allowed=%v math=%v reason=%s context_free=%v session_present=%v output_contract=%v",
						got.Allowed, got.MathVerified, got.Reason, q.taskContextFree, q.Session != "", semanticGuardOutputContract(q.Question, answer.text))
					if got.Allowed != answer.allowed || answer.allowed && !got.MathVerified {
						t.Errorf("decision=%+v want_allowed=%v (valid closed physical tasks must remain independently verified)", got, answer.allowed)
					}
				})
			}
		})
	}
}

func TestDevelopmentGuardIntegerProofBoundaries(t *testing.T) {
	opts := SemanticAnswerGuardOptions{Enabled: true, MaxAnswerBytes: 4096}
	for _, tc := range []struct{ name, question, answer string }{
		{"missing_output_unit", "矩形长14厘米、宽9厘米，求面积。仅输出整数。", "126"},
		{"wrong_dimension", "矩形长14厘米、宽9厘米，求面积，以厘米为单位。仅输出整数。", "126"},
		{"wrong_scale", "矩形长14厘米、宽9厘米，求面积，以平方米为单位。仅输出整数。", "126"},
		{"conflicting_units", "矩形长14厘米、宽9厘米，求面积，以平方厘米为单位，以平方米为单位。仅输出整数。", "126"},
		{"conflicting_format", "矩形长14厘米、宽9厘米，求面积，以平方厘米为单位。只输出“面积为 N 平方厘米。”，仅输出整数。", "126"},
		{"unconsumed_modifier", "矩形长14厘米、宽9厘米，求面积，以平方厘米为单位，将结果增加1。仅输出整数。", "127"},
		{"noninteger", "矩形长14厘米、宽9厘米，求面积，以平方厘米为单位。仅输出整数。", "126.0"},
		{"repeated_unit", "矩形长14厘米、宽9厘米，求面积，以平方厘米为单位。仅输出整数。", "126平方厘米"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := semanticEntry{Question: tc.question, taskContextFree: true}
			e := q
			e.Value = reuseShadowAnswer(tc.answer)
			if got := semanticCheckAnswer(q, e, opts); got.Allowed {
				t.Fatalf("unsupported physical proof admitted: %+v", got)
			}
		})
	}
	t.Run("context", func(t *testing.T) {
		q := semanticEntry{Question: "矩形长14厘米、宽9厘米，求面积，以平方厘米为单位。仅输出整数。", Session: "prior context", taskContextFree: false}
		e := q
		e.Value = reuseShadowAnswer("126")
		if got := semanticCheckAnswer(q, e, opts); got.Allowed || got.Reason != "answer_context_unproved" {
			t.Fatalf("context was dropped: %+v", got)
		}
	})
}
