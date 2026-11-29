package taskast

import (
	"testing"
)

func TestSemanticASTLogicRecordHardClauseSurvivesUnknownRemainder(t *testing.T) {
	cases := []string{
		"数量审核的完整允许名单为[2,13,29]。两个请求当且仅当它的数量是名单中的某个值才通过。尚需办理登记。",
		"将任务开始所在的日期编号为第0天，开始钟面时间为10:15。从这个时刻连续运行1小时后即完成；请把完成时刻写成日期编号以及时、小时。尚需办理登记。",
	}
	for _, body := range cases {
		r := semanticASTRun(body, semanticASTAllGrammars())
		if !r.HardReject || r.Reason != "proven_contradiction" {
			t.Errorf("known invalid clause escaped into unknown: %+v", r)
		}
	}
}
