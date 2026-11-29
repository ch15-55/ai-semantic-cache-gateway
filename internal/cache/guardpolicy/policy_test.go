package guardpolicy

import (
	"bytes"
	"os"
	"testing"
)

func TestDefaultPolicy(t *testing.T) {
	public, err := os.ReadFile("../../../config/semantic-guard-default.yaml")
	if err != nil || !bytes.Equal(public, defaultYAML) {
		t.Fatalf("config export differs from embedded policy: %v", err)
	}
	p := Default()
	if len(p.groups) != 15 || len(p.rewrites) != 2 {
		t.Fatalf("production policy: %d groups, %d rewrites", len(p.groups), len(p.rewrites))
	}
	for _, removed := range []string{"交捅", "凭正", "红[字子]", "course_drop_window", "airport_transport", "invoice_color"} {
		if bytes.Contains(defaultYAML, []byte(removed)) {
			t.Fatalf("production policy retained a historical rule")
		}
	}
	for _, tt := range []struct {
		left, right, rule string
	}{
		{"信用卡怎么付款", "借记卡怎么付款", "payment_channel"},
		{"Exclude VAT: use the price before tax", "Use the price after tax", "tax_basis"},
		{"脱敏手机号", "脱敏护照号码", "mask_identifier"},

		{"信用卡和借记卡的区别", "信用卡怎么付款", ""},

		{"已结算", "尚未结算", "settlement_state"},
	} {
		if conflict, got := p.HasConflict(tt.left, tt.right); conflict != (tt.rule != "") || got != tt.rule {
			t.Errorf("%q / %q = %v %q, want %q", tt.left, tt.right, conflict, got, tt.rule)
		}
	}
}

func TestExternalPolicyContract(t *testing.T) {
	valid := []byte("version: 1\ngroups:\n  - name: access_role\n    context: 'access'\n    values: ['reader', 'writer']\n")
	pack, err := Parse(valid)
	if err != nil {
		t.Fatal(err)
	}
	if hit, name := pack.HasConflict("Reader access", "Writer access"); !hit || name != "access_role" {
		t.Fatalf("external rule: %v %q", hit, name)
	}
	if hit, _ := pack.HasConflict("Reader", "writer access"); hit {
		t.Fatal("a missing context is not an assertion")
	}
	for _, data := range [][]byte{
		append(bytes.Clone(valid), []byte("\n---\n{}")...),
		append(bytes.Clone(valid), []byte("unknown: true\n")...),
		[]byte("version: 2\ngroups: []"),
		[]byte("version: 1\ngroups: [{name: rule, values: ['[', good]}]"),
		[]byte("version: 1\ngroups: [{name: rule, values: ['.*', good]}]"),
		[]byte("version: 1\ngroups: [{name: rule, values: [a, b]}, {name: rule, values: [x, y]}]"),
		make([]byte, maxPackBytes+1),
	} {
		if _, err := Parse(data); err == nil {
			t.Errorf("invalid policy accepted: %.100q", data)
		}
	}
	if !Full.Valid() || !GenericOnly.Valid() || !ModelOnly.Valid() ||
		GuardMode("").Effective() != Full || GuardMode("unknown").Valid() {
		t.Fatal("guard modes no longer match the public contract")
	}
}

func TestLegacyBenchmarkPolicy(t *testing.T) {
	p, err := LoadFile("../testdata/legacy-benchmark-policy.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ left, right, name string }{
		{"退费怎么操作", "怎样补打凭正", "receipt_operation"},
		{"怎么申请交捅补贴", "怎么申请住宿补贴", "allowance_type"},
		{"检修窗口内申请", "检修窗口结束后申请", "maintenance_window"},
		{"报销不含住宿补助", "报销交通补助", ""},
		{"Which paid search keyword", "Which unpaid invoice", ""},
	} {
		if conflict, got := p.HasConflict(tc.left, tc.right); got != tc.name || conflict != (tc.name != "") {
			t.Errorf("historical rule = %v %q, want %q", conflict, got, tc.name)
		}
	}
}
