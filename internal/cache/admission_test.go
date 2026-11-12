package cache

import (
	"testing"
)

func TestTinyLFUAgesOldFrequency(t *testing.T) {
	s := newTinyLFU(L1AdmissionOptions{Enabled: true, Counters: 64, ResetAfter: 2, MinFrequency: 2})
	if got := s.Increment("hot"); got != 1 {
		t.Fatalf("首次访问频率应为 1，实际 %d", got)
	}
	if got := s.Increment("hot"); got != 1 {
		t.Fatalf("达到衰减窗口后频率应减半为 1，实际 %d", got)
	}
}

func TestAdmissionRejectsLessFrequentCandidate(t *testing.T) {
	opts := DefaultOptions()
	opts.L1Capacity = 1
	o, err := New(opts)
	if err != nil {
		t.Fatalf("创建编排器失败: %v", err)
	}

	hot := baseKeyInput()
	hot.Extra = map[string]string{"case": "hot"}
	first, _ := o.Lookup(hot, CheckInput{Temperature: &zeroTemp})
	if err := o.Store(first.Key, []byte("hot"), "text/plain", false); err != nil {
		t.Fatalf("写入热点失败: %v", err)
	}
	// 第二次访问经 L2 提升到 L1，第三次访问使它比候选项更热。
	if got, _ := o.Lookup(hot, CheckInput{Temperature: &zeroTemp}); got.Layer != "L2" {
		t.Fatalf("热点第二次访问应来自 L2，实际 %s", got.Layer)
	}
	if got, _ := o.Lookup(hot, CheckInput{Temperature: &zeroTemp}); got.Layer != "L1" {
		t.Fatalf("热点第三次访问应来自 L1，实际 %s", got.Layer)
	}

	cold := baseKeyInput()
	cold.Extra = map[string]string{"case": "cold"}
	first, _ = o.Lookup(cold, CheckInput{Temperature: &zeroTemp})
	if err := o.Store(first.Key, []byte("cold"), "text/plain", false); err != nil {
		t.Fatalf("写入低频候选失败: %v", err)
	}
	if got, _ := o.Lookup(cold, CheckInput{Temperature: &zeroTemp}); got.Layer != "L2" {
		t.Fatalf("低频候选应停留在 L2，实际 %s", got.Layer)
	}

	if got, _ := o.Lookup(hot, CheckInput{Temperature: &zeroTemp}); got.Layer != "L1" {
		t.Errorf("频率更高的 L1 热点不应被低频候选挤掉，实际 %s", got.Layer)
	}
	if st := o.Stats(); st.L1Rejected == 0 {
		t.Error("应记录至少一次 L1 准入拒绝")
	}
}

func TestAdmissionCanBeDisabledForBaseline(t *testing.T) {
	opts := DefaultOptions()
	opts.L1Admission.Enabled = false
	o, err := New(opts)
	if err != nil {
		t.Fatalf("创建编排器失败: %v", err)
	}

	in := baseKeyInput()
	lookup, _ := o.Lookup(in, CheckInput{Temperature: &zeroTemp})
	if err := o.Store(lookup.Key, []byte("v"), "text/plain", false); err != nil {
		t.Fatalf("写入失败: %v", err)
	}
	if got, _ := o.Lookup(in, CheckInput{Temperature: &zeroTemp}); !got.Hit || got.Layer != "L1" {
		t.Errorf("关闭准入时应恢复直写 L1 基线，实际 hit=%v layer=%s", got.Hit, got.Layer)
	}
}
