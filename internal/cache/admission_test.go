package cache

import (
	"strconv"
	"sync"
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

func TestTinyLFUConcurrentShards(t *testing.T) {
	opts := DefaultL1AdmissionOptions()
	opts.Counters++
	sketch := newTinyLFU(opts)
	keys := make(map[*tinyLFUShard]string)
	for i := 0; i < 4096; i++ {
		key := strconv.Itoa(i)
		keys[sketch.shard(fnv1a64(key))] = key
	}
	if len(keys) != tinyLFUShards {
		t.Fatalf("spread reached %d shards, want %d", len(keys), tinyLFUShards)
	}
	total := 0
	for shard := range keys {
		total += len(shard.counters)
	}
	if total != tinyLFURows*opts.Counters {
		t.Fatalf("counter total %d exceeds configured layout", total)
	}

	var workers sync.WaitGroup
	start := make(chan struct{})
	for _, key := range keys {
		for range 4 {
			workers.Go(func() {
				<-start
				for range 128 {
					sketch.Increment(key)
					sketch.Estimate(key)
				}
			})
		}
	}
	close(start)
	workers.Wait()
	for _, key := range keys {
		if n := sketch.Estimate(key); n != 512 {
			t.Fatalf("frequency %d for %q, want 512", n, key)
		}
	}

	workers.Go(sketch.Reset)
	for _, key := range keys {
		workers.Go(func() {
			sketch.Increment(key)
			sketch.Estimate(key)
		})
	}
	workers.Wait()
	sketch.Reset()
	for _, key := range keys {
		if n := sketch.Estimate(key); n != 0 {
			t.Fatalf("retained frequency %d after reset", n)
		}
	}

	one := keys[&sketch.shards[0]]
	two := keys[&sketch.shards[1]]
	sketch.Increment(two)
	for range sketch.resetAfter {
		sketch.Increment(one)
	}
	if a, b := sketch.Estimate(one), sketch.Estimate(two); a != sketch.resetAfter/2 || b != 1 {
		t.Fatalf("unexpected independent aging: %d, %d", a, b)
	}
}
