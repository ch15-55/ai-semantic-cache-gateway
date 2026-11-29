package cache

import "sync"

// L1AdmissionOptions controls the bounded TinyLFU-style admission gate in
// front of L1. It is intentionally separate from eviction: LRU still decides
// which resident is oldest, while this gate decides whether an L2 item is
// valuable enough to displace that resident.
type L1AdmissionOptions struct {
	// Enabled keeps the legacy write-through behaviour when false. It is useful
	// as an ablation baseline.
	Enabled bool
	// MinFrequency is the minimum recent estimated frequency required before an
	// entry can be copied from L2 into L1.
	MinFrequency int
	// Counters is the number of counters in each Count-Min Sketch row. Memory is
	// bounded by four rows times this value; it never grows with request keys.
	Counters int
	// ResetAfter sets the aggregate aging interval for evenly distributed
	// accesses. Each shard ages its counters after its share of accesses.
	ResetAfter int
}

// DefaultL1AdmissionOptions returns the conservative production defaults.
func DefaultL1AdmissionOptions() L1AdmissionOptions {
	return L1AdmissionOptions{
		Enabled:      true,
		MinFrequency: 2,
		Counters:     16 * 1024,
		ResetAfter:   100_000,
	}
}

// tinyLFU divides a bounded Count-Min Sketch into independently aged shards.
type tinyLFU struct {
	shards     []tinyLFUShard
	resetAfter int
}

type tinyLFUShard struct {
	mu       sync.Mutex
	counters []uint16
	accesses int
	_        [64]byte // Keep neighboring shard locks on separate cache lines.
}

const (
	tinyLFURows   = 4
	tinyLFUShards = 64
)

func newTinyLFU(opts L1AdmissionOptions) *tinyLFU {
	opts = normalizeL1AdmissionOptions(opts)
	if !opts.Enabled {
		return nil
	}
	shards := min(tinyLFUShards, opts.Counters)
	s := &tinyLFU{
		shards: make([]tinyLFUShard, shards),
		// Keep two accesses in the smallest aging window when the
		// aggregate setting permits it, so a cold key can gain frequency.
		resetAfter: min(opts.ResetAfter, max(2, 1+(opts.ResetAfter-1)/shards)),
	}
	counters := make([]uint16, tinyLFURows*opts.Counters)
	for i := range s.shards {
		width := opts.Counters / shards
		if i < opts.Counters%shards {
			width++
		}
		size := tinyLFURows * width
		s.shards[i].counters = counters[:size:size]
		counters = counters[size:]
	}
	return s
}

func normalizeL1AdmissionOptions(opts L1AdmissionOptions) L1AdmissionOptions {
	defaults := DefaultL1AdmissionOptions()
	if opts.MinFrequency <= 0 {
		opts.MinFrequency = defaults.MinFrequency
	}
	if opts.Counters <= 0 {
		opts.Counters = defaults.Counters
	}
	if opts.ResetAfter <= 0 {
		opts.ResetAfter = defaults.ResetAfter
	}
	return opts
}

// Increment records one cacheable lookup and returns the post-increment
// estimate. Count-Min overestimation is acceptable here: it can admit a few
// extra entries, but never affects response correctness.
func (s *tinyLFU) Increment(key string) int {
	if s == nil {
		return 0
	}
	h := fnv1a64(key)
	shard := s.shard(h)
	width := len(shard.counters) / tinyLFURows
	shard.mu.Lock()
	defer shard.mu.Unlock()

	min := int(^uint16(0))
	for row := 0; row < tinyLFURows; row++ {
		idx := tinyLFUIndex(h, row, width)
		if shard.counters[idx] < ^uint16(0) {
			shard.counters[idx]++
		}
		if n := int(shard.counters[idx]); n < min {
			min = n
		}
	}

	shard.accesses++
	if shard.accesses >= s.resetAfter {
		for i := range shard.counters {
			shard.counters[i] >>= 1
		}
		shard.accesses = 0
		// Halving commutes with the minimum of the updated counters.
		min >>= 1
	}
	return min
}

func (s *tinyLFU) shard(hash uint64) *tinyLFUShard {
	// Use high bits for shard selection. Row zero uses the low bits
	// of the same mix when its width is a power of two.
	return &s.shards[(mix64(hash)>>32)%uint64(len(s.shards))]
}

func (s *tinyLFU) Estimate(key string) int {
	if s == nil {
		return 0
	}
	h := fnv1a64(key)
	shard := s.shard(h)
	width := len(shard.counters) / tinyLFURows
	shard.mu.Lock()
	defer shard.mu.Unlock()
	min := int(^uint16(0))
	for row := 0; row < tinyLFURows; row++ {
		if n := int(shard.counters[tinyLFUIndex(h, row, width)]); n < min {
			min = n
		}
	}
	return min
}

func (s *tinyLFU) Reset() {
	if s == nil {
		return
	}
	// Explicit invalidation is rare. Acquire locks in a fixed order so
	// Reset remains atomic with respect to Increment and Estimate.
	for i := range s.shards {
		s.shards[i].mu.Lock()
	}
	for i := range s.shards {
		clear(s.shards[i].counters)
		s.shards[i].accesses = 0
	}
	for i := range s.shards {
		s.shards[i].mu.Unlock()
	}
}

func fnv1a64(v string) uint64 {
	const (
		offset = 14695981039346656037
		prime  = 1099511628211
	)
	h := uint64(offset)
	for i := 0; i < len(v); i++ {
		h ^= uint64(v[i])
		h *= prime
	}
	return h
}

func tinyLFUIndex(hash uint64, row, width int) int {
	return row*width + int(mix64(hash+uint64(row)*0x9e3779b97f4a7c15)%uint64(width))
}

func mix64(v uint64) uint64 {
	v ^= v >> 30
	v *= 0xbf58476d1ce4e5b9
	v ^= v >> 27
	v *= 0x94d049bb133111eb
	return v ^ (v >> 31)
}
