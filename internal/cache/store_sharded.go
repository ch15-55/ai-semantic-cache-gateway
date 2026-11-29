package cache

import (
	"bytes"
	"container/list"
	"errors"
	"hash/maphash"
	"sync"
	"time"
)

const (
	windowSegment = iota
	probationSegment
	protectedSegment
)

type shardedL1 struct {
	seed          maphash.Seed
	shards        []l1Shard
	maxEntryBytes int64
	ttl           time.Duration
	compress      bool
	tags          *tagIndex
}

type l1Shard struct {
	mu                   sync.Mutex
	items                map[string]*list.Element
	lists                [3]list.List
	frequency            l1Sketch
	capacity, windowSize int
	protectedSize        int
	maxBytes, usedBytes  int64
	stats                StoreStats
	admissions, rejected int64
	tags                 *tagIndex
}

type l1Resident struct {
	key     string
	entry   Entry
	weight  int64
	segment int
	zstd    bool
}

func newShardedL1(opts Options, admission L1AdmissionOptions) (*shardedL1, error) {
	n := opts.L1Shards
	if n <= 0 || n > 256 || n&(n-1) != 0 || opts.L1Capacity < n ||
		opts.L1MaxEntryBytes <= 0 || opts.L1MaxEntryBytes > opts.L1MaxBytes/int64(n) {
		return nil, errors.New("invalid sharded L1 capacity")
	}
	store := &shardedL1{
		seed: maphash.MakeSeed(), shards: make([]l1Shard, n),
		maxEntryBytes: opts.L1MaxEntryBytes, ttl: opts.L1TTL, compress: opts.L1Compress,
	}
	admission.Counters = max(16, admission.Counters/n)
	admission.ResetAfter = max(1, admission.ResetAfter/n)
	for i := range store.shards {
		s := &store.shards[i]
		s.capacity = opts.L1Capacity / n
		if i < opts.L1Capacity%n {
			s.capacity++
		}
		s.windowSize = max(1, s.capacity/100)
		s.protectedSize = (s.capacity - s.windowSize) * 4 / 5
		s.maxBytes = opts.L1MaxBytes / int64(n)
		s.items = make(map[string]*list.Element)
		s.frequency = l1Sketch{
			counters: make([]byte, tinyLFURows*admission.Counters/2),
			width:    admission.Counters, resetAfter: admission.ResetAfter,
		}
	}
	return store, nil
}

func (s *shardedL1) shard(key string) *l1Shard {
	return &s.shards[maphash.String(s.seed, key)&uint64(len(s.shards)-1)]
}

// l1Sketch keeps two saturating four-bit counters per byte under the shard lock.
type l1Sketch struct {
	counters                   []byte
	width, resetAfter, samples int
}

func (s *l1Sketch) Increment(key string) {
	h := fnv1a64(key)
	for row := range tinyLFURows {
		i := tinyLFUIndex(h, row, s.width)
		shift := uint((i & 1) * 4)
		if (s.counters[i/2]>>shift)&0xf < 0xf {
			s.counters[i/2] += 1 << shift
		}
	}
	s.samples++
	if s.samples >= s.resetAfter {
		for i := range s.counters {
			s.counters[i] = (s.counters[i] >> 1) & 0x77
		}
		s.samples = 0
	}
}

func (s *l1Sketch) Estimate(key string) byte {
	h := fnv1a64(key)
	count := byte(0xf)
	for row := range tinyLFURows {
		i := tinyLFUIndex(h, row, s.width)
		count = min(count, (s.counters[i/2]>>uint((i&1)*4))&0xf)
	}
	return count
}

func (s *l1Sketch) Reset() {
	clear(s.counters)
	s.samples = 0
}

func (s *shardedL1) Name() string { return "L1" }

func (s *shardedL1) Get(key string) (*Entry, bool) {
	entry, compressed, ok := s.getResident(key)
	if !ok {
		return nil, false
	}
	if compressed {
		value, err := decodeCacheZstd(entry.Value)
		if err != nil {
			return nil, false
		}
		entry.Value = value
	}
	return &entry, true
}

func (s *shardedL1) getResident(key string) (Entry, bool, bool) {
	shard := s.shard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	shard.frequency.Increment(key)
	el := shard.items[key]
	if el == nil {
		shard.stats.Misses++
		return Entry{}, false, false
	}
	item := el.Value.(*l1Resident)
	if item.entry.Expired(time.Now()) {
		shard.remove(el)
		shard.stats.Expired++
		shard.stats.Misses++
		return Entry{}, false, false
	}
	if item.segment == probationSegment && shard.protectedSize > 0 {
		shard.move(el, protectedSegment)
		if protected := &shard.lists[protectedSegment]; protected.Len() > shard.protectedSize {
			shard.move(protected.Back(), probationSegment)
		}
	} else {
		shard.lists[item.segment].MoveToFront(el)
	}
	item.entry.Hits++
	shard.stats.Hits++
	return item.entry, item.zstd, true
}

func (s *shardedL1) Set(key string, entry *Entry) error {
	if entry == nil {
		return errors.New("entry is required")
	}
	// Account for the retained backing buffer and the index/list metadata.
	overhead := int64(len(key)+len(entry.ContentType)) + 192 + entry.tags.residentBytes()
	if int64(len(entry.Value))+overhead > s.maxEntryBytes {
		return s.Delete(key)
	}
	item := &l1Resident{key: key, entry: *entry, segment: windowSegment}
	if s.compress {
		if encoded := encodeCacheZstd(entry.Value); encoded != nil {
			item.entry.Value = bytes.Clone(encoded)
			item.zstd = true
		}
	}
	item.weight = int64(cap(item.entry.Value)) + overhead
	if item.weight > s.maxEntryBytes {
		return s.Delete(key)
	}
	shard := s.shard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if s.ttl > 0 && item.entry.ExpiresAt.IsZero() {
		item.entry.ExpiresAt = item.entry.StoredAt.Add(s.ttl)
	}
	if old := shard.items[key]; old != nil {
		shard.remove(old)
	}
	if !shard.insert(item) {
		return errTagCapacity
	}
	window := &shard.lists[windowSegment]
	for window.Len() > shard.windowSize || shard.usedBytes > shard.maxBytes || len(shard.items) > shard.capacity {
		el := window.Back()
		candidate := el.Value.(*l1Resident)
		shard.remove(el)
		shard.admit(candidate)
	}
	return nil
}

func (s *l1Shard) admit(candidate *l1Resident) {
	var victims []*list.Element
	freeBytes, freeEntries := s.maxBytes-s.usedBytes, s.capacity-len(s.items)
	now := time.Now()
	frequency := s.frequency.Estimate(candidate.key)
	for _, segment := range []int{probationSegment, protectedSegment} {
		for el := s.lists[segment].Back(); el != nil && (freeBytes < candidate.weight || freeEntries < 1); el = el.Prev() {
			victim := el.Value.(*l1Resident)
			if !victim.entry.Expired(now) && frequency <= s.frequency.Estimate(victim.key) {
				s.rejected++
				return
			}
			victims = append(victims, el)
			freeBytes += victim.weight
			freeEntries++
		}
	}
	if freeBytes < candidate.weight || freeEntries < 1 {
		s.rejected++
		return
	}
	for _, victim := range victims {
		if victim.Value.(*l1Resident).entry.Expired(now) {
			s.stats.Expired++
		} else {
			s.stats.Evictions++
		}
		s.remove(victim)
	}
	candidate.segment = probationSegment
	if s.insert(candidate) {
		s.admissions++
	}
}

func (s *l1Shard) insert(item *l1Resident) bool {
	if !s.tags.add(item.key, item.entry.tags.set()) {
		return false
	}
	s.items[item.key] = s.lists[item.segment].PushFront(item)
	s.usedBytes += item.weight
	return true
}

func (s *l1Shard) remove(el *list.Element) {
	item := el.Value.(*l1Resident)
	s.tags.remove(item.key, item.entry.tags.set())
	s.lists[item.segment].Remove(el)
	delete(s.items, item.key)
	s.usedBytes -= item.weight
}

func (s *l1Shard) move(el *list.Element, segment int) {
	item := el.Value.(*l1Resident)
	s.lists[item.segment].Remove(el)
	item.segment = segment
	s.items[item.key] = s.lists[segment].PushFront(item)
}

func (s *shardedL1) Delete(key string) error {
	s.deleteKey(key)
	return nil
}

func (s *shardedL1) deleteKey(key string) bool {
	shard := s.shard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if el := shard.items[key]; el != nil {
		shard.remove(el)
		return true
	}
	return false
}

func (s *shardedL1) deleteTags(tags tagSet) int {
	deleted := 0
	for key := range s.tags.members(tags) {
		if s.deleteKey(key) {
			deleted++
		}
	}
	return deleted
}

func (s *shardedL1) Stats() StoreStats {
	total, _, _ := s.statsSnapshot()
	return total
}

func (s *shardedL1) statsSnapshot() (total StoreStats, admissions, rejected int64) {
	for i := range s.shards {
		shard := &s.shards[i]
		shard.mu.Lock()
		total.Entries += len(shard.items)
		total.Hits += shard.stats.Hits
		total.Misses += shard.stats.Misses
		total.Expired += shard.stats.Expired
		total.Evictions += shard.stats.Evictions
		admissions += shard.admissions
		rejected += shard.rejected
		shard.mu.Unlock()
	}
	return total, admissions, rejected
}

func (s *shardedL1) PurgeAll() int {
	var count int
	for i := range s.shards {
		shard := &s.shards[i]
		shard.mu.Lock()
		count += len(shard.items)
		if shard.tags != nil {
			for key, el := range shard.items {
				shard.tags.remove(key, el.Value.(*l1Resident).entry.tags.set())
			}
		}
		shard.items = make(map[string]*list.Element)
		for j := range shard.lists {
			shard.lists[j].Init()
		}
		shard.usedBytes = 0
		shard.stats = StoreStats{}
		shard.admissions, shard.rejected = 0, 0
		shard.frequency.Reset()
		shard.mu.Unlock()
	}
	return count
}

func (s *shardedL1) PurgeExpired() int {
	now := time.Now()
	return s.removeMatching(func(entry Entry) bool { return entry.Expired(now) }, true)
}

func (s *shardedL1) invalidateModelScope(scope string) int {
	return s.removeMatching(func(entry Entry) bool { return entry.modelScope == scope }, false)
}

func (s *shardedL1) removeMatching(match func(Entry) bool, expired bool) int {
	count := 0
	for i := range s.shards {
		shard := &s.shards[i]
		shard.mu.Lock()
		for _, el := range shard.items {
			if match(el.Value.(*l1Resident).entry) {
				shard.remove(el)
				count++
				if expired {
					shard.stats.Expired++
				}
			}
		}
		shard.mu.Unlock()
	}
	return count
}

func (s *shardedL1) hotKeys() []hotKey {
	var keys []hotKey
	for i := range s.shards {
		shard := &s.shards[i]
		shard.mu.Lock()
		for key, el := range shard.items {
			keys = append(keys, hotKey{key, el.Value.(*l1Resident).entry.Hits})
		}
		shard.mu.Unlock()
	}
	return keys
}
