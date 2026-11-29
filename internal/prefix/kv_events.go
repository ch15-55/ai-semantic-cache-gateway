package prefix

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	// MaxKVEventBytes includes a snapshot of up to 65,536 canonical block hashes.
	MaxKVEventBytes  = 2 << 20
	MaxKVEventBlocks = 65536
	maxKVDeltaBlocks = 4096
)

type KVEventType string

const (
	BlockStored        KVEventType = "BlockStored"
	BlockRemoved       KVEventType = "BlockRemoved"
	AllBlocksCleared   KVEventType = "AllBlocksCleared"
	NativeBlocksMapped KVEventType = "NativeBlocksMapped"
)

// KVEvent is the HTTP representation of an ordered engine KV event.
// A BlockStored snapshot atomically replaces the instance's resident blocks.
type KVEvent struct {
	Type        KVEventType `json:"type"`
	InstanceID  string      `json:"instance_id"`
	Model       string      `json:"model"`
	BlockHashes []string    `json:"block_hashes,omitempty"`
	TimestampNS int64       `json:"timestamp_ns"`
	Snapshot    bool        `json:"snapshot,omitempty"`
	BlockHash   string      `json:"block_hash,omitempty"`
	Revision    string      `json:"revision,omitempty"`
	Native      bool        `json:"native,omitempty"`
}

func (e KVEvent) validate() error {
	if strings.TrimSpace(e.InstanceID) == "" || strings.TrimSpace(e.Model) == "" || e.TimestampNS <= 0 {
		return errors.New("instance_id, model and positive timestamp_ns are required")
	}
	if e.Type != NativeBlocksMapped && (e.BlockHash != "" || e.Revision != "") {
		return errors.New("mapping fields require NativeBlocksMapped")
	}
	switch e.Type {
	case NativeBlocksMapped:
		if !e.Native || e.Snapshot || len(e.BlockHashes) == 0 || len(e.BlockHashes) > maxKVDeltaBlocks ||
			e.Revision == "" || !validKVBlockHash(e.BlockHash, "block:") {
			return ErrKVEventMapping
		}
		seen := make(map[string]struct{}, len(e.BlockHashes))
		for _, key := range e.BlockHashes {
			seen[key] = struct{}{}
		}
		if len(seen) != len(e.BlockHashes) {
			return ErrKVEventMapping
		}
	case BlockStored, BlockRemoved:
		limit := maxKVDeltaBlocks
		if e.Snapshot && e.Type == BlockStored {
			limit = MaxKVEventBlocks
		} else if e.Snapshot || len(e.BlockHashes) == 0 {
			return errors.New("a delta needs block_hashes and only BlockStored may be a snapshot")
		}
		if len(e.BlockHashes) > limit {
			return fmt.Errorf("event has more than %d block hashes", limit)
		}
	case AllBlocksCleared:
		if len(e.BlockHashes) != 0 || e.Snapshot {
			return errors.New("AllBlocksCleared has no block hashes or snapshot flag")
		}
	default:
		return errors.New("unknown KV event type")
	}
	namespace := "block:"
	if e.Native {
		namespace = "native:"
	}
	for _, key := range e.BlockHashes {
		if !validKVBlockHash(key, namespace) {
			return errors.New("block_hashes must use RouteCache block keys")
		}
	}
	return nil
}

func validKVBlockHash(key, namespace string) bool {
	hash, ok := strings.CutPrefix(key, namespace)
	return ok && len(hash) != 0 && (len(hash) <= 16 || len(hash) == 64) &&
		!strings.ContainsFunc(hash, func(r rune) bool {
			return (r < '0' || r > '9') && (r < 'a' || r > 'f')
		})
}

// KVEventTarget binds a publisher to a configured route and engine identity.
type KVEventTarget struct {
	InstanceID, RouteModel, EngineModel, Revision string
	BackendURL, StreamURL, APIKey                 string
}

type KVEventStatus struct {
	InstanceID      string  `json:"instance_id"`
	Model           string  `json:"model"`
	Connected       bool    `json:"connected"`
	ConfirmedBlocks int     `json:"confirmed_blocks"`
	ChurnPressure   float64 `json:"churn_pressure,omitempty"`
}

type KVEventsOptions struct {
	Push               bool
	Reconnect, Stale   time.Duration
	ChurnHalfLife      time.Duration
	MaxConfirmedBlocks int
	Observe            func(instance, kind string, blocks int, lag time.Duration)
	NativeHasher       NativeBlockHasher
}

type KVEvents struct {
	ctx    context.Context
	cancel context.CancelFunc
	opts   KVEventsOptions
	mu     sync.RWMutex
	wg     sync.WaitGroup
	// Only configured IDs can allocate confirmed state.
	instances map[string]*kvEventInstance
	models    map[string]string
	streams   *kvEventSubscriber
}

type kvEventInstance struct {
	KVEventTarget
	cancel        context.CancelFunc
	resident      map[string]struct{}
	mappings      map[string][]string
	mappingRefs   int
	lastSeen      time.Time
	lastTimestamp int64
	native        bool
	churn         kvChurn
}

func (in *kvEventInstance) resetInventory() {
	in.resident, in.mappings, in.mappingRefs = nil, nil, 0
	in.lastSeen = time.Time{}
}

// EnableKVEvents is called once during directory assembly, before serving.
func (d *Directory) EnableKVEvents(ctx context.Context, opts KVEventsOptions) *KVEvents {
	if opts.Stale <= 0 {
		opts.Stale = 5 * time.Second
	}
	if opts.Reconnect <= 0 {
		opts.Reconnect = 250 * time.Millisecond
	}
	if opts.MaxConfirmedBlocks <= 0 || opts.MaxConfirmedBlocks > MaxKVEventBlocks {
		opts.MaxConfirmedBlocks = MaxKVEventBlocks
	}
	if opts.ChurnHalfLife <= 0 {
		opts.ChurnHalfLife = 3 * time.Second
	}
	ctx, cancel := context.WithCancel(ctx)
	k := &KVEvents{ctx: ctx, cancel: cancel, opts: opts, instances: make(map[string]*kvEventInstance)}
	if !opts.Push {
		k.streams = newKVEventSubscriber()
	}
	d.kvEvents = k
	return k
}

func (d *Directory) KVEvents() *KVEvents { return d.kvEvents }

func (k *KVEvents) PushEnabled() bool { return k != nil && k.opts.Push }

// SetTargets reconciles subscriptions when an endpoint is added, removed or replaced.
// Workers from a previous target cannot write to the replacement's view.
func (k *KVEvents) SetTargets(targets []KVEventTarget) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.ctx.Err() != nil {
		return
	}
	next := make(map[string]*kvEventInstance, len(targets))
	models := make(map[string]string)
	for _, target := range targets {
		in := k.instances[target.InstanceID]
		if in == nil || in.KVEventTarget != target {
			in = &kvEventInstance{KVEventTarget: target}
			if k.streams != nil && target.StreamURL != "" {
				ctx, cancel := context.WithCancel(k.ctx)
				in.cancel = cancel
				k.wg.Go(func() { k.runStream(ctx, in) })
			}
		}
		next[target.InstanceID] = in
		models[target.RouteModel] = target.EngineModel
	}
	for id, in := range k.instances {
		if next[id] != in && in.cancel != nil {
			in.cancel()
		}
	}
	k.instances, k.models = next, models
}

func (k *KVEvents) Close() {
	k.mu.Lock()
	k.cancel()
	k.mu.Unlock()
	k.wg.Wait()
	if k.streams != nil {
		k.streams.client.CloseIdleConnections()
	}
}

var (
	ErrKVEventTarget  = errors.New("unknown KV event instance or engine model")
	ErrKVEventOrder   = errors.New("timestamp_ns must increase per instance and model")
	ErrKVEventLimit   = errors.New("confirmed block limit exceeded")
	ErrKVEventMapping = errors.New("invalid native block mapping, inactive inventory or revision mismatch")
)

func (k *KVEvents) Push(event KVEvent) error {
	if !k.PushEnabled() {
		return ErrKVEventTarget
	}
	if err := event.validate(); err != nil {
		return err
	}
	k.mu.RLock()
	in := k.instances[event.InstanceID]
	k.mu.RUnlock()
	return k.apply(in, event, time.Now())
}

func (k *KVEvents) apply(in *kvEventInstance, event KVEvent, received time.Time) error {
	if in == nil || in.InstanceID != event.InstanceID || in.EngineModel != event.Model {
		return ErrKVEventTarget
	}
	var snapshot map[string]struct{}
	if event.Snapshot {
		snapshot = make(map[string]struct{}, min(len(event.BlockHashes), k.opts.MaxConfirmedBlocks+1))
		for _, key := range event.BlockHashes {
			snapshot[key] = struct{}{}
			if len(snapshot) > k.opts.MaxConfirmedBlocks {
				break
			}
		}
	}
	k.mu.Lock()
	err := k.applyLocked(in, event, snapshot, received)
	k.mu.Unlock()
	if err == nil && !event.Snapshot && event.Type != NativeBlocksMapped && k.opts.Observe != nil {
		kind := "cleared"
		switch event.Type {
		case BlockStored:
			kind = "stored"
		case BlockRemoved:
			kind = "removed"
		}
		k.opts.Observe(event.InstanceID, kind, len(event.BlockHashes), max(0, received.Sub(time.Unix(0, event.TimestampNS))))
	}
	return err
}

func (k *KVEvents) applyLocked(in *kvEventInstance, event KVEvent, snapshot map[string]struct{}, received time.Time) error {
	if k.instances[in.InstanceID] != in || k.ctx.Err() != nil {
		return ErrKVEventTarget
	}
	if event.TimestampNS <= in.lastTimestamp {
		// A late delta can include a removal unrelated to the newer event.
		// Drop the unsynchronized view until we receive fresh evidence.
		if event.TimestampNS < in.lastTimestamp {
			in.resetInventory()
		}
		return ErrKVEventOrder
	}
	if event.Type == NativeBlocksMapped {
		if err := k.registerNativeBlockMapping(in, event, received); err != nil {
			return err
		}
		in.lastTimestamp = event.TimestampNS
		return nil
	}
	if !k.fresh(in, received) || in.native != event.Native {
		in.resetInventory()
	}
	in.native = event.Native
	in.lastTimestamp = event.TimestampNS
	active := len(in.resident)
	switch {
	case event.Snapshot:
		in.resident = snapshot
	case event.Type == BlockStored:
		if in.resident == nil {
			in.resident = make(map[string]struct{})
		}
		for _, key := range event.BlockHashes {
			in.resident[key] = struct{}{}
			if len(in.resident) > k.opts.MaxConfirmedBlocks {
				break
			}
		}
	case event.Type == BlockRemoved:
		for _, key := range event.BlockHashes {
			delete(in.resident, key)
		}
	case event.Type == AllBlocksCleared:
		in.resident = nil
	}
	if len(in.resident) > k.opts.MaxConfirmedBlocks {
		in.resetInventory()
		return ErrKVEventLimit
	}
	if !event.Snapshot {
		in.churn.observe(event.Type, len(event.BlockHashes), active, received, k.opts.ChurnHalfLife)
	}
	in.lastSeen = received
	return nil
}

func (k *KVEvents) fresh(in *kvEventInstance, now time.Time) bool {
	return !in.lastSeen.IsZero() && now.Sub(in.lastSeen) < k.opts.Stale && k.ctx.Err() == nil
}

func (k *KVEvents) engineModel(routeModel string) string {
	k.mu.RLock()
	defer k.mu.RUnlock()
	return k.models[routeModel]
}

func (k *KVEvents) weight(chain BlockChain, id string, now time.Time) (float64, bool) {
	k.mu.RLock()
	defer k.mu.RUnlock()
	in := k.instances[id]
	if in == nil || in.RouteModel != chain.model || !k.fresh(in, now) {
		return 0, false
	}
	if in.native {
		return in.nativeWeight(chain)
	}
	blocks := chain.blocks
	if in.EngineModel != chain.model {
		if in.EngineModel != chain.engineModel {
			return 0, false
		}
		blocks = chain.engineBlocks
	}
	runes := 0
	for _, block := range blocks {
		if _, ok := in.resident[block.key]; !ok {
			break
		}
		runes = block.runes
	}
	return float64(runes) / float64(chain.total), true
}

// An explicit mapping attests that the named RouteCache boundary is covered
// by the complete engine prefix from its first native block to its last.
func (k *KVEvents) registerNativeBlockMapping(in *kvEventInstance, event KVEvent, now time.Time) error {
	if !in.native || event.Revision != in.Revision || !k.fresh(in, now) ||
		!in.containsNativePrefix(event.BlockHashes) {
		return ErrKVEventMapping
	}
	refs := in.mappingRefs - len(in.mappings[event.BlockHash]) + len(event.BlockHashes)
	if refs > k.opts.MaxConfirmedBlocks {
		return ErrKVEventLimit
	}
	if in.mappings == nil {
		in.mappings = make(map[string][]string)
	}
	in.mappings[event.BlockHash] = append([]string(nil), event.BlockHashes...)
	in.mappingRefs = refs
	return nil
}

func (in *kvEventInstance) containsNativePrefix(hashes []string) bool {
	for _, hash := range hashes {
		if _, ok := in.resident[hash]; !ok {
			return false
		}
	}
	return true
}

func (in *kvEventInstance) nativeWeight(chain BlockChain) (float64, bool) {
	if native := chain.native; native != nil && native.EngineModel == in.EngineModel && native.Revision == in.Revision &&
		native.BlockSize > 0 && native.Tokens > 0 && native.Tokens/native.BlockSize == len(native.Hashes) {
		// vLLM recomputes the final prompt token even on a full prefix hit.
		reusable := native.Hashes
		if native.Tokens%native.BlockSize == 0 {
			reusable = reusable[:len(reusable)-1]
		}
		for i, hash := range reusable {
			if _, ok := in.resident[hash]; !ok {
				return float64(i*native.BlockSize) / float64(native.Tokens), true
			}
		}
		return float64(len(reusable)*native.BlockSize) / float64(native.Tokens), true
	}
	mapped := false
	for i := len(chain.blocks) - 1; i >= 0; i-- {
		block := chain.blocks[i]
		if hashes, known := in.mappings[block.key]; known {
			mapped = true
			if in.containsNativePrefix(hashes) {
				return float64(block.runes) / float64(chain.total), true
			}
		}
	}
	return 0, mapped
}

func (k *KVEvents) Status() []KVEventStatus {
	now := time.Now()
	k.mu.RLock()
	out := make([]KVEventStatus, 0, len(k.instances))
	for _, in := range k.instances {
		view := KVEventStatus{InstanceID: in.InstanceID, Model: in.EngineModel, Connected: k.fresh(in, now)}
		if in.churn.pressure > 0 {
			view.ChurnPressure = in.churn.pressure * in.churn.decay(now, k.opts.ChurnHalfLife)
		}
		if view.Connected {
			view.ConfirmedBlocks = len(in.resident)
		}
		out = append(out, view)
	}
	k.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].InstanceID < out[j].InstanceID })
	return out
}
