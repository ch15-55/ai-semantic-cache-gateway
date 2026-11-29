package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"time"

	"maas-smart-gateway/internal/prefix"
)

const (
	mockKVSubscriberLimit = 16
	mockKVEventQueueSize  = 128
)

// The engine's prefixMu covers both the physical LRU and its event feed.
type mockKVEvents struct {
	clients       map[*mockKVEventClient]struct{}
	owners        map[string]string
	lastTimestamp int64
	closed        bool
	stats         mockKVEventStats
}

type mockKVEventClient struct {
	events chan prefix.KVEvent
	done   chan struct{}
}

type mockKVEventStats struct {
	StoredEvents  int64 `json:"stored_events"`
	RemovedEvents int64 `json:"removed_events"`
	RemovedBlocks int64 `json:"removed_blocks"`
	ClearedEvents int64 `json:"cleared_events"`
	Resident      int   `json:"resident_blocks"`
	Subscribers   int   `json:"subscribers"`
}

func newMockKVEvents() *mockKVEvents {
	return &mockKVEvents{
		clients: make(map[*mockKVEventClient]struct{}),
		owners:  make(map[string]string),
	}
}

func (e *Engine) newKVEventLocked(kind prefix.KVEventType, model string, keys []string) prefix.KVEvent {
	k := e.kvEvents
	k.lastTimestamp = max(time.Now().UnixNano(), k.lastTimestamp+1)
	return prefix.KVEvent{Type: kind, InstanceID: e.nodeID, Model: model, BlockHashes: keys, TimestampNS: k.lastTimestamp}
}

func (e *Engine) emitKVEventLocked(kind prefix.KVEventType, model string, keys []string) {
	k := e.kvEvents
	switch kind {
	case prefix.BlockStored:
		k.stats.StoredEvents++
	case prefix.BlockRemoved:
		k.stats.RemovedEvents++
		k.stats.RemovedBlocks += int64(len(keys))
	case prefix.AllBlocksCleared:
		k.stats.ClearedEvents++
	}
	if len(k.clients) == 0 {
		return
	}
	event := e.newKVEventLocked(kind, model, keys)
	for client := range k.clients {
		select {
		case client.events <- event:
		default:
			// Dropping a delta would leave a false resident entry. EOF
			// forces a bounded reconnect and a new LRU snapshot.
			delete(k.clients, client)
			close(client.done)
		}
	}
}

func (e *Engine) resetKVEventsLocked() {
	k := e.kvEvents
	if k == nil {
		return
	}
	models := map[string]struct{}{e.metricsModelName(): {}}
	for _, model := range k.owners {
		models[model] = struct{}{}
	}
	clear(k.owners)
	k.stats = mockKVEventStats{}
	for model := range models {
		e.emitKVEventLocked(prefix.AllBlocksCleared, model, nil)
	}
}

func (e *Engine) kvEventStats() mockKVEventStats {
	e.prefixMu.Lock()
	defer e.prefixMu.Unlock()
	view := e.kvEvents.stats
	view.Resident = len(e.prefixBlockEntries)
	view.Subscribers = len(e.kvEvents.clients)
	return view
}

func (e *Engine) subscribeKVEvents(client *mockKVEventClient) ([]prefix.KVEvent, bool) {
	e.prefixMu.Lock()
	defer e.prefixMu.Unlock()
	k := e.kvEvents
	if k.closed || len(k.clients) >= mockKVSubscriberLimit {
		return nil, false
	}
	byModel := map[string][]string{e.metricsModelName(): nil}
	for key, model := range k.owners {
		byModel[model] = append(byModel[model], key)
	}
	initial := make([]prefix.KVEvent, 0, len(byModel))
	for model, keys := range byModel {
		slices.Sort(keys)
		event := e.newKVEventLocked(prefix.BlockStored, model, keys)
		event.Snapshot = true
		initial = append(initial, event)
	}
	k.clients[client] = struct{}{}
	return initial, true
}

func (e *Engine) closeKVEvents() {
	if e.kvEvents == nil {
		return
	}
	e.prefixMu.Lock()
	defer e.prefixMu.Unlock()
	e.kvEvents.closed = true
	for client := range e.kvEvents.clients {
		close(client.done)
	}
	clear(e.kvEvents.clients)
}

func (e *Engine) handleKVEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	client := &mockKVEventClient{events: make(chan prefix.KVEvent, mockKVEventQueueSize), done: make(chan struct{})}
	initial, ok := e.subscribeKVEvents(client)
	if !ok {
		http.Error(w, "KV event stream unavailable", http.StatusServiceUnavailable)
		return
	}
	defer func() {
		e.prefixMu.Lock()
		delete(e.kvEvents.clients, client)
		e.prefixMu.Unlock()
	}()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	controller := http.NewResponseController(w)
	defer controller.SetWriteDeadline(time.Time{})
	send := func(event *prefix.KVEvent) bool {
		_ = controller.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if event == nil {
			_, err := fmt.Fprint(w, ": heartbeat\n\n")
			return err == nil && controller.Flush() == nil
		}
		data, err := json.Marshal(event)
		if err != nil {
			return false
		}
		_, err = fmt.Fprintf(w, "data: %s\n\n", data)
		return err == nil && controller.Flush() == nil
	}
	for _, event := range initial {
		if !send(&event) {
			return
		}
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-client.done:
			return
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if !send(nil) {
				return
			}
		case event := <-client.events:
			select {
			case <-client.done:
				return
			default:
			}
			if !send(&event) {
				return
			}
		}
	}
}
