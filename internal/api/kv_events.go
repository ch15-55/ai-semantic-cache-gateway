package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/prefix"
)

// StartKVEvents binds the directory to the initial topology before serving.
func (s *Server) StartKVEvents(ctx context.Context) func() {
	cfg := s.cfg.Load()
	if s.affinity == nil || !cfg.Prefix.KVEvents.Enabled {
		return func() {}
	}
	conf := cfg.Prefix.KVEvents
	dir := s.affinity.dir
	opts := prefix.KVEventsOptions{
		Push:               conf.Mode == "push",
		Reconnect:          conf.ReconnectInterval(),
		Stale:              conf.StaleInterval(),
		ChurnHalfLife:      time.Duration(conf.ChurnHalfLifeMS) * time.Millisecond,
		MaxConfirmedBlocks: conf.MaxConfirmedBlocks,
		NativeHasher:       prefix.NewHTTPNativeBlockHasher(conf.NativeHasherURL, conf.NativeHasherToken),
	}
	if s.metrics != nil {
		opts.Observe = s.metrics.RegisterPrefixKVEvents(func(yield func(string, int, bool)) {
			for _, status := range dir.KVEvents().Status() {
				yield(status.InstanceID, status.ConfirmedBlocks, status.Connected)
			}
		})
	}
	events := dir.EnableKVEvents(ctx, opts)
	s.syncKVEventTargets(cfg.Models)
	return events.Close
}

func (s *Server) kvEvents() *prefix.KVEvents {
	if s.affinity == nil {
		return nil
	}
	return s.affinity.dir.KVEvents()
}

func (s *Server) syncKVEventTargets(models []config.ModelConfig) {
	events := s.kvEvents()
	if events == nil {
		return
	}
	var targets []prefix.KVEventTarget
	for _, model := range models {
		for _, endpoint := range model.Endpoints {
			target := prefix.KVEventTarget{
				InstanceID: endpoint.ID, RouteModel: model.Name, EngineModel: model.BackendModel,
				Revision: model.CacheRevision, BackendURL: endpoint.URL,
			}
			if !events.PushEnabled() {
				target.StreamURL = endpoint.KVEventsURL
				if target.StreamURL == "" {
					target.StreamURL = strings.TrimRight(endpoint.URL, "/") + "/admin/kv-events"
				}
				upstream, upstreamErr := url.Parse(endpoint.URL)
				stream, streamErr := url.Parse(target.StreamURL)
				if upstreamErr == nil && streamErr == nil && upstream.Scheme == stream.Scheme && strings.EqualFold(upstream.Host, stream.Host) {
					target.APIKey = endpoint.APIKey
				}
			}
			targets = append(targets, target)
		}
	}
	events.SetTargets(targets)
}

func (s *Server) handleAdminKVEvents(w http.ResponseWriter, r *http.Request) {
	if err := s.authorizeAdmin(r); err != nil {
		WriteError(w, err)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	const readTimeout = 5 * time.Second
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(time.Now().Add(readTimeout))
	defer controller.SetReadDeadline(time.Time{})
	r.Body = http.MaxBytesReader(w, r.Body, prefix.MaxKVEventBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			WriteError(w, ErrBodyTooLarge(prefix.MaxKVEventBytes))
		} else {
			WriteError(w, ErrBadJSON("cannot read KV event"))
		}
		return
	}
	var event prefix.KVEvent
	if err := json.Unmarshal(body, &event); err != nil {
		WriteError(w, ErrBadJSON("invalid KV event JSON"))
		return
	}
	err = s.kvEvents().Push(event)
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, prefix.ErrKVEventOrder), errors.Is(err, prefix.ErrKVEventLimit):
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		writeJSON(w, map[string]string{"error": err.Error()})
	default:
		WriteError(w, ErrBadJSON(err.Error()))
	}
}
