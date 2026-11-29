package registry

import (
	"maps"
	"slices"
	"time"
)

type routingIndex struct {
	byModel map[string][]*Instance
	byID    map[string]*Instance
}

// Topology writers publish after all model members have been updated.
func (r *Registry) publishRoutingIndexLocked() {
	next := &routingIndex{byID: maps.Clone(r.byID), byModel: make(map[string][]*Instance, len(r.byModel))}
	for model, instances := range r.byModel {
		next.byModel[model] = slices.Clone(instances)
	}
	r.routingIndex.Store(next)
	r.topologyEpoch.Add(1)
}

// RoutingInstances returns caller-owned views of the published routing state.
// An overlapping topology edit takes the ordinary snapshot path so a model's
// returned instances always share the same topology generation.
func (r *Registry) RoutingInstances(model string) []InstanceView {
	epoch := r.topologyEpoch.Load()
	index := r.routingIndex.Load()
	if index == nil || epoch%2 != 0 {
		return r.Instances(model)
	}
	instances := index.byModel[model]
	views := make([]InstanceView, 0, len(instances))
	var history []float64
	for _, in := range instances {
		view := *in.routingView.Load()
		if work := in.liveWork.Load(); work != nil {
			view.Signals.Concurrency = work.Concurrency
			view.Signals.TokensInflight = work.TokensInflight
			view.Signals.ActiveDecode = work.ActiveDecode
			view.Signals.PrefillInflightTokens = work.PrefillInflightTokens
			view.Total = work.total
			if work.updatedAt.After(view.Signals.UpdatedAt) {
				view.Signals.UpdatedAt = work.updatedAt
			}
		}
		view.Signals.RecentTPOTMS = copyTPOTHistory(view.Signals.RecentTPOTMS, &history, len(instances))
		view.Capacity = view.capacityLedger.snapshot()
		view.CapturedAt = time.Now()
		views = append(views, view)
	}
	if r.topologyEpoch.Load() != epoch {
		return r.Instances(model)
	}
	return views
}

// Sampling, health transitions and topology writes publish an immutable view.
// Work changes are smaller and publish only the fields that change mid-stream.
func (in *Instance) publishRoutingLocked() {
	view := in.viewLocked()
	view.Signals.RecentTPOTMS = slices.Clone(view.Signals.RecentTPOTMS)
	in.routingView.Store(&view)
}

type liveWorkSnapshot struct {
	LiveWorkCounters
	total     int64
	updatedAt time.Time
}

func (in *Instance) publishWorkLocked() {
	in.liveWork.Store(&liveWorkSnapshot{
		LiveWorkCounters: LiveWorkCounters{
			Concurrency:           in.signals.Concurrency,
			TokensInflight:        in.signals.TokensInflight,
			ActiveDecode:          in.signals.ActiveDecode,
			PrefillInflightTokens: in.signals.PrefillInflightTokens,
		},
		total: in.totalRequests, updatedAt: in.signals.UpdatedAt,
	})
}
