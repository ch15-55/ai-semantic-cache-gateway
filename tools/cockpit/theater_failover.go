package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"
)

type failoverEvidence struct {
	Mode           string    `json:"mode"`
	Node           string    `json:"node,omitempty"`
	Before         []replica `json:"before"`
	Down           *replica  `json:"down,omitempty"`
	Recovered      *replica  `json:"recovered,omitempty"`
	DownStatus     int       `json:"down_http_status,omitempty"`
	UpStatus       int       `json:"up_http_status,omitempty"`
	Switched       bool      `json:"switched"`
	Restored       bool      `json:"restored"`
	RecoveryRouted bool      `json:"recovery_routed"`
}

func localControlAddress(address string) bool {
	u, err := parseAddress(address)
	return err == nil && u.Scheme == "http" && u.Path == "" && u.Port() != "" && loopback(u.Hostname())
}

func (a *app) liveOriginsMatch(ctx context.Context, s siteSettings) bool {
	b, status, err := fetch(ctx, a.probe, "GET", s.Gateway+"/admin/models", s.GatewayAdminKey)
	var data struct {
		OK     bool `json:"ok"`
		Models []struct {
			Name      string   `json:"name"`
			Endpoints []origin `json:"endpoints"`
		} `json:"models"`
	}
	if err != nil || status != http.StatusOK || json.Unmarshal(b, &data) != nil || !data.OK {
		return false
	}
	for _, model := range data.Models {
		if model.Name != s.Model || len(model.Endpoints) != len(s.Origins) {
			continue
		}
		live := make(map[string]string, len(model.Endpoints))
		for _, n := range model.Endpoints {
			u, err := baseAddress(n.URL)
			if err != nil {
				return false
			}
			live[n.ID] = u
		}
		for _, n := range s.Origins {
			if live[n.ID] != n.URL {
				return false
			}
		}
		return true
	}
	return false
}

func (a *app) controlledMocks(ctx context.Context, s siteSettings, nodes []replica) bool {
	if !localControlAddress(s.Gateway) || len(s.Origins) < 2 || len(nodes) != len(s.Origins) {
		return false
	}
	for _, n := range s.Origins {
		if !localControlAddress(n.URL) {
			return false
		}
	}
	for _, n := range nodes {
		if !n.Healthy || n.Breaker != "closed" || n.Signals.Inflight != 0 {
			return false
		}
	}
	if !a.liveOriginsMatch(ctx, s) {
		return false
	}
	valid := make([]bool, len(s.Origins))
	var wg sync.WaitGroup
	for i, n := range s.Origins {
		wg.Go(func() {
			state, _, err := a.mockStatus(ctx, n, s.DirectKey)
			if err != nil || *state.Down || *state.InFlight != 0 || state.Version == "" || state.ID != n.ID || state.Model != s.Model {
				return
			}
			b, status, err := fetch(ctx, a.probe, "GET", n.URL+"/metrics", s.DirectKey)
			m, _ := parseScrape(b)
			valid[i] = err == nil && status == http.StatusOK && mockMarker(m)
		})
	}
	wg.Wait()
	for _, ok := range valid {
		if !ok {
			return false
		}
	}
	return true
}

func (a *app) waitReplica(ctx context.Context, s siteSettings, id string, match func(replica) bool) *replica {
	for ctx.Err() == nil {
		for _, n := range a.theaterReplicas(ctx, s) {
			if n.ID == id && match(n) {
				v := a.safeReplica(n)
				return &v
			}
		}
		if !waitFor(ctx, time.Now().Add(180*time.Millisecond)) {
			break
		}
	}
	return nil
}

func (a *app) restoreMock(s siteSettings, node origin, d *failoverEvidence) {
	// A canceled show still owns the simulated node until it is back up.
	ctx, stop := context.WithTimeout(context.Background(), 6*time.Second)
	defer stop()
	for i := 0; i < 3 && ctx.Err() == nil; i++ {
		_, d.UpStatus, _ = fetch(ctx, a.probe, "POST", node.URL+"/admin/up", s.DirectKey)
		state, _, err := a.mockStatus(ctx, node, s.DirectKey)
		if err == nil && d.UpStatus == http.StatusOK && !*state.Down {
			d.Restored = true
			return
		}
	}
}

func (a *app) theaterFailover(j *v2Operation, s siteSettings) (state, note string, d *failoverEvidence, attempts []theaterRequest, err error) {
	nodes := a.theaterReplicas(j.ctx, s)
	d = &failoverEvidence{Mode: "read_only", Before: []replica{}}
	for _, n := range nodes {
		d.Before = append(d.Before, a.safeReplica(n))
	}
	if !a.controlledMocks(j.ctx, s, nodes) {
		healthy := 0
		for _, n := range nodes {
			if n.Healthy {
				healthy++
			}
		}
		return "observed", fmt.Sprintf("只读健康核验。已观测 %d/%d 副本健康，本场未注入故障", healthy, len(s.Origins)), d, nil, nil
	}
	query := func(ctx context.Context, label string, i int) theaterRequest {
		prompt := fmt.Sprintf("记录 %s，健康演练序号 %d。请回答 OK。", j.view.ID, i)
		return a.sendTheater(ctx, s, label, "", requestPayload(s.Model, "", prompt, 32, true))
	}
	baseline := query(j.ctx, "故障前路由", 0)
	attempts = append(attempts, baseline)
	var node origin
	for _, n := range s.Origins {
		// The IDs used for routing are restricted topology identifiers.
		if n.ID == baseline.BackendID {
			node = n
			break
		}
	}
	if !baseline.OK || !baseline.pureOrigin() || node.URL == "" || j.ctx.Err() != nil {
		return "warning", "未取得可用于故障演练的基线路由", d, attempts, j.ctx.Err()
	}
	d.Mode, d.Node = "local_mock", a.mask.text(node.ID)
	defer func() {
		if !d.Restored {
			a.restoreMock(s, node, d)
			if !d.Restored {
				err = errors.New("未能确认 Mock 节点恢复，请查看回执")
			}
		}
	}()
	_, d.DownStatus, err = fetch(j.ctx, a.probe, "POST", node.URL+"/admin/down", s.DirectKey)
	if err != nil || d.DownStatus != http.StatusOK {
		return "warning", "Mock 未确认下线", d, attempts, nil
	}
	observe, stop := context.WithTimeout(j.ctx, 10*time.Second)
	d.Down = a.waitReplica(observe, s, node.ID, func(n replica) bool { return !n.Healthy && n.Breaker == "open" })
	stop()
	if d.Down != nil {
		switched := query(j.ctx, "熔断期间路由", 1)
		attempts = append(attempts, switched)
		d.Switched = switched.OK && switched.pureOrigin() && switched.BackendID != node.ID
	}
	a.restoreMock(s, node, d)
	if !d.Restored {
		return "warning", "Mock 恢复待确认", d, attempts, errors.New("未能确认 Mock 节点恢复")
	}
	if j.ctx.Err() != nil {
		return "", "", d, attempts, j.ctx.Err()
	}
	recovery, stopRecovery := context.WithTimeout(j.ctx, 25*time.Second)
	defer stopRecovery()
	d.Recovered = a.waitReplica(recovery, s, node.ID, func(n replica) bool {
		return n.Healthy && (n.Breaker == "closed" || n.Breaker == "half_open")
	})
	if d.Recovered != nil {
		for i := 2; i < 18 && recovery.Err() == nil; i++ {
			sample := query(recovery, "恢复后路由", i)
			attempts = append(attempts, sample)
			if sample.OK && sample.pureOrigin() && sample.BackendID == node.ID {
				d.RecoveryRouted = true
			}
			for _, n := range a.theaterReplicas(recovery, s) {
				if n.ID == node.ID && n.Healthy && n.Breaker == "closed" {
					v := a.safeReplica(n)
					d.Recovered = &v
				}
			}
			if d.RecoveryRouted && d.Recovered.Breaker == "closed" {
				break
			}
		}
	}
	if d.Down != nil && d.Switched && d.Recovered != nil && d.Recovered.Breaker == "closed" && d.RecoveryRouted {
		return "verified", d.Node + " 熔断摘除，备用节点接流，恢复后已重新接流", d, attempts, nil
	}
	return "observed", "Mock 已恢复。熔断、切走和恢复接流证据未全部取得", d, attempts, nil
}
