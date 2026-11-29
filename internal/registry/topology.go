package registry

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"maas-smart-gateway/internal/config"
)

// 本文件实现模型的**运行时**增删改。
//
// 为什么必须有这一层：赛题要求"多模型动态接入"。仅靠启动时读 YAML
// 只能算"配置式接入"——新增一个模型或摘掉一个故障实例都要重启网关，
// 而在推理服务场景里重启网关意味着中断所有在途的流式请求。
//
// 设计取舍：
//
//  1. **只做模型拓扑的变更**（模型、实例、URL、权重、上下文上限），
//     不做鉴权/限流/缓存策略的热更新。后者涉及安全与配额，
//     静默生效的风险远大于收益，应当走完整的发布流程。
//  2. **删除是彻底的**：移除实例时同时清掉它在 byModel 中的位置，
//     否则它会继续出现在候选列表里，导致请求被导向一个已下线的地址。
//  3. **新增实例初始为健康**：与启动时一致，交给首轮探测去修正。
//     若初始为不健康，新实例要等到第一次探测成功才能接流量，
//     在"紧急扩容"这个最需要它的场景里反而最慢生效。

// UpsertModel 新增或更新一个模型及其实例。返回 (新增实例数, 更新实例数)。
//
// 已存在且关键字段相同的实例不会被重建——重建会丢失 EWMA 与熔断状态，
// 让一个正在服务的实例被"重置成新节点"，进而被调度器当成冷节点
// （TTFT 估值为空）而瞬间吸走大量流量。
func (r *Registry) UpsertModel(mc config.ModelConfig) (added, updated int) {
	if strings.TrimSpace(mc.Name) == "" {
		return 0, 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.topologyEpoch.Add(1)
	defer r.publishRoutingIndexLocked()
	return r.upsertModelLocked(mc)
}

func (r *Registry) upsertModelLocked(mc config.ModelConfig) (added, updated int) {
	// 先更新模型级配置，再处理实例。
	r.modelCfg[mc.Name] = mc

	existing := make(map[string]*Instance, len(r.byModel[mc.Name]))
	for _, in := range r.byModel[mc.Name] {
		existing[in.ID] = in
	}

	for _, e := range mc.Endpoints {
		if in, ok := existing[e.ID]; ok {
			// 已存在：就地更新可变字段，保留运行期状态。
			in.mu.Lock()
			maxCtx := mc.MaxContext
			if e.MaxContext > 0 {
				maxCtx = e.MaxContext
			}
			revision := effectiveBackendRevision(mc)
			identityChanged := in.Model != mc.Name || in.URL != e.URL ||
				in.BackendModel != mc.BackendModel || in.Revision != revision
			changed := identityChanged || in.Weight != e.Weight || in.MaxCtx != maxCtx || in.apiKey != e.APIKey || in.Role != e.Role
			in.URL = e.URL
			in.apiKey = e.APIKey
			in.BackendModel = mc.BackendModel
			in.Role = e.Role
			in.Revision = revision
			in.Weight = e.Weight
			in.MaxCtx = maxCtx
			if identityChanged {
				in.capacityLedger.retire()
				r.identityGeneration++
				in.IdentityGeneration = r.identityGeneration
				in.capacityLedger = r.capacityClock.newLedger(mc.Name, e.ID, mc.BackendModel, revision, r.identityGeneration)
			}
			if changed {
				in.publishRoutingLocked()
			}
			in.mu.Unlock()
			// 全局 ID 索引也要跟着走（实例可能被改到另一个模型名下）。
			r.byID[e.ID] = in
			delete(existing, e.ID)
			if changed {
				updated++
			}
			continue
		}

		in := r.newInstance(e, mc)
		// 实例 ID 在全网关内必须唯一：重复 ID 会让 byID 索引指向错误的对象，
		// 表现为"请求被记到另一个实例的指标上"。这里直接拒绝而不是覆盖。
		if old, dup := r.byID[e.ID]; dup && old.Model != mc.Name {
			continue
		}
		r.byModel[mc.Name] = append(r.byModel[mc.Name], in)
		r.byID[e.ID] = in
		r.breakerTracker.attach(in)
		added++
	}

	// 配置里不再出现的实例：移除。
	//
	// 这条是"声明式"语义——配置文件就是期望状态，不在其中的实例应当下线。
	// 若只增不减，随时间推移会积累一批 API 上早已删除、但仍会收到流量的
	// "幽灵实例"，这是最难排查的一类问题。
	if len(existing) > 0 {
		kept := r.byModel[mc.Name][:0]
		for _, in := range r.byModel[mc.Name] {
			if _, gone := existing[in.ID]; gone {
				in.retireCapacity()
				r.breakerTracker.detach(in)
				delete(r.byID, in.ID)
				continue
			}
			kept = append(kept, in)
		}
		r.byModel[mc.Name] = kept
	}
	return added, updated
}

// newInstance 依据端点配置构造实例。调用方必须已持有写锁。
func (r *Registry) newInstance(e config.EndpointConfig, mc config.ModelConfig) *Instance {
	weight := e.Weight
	if weight <= 0 {
		weight = 1
	}
	// 容量优先取实例级配置：同一个模型可以有不同上下文长度的实例
	// （例如 `-c 4096` 的小卡与 `-c 32768` 的大卡），
	// 用模型级容量统一覆盖会让调度器的容量适配失去意义。
	maxCtx := mc.MaxContext
	if e.MaxContext > 0 {
		maxCtx = e.MaxContext
	}
	r.identityGeneration++
	in := &Instance{
		breakerTracker:     r.breakerTracker,
		capacityLedger:     r.capacityClock.newLedger(mc.Name, e.ID, mc.BackendModel, effectiveBackendRevision(mc), r.identityGeneration),
		ID:                 e.ID,
		Model:              mc.Name,
		URL:                e.URL,
		apiKey:             e.APIKey,
		BackendModel:       mc.BackendModel,
		Role:               e.Role,
		Revision:           effectiveBackendRevision(mc),
		IdentityGeneration: r.identityGeneration,
		Weight:             weight,
		MaxCtx:             maxCtx,
		healthy:            true,
		breaker:            BreakerClosed,
		// 长请求阈值随实例走：它与 ewmaAlpha 一样是"信号口径"参数，
		// 必须在启动与运行时新增两条构造路径上取得同一个值，
		// 否则同一个信号在不同实例上含义不同。
		longOutputTokens: r.longOutputTokens,
		// 瞬时 TPOT 的采样与窗口口径同样随实例走：它与 ewmaAlpha 一样是
		// "信号口径"参数，必须在启动与运行时新增两条构造路径上取同一个值。
		instantTPOTAlpha: r.instantTPOTAlpha,
		tpotWindow:       r.tpotWindow,
		// "块 → Token"的兜底折算系数同样随实例走（理由与上面两项相同：
		// 它改变的是信号口径）。0 表示不做折算。
		fallbackChunkTokens: r.fallbackChunkTokens,
		signals:             Signals{UpdatedAt: time.Now()},
	}
	in.publishRoutingLocked()
	return in
}

func effectiveBackendRevision(mc config.ModelConfig) string {
	if mc.CacheRevision != "" {
		return mc.CacheRevision
	}
	return mc.BackendModel
}

// RemoveModel 移除一个模型及其全部实例。返回被移除的实例数。
//
// 若模型仍被路由引用（在途请求持有它的实例指针），那些请求不会被中断——
// 指针仍然有效，只是不再被新的调度选中。这是刻意保留的宽松语义：
// 强杀在途的流式请求对用户而言是可见的错误。
func (r *Registry) RemoveModel(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.topologyEpoch.Add(1)
	defer r.publishRoutingIndexLocked()
	return r.removeModelLocked(name)
}

func (r *Registry) removeModelLocked(name string) int {
	insts := r.byModel[name]
	for _, in := range insts {
		in.retireCapacity()
		r.breakerTracker.detach(in)
		delete(r.byID, in.ID)
	}
	delete(r.byModel, name)
	delete(r.modelCfg, name)
	return len(insts)
}

// RemoveEndpoint 移除单个实例。返回是否确实移除了。
func (r *Registry) RemoveEndpoint(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	in, ok := r.byID[id]
	if !ok {
		return false
	}
	r.topologyEpoch.Add(1)
	defer r.publishRoutingIndexLocked()
	r.removeEndpointLocked(in)
	return true
}

func (r *Registry) removeEndpointLocked(in *Instance) {
	in.retireCapacity()
	r.breakerTracker.detach(in)
	delete(r.byID, in.ID)

	list := r.byModel[in.Model]
	kept := list[:0]
	for _, x := range list {
		if x.ID == in.ID {
			continue
		}
		kept = append(kept, x)
	}
	r.byModel[in.Model] = kept
}

// ApplyTopology 把一份模型拓扑声明整体应用到注册中心，返回变更摘要。
//
// 语义为**声明式**：newModels 是期望状态，不在其中的模型与实例会被移除。
// 热加载与运行时注册都走这一条路径，避免出现两套语义不一致的代码。
func (r *Registry) ApplyTopology(newModels []config.ModelConfig) TopologyDiff {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.topologyEpoch.Add(1)
	defer r.publishRoutingIndexLocked()

	var diff TopologyDiff

	want := make(map[string]config.ModelConfig, len(newModels))
	for _, m := range newModels {
		want[m.Name] = m
	}

	// 先移除不再需要的模型。
	for name := range r.modelCfg {
		if _, ok := want[name]; !ok {
			removed := r.removeModelLocked(name)
			diff.RemovedModels = append(diff.RemovedModels, name)
			diff.RemovedEndpoints += removed
		}
	}
	sort.Strings(diff.RemovedModels)

	// Detach IDs moving between surviving models before any additions. A
	// retained in-flight request still owns its original instance and stream.
	for _, m := range newModels {
		for _, endpoint := range m.Endpoints {
			if in := r.byID[endpoint.ID]; in != nil && in.Model != m.Name {
				diff.RemovedEndpointsDetail = append(diff.RemovedEndpointsDetail, in.Model+"/"+in.ID)
				diff.RemovedEndpoints++
				r.removeEndpointLocked(in)
			}
		}
	}

	// 再新增/更新。
	for _, m := range newModels {
		if len(m.Endpoints) == 0 {
			// 一个没有任何实例的模型无法服务请求，注册它只会让 /v1/models
			// 列出一个永远 502 的模型。跳过并在摘要里说明。
			diff.Skipped = append(diff.Skipped, fmt.Sprintf("模型 %s 没有实例，已跳过", m.Name))
			continue
		}
		before := r.endpointIDsLocked(m.Name)
		added, updated := r.upsertModelLocked(m)
		after := r.endpointIDsLocked(m.Name)

		if len(before) == 0 && len(after) > 0 {
			diff.AddedModels = append(diff.AddedModels, m.Name)
		}
		diff.AddedEndpoints += added
		diff.UpdatedEndpoints += updated
		for id := range after {
			if _, had := before[id]; !had {
				diff.AddedEndpointsDetail = append(diff.AddedEndpointsDetail, m.Name+"/"+id)
			}
		}
		for id := range before {
			if _, has := after[id]; !has {
				diff.RemovedEndpointsDetail = append(diff.RemovedEndpointsDetail, m.Name+"/"+id)
				// 摘要计数必须把"模型内被移除的实例"也算上。
				//
				// 曾经只统计了"整个模型被移除"这一种情况，于是
				// "模型保留、只删掉其中一个实例"这种最常见的热加载场景
				// 在摘要里显示为零变更——调用方会以为改动没生效，
				// 进而重复操作或去排查一个根本不存在的故障。
				diff.RemovedEndpoints++
			}
		}
	}
	return diff
}

// endpointIDs 返回某模型当前的实例 ID 集合。
func (r *Registry) endpointIDsLocked(model string) map[string]struct{} {
	out := make(map[string]struct{}, len(r.byModel[model]))
	for _, in := range r.byModel[model] {
		out[in.ID] = struct{}{}
	}
	return out
}

// TopologyDiff 描述一次拓扑变更的结果，用于回显给管理接口的调用方。
//
// 为什么要回显摘要而不只是返回 ok：运维需要知道"我这次改动到底生效了什么"。
// 只回 ok 的话，"提交成功但实例被跳过"这种情况无法察觉。
type TopologyDiff struct {
	AddedModels            []string `json:"added_models"`
	RemovedModels          []string `json:"removed_models"`
	AddedEndpoints         int      `json:"added_endpoints"`
	UpdatedEndpoints       int      `json:"updated_endpoints"`
	RemovedEndpoints       int      `json:"removed_endpoints"`
	AddedEndpointsDetail   []string `json:"added_endpoints_detail,omitempty"`
	RemovedEndpointsDetail []string `json:"removed_endpoints_detail,omitempty"`
	Skipped                []string `json:"skipped,omitempty"`
}

// Empty 表示本次变更没有产生任何效果。
func (d TopologyDiff) Empty() bool {
	return len(d.AddedModels) == 0 && len(d.RemovedModels) == 0 &&
		d.AddedEndpoints == 0 && d.UpdatedEndpoints == 0 && d.RemovedEndpoints == 0
}
