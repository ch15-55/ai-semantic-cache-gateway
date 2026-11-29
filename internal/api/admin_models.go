package api

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"

	"maas-smart-gateway/internal/config"
)

// 本文件实现模型拓扑的**运行时**管理接口。
//
// 赛题要求"多模型动态接入"。仅有启动时读 YAML 只能算配置式接入：
// 新增模型或摘掉故障实例都要重启网关，而重启会中断所有在途的流式请求。
//
// 三类能力：
//
//	GET    /admin/models        查看当前模型与实例（含健康状态）
//	POST   /admin/models        运行时注册/更新模型实例（不落盘）
//	DELETE /admin/models?name=  运行时摘除模型（不落盘）
//	POST   /admin/reload        从配置文件热加载模型拓扑（幂等，声明式）
//
// 作用范围刻意限定在**模型拓扑**：鉴权、限流、缓存策略等涉及安全与配额的
// 配置不参与热加载。它们静默生效的风险远大于收益，应当走完整发布流程。
// 这一点在 /admin/reload 的响应里也会说明，避免调用方误以为改了全部配置。

// SetConfigPath 记录配置文件路径，供 /admin/reload 使用。
//
// 由 main 在装配时调用。不放在 New 的参数里，是因为多数调用方
// （例如单元测试）并不需要热加载能力，不该被迫传一个路径。
func (s *Server) SetConfigPath(path string) { s.configPath = path }

// handleAdminModels 处理模型拓扑的查看与变更。
func (s *Server) handleAdminModels(w http.ResponseWriter, r *http.Request) {
	if err := s.authorizeAdmin(r); err != nil {
		WriteError(w, err)
		return
	}
	if s.reg == nil {
		writeJSON(w, map[string]any{"ok": false, "note": "注册中心未启用（P0 轮询模式不支持运行时模型管理）"})
		return
	}
	s.topologyMu.Lock()
	defer s.topologyMu.Unlock()

	w.Header().Set("Content-Type", "application/json; charset=utf-8")

	switch r.Method {
	case http.MethodGet:
		writeJSON(w, map[string]any{
			"ok":     true,
			"models": s.topologySnapshot(),
			"note":   "健康状态来自主动探测与被动熔断；healthy=false 的实例不会被调度选中",
		})

	case http.MethodPost:
		var mc config.ModelConfig
		limit := s.maxRequestBody()
		body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
		if err != nil {
			WriteError(w, ErrBadJSON("cannot read model configuration"))
			return
		}
		if int64(len(body)) > limit {
			WriteError(w, ErrBodyTooLarge(limit))
			return
		}
		if err := json.Unmarshal(body, &mc); err != nil {
			WriteError(w, ErrBadJSON(err.Error()))
			return
		}
		if strings.TrimSpace(mc.Name) == "" {
			WriteError(w, ErrMissingParam("name"))
			return
		}
		if len(mc.Endpoints) == 0 {
			WriteError(w, ErrMissingParam("endpoints"))
			return
		}
		for _, e := range mc.Endpoints {
			if strings.TrimSpace(e.ID) == "" || strings.TrimSpace(e.URL) == "" {
				WriteError(w, ErrMissingParam("endpoints[].id / endpoints[].url"))
				return
			}
		}
		// Validate the complete proposed topology before touching registry or
		// cache fences, including IDs already owned by another model.
		models := append([]config.ModelConfig(nil), s.cfg.Load().Models...)
		position := len(models)
		for i := range models {
			if models[i].Name == mc.Name {
				position = i
				break
			}
		}
		if position == len(models) {
			models = append(models, mc)
		} else {
			// The topology API cannot read or write credentials. Keep the
			// file-configured key only for the same endpoint and address.
			for i := range mc.Endpoints {
				for _, previous := range models[position].Endpoints {
					if mc.Endpoints[i].ID == previous.ID && mc.Endpoints[i].URL == previous.URL {
						mc.Endpoints[i].APIKey = previous.APIKey
						break
					}
				}
			}
			models[position] = mc
		}
		models, err = config.NormalizeModels(models)
		if err != nil {
			WriteError(w, ErrBadJSON("invalid model topology: "+err.Error()))
			return
		}
		if err := s.cfg.Load().Routing.DisaggregatedPD.ValidateTopology(models); err != nil {
			WriteError(w, ErrBadJSON(err.Error()))
			return
		}
		mc = models[position]
		// 版本围栏必须先于配置视图切换：这样旧视图下已经在途的请求即使
		// 晚完成，也会被 M8 拒绝回填到当前版本的缓存。
		if oldCfg := s.cfg.Load(); oldCfg != nil {
			if old, ok := oldCfg.Model(mc.Name); !ok || modelRevision(old) != modelRevision(&mc) {
				if s.cache != nil {
					s.cache.ActivateModelVersion(mc.Name, modelRevision(&mc))
				}
			}
		}

		added, updated := s.reg.UpsertModel(mc)
		// 同步内存中的配置视图，使 /v1/models 与后续请求能立刻看到它。
		//
		// 必须复制而不是就地改：cfg 是 atomic.Pointer，可能仍有并发的
		// 读取者持有旧指针。就地修改会让那些请求看到一半新一半旧的状态。
		s.mutateConfig(func(c *config.Config) { c.Models = models })
		s.rebuildCandidates(s.cfg.Load())

		writeJSON(w, map[string]any{
			"ok":                true,
			"model":             mc.Name,
			"added_endpoints":   added,
			"updated_endpoints": updated,
			"persisted":         false,
			"note":              "仅在当前进程内生效，重启后丢失。需要持久化请写入配置文件后调用 /admin/reload",
		})

	case http.MethodDelete:
		name := r.URL.Query().Get("name")
		if name == "" {
			WriteError(w, ErrMissingParam("name"))
			return
		}
		if s.cfg.Load().Routing.Cascade.UsesTarget(name) {
			WriteError(w, ErrBadJSON("model is a target of an enabled cascade rule"))
			return
		}
		removed := s.reg.RemoveModel(name)
		if s.cache != nil {
			// 下线模型也要加围栏，防止已发出的旧请求在完成时把 L1 又填回来。
			s.retirePhysicalModel(name)
		}
		s.mutateConfig(func(c *config.Config) {
			kept := c.Models[:0]
			for _, m := range c.Models {
				if m.Name == name {
					continue
				}
				kept = append(kept, m)
			}
			c.Models = kept
		})
		s.rebuildCandidates(s.cfg.Load())

		writeJSON(w, map[string]any{
			"ok":                true,
			"model":             name,
			"removed_endpoints": removed,
			"persisted":         false,
			"note":              "在途请求不会被中断，只是不再被新调度选中",
		})

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
		writeJSON(w, map[string]any{"error": "仅支持 GET / POST / DELETE"})
	}
}

// handleAdminReload 从配置文件热加载模型拓扑。
//
// 语义是**声明式**的：配置文件即期望状态，其中没有的模型与实例会被移除。
// 这样"回滚一次错误变更"只需恢复文件再 reload，不需要精确记住改过什么。
func (s *Server) handleAdminReload(w http.ResponseWriter, r *http.Request) {
	if err := s.authorizeAdmin(r); err != nil {
		WriteError(w, err)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		writeJSON(w, map[string]any{"error": "仅支持 POST"})
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")

	if s.configPath == "" {
		writeJSON(w, map[string]any{
			"ok":   false,
			"note": "未记录配置文件路径，无法热加载（启动时未传 -config 时会这样）",
		})
		return
	}
	if _, err := os.Stat(s.configPath); err != nil {
		writeJSON(w, map[string]any{"ok": false, "note": "配置文件不可读: " + err.Error()})
		return
	}

	// 先完整解析校验，再应用。
	//
	// 顺序很重要：如果边解析边应用，一个写到一半的配置文件会让网关
	// 停在"部分生效"的状态——那是最难恢复的一种状态，因为不知道当前
	// 到底跑的是哪一版配置。解析成功才应用，保证要么全生效、要么不变。
	fresh, err := config.Load(s.configPath)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, map[string]any{
			"ok":   false,
			"note": "配置文件解析失败，已保持原状（不会应用半成品配置）: " + err.Error(),
		})
		return
	}
	if s.reg == nil {
		writeJSON(w, map[string]any{"ok": false, "note": "注册中心未启用"})
		return
	}
	s.topologyMu.Lock()
	defer s.topologyMu.Unlock()

	// 在原子替换配置视图前先激活所有变更后的版本。这个顺序保证旧请求
	// 绝不会把结果写进新版本；配置回滚时把 cache_revision 改回目标版本
	// 并 reload 即可切回对应命名空间。
	if current := s.cfg.Load(); current != nil {
		if err := current.Routing.Cascade.ValidateTargets(fresh.Models); err != nil {
			WriteError(w, ErrBadJSON(err.Error()))
			return
		}
		if err := current.Routing.DisaggregatedPD.ValidateTopology(fresh.Models); err != nil {
			WriteError(w, ErrBadJSON(err.Error()))
			return
		}
		s.activateCacheTopologyVersions(current.Models, fresh.Models)
	}
	diff := s.reg.ApplyTopology(fresh.Models)
	s.mutateConfig(func(c *config.Config) { c.Models = fresh.Models })
	s.rebuildCandidates(s.cfg.Load())

	writeJSON(w, map[string]any{
		"ok":     true,
		"diff":   diff,
		"models": s.topologySnapshot(),
		"note": "本次热加载仅应用「模型拓扑」（models 段）。鉴权、限流、缓存策略" +
			"不参与热加载——它们涉及安全与配额，应当走完整发布流程而不是静默生效。",
	})
}

// activateCacheTopologyVersions 将模型增删与版本变更转化为 M8 的版本围栏。
// 它不修改配置；调用方负责在它返回后用 mutateConfig 原子发布新视图。
func (s *Server) activateCacheTopologyVersions(before, after []config.ModelConfig) {
	if s.cache == nil {
		return
	}
	old := make(map[string]config.ModelConfig, len(before))
	for i := range before {
		old[before[i].Name] = before[i]
	}
	seen := make(map[string]struct{}, len(after))
	for i := range after {
		next := after[i]
		seen[next.Name] = struct{}{}
		previous, exists := old[next.Name]
		if !exists || modelRevision(&previous) != modelRevision(&next) {
			s.cache.ActivateModelVersion(next.Name, modelRevision(&next))
		}
	}
	for name := range old {
		if _, exists := seen[name]; !exists {
			s.retirePhysicalModel(name)
		}
	}
}

func (s *Server) retirePhysicalModel(name string) {
	if cfg := s.cfg.Load(); cfg != nil && cfg.Routing.Cascade.Rule(name) != nil {
		s.cache.ActivateModelVersion(name, name)
		return
	}
	s.cache.RetireModel(name)
}

// mutateConfig 以"复制-修改-原子替换"的方式更新配置视图。
// The caller holds topologyMu through the registry/fence/config transaction.
//
// 不就地修改的原因：cfg 是 atomic.Pointer，并发的请求可能仍持有旧指针。
// 就地改会让它们观察到被改到一半的配置。
func (s *Server) mutateConfig(fn func(*config.Config)) {
	old := s.cfg.Load()
	if old == nil {
		return
	}
	// 浅拷贝结构体，再深拷贝会被修改的切片。
	fresh := *old
	fresh.Models = append([]config.ModelConfig(nil), old.Models...)
	fn(&fresh)
	s.syncKVEventTargets(fresh.Models)
	s.cfg.Store(&fresh)
}

// topologySnapshot 汇总当前模型与实例状态，供管理接口回显。
func (s *Server) topologySnapshot() []map[string]any {
	out := []map[string]any{}
	for _, name := range s.reg.Models() {
		insts := s.reg.Instances(name)
		eps := make([]map[string]any, 0, len(insts))
		for _, v := range insts {
			endpoint := map[string]any{
				"id":           v.ID,
				"url":          v.URL,
				"weight":       v.Weight,
				"healthy":      v.Healthy,
				"breaker":      v.Breaker.String(),
				"inflight":     v.Signals.Concurrency,
				"ewma_ttft_ms": v.Signals.EWMATTFTMS,
				"max_context":  v.MaxCtx,
			}
			if v.Role != "" {
				endpoint["role"] = v.Role
			}
			eps = append(eps, endpoint)
		}
		mc, _ := s.reg.ModelConfig(name)
		out = append(out, map[string]any{
			"name":           name,
			"backend_model":  mc.BackendModel,
			"cache_revision": mc.CacheRevision,
			"max_context":    mc.MaxContext,
			"endpoints":      eps,
		})
	}
	return out
}
