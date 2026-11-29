// 模块边界声明
// 职责 健康、就绪及模型列表探针。
// 接口文档 docs/interfaces/api.md

package api

import (
	"net/http"
	"time"
)

// ---------------------------------------------------------------- 辅助接口

// handleListModels 返回网关注册的模型列表，兼容 OpenAI 的 /v1/models。
func (s *Server) handleListModels(w http.ResponseWriter, r *http.Request) {
	if err := s.authorize(r); err != nil {
		WriteError(w, err)
		return
	}
	cfg := s.cfg.Load()

	type modelItem struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	items := make([]modelItem, 0, len(cfg.Models))
	addModel := func(name string) {
		items = append(items, modelItem{
			ID:      name,
			Object:  "model",
			Created: s.started.Unix(),
			OwnedBy: "routecache-gateway",
		})
	}
	for _, m := range cfg.Models {
		addModel(m.Name)
	}
	if cfg.Routing.Cascade.Enabled {
		for _, rule := range cfg.Routing.Cascade.Rules {
			if _, registered := cfg.Model(rule.EntryModel); !registered {
				addModel(rule.EntryModel)
			}
		}
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, map[string]any{
		"object": "list",
		"data":   items,
	})
}

// handleHealthz 只检查网关进程自身，符合"存活"语义。
func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	writeJSON(w, map[string]any{
		"status":     "ok",
		"uptime_sec": int(time.Since(s.started).Seconds()),
	})
}

// handleReadyz 检查是否至少有一个模型存在候选实例。
//
// P0 阶段实例是否真正可用尚未探测（P1 引入健康检查与熔断），
// 因此这里只做配置层面的就绪判断，并在响应中如实说明。
func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	cfg := s.cfg.Load()
	cands := s.cands.Load()

	ready := 0
	detail := make(map[string]int, len(cfg.Models))
	for _, m := range cfg.Models {
		n := 0
		if cands != nil {
			n = len((*cands)[m.Name])
		}
		detail[m.Name] = n
		if n > 0 {
			ready++
		}
	}

	status := "ok"
	code := http.StatusOK
	if ready == 0 {
		status = "no_ready_model"
		code = http.StatusServiceUnavailable
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	writeJSON(w, map[string]any{
		"status":             status,
		"ready_models":       ready,
		"endpoints_by_model": detail,
		"note":               "P0 未做实例级健康探测，候选数来自配置",
	})
}
