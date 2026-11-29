// 模块边界声明
// 职责 管理配置热更新及原子发布配置。
// 接口文档 docs/interfaces/api.md

package api

import (
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"

	"maas-smart-gateway/internal/config"
	"maas-smart-gateway/internal/routing"
)

type configReloadReceipt struct {
	Status            string   `json:"status"`
	Generation        uint64   `json:"generation"`
	ChangedSections   []string `json:"changed_sections"`
	InflightPreserved bool     `json:"inflight_preserved"`
}

func (s *Server) authorizeGovernance(r *http.Request) *APIError {
	if extractAPIKey(r) == "" {
		return ErrMissingAPIKey()
	}
	if len(s.adminKeys) == 0 {
		return ErrAdminForbidden()
	}
	return s.authorizeAdmin(r)
}

func (s *Server) handleConfigReload(w http.ResponseWriter, r *http.Request) {
	if err := s.authorizeGovernance(r); err != nil {
		WriteError(w, err)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	limit := s.maxRequestBody()
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		s.recordConfigReload("io_error")
		WriteError(w, ErrBadJSON("cannot read configuration document"))
		return
	}
	if int64(len(body)) > limit {
		s.recordConfigReload("validation_error")
		WriteError(w, ErrBodyTooLarge(limit))
		return
	}

	receipt, outcome, err := s.reloadConfig(body)
	w.Header().Set("X-RouteCache-Config-Generation", strconv.FormatUint(receipt.Generation, 10))
	s.recordConfigReload(outcome)
	if err != nil {
		if outcome == "io_error" {
			WriteError(w, ErrGatewayInternal("startup configuration file is unavailable"))
		} else {
			WriteError(w, ErrBadJSON(err.Error()))
		}
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, receipt)
}

func (s *Server) reloadConfig(body []byte) (configReloadReceipt, string, error) {
	s.topologyMu.Lock()
	defer s.topologyMu.Unlock()

	current := s.cfg.Load()
	receipt := configReloadReceipt{Generation: s.generation, InflightPreserved: true}
	next, file, validateOnly, err := config.ReloadDocument(body, current)
	if file {
		if s.configPath == "" {
			return receipt, "io_error", errors.New("startup config path unavailable")
		}
		next, err = config.Load(s.configPath)
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return receipt, "io_error", err
		}
	}
	if err != nil {
		// Decoder errors may contain credentials from the submitted document.
		return receipt, "validation_error", errors.New("invalid configuration document or patch")
	}
	changed, err := config.ReloadChanges(current, next)
	if err != nil {
		return receipt, "validation_error", err
	}
	receipt.ChangedSections = changed
	if validateOnly {
		receipt.Status = "validated"
		return receipt, "validated", nil
	}
	var pii *piiRedactor
	if slices.Contains(changed, "security.pii_redaction") {
		pii = newPIIRedactor(next.Security.PIIRedaction, s.metrics)
	} else {
		pii = s.pii
	}
	if slices.Contains(changed, "models") {
		s.activateCacheTopologyVersions(current.Models, next.Models)
		if s.reg != nil {
			s.reg.ApplyTopology(next.Models)
		}
		s.syncKVEventTargets(next.Models)
		s.rebuildCandidates(next)
	}
	if s.cache != nil && next.Routing.Cascade.Enabled {
		for _, rule := range next.Routing.Cascade.Rules {
			if _, physical := next.Model(rule.EntryModel); !physical {
				s.cache.ActivateModelVersion(rule.EntryModel, rule.EntryModel)
			}
		}
	}
	if s.sched != nil && (slices.Contains(changed, "routing.weights") ||
		slices.Contains(changed, "routing.max_concurrency_per_instance") ||
		slices.Contains(changed, "routing.soft_pd") || slices.Contains(changed, "routing.queue.slo")) {
		s.sched.InstallHotConfig(routing.NewHotConfig(next.Routing))
	}
	if slices.Contains(changed, "cache.policy") {
		s.toolPolicy = next.Cache.Policy
		if s.toolPolicy == nil {
			s.toolPolicy = &config.CachePolicyConfig{DenyTools: true}
		}
	}
	if slices.Contains(changed, "budget") {
		s.budget.SetConfig(next.Budget)
	}
	s.pii = pii
	s.cfg.Store(next)
	s.generation++
	if s.metrics != nil {
		s.metrics.Governance.Generation.Set(float64(s.generation))
	}
	receipt.Status, receipt.Generation = "reloaded", s.generation
	return receipt, "success", nil
}

func (s *Server) recordConfigReload(outcome string) {
	if s.metrics != nil {
		s.metrics.Governance.ConfigReloads.WithLabelValues(outcome).Inc()
	}
}

func (s *Server) inferenceConfig() (*config.Config, *piiRedactor, *config.CachePolicyConfig) {
	s.topologyMu.RLock()
	defer s.topologyMu.RUnlock()
	return s.cfg.Load(), s.pii, s.toolPolicy
}
