package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

type modelConnection struct {
	ID                      string `json:"connection_id"`
	ModelID                 string `json:"model_id"`
	BaseURL                 string `json:"base_url"`
	APIKey                  string `json:"api_key"`
	Default                 bool   `json:"default_route"`
	Mode                    string `json:"mode"`
	Status                  string `json:"status"`
	TokenObservationProfile string `json:"token_observation_profile,omitempty"`
	LocalProcessID          string `json:"local_process_id,omitempty"`
}
type connectionRequest struct {
	BaseURL     string `json:"base_url"`
	APIKey      string `json:"api_key"`
	ModelID     string `json:"model_id"`
	Default     bool   `json:"default_route"`
	DiscoveryID string `json:"discovery_id,omitempty"`
}

type discoveryCredential struct {
	BaseURL string
	APIKey  string
	Expires time.Time
}

func (m *Manager) newCredential(base, key string) (string, time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	for id, v := range m.credentials {
		if !v.Expires.After(now) {
			delete(m.credentials, id)
		}
	}
	if len(m.credentials) >= 16 {
		return "", time.Time{}, errors.New("发现凭据会话已达上限，请稍后重试")
	}
	id := newID()
	expires := now.Add(10 * time.Minute)
	m.credentials[id] = discoveryCredential{BaseURL: base, APIKey: key, Expires: expires}
	return id, expires, nil
}
func (m *Manager) resolveCredential(q connectionRequest) (string, string) {
	if q.DiscoveryID == "" {
		return q.APIKey, ""
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.credentials[q.DiscoveryID]
	if !ok || !c.Expires.After(time.Now()) {
		delete(m.credentials, q.DiscoveryID)
		return "", "credential_session_expired"
	}
	if c.BaseURL != q.BaseURL {
		return "", "credential_session_mismatch"
	}
	if q.APIKey != "" {
		return q.APIKey, ""
	}
	return c.APIKey, ""
}
func (m *Manager) clearCredential(id string) {
	if id == "" {
		return
	}
	m.mu.Lock()
	delete(m.credentials, id)
	m.mu.Unlock()
}

func (m *Manager) listModels(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	items := []map[string]any{}
	defaultModel := ""
	for id, v := range m.models {
		profile := normalizedTokenProfile(v.TokenObservationProfile)
		items = append(items, map[string]any{"id": id, "mode": v.Mode, "status": v.Status, "token_observation_profile": profile, "real_tpot_capable": v.Mode == "real" && profile == tokenObservationProfileVerified})
		if v.Default {
			defaultModel = id
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i]["id"].(string) < items[j]["id"].(string) })
	reply(w, 200, map[string]any{"items": items, "default_model_id": defaultModel, "message": "默认模型用于客户端初始选择，任务仍使用明确模型 ID；真实模型在网关重启后需重新连接验证"})
}
func (m *Manager) probeLease() (*os.File, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.resourceAllows("real") || m.blocked || m.stopping {
		return nil, errors.New("真实接入探测仅在独立资源安装启用")
	}
	if len(m.jobs) > 0 || m.probeActive || m.comparisonActive != "" {
		return nil, errors.New("资源忙碌；接入探测也禁止并发")
	}
	f, e := exclusiveLock(m.resource.LeasePath)
	if e != nil {
		return nil, errors.New("资源锁被占用")
	}
	if _, e = os.Stat(m.resource.LeasePath + ".json"); e == nil {
		f.Close()
		return nil, errors.New("存在未结清租约")
	}
	if e = writeJSON(m.resource.LeasePath+".json", map[string]any{"schema": "acceptance-model-probe-lease-v1", "manager_pid": os.Getpid(), "started_at": time.Now().UTC()}); e != nil {
		f.Close()
		return nil, errors.New("探测租约持久化失败")
	}
	m.probeActive = true
	return f, nil
}
func (m *Manager) releaseProbe(f *os.File) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.blocked {
		if e := os.Remove(m.resource.LeasePath + ".json"); e != nil {
			m.blocked = true
		}
	}
	_ = f.Close()
	m.probeActive = false
}
func modelURL(base, suffix string) string {
	return strings.TrimSuffix(strings.TrimRight(base, "/"), "/v1") + "/v1/" + suffix
}
func httpJSON(ctx context.Context, method, url, key string, body any) (*http.Response, error) {
	var input io.Reader
	if body != nil {
		b, e := json.Marshal(body)
		if e != nil {
			return nil, e
		}
		input = bytes.NewReader(b)
	}
	r, e := http.NewRequestWithContext(ctx, method, url, input)
	if e != nil {
		return nil, e
	}
	if key != "" {
		r.Header.Set("Authorization", "Bearer "+key)
	}
	r.Header.Set("Content-Type", "application/json")
	c := &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return c.Do(r)
}

func (m *Manager) discover(w http.ResponseWriter, r *http.Request) {
	var q struct {
		BaseURL string `json:"base_url"`
		APIKey  string `json:"api_key"`
	}
	if !decode(w, r, &q) {
		return
	}
	if validURL(q.BaseURL, false) != nil || len(q.APIKey) > 16384 {
		fail(w, 400, "invalid_input", "Base URL 或认证字段无效；非本机须用 HTTPS")
		return
	}
	lease, e := m.probeLease()
	if e != nil {
		fail(w, 409, "resource_busy", e.Error())
		return
	}
	defer m.releaseProbe(lease)
	discoveryID, expires, e := m.newCredential(q.BaseURL, q.APIKey)
	if e != nil {
		fail(w, 429, "credential_session_capacity", e.Error())
		return
	}
	resp, e := httpJSON(r.Context(), "GET", modelURL(q.BaseURL, "models"), q.APIKey, nil)
	if e != nil {
		reply(w, 200, map[string]any{"items": []any{}, "discovery_available": false, "discovery_id": discoveryID, "session_expires_at": expires, "message": "模型发现不可用；可明确填写模型 ID，再经过网关验证；凭据会话保留 10 分钟"})
		return
	}
	defer resp.Body.Close()
	var list struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	b, e := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if e != nil || resp.StatusCode != 200 || json.Unmarshal(b, &list) != nil {
		reply(w, 200, map[string]any{"items": []any{}, "discovery_available": false, "discovery_id": discoveryID, "session_expires_at": expires, "message": "模型发现未返回有效列表；允许手动填写模型 ID；凭据会话保留 10 分钟"})
		return
	}
	if len(list.Data) > 1000 {
		reply(w, 200, map[string]any{"items": []any{}, "discovery_available": false, "discovery_id": discoveryID, "session_expires_at": expires, "message": "发现列表超过 1000，未静默截断；请使用已保留的凭据会话手动填写 ID"})
		return
	}
	reply(w, 200, map[string]any{"items": list.Data, "discovery_available": true, "discovery_id": discoveryID, "session_expires_at": expires, "message": "发现成功；尚需网关流式验证；凭据会话保留 10 分钟"})
}

func (m *Manager) connectModel(w http.ResponseWriter, r *http.Request) {
	var q connectionRequest
	if !decode(w, r, &q) {
		return
	}
	if validURL(q.BaseURL, false) != nil || q.ModelID == "" || len(q.ModelID) > 256 || len(q.APIKey) > 16384 {
		fail(w, 400, "invalid_input", "Base URL、模型 ID 或认证字段无效")
		return
	}
	if validURL(m.c.ConnectorURL, true) != nil || m.adminKey == "" || m.gatewayKey == "" {
		fail(w, 409, "installation_incomplete", "未安装认证连接器或网关管理凭据")
		return
	}
	lease, e := m.probeLease()
	if e != nil {
		fail(w, 409, "resource_busy", e.Error())
		return
	}
	defer m.releaseProbe(lease)
	c := modelConnection{ID: newID(), ModelID: q.ModelID, BaseURL: q.BaseURL, APIKey: q.APIKey, Mode: "real", Status: "pending_verification"}
	resolved, credentialError := m.resolveCredential(q)
	if credentialError != "" {
		fail(w, 409, credentialError, "发现凭据会话过期或 Base URL 不一致，请重新输入认证信息")
		return
	}
	c.APIKey = resolved
	defer m.clearCredential(q.DiscoveryID)
	m.mu.Lock()
	old, hadOld := m.models[q.ModelID]
	if !hadOld && len(m.models) >= 1000 {
		m.mu.Unlock()
		fail(w, 409, "model_capacity", "模型存储容量已满，未删除现有连接")
		return
	}
	m.models[q.ModelID] = c
	e = writeJSON(filepath.Join(m.c.DataDir, "models.json"), m.models)
	m.mu.Unlock()
	if e != nil {
		fail(w, 500, "storage_error", "模型密钥保存失败，未注册")
		return
	}
	body := gatewayModelRegistration{Name: q.ModelID, BackendModel: q.ModelID, CacheRevision: "acceptance-" + c.ID, Endpoints: []gatewayEndpointRegistration{{ID: "managed-" + c.ID, URL: strings.TrimRight(m.c.ConnectorURL, "/") + "/connectors/" + c.ID}}}
	resp, e := httpJSON(r.Context(), "POST", strings.TrimRight(m.c.GatewayURL, "/")+"/admin/models", m.adminKey, body)
	if e != nil {
		m.modelFailed(q.ModelID, old, hadOld)
		fail(w, 502, "registration_failed", "网关注册失败；模型未标记可用")
		return
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		m.modelFailed(q.ModelID, old, hadOld)
		fail(w, 502, "registration_failed", "网关拒绝模型注册")
		return
	}
	if !m.registrationMatches(r.Context(), body) {
		m.modelFailed(q.ModelID, old, hadOld)
		fail(w, 502, "registration_mismatch", "网关实际模型映射与注册请求不一致，未发起推理验证")
		return
	}
	if !m.waitEndpoint(r.Context(), q.ModelID, "managed-"+c.ID) {
		m.modelFailed(q.ModelID, old, hadOld)
		fail(w, 502, "gateway_endpoint_unready", "网关尚未把新专属连接器标记为健康；未发起推理验证")
		return
	}
	// This inference is explicitly routed through the gateway. Direct upstream discovery
	// does not count as gateway readiness or performance evidence.
	probe := map[string]any{"model": q.ModelID, "messages": []any{map[string]string{"role": "user", "content": "Reply OK."}}, "stream": true, "max_tokens": 8}
	resp, e = httpJSON(r.Context(), "POST", modelURL(m.c.GatewayURL, "chat/completions"), m.gatewayKey, probe)
	valid := false
	probeStatus := 0
	if e == nil {
		probeStatus = resp.StatusCode
		if resp.StatusCode == 200 && strings.HasPrefix(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
			valid = validStream(resp.Body)
		}
		resp.Body.Close()
	}
	if !valid {
		m.modelFailed(q.ModelID, old, hadOld)
		message := "网关流式探测未得到有效内容；发现失败时仍允许手动 ID 重试"
		if probeStatus == 401 {
			message = "网关推理返回 HTTP 401；当前 M3 上游契约不传递业务 Authorization，外部认证连接器尚未具备端到端鉴权传递能力，模型未标记可用"
		}
		fail(w, 502, "stream_validation_failed", message)
		return
	}
	m.mu.Lock()
	c.Status = "ready"
	if q.Default {
		for id, value := range m.models {
			value.Default = false
			m.models[id] = value
		}
		c.Default = true
	} else if hadOld {
		c.Default = old.Default
	}
	m.models[q.ModelID] = c
	e = writeJSON(filepath.Join(m.c.DataDir, "models.json"), m.models)
	m.mu.Unlock()
	if e != nil {
		fail(w, 500, "storage_error", "验证成功但持久化失败；请重新验证")
		return
	}
	reply(w, 200, map[string]any{"id": q.ModelID, "status": "ready", "message": "已保存服务端凭据，经网关流式验证成功；网关进程拓扑为临时注册，重启后需重新验证"})
}
func (m *Manager) modelFailed(id string, old modelConnection, had bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if had {
		old.Status = "pending_verification"
		m.models[id] = old
	} else {
		v := m.models[id]
		v.Status = "failed"
		m.models[id] = v
	}
	if writeJSON(filepath.Join(m.c.DataDir, "models.json"), m.models) != nil {
		m.blocked = true
	}
}

func validStream(body io.Reader) bool {
	b, e := io.ReadAll(io.LimitReader(body, (1<<20)+1))
	if e != nil || len(b) > 1<<20 || !utf8.Valid(b) || !validSurrogates(b) {
		return false
	}
	content, done := false, false
	data := []string{}
	for _, line := range strings.Split(strings.ReplaceAll(string(b), "\r\n", "\n"), "\n") {
		if line == "" {
			if len(data) == 0 {
				continue
			}
			payload := strings.Join(data, "\n")
			data = nil
			if done {
				return false
			}
			if payload == "[DONE]" {
				done = true
				continue
			}
			var row struct {
				Error   any `json:"error"`
				Choices []struct {
					Delta struct {
						Content string `json:"content"`
					} `json:"delta"`
				} `json:"choices"`
			}
			if json.Unmarshal([]byte(payload), &row) != nil || row.Error != nil {
				return false
			}
			for _, choice := range row.Choices {
				if choice.Delta.Content != "" {
					content = true
				}
			}
			continue
		}
		if strings.HasPrefix(line, "data:") {
			value := strings.TrimPrefix(line, "data:")
			value = strings.TrimPrefix(value, " ")
			data = append(data, value)
		}
	}
	return content && done && len(data) == 0
}

func (m *Manager) proxy(w http.ResponseWriter, r *http.Request) {
	parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/connectors/"), "/", 2)
	if len(parts) != 2 || !validID(parts[0]) {
		fail(w, 404, "not_found", "连接器路径不存在")
		return
	}
	m.mu.Lock()
	var found *modelConnection
	for _, c := range m.models {
		if c.ID == parts[0] {
			copy := c
			found = &copy
			break
		}
	}
	m.mu.Unlock()
	if found == nil {
		fail(w, 404, "not_found", "连接器未配置")
		return
	}
	// M5 probes endpoint+/health without the business Authorization header.
	// This bounded, non-inference readiness probe never discloses a credential.
	if r.Method == "GET" && parts[1] == "health" {
		m.connectorHealth(w, r, *found)
		return
	}
	if !bearer(r, m.gatewayKey) {
		fail(w, 401, "unauthorized", "网关连接器认证失败")
		return
	}
	if r.Method != "POST" || parts[1] != "v1/chat/completions" {
		fail(w, 404, "not_found", "连接器路径不存在")
		return
	}
	u, e := url.Parse(modelURL(found.BaseURL, "chat/completions"))
	if e != nil {
		fail(w, 502, "upstream_unavailable", "上游配置不可用")
		return
	}
	key := found.APIKey
	p := &httputil.ReverseProxy{Director: func(req *http.Request) {
		req.URL.Scheme = u.Scheme
		req.URL.Host = u.Host
		req.URL.Path = u.Path
		req.URL.RawPath = ""
		req.Host = u.Host
		req.Header.Del("Authorization")
		req.Header.Del("X-Forwarded-For")
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
	}, FlushInterval: -1, ErrorHandler: func(w http.ResponseWriter, r *http.Request, e error) {
		fail(w, 502, "upstream_unavailable", "模型连接失败")
	}}
	p.ServeHTTP(w, r)
}

func (m *Manager) connectorHealth(w http.ResponseWriter, r *http.Request, c modelConnection) {
	if c.Status == "failed" {
		reply(w, 503, map[string]any{"status": "connection_failed", "upstream_inference_validated": false})
		return
	}
	reply(w, 200, map[string]any{"status": "connector_forwarding_configured", "upstream_inference_validated": c.Status == "ready", "upstream_liveness_observed": false, "message": "仅确认本地认证代理路由已配置；未探测发现接口或发出推理，上游可用性以经网关流式验证和真实请求结果为准"})
}

func (m *Manager) waitEndpoint(parent context.Context, model, id string) bool {
	ctx, cancel := context.WithTimeout(parent, 8*time.Second)
	defer cancel()
	for {
		resp, e := httpJSON(ctx, "GET", strings.TrimRight(m.c.GatewayURL, "/")+"/debug/instances", m.gatewayKey, nil)
		if e == nil {
			var status struct {
				Enabled   bool `json:"enabled"`
				Instances []struct {
					ID      string `json:"id"`
					Model   string `json:"model"`
					Healthy bool   `json:"healthy"`
				} `json:"instances"`
			}
			decodeErr := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&status)
			resp.Body.Close()
			if decodeErr == nil && resp.StatusCode == 200 && status.Enabled {
				for _, instance := range status.Instances {
					if instance.ID == id && instance.Model == model && instance.Healthy {
						return true
					}
				}
			}
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(250 * time.Millisecond):
		}
	}
}
