package main

import (
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
)

type origin struct {
	ID  string `json:"id"`
	URL string `json:"url"`
}

type topology struct {
	Gateway    string   `json:"gateway"`
	Model      string   `json:"model"`
	Origins    []origin `json:"origins"`
	Redis      string   `json:"redis"`
	Embedding  string   `json:"embedding"`
	Reranker   string   `json:"reranker"`
	Binary     string   `json:"gateway_binary"`
	ConfigPath string   `json:"config_path"`
}

type siteSettings struct {
	topology
	GatewayKey, GatewayAdminKey, DirectKey, RedisKey string
	template, managed                                string
	revision                                         uint64
}

func (s siteSettings) secrets() []string {
	return []string{s.GatewayKey, s.GatewayAdminKey, s.DirectKey, s.RedisKey}
}

func siteDefaults(root, binary, config string) siteSettings {
	env := func(name, fallback string) string {
		if v := os.Getenv(name); v != "" {
			return v
		}
		return fallback
	}
	var chosen string
	if config == "" {
		config = "config/config.ppu32k.example.yaml"
		chosen = "main"
	}
	if binary == "" {
		binary = executableName()
	}
	s := siteSettings{
		topology: topology{
			Gateway: env("COCKPIT_GATEWAY_URL", "http://127.0.0.1:18090"), Model: env("ROUTECACHE_PPU_MODEL", "qwen27b"),
			Redis:     env("ROUTECACHE_PPU_REDIS_ADDR", "127.0.0.1:6379"),
			Embedding: env("ROUTECACHE_PPU_EMBEDDING", "http://127.0.0.1:8101/v1/embeddings"),
			Reranker:  env("ROUTECACHE_PPU_RERANKER", "http://127.0.0.1:8102/rerank"),
			Binary:    resolve(root, binary), ConfigPath: resolve(root, config),
		},
		GatewayKey: os.Getenv("ROUTECACHE_GATEWAY_KEY"), GatewayAdminKey: os.Getenv("ROUTECACHE_GATEWAY_ADMIN_KEY"),
		DirectKey: os.Getenv("ROUTECACHE_DIRECT_KEY"), RedisKey: os.Getenv("COCKPIT_REDIS_KEY"), template: chosen,
	}
	for i := 0; i < 4; i++ {
		key := "ROUTECACHE_PPU_ORIGIN"
		if i > 0 {
			key += "_" + strconv.Itoa(i)
		}
		s.Origins = append(s.Origins, origin{ID: "origin-" + strconv.Itoa(i), URL: env(key, "http://127.0.0.1:"+strconv.Itoa(8000+i))})
	}
	return s
}

func (a *app) siteView() siteSettings {
	a.settingsMu.RLock()
	defer a.settingsMu.RUnlock()
	return a.site
}

func (a *app) setSite(s siteSettings) {
	a.settingsMu.Lock()
	s.revision = a.site.revision + 1
	a.site = s
	a.settingsMu.Unlock()
}

func (a *app) getSettings(w http.ResponseWriter, r *http.Request) {
	s := a.siteView()
	ok(w, map[string]any{
		"site": a.safeTopology(s.topology), "token_required": a.adminToken != "", "template": s.template, "managed_config": a.mask.text(s.managed),
		"has_gateway_key": s.GatewayKey != "", "has_gateway_admin_key": s.GatewayAdminKey != "",
		"has_direct_key": s.DirectKey != "", "has_redis_key": s.RedisKey != "",
	})
}

type settingsUpdate struct {
	topology
	GatewayKey      *string `json:"gateway_key"`
	GatewayAdminKey *string `json:"gateway_admin_key"`
	DirectKey       *string `json:"direct_key"`
	RedisKey        *string `json:"redis_key"`
}

func (a *app) putSettings(w http.ResponseWriter, r *http.Request) {
	var in settingsUpdate
	if !readInput(w, r, &in) || !a.idle(w) {
		return
	}
	defer a.ops.Unlock()
	current := a.siteView()
	if err := validateTopology(&in.topology, a.root); err != nil {
		problem(w, 400, err.Error())
		return
	}
	if current.ConfigPath != in.ConfigPath {
		current.template, current.managed = "", ""
	}
	current.topology = in.topology
	for _, field := range []struct {
		value *string
		dest  *string
	}{
		{in.GatewayKey, &current.GatewayKey}, {in.GatewayAdminKey, &current.GatewayAdminKey},
		{in.DirectKey, &current.DirectKey}, {in.RedisKey, &current.RedisKey},
	} {
		if field.value == nil {
			continue
		}
		if len(*field.value) > 8192 || strings.ContainsAny(*field.value, "\x00\r\n") {
			problem(w, 400, "密钥长度或格式无效")
			return
		}
		*field.dest = *field.value
	}
	a.mask.add(current.secrets()...)
	a.setSite(current)
	a.getSettings(w, r)
}

func parseAddress(value string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(value))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("地址须使用不含凭据、查询参数和片段的 HTTP(S) URL")
	}
	u.Path = strings.TrimRight(u.Path, "/")
	u.RawPath = ""
	return u, nil
}

func baseAddress(value string) (string, error) {
	u, err := parseAddress(value)
	if err != nil {
		return "", err
	}
	u.Path = strings.TrimSuffix(u.Path, "/v1")
	return u.String(), nil
}

func validateTopology(s *topology, root string) error {
	var err error
	s.Gateway, err = baseAddress(s.Gateway)
	if err != nil {
		return errors.New("Gateway " + err.Error())
	}
	s.Model = strings.TrimSpace(s.Model)
	if s.Model == "" || len(s.Model) > 256 || strings.ContainsAny(s.Model, "\x00\r\n") {
		return errors.New("模型名无效")
	}
	if len(s.Origins) < 1 || len(s.Origins) > 4 {
		return errors.New("请配置 1 至 4 个 Direct 副本")
	}
	seen := make(map[string]bool)
	for i := range s.Origins {
		node := &s.Origins[i]
		if node.ID != "origin-"+strconv.Itoa(i) {
			return errors.New("Direct 节点需按 origin-0 至 origin-3 顺序配置")
		}
		node.URL, err = baseAddress(node.URL)
		if err != nil {
			return errors.New(node.ID + " " + err.Error())
		}
		if seen[node.URL] || node.URL == s.Gateway {
			return errors.New("Gateway 和各 Direct 节点需要独立地址")
		}
		seen[node.URL] = true
	}
	for _, address := range []*string{&s.Embedding, &s.Reranker} {
		if strings.TrimSpace(*address) == "" {
			*address = ""
			continue
		}
		u, err := parseAddress(*address)
		if err != nil {
			return errors.New("侧车 " + err.Error())
		}
		*address = u.String()
	}
	s.Redis = strings.TrimSpace(s.Redis)
	if s.Redis != "" {
		redisHost, port, err := net.SplitHostPort(s.Redis)
		p, nerr := strconv.Atoi(port)
		if err != nil || nerr != nil || p < 1 || p > 65535 || redisHost == "" || strings.ContainsAny(s.Redis, "@/\\ \r\n") {
			return errors.New("Redis 地址须为 host:port")
		}
	}
	s.Binary = strings.TrimSpace(s.Binary)
	s.ConfigPath = strings.TrimSpace(s.ConfigPath)
	if s.Binary == "" || s.ConfigPath == "" {
		return errors.New("请填写网关二进制和 YAML 路径")
	}
	s.Binary = resolve(root, s.Binary)
	s.ConfigPath = resolve(root, s.ConfigPath)
	return nil
}
