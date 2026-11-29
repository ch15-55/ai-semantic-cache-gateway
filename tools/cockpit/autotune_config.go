package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

var tuneEnvPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(?::([-?])([^}]*))?\}`)

func tuneValues(env []string) func(string) string {
	values := make(map[string]string, len(env))
	for _, entry := range env {
		name, value, _ := strings.Cut(entry, "=")
		values[name] = value
	}
	return func(text string) string {
		return tuneEnvPattern.ReplaceAllStringFunc(text, func(ref string) string {
			args := tuneEnvPattern.FindStringSubmatch(ref)
			if value, exists := values[args[1]]; exists {
				return value
			}
			if args[2] == "-" {
				return args[3]
			}
			return ""
		})
	}
}

func yamlString(doc *yaml.Node, path string) string {
	f, _ := yamlField(doc, path, nil)
	if f == nil || f.Kind != yaml.ScalarNode {
		return ""
	}
	return f.Value
}

func tuneField(doc *yaml.Node, field string, node *yaml.Node) error {
	if _, err := yamlField(doc, field, node); err != nil {
		return fmt.Errorf("无法写入 %s", field)
	}
	return nil
}

func tuneEndpoints(doc *yaml.Node, s siteSettings, expand func(string) string) error {
	models, _ := yamlField(doc, "models", nil)
	if models == nil || models.Kind != yaml.SequenceNode {
		return errors.New("当前配置没有模型列表")
	}
	for _, model := range models.Content {
		if expand(yamlString(model, "name")) != s.Model {
			continue
		}
		old, _ := yamlField(model, "endpoints", nil)
		entries := make(map[string]*yaml.Node)
		if old != nil {
			for _, n := range old.Content {
				entries[expand(yamlString(n, "id"))] = n
			}
		}
		next := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
		for i, n := range s.Origins {
			entry := entries[n.ID]
			if entry == nil {
				entry = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
				_, _ = yamlField(entry, "id", scalar("!!str", n.ID))
				_, _ = yamlField(entry, "weight", scalar("!!int", "1"))
				_, _ = yamlField(entry, "metrics_adapter", scalar("!!str", "vllm"))
			}
			previous := expand(yamlString(entry, "url"))
			if previous != "" && strings.TrimSuffix(strings.TrimRight(previous, "/"), "/v1") != n.URL && yamlString(entry, "kv_events_url") != "" {
				// A separately configured stream belongs to the old engine.
				_, _ = yamlField(entry, "kv_events_url", scalar("!!str", ""))
			}
			ref := "ROUTECACHE_PPU_ORIGIN"
			if i > 0 {
				ref += "_" + strconv.Itoa(i)
			}
			for _, field := range []struct{ path, value string }{
				{"url", "${" + ref + "}"},
				{"api_key", "${ROUTECACHE_DIRECT_KEY}"},
			} {
				node := scalar("!!str", field.value)
				node.Style = yaml.DoubleQuotedStyle
				if err := tuneField(entry, field.path, node); err != nil {
					return err
				}
			}
			next.Content = append(next.Content, entry)
		}
		if err := tuneField(model, "max_context", scalar("!!int", strconv.Itoa(context32K))); err != nil {
			return err
		}
		return tuneField(model, "endpoints", next)
	}
	return errors.New("当前配置中未找到所选模型")
}

func (a *app) tuneVectorReady(ctx context.Context, s siteSettings, doc *yaml.Node, expand func(string) string, redisRow probeRow) bool {
	driver := yamlString(doc, "cache.l3.vector_store.driver")
	address := expand(yamlString(doc, "cache.l3.vector_store.address"))
	switch driver {
	case "memory":
		return true
	case "redis_stack":
		if address != "" && address != s.Redis {
			target := s
			target.Redis = address
			redisRow = a.redisProbe(ctx, target)
		}
		return redisRow.Status == "ok"
	case "qdrant":
		base, err := baseAddress(address)
		if err != nil {
			if _, _, err := net.SplitHostPort(address); err != nil {
				return false
			}
			base = "http://" + address
		}
		_, status, err := fetch(ctx, a.probe, "GET", base+"/readyz", "")
		return err == nil && status == http.StatusOK
	default:
		return false
	}
}

func (a *app) tuneConfig(ctx context.Context, s siteSettings, report preflightReport, knee int) (*yaml.Node, tunePlan, error) {
	doc, err := configSource(s, "")
	if err != nil {
		return nil, tunePlan{}, err
	}
	expand := tuneValues(gatewayEnv(a.root, s))
	if err := tuneEndpoints(doc, s, expand); err != nil {
		return nil, tunePlan{}, err
	}
	ceiling := min(int64(knee), report.Capacity/context32K)
	plan := tunePlan{Origins: len(s.Origins), Context: context32K, KV: report.Capacity, Knee: knee,
		Concurrency: max(1, int(ceiling*tuneCapacityPct/100))}
	type field struct{ path, tag, value string }
	fields := []field{
		{"routing.kv_capacity_tokens", "!!int", strconv.FormatInt(plan.KV, 10)},
		{"routing.max_concurrency_per_instance", "!!int", strconv.Itoa(plan.Concurrency)},
	}
	probes := make(map[string]probeRow, len(report.Rows))
	for _, p := range report.Rows {
		probes[p.ID] = p
	}
	redisRow := probes["redis"]
	plan.L2 = yamlString(doc, "cache.l2.driver")
	if plan.L2 == "" {
		plan.L2 = "memory"
	}
	if plan.L2 == "redis" {
		if redisRow.Status == "error" || s.Redis == "" {
			plan.L2 = "memory"
			fields = append(fields, field{"cache.l2.driver", "!!str", "memory"}, field{"cache.l2.sliding_ttl", "!!bool", "false"},
				field{"cache.l2.compression", "!!str", ""})
		} else {
			fields = append(fields, field{"cache.l2.redis_addr", "!!str", "${ROUTECACHE_PPU_REDIS_ADDR}"},
				field{"cache.l2.redis_password", "!!str", "${COCKPIT_REDIS_KEY}"})
		}
	}
	plan.L3 = "disabled"
	if yamlString(doc, "cache.l3.enabled") == "true" && yamlString(doc, "cache.enabled") != "false" {
		// An empty reranker endpoint is optional unless equivalence is required.
		rerankerNeeded := yamlString(doc, "cache.l3.reranker.equivalence") == "true" ||
			expand(yamlString(doc, "cache.l3.reranker.endpoint")) != ""
		if probes["bge"].Status == "ok" && (!rerankerNeeded || probes["qwen"].Status == "ok") &&
			a.tuneVectorReady(ctx, s, doc, expand, redisRow) {
			plan.L3 = yamlString(doc, "cache.l3.mode")
			if plan.L3 == "" {
				plan.L3 = "enforce"
			}
			fields = append(fields, field{"cache.l3.embedding.endpoint", "!!str", "${ROUTECACHE_PPU_EMBEDDING}"})
			if rerankerNeeded {
				fields = append(fields, field{"cache.l3.reranker.endpoint", "!!str", "${ROUTECACHE_PPU_RERANKER}"})
			}
		} else {
			plan.L3 = "degraded_exact"
			fields = append(fields, field{"cache.l3.enabled", "!!bool", "false"})
		}
	}
	for _, f := range fields {
		node := scalar(f.tag, f.value)
		if strings.HasPrefix(f.value, "${") {
			node.Style = yaml.DoubleQuotedStyle
		}
		if err := tuneField(doc, f.path, node); err != nil {
			return nil, tunePlan{}, err
		}
	}
	if s.managed == "" && s.template != "" && s.GatewayAdminKey != "" {
		key := scalar("!!str", "${ROUTECACHE_GATEWAY_ADMIN_KEY}")
		key.Style = yaml.DoubleQuotedStyle
		if err := tuneField(doc, "auth.admin_api_keys", &yaml.Node{
			Kind: yaml.SequenceNode, Tag: "!!seq", Content: []*yaml.Node{key},
		}); err != nil {
			return nil, tunePlan{}, err
		}
	}
	return doc, plan, nil
}

func (a *app) saveTuneConfig(j *v2Operation, s siteSettings, report preflightReport, knee int) (tunePlan, error) {
	doc, plan, err := a.tuneConfig(j.ctx, s, report, knee)
	if err != nil {
		return plan, err
	}
	body, err := yaml.Marshal(doc)
	if err != nil {
		return plan, errors.New("无法序列化校准配置")
	}
	path := filepath.Join(j.dir, tunedName)
	if err := atomicWrite(path, body); err != nil {
		return plan, errors.New("无法保存校准配置")
	}
	if err := a.checkConfig(j.ctx, s, path, doc); err != nil {
		_ = os.Remove(path)
		return plan, err
	}
	plan.Config, plan.SHA256 = tunedName, digest(body)
	return plan, nil
}
