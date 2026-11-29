// 模块边界声明
// 职责 热更新白名单、配置合并和差异校验。
// 接口文档 docs/interfaces/config.md

package config

import (
	"bytes"
	"fmt"
	"io"
	"reflect"

	"gopkg.in/yaml.v3"
)

// ReloadDocument accepts a raw configuration, a patch envelope, or the
// explicit file selector. Only Load expands file environment placeholders.
func ReloadDocument(raw []byte, current *Config) (next *Config, fromFile, validateOnly bool, err error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, true, false, nil
	}
	var root map[string]any
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	if err := dec.Decode(&root); err != nil || root == nil {
		return nil, false, false, fmt.Errorf("expected a configuration mapping")
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, false, false, fmt.Errorf("expected a single configuration document")
	}
	if source, ok := root["source"]; ok {
		if len(root) != 1 || source != "file" {
			return nil, false, false, fmt.Errorf("expected source: file")
		}
		return nil, true, false, nil
	}
	if patch, ok := root["patch"]; ok {
		fields, _ := patch.(map[string]any)
		if flag, present := root["validate_only"]; present {
			dryRun, ok := flag.(bool)
			if !ok {
				return nil, false, false, fmt.Errorf("validate_only must be a boolean")
			}
			validateOnly = dryRun
			delete(root, "validate_only")
		}
		if fields == nil || len(root) != 1 {
			return nil, false, false, fmt.Errorf("expected a patch mapping")
		}
		cfg, err := applyReloadPatch(current, fields)
		return cfg, false, validateOnly, err
	}
	if _, present := root["validate_only"]; present {
		return nil, false, false, fmt.Errorf("validate_only requires a patch")
	}
	cfg, err := Parse(raw)
	return cfg, false, false, err
}

var reloadPaths = map[string]map[string]bool{
	"routing":       {"weights": true, "max_concurrency_per_instance": true, "soft_pd": true, "cascade": true, "queue": false},
	"routing.queue": {"slo": true},
	"cache":         {"policy": false},
	"cache.policy":  {"deny_tools": true, "read_only_tools": true, "auto_detect_readonly_annotations": true},
	"security":      {"pii_redaction": true},
	"":              {"models": true, "routing": false, "cache": false, "budget": true, "security": false},
}

func checkReloadPatch(path string, patch map[string]any) error {
	for key, value := range patch {
		leaf, allowed := reloadPaths[path][key]
		if !allowed {
			return fmt.Errorf("patch contains a restart-only or unknown field")
		}
		if leaf {
			continue
		}
		nested, ok := value.(map[string]any)
		if !ok {
			return fmt.Errorf("patch section must be a mapping")
		}
		child := key
		if path != "" {
			child = path + "." + key
		}
		if err := checkReloadPatch(child, nested); err != nil {
			return err
		}
	}
	return nil
}

func applyReloadPatch(current *Config, patch map[string]any) (*Config, error) {
	if err := checkReloadPatch("", patch); err != nil {
		return nil, err
	}
	patchRaw, err := yaml.Marshal(patch)
	if err != nil {
		return nil, err
	}
	decoder := yaml.NewDecoder(bytes.NewReader(patchRaw))
	decoder.KnownFields(true)
	var shape Config
	if err := decoder.Decode(&shape); err != nil {
		return nil, err
	}
	base := *current
	if base.Cache.Policy == nil {
		base.Cache.Policy = &CachePolicyConfig{DenyTools: true}
	}
	if base.Routing.SoftPD == (SoftPDConf{}) {
		base.Routing.SoftPD = DefaultSoftPD()
	}
	raw, err := yaml.Marshal(&base)
	if err != nil {
		return nil, err
	}
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	mergeReloadFields(fields, patch)
	raw, err = yaml.Marshal(fields)
	if err != nil {
		return nil, err
	}
	return Parse(raw)
}

func mergeReloadFields(target, patch map[string]any) {
	for key, value := range patch {
		switch v := value.(type) {
		case nil:
			delete(target, key)
		case map[string]any:
			child, ok := target[key].(map[string]any)
			if !ok {
				child = make(map[string]any)
				target[key] = child
			}
			mergeReloadFields(child, v)
		default:
			target[key] = value
		}
	}
}

// ReloadChanges rejects edits to settings whose resources were assembled at
// startup. It reports paths without disclosing configuration values.
func ReloadChanges(current, next *Config) ([]string, error) {
	before, err := yaml.Marshal(restartOnly(current))
	if err != nil {
		return nil, err
	}
	after, err := yaml.Marshal(restartOnly(next))
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(before, after) {
		return nil, fmt.Errorf("configuration edit requires a restart")
	}
	changed := []string{}
	for _, field := range []struct {
		path      string
		old, next any
	}{
		{"models", current.Models, next.Models},
		{"routing.weights", current.Routing.Weights, next.Routing.Weights},
		{"routing.max_concurrency_per_instance", current.Routing.MaxConcurrencyPerInstance, next.Routing.MaxConcurrencyPerInstance},
		{"routing.soft_pd", current.Routing.SoftPD, next.Routing.SoftPD},
		{"routing.cascade", current.Routing.Cascade, next.Routing.Cascade},
		{"routing.queue.slo", current.Routing.Queue.SLO, next.Routing.Queue.SLO},
		{"cache.policy", toolConfig(current), toolConfig(next)},
		{"budget", current.Budget, next.Budget},
		{"security.pii_redaction", current.Security.PIIRedaction, next.Security.PIIRedaction},
	} {
		// YAML canonicalizes nil and empty collections produced by round-trips.
		a, _ := yaml.Marshal(field.old)
		b, _ := yaml.Marshal(field.next)
		if !bytes.Equal(a, b) {
			changed = append(changed, field.path)
		}
	}
	return changed, nil
}

func toolConfig(c *Config) CachePolicyConfig {
	if c.Cache.Policy != nil {
		return CachePolicyConfig{
			DenyTools: c.Cache.Policy.DenyTools, ReadOnlyTools: c.Cache.Policy.ReadOnlyTools,
			AutoDetectReadonlyAnnotations: c.Cache.Policy.AutoDetectReadonlyAnnotations,
		}
	}
	return CachePolicyConfig{DenyTools: true}
}

func restartOnly(c *Config) Config {
	out := *c
	out.Models = nil
	out.Routing.Weights = RoutingWeights{}
	out.Routing.MaxConcurrencyPerInstance = 0
	out.Routing.SoftPD = SoftPDConf{}
	out.Routing.Cascade = CascadeConfig{}
	out.Routing.Queue.SLO = QueueSLOConf{}
	out.Budget = BudgetConfig{}
	out.Security = SecurityConfig{}
	if c.Cache.Policy != nil {
		policy := *c.Cache.Policy
		policy.DenyTools = false
		policy.ReadOnlyTools = nil
		policy.AutoDetectReadonlyAnnotations = false
		out.Cache.Policy = nil
		if !reflect.ValueOf(policy).IsZero() {
			out.Cache.Policy = &policy
		}
	}
	return out
}
