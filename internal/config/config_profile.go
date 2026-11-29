// 模块边界声明
// 职责 在原有配置默认值上加载部署预设。
// 接口文档 docs/interfaces/config.md

package config

import (
	"bytes"
	"embed"
	"fmt"
	"io"

	"gopkg.in/yaml.v3"
)

//go:embed profiles/*.yaml
var deploymentProfiles embed.FS

func applyDeploymentProfile(raw []byte, cfg *Config) error {
	var header struct {
		Profile string `yaml:"profile"`
	}
	if err := yaml.Unmarshal(raw, &header); err != nil {
		return err
	}
	var layers []string
	switch header.Profile {
	case "":
		return nil
	case "minimal", "balanced", "ppu32k":
		layers = []string{header.Profile}
	case "ppu32k_compat", "ppu32k_cpu_fallback":
		layers = []string{"ppu32k", header.Profile}
	default:
		return fmt.Errorf("unknown deployment profile %q", header.Profile)
	}
	for _, name := range layers {
		data, err := deploymentProfiles.ReadFile("profiles/" + name + ".yaml")
		if err != nil {
			return err
		}
		expanded, err := expandEnv(string(data))
		if err != nil {
			return err
		}
		if err := decodeConfig([]byte(expanded), cfg); err != nil {
			return fmt.Errorf("invalid deployment profile %s: %w", name, err)
		}
	}
	return nil
}

func decodeConfig(raw []byte, cfg *Config) error {
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("配置文件必须只包含一个 YAML 文档")
	}
	return nil
}
