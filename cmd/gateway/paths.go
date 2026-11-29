// 模块边界声明
// 职责 网关配置与项目根路径解析。
// 接口文档 docs/interfaces/gateway.md

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// resolveAbsolutePath 把外部传入的路径解析为已校验的绝对路径。
//
// 规则来自 docs/governance/path-and-naming-standard.md：
//   - 禁止依赖当前工作目录，因此不用 filepath.Abs 去"补全"路径；
//   - 相对路径以显式项目根或可执行文件位置识别出的项目根为基准；
//   - 空值回落到根目录下的固定子路径，保证零参数启动仍然可用；
//   - 仅在运行时把结果正规化为绝对路径并检查可访问性，仓库中不保存设备路径。
func resolveAbsolutePath(raw, rootEnv, fallback string) (string, error) {
	root := strings.TrimSpace(os.Getenv(rootEnv))
	if root != "" {
		if !filepath.IsAbs(root) {
			return "", fmt.Errorf("环境变量 %s 必须是绝对路径，实际为 %q", rootEnv, root)
		}
		root = filepath.Clean(root)
	}

	candidate := strings.TrimSpace(raw)
	relativeInput := candidate == "" || !filepath.IsAbs(candidate)
	if relativeInput && root == "" {
		root = projectRootFromExecutable(fallback)
	}
	switch {
	case candidate == "":
		if root == "" {
			return "", fmt.Errorf("未提供配置文件路径，且无法从可执行文件位置推导项目根；可设置 %s", rootEnv)
		}
		candidate = filepath.Join(root, filepath.FromSlash(fallback))
	case !filepath.IsAbs(candidate):
		if root == "" {
			return "", fmt.Errorf("无法为仓库相对配置路径 %q 确定项目根；可设置 %s", candidate, rootEnv)
		}
		candidate = filepath.Join(root, candidate)
	}

	abs := filepath.Clean(candidate)
	if !filepath.IsAbs(abs) {
		return "", fmt.Errorf("配置文件路径必须是绝对路径，实际为 %q", abs)
	}
	if relativeInput {
		rel, err := filepath.Rel(root, abs)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return "", fmt.Errorf("仓库相对配置路径不得越出项目根: %q", raw)
		}
	}
	if _, err := os.Stat(abs); err != nil {
		return "", fmt.Errorf("配置文件不可访问: %s: %w", abs, err)
	}
	return abs, nil
}

func projectRootFromExecutable(fallback string) string {
	executable, err := os.Executable()
	if err != nil {
		return ""
	}
	executableDir := filepath.Dir(executable)
	candidates := []string{executableDir, filepath.Dir(executableDir)}
	for _, candidate := range candidates {
		candidate = filepath.Clean(candidate)
		if _, err := os.Stat(filepath.Join(candidate, filepath.FromSlash(fallback))); err == nil {
			return candidate
		}
	}
	return ""
}
