// Command structurecheck 校验发布包的模块文档、Go 导入边界和源码卫生。
package main

import (
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"unicode"
)

// overrideRoot 由 -root 参数提供，为空时回落到环境变量。
var overrideRoot string

// module 描述一个模块与其结构约束。
type module struct {
	ID   string // 模块编号，例如 M7
	Name string // 模块中文名
	Doc  string // 接口文档路径（相对仓库根，斜杠分隔）
	// Boundary 是承载「模块边界声明」头注释的代表性文件。
	// 为空表示该模块不适用（理论上不应出现）。
	Boundary string
}

// modules 是模块登记表。新增模块时必须在此登记，否则校验不会覆盖它。
var modules = []module{
	{"M0", "配置契约", "docs/interfaces/config.md", "internal/config/config.go"},
	{"M1", "结构化日志", "docs/interfaces/accesslog.md", "internal/accesslog/accesslog.go"},
	{"M2", "指标口径", "docs/interfaces/metrics.md", "internal/metrics/metrics.go"},
	{"M3", "上游适配", "docs/interfaces/backend.md", "internal/backend/adapter.go"},
	{"M4", "实例注册与熔断", "docs/interfaces/registry.md", "internal/registry/registry.go"},
	{"M5", "负载采集", "docs/interfaces/collector.md", "internal/collector/collector.go"},
	{"M6", "上下文估算", "docs/interfaces/estimate.md", "internal/estimate/estimator.go"},
	{"M7", "调度", "docs/interfaces/routing.md", "internal/routing/scheduler.go"},
	{"M8", "多级缓存", "docs/interfaces/cache.md", "internal/cache/key.go"},
	{"M9", "前缀亲和", "docs/interfaces/prefix.md", "internal/prefix/directory.go"},
	{"M10", "限流", "docs/interfaces/ratelimit.md", "internal/ratelimit/limiter.go"},
	{"M11", "接入层", "docs/interfaces/api.md", "internal/api/server.go"},
	{"M12", "进程装配", "docs/interfaces/gateway.md", "cmd/gateway/main.go"},
	{"M13", "仿真后端", "docs/interfaces/mock-backend.md", "services/mock-backend/main.go"},
	{"M14", "压测与材料工具", "docs/interfaces/tooling.md", "tools/README.md"},
	{"M15", "部署与运行", "docs/interfaces/deploy.md", "deploy/README.md"},
	{"M16", "测试与验证", "docs/interfaces/tests.md", "tests/README.md"},
	{"M17", "独立验收管理", "docs/interfaces/acceptance-manager.md", "services/acceptance-manager/main.go"},
	{"M18", "现场压测指挥台", "docs/interfaces/cockpit.md", "tools/cockpit/README.md"},
	{"M19", "ONNX 嵌入侧车", "docs/interfaces/embedding-onnx.md", "services/embedding-onnx/server.py"},
	{"M20", "领域语义策略", "docs/interfaces/guardpolicy.md", "internal/cache/guardpolicy/policy.go"},
	{"M21", "缓存标签规范化", "docs/interfaces/tagutil.md", "internal/cache/tagutil/tags.go"},
	{"M22", "符号任务解析", "docs/interfaces/taskast.md", "internal/cache/taskast/parse.go"},
	{"M23", "遗留任务护栏", "docs/interfaces/legacyguard.md", "internal/cache/legacyguard/projection.go"},
}

// 总纲必需章节。
var requiredOutline = []string{
	"为什么这样做",
	"模块地图",
	"铁律",
	"任务路由表",
	"数据流",
	"已知契约偏差",
	"接口文档索引",
	"接口文档固定骨架",
}

// 每份模块接口文档的必需章节（顺序与名称都固定）。
var requiredDocSections = []string{
	"职责与边界",
	"对外接口",
	"禁止事项",
	"变更记录",
}

// boundaryMarker 是源码边界声明头里的标记词。
const boundaryMarker = "模块边界声明"

// 遍历 Markdown 时跳过的目录（生成物、缓存、二进制资源）。
var skipDirs = map[string]bool{
	".git":         true,
	".workbuddy":   true,
	".vscode":      true,
	".idea":        true,
	"node_modules": true,
	"dist":         true,
	"vendor":       true,
	"bin":          true,
	"output":       true,
	"tmp":          true,
	"artifacts":    true,
	"coverage":     true,
	"reports":      true,
	"__pycache__":  true,
}

type checker struct {
	root     string
	problems []string
}

func (c *checker) failf(format string, args ...any) {
	c.problems = append(c.problems, fmt.Sprintf(format, args...))
}

// abs 把仓库相对路径（斜杠分隔）转为本机绝对路径。
func (c *checker) abs(rel string) string {
	return filepath.Join(c.root, filepath.FromSlash(rel))
}

func main() {
	flag.StringVar(&overrideRoot, "root", "", "仓库绝对根目录（留空则取环境变量 "+projectRootEnv+")")
	flag.Parse()

	root, err := resolveRoot(overrideRoot, projectRootEnv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "structurecheck: %v\n", err)
		os.Exit(2)
	}

	fmt.Printf("structurecheck: 校验根目录 %s\n\n", root)

	c := &checker{root: root}
	c.checkOutline()
	c.checkModuleDocs()
	c.checkBoundaryHeaders()
	c.checkMarkdownLinks()
	c.checkGoFileSizes()
	c.checkGoFormatting()
	checkedGo := c.checkGoImportBoundaries()

	if len(c.problems) > 0 {
		fmt.Fprintf(os.Stderr, "结构校验失败：发现 %d 个问题\n\n", len(c.problems))
		for i, p := range c.problems {
			fmt.Fprintf(os.Stderr, "%2d) %s\n\n", i+1, p)
		}
		fmt.Fprintln(os.Stderr, "修复说明见 docs/INTERFACES.md 与 tools/README.md。")
		os.Exit(1)
	}

	fmt.Printf("结构校验通过：0 个问题，0 个历史行数豁免（%d 个模块，%d 项总纲章节，Go 行数与 gofmt，%d 份生产 Go 文件的 AST Import 边界）。\n",
		len(modules), len(requiredOutline), checkedGo)
}

// projectRootEnv 是仓库根目录环境变量名。
const projectRootEnv = "MAAS_GATEWAY_PROJECT_ROOT"

// resolveRoot 优先使用显式根目录。直接运行时使用当前目录。
func resolveRoot(flagValue, envName string) (string, error) {
	raw := strings.TrimSpace(flagValue)
	source := "-root 参数"
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv(envName))
		source = "环境变量 " + envName
	}
	if raw == "" {
		cwd, err := os.Getwd()
		if err != nil {
			return "", fmt.Errorf("无法获取当前目录: %w", err)
		}
		raw, source = cwd, "当前目录"
	}
	if !filepath.IsAbs(raw) {
		return "", fmt.Errorf("%s 必须是绝对路径，实际为 %q", source, raw)
	}
	cleaned := filepath.Clean(raw)
	info, err := os.Stat(cleaned)
	if err != nil {
		return "", fmt.Errorf("无法访问 %s: %w", cleaned, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%s 不是目录: %s", source, cleaned)
	}
	return cleaned, nil
}

// ---------------------------------------------------------------- 检查项

// checkOutline 校验总纲存在且含全部必需章节。
func (c *checker) checkOutline() {
	const outlineRel = "docs/INTERFACES.md"
	outlineAbs := c.abs(outlineRel)

	raw, err := os.ReadFile(outlineAbs)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			c.failf("缺少总纲 %s。它是模块边界体系的入口，必须先建立：\n"+
				"      发布工程导航见 %s。",
				outlineRel, "docs/code-map.md")
			return
		}
		c.failf("无法读取总纲 %s: %v", outlineRel, err)
		return
	}

	headings := collectHeadings(string(raw))
	for _, want := range requiredOutline {
		if _, ok := headings[normalizeAnchor(want)]; !ok {
			c.failf("总纲 %s 缺少必需章节：## %s\n"+
				"      该章节名是硬契约（其他文档与 agent 按名检索），不要改名。",
				outlineRel, want)
		}
	}
}

// checkModuleDocs 校验每个模块的接口文档存在且含四个固定章节。
func (c *checker) checkModuleDocs() {
	for _, m := range modules {
		raw, err := os.ReadFile(c.abs(m.Doc))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				c.failf("模块 %s（%s）缺少接口文档：%s\n"+
					"      每个模块必须有一份，且含四个固定章节：%s",
					m.ID, m.Name, m.Doc, strings.Join(requiredDocSections, " / "))
				continue
			}
			c.failf("无法读取 %s 的接口文档 %s: %v", m.ID, m.Doc, err)
			continue
		}

		headings := collectHeadings(string(raw))
		for _, want := range requiredDocSections {
			if _, ok := headings[normalizeAnchor(want)]; !ok {
				c.failf("%s（模块 %s）缺少必需章节：## %s\n"+
					"      固定骨架为：%s（顺序与名称都不要改）。",
					m.Doc, m.ID, want, strings.Join(requiredDocSections, " / "))
			}
		}
	}
}

// checkBoundaryHeaders 校验代表性源码文件保留了模块边界声明头。
func (c *checker) checkBoundaryHeaders() {
	for _, m := range modules {
		if m.Boundary == "" {
			continue
		}
		raw, err := os.ReadFile(c.abs(m.Boundary))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				c.failf("模块 %s（%s）的边界声明文件不存在：%s\n"+
					"      若该文件被移动或改名，请同步更新 tools/README.md 与 docs/INTERFACES.md，\n"+
					"      并修改本工具 tools/structurecheck/main.go 的 modules 表。",
					m.ID, m.Name, m.Boundary)
				continue
			}
			c.failf("无法读取 %s: %v", m.Boundary, err)
			continue
		}

		text := string(raw)
		if !strings.Contains(text, boundaryMarker) {
			c.failf("%s 缺少「%s」头注释（模块 %s）。\n"+
				"      每个模块的代表性源码文件顶部必须有一段边界声明，至少写明：\n"+
				"      模块 ID / 职责 / 允许修改范围 / 禁止修改范围 / 接口文档路径 /\n"+
				"      改接口时必须同步哪份文档。参考任意其他模块的写法。",
				m.Boundary, boundaryMarker, m.ID)
			continue
		}
		// 边界声明里必须写明对应的接口文档路径，否则读到它的人不知道该去哪查契约。
		if !strings.Contains(text, m.Doc) {
			c.failf("%s 的边界声明里没有写明接口文档路径 %s（模块 %s）。\n"+
				"      声明必须包含该路径，否则读到源码的人无法定位契约。",
				m.Boundary, m.Doc, m.ID)
		}
	}
}

// mdLinkRe 匹配 Markdown 行内链接 [文本](目标)。
var mdLinkRe = regexp.MustCompile(`\[[^\]]*\]\(([^)]+)\)`)

// checkMarkdownLinks 校验 Markdown 链接指向的文件与锚点可达。
func (c *checker) checkMarkdownLinks() {
	files := c.markdownFiles()
	// 预读并缓存所有 Markdown 的标题集合，供锚点校验使用。
	headingCache := make(map[string]map[string]struct{}, len(files))
	readHeadings := func(abs string) (map[string]struct{}, error) {
		if h, ok := headingCache[abs]; ok {
			return h, nil
		}
		raw, err := os.ReadFile(abs)
		if err != nil {
			return nil, err
		}
		h := collectHeadings(string(raw))
		headingCache[abs] = h
		return h, nil
	}

	// 先读一遍，确保被引用的文件即使不是 .md（例如 .go）也能取到标题缓存。
	for _, abs := range files {
		if _, err := readHeadings(abs); err != nil {
			c.failf("无法读取 %s: %v", relOf(c.root, abs), err)
		}
	}

	for _, abs := range files {
		rel := relOf(c.root, abs)
		raw, err := os.ReadFile(abs)
		if err != nil {
			continue
		}
		dir := filepath.Dir(abs)

		for _, m := range mdLinkRe.FindAllStringSubmatch(stripCode(string(raw)), -1) {
			target := strings.TrimSpace(m[1])
			if target == "" || strings.HasPrefix(target, "http://") ||
				strings.HasPrefix(target, "https://") ||
				strings.HasPrefix(target, "mailto:") ||
				strings.HasPrefix(target, "#") {
				continue
			}

			pathPart, anchor := splitAnchor(target)
			if decoded, derr := url.PathUnescape(pathPart); derr == nil {
				pathPart = decoded
			}

			var targetAbs string
			if pathPart == "" {
				targetAbs = abs // 纯锚点链接已在上面跳过，这里兜底
			} else {
				targetAbs = filepath.Clean(filepath.Join(dir, filepath.FromSlash(pathPart)))
			}

			info, serr := os.Stat(targetAbs)
			if serr != nil {
				c.failf("%s 里的链接指向不存在的路径：%s\n"+
					"      解析后为 %s。注意相对层级：从 docs/interfaces/x.md 引用仓库根文件\n"+
					"      需要 ../../ 而不是 ../。",
					rel, target, relOf(c.root, targetAbs))
				continue
			}
			if anchor == "" {
				continue
			}
			if info.IsDir() {
				continue // 目录链接无法校验锚点
			}

			anchors, herr := readHeadings(targetAbs)
			if herr != nil {
				continue // 非文本文件（例如 PDF），跳过锚点校验
			}
			want := normalizeAnchor(anchor)
			if _, ok := anchors[want]; !ok {
				c.failf("%s 里的链接锚点找不到对应标题：%s\n"+
					"      目标文件 %s 中没有匹配「%s」的标题。\n"+
					"      注意：标题不要用 emoji（锚点不稳定），被引用的标题保持纯文字。",
					rel, target, relOf(c.root, targetAbs), decodeAnchorBest(anchor))
			}
		}
	}
}

// markdownFiles 递归收集需要校验的 Markdown 文件（绝对路径，已排序）。
func (c *checker) markdownFiles() []string {
	var out []string
	_ = filepath.WalkDir(c.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // 不可访问的目录直接跳过，不因此让校验失败
		}
		name := d.Name()
		if d.IsDir() {
			if path == c.root {
				return nil
			}
			if skipDirs[name] || strings.HasPrefix(name, ".") && name != "." {
				// 隐藏目录一并跳过（.github 例外：它存放 agent 薄壳与 PR 模板）
				if name == ".github" {
					return nil
				}
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(strings.ToLower(name), ".md") {
			return nil
		}
		out = append(out, path)
		return nil
	})
	sort.Strings(out)
	return out
}

// ---------------------------------------------------------------- 工具函数

// headingRe 匹配二级及以下的 ATX 标题。
var headingRe = regexp.MustCompile(`(?m)^(#{1,6})[ \t]+(.+?)[ \t]*#*[ \t]*$`)

// collectHeadings 返回文档中所有标题的归一化锚点集合。
//
// 先剔除代码块再扫描：模板骨架里的示例标题（例如一份"文档应该长这样"的
// ``` 围栏）不是真实章节，把它算进来会让锚点校验出现假通过。
func collectHeadings(text string) map[string]struct{} {
	out := make(map[string]struct{})
	for _, m := range headingRe.FindAllStringSubmatch(stripCode(text), -1) {
		out[normalizeAnchor(m[2])] = struct{}{}
	}
	return out
}

// enumPrefixRe 匹配标题开头的序号："1."、"1、"、"1)"、"一、"、"（一）" 等。
//
// 章节名带序号很常见（例如总纲的 "## 1. 为什么这样做"），但序号不参与锚点
// 语义，不应让「按章节名检索」失效。
var enumPrefixRe = regexp.MustCompile(`^[\s（(]*[0-9一二三四五六七八九十百]+[\s.、)）:：]*`)

// stripEnumeration 去掉标题开头的序号；整行都是序号时原样返回，避免归一化成空串。
func stripEnumeration(s string) string {
	out := enumPrefixRe.ReplaceAllString(s, "")
	if strings.TrimSpace(out) == "" {
		return s
	}
	return out
}

// normalizeAnchor 把标题或锚点归一化成可比较的形式。
//
// 刻意宽松：先去掉开头的序号，再只保留字母、数字与 CJK，丢掉所有标点、
// 空格、反引号与连字符。这样不必精确复刻 GitHub 的 slug 算法，也宁可宽松
// 也不要误报。
func normalizeAnchor(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(stripEnumeration(s)) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// inlineCodeRe 匹配行内代码 `...`。
var inlineCodeRe = regexp.MustCompile("`[^`\n]*`")

// stripCode 去掉围栏代码块与行内代码。
//
// 必须做这一步：Go 泛型写法 `func Some[T any](v T) Optional[T]` 里同时出现
// [] 与 ()，会被链接正则误判成 Markdown 链接 "T -> v T"。代码块里的内容本来
// 也不该渲染成链接，剔除后再扫描只会减少误报，不会漏报真实链接。
//
// 逐行扫描而不是用一条正则吞掉整块：围栏不配对时，逐行版本最多影响后续行，
// 不会把整篇文档静默吃掉。
func stripCode(text string) string {
	var b strings.Builder
	fence := "" // 非空表示当前在围栏代码块内，值是围栏字符（``` 或 ~~~）
	for _, line := range strings.Split(text, "\n") {
		trimmed := strings.TrimSpace(line)
		if fence == "" {
			if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
				fence = trimmed[:3]
				b.WriteString("\n")
				continue
			}
			b.WriteString(inlineCodeRe.ReplaceAllString(line, ""))
			b.WriteString("\n")
			continue
		}
		if strings.HasPrefix(trimmed, fence) {
			fence = ""
		}
		b.WriteString("\n") // 保留行数，便于未来按行定位
	}
	return b.String()
}

// splitAnchor 把 "path#anchor" 拆开；无 # 时 anchor 为空。
func splitAnchor(target string) (string, string) {
	if i := strings.Index(target, "#"); i >= 0 {
		return target[:i], target[i+1:]
	}
	return target, ""
}

// decodeAnchorBest 尽力把锚点还原成可读形式，仅用于错误信息。
func decodeAnchorBest(anchor string) string {
	if decoded, err := url.PathUnescape(anchor); err == nil {
		return decoded
	}
	return anchor
}

// relOf 返回 path 相对 root 的斜杠分隔路径；不在 root 下时原样返回。
func relOf(root, path string) string {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return path
	}
	return filepath.ToSlash(rel)
}
