package main

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// An internal dependency must be declared here. Unlisted packages are leaves.
var allowedInternalImports = map[string][]string{
	"api":               {"accesslog", "backend", "budget", "cache", "config", "estimate", "metrics", "prefix", "ratelimit", "registry", "routing"},
	"budget":            {"config"},
	"cache":             {"backend", "cache/bilingual", "cache/guardpolicy", "cache/legacyguard", "cache/tagutil", "cache/taskast", "estimate"},
	"cache/legacyguard": {"cache/taskast"},
	"collector":         {"accesslog", "backend", "registry"},
	"config":            {"cache/bilingual", "cache/guardpolicy"},
	"registry":          {"config"},
	"routing":           {"config", "estimate", "registry"},
}

func (c *checker) checkGoImportBoundaries() int {
	raw, err := os.ReadFile(c.abs("go.mod"))
	if err != nil {
		c.failf("AST 导入校验无法读取 go.mod：%v", err)
		return 0
	}
	var modulePath string
	for line := range strings.SplitSeq(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "module" {
			modulePath = fields[1]
			if strings.HasPrefix(modulePath, "\"") {
				modulePath, _ = strconv.Unquote(modulePath)
			}
			break
		}
	}
	if modulePath == "" {
		c.failf("AST 导入校验无法识别 go.mod 中的 module")
		return 0
	}

	prefix := modulePath + "/internal/"
	checked := 0
	files := token.NewFileSet()
	err = filepath.WalkDir(c.abs("internal"), func(file string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		rel := relOf(c.root, file)
		from := strings.TrimPrefix(path.Dir(rel)+"/", "internal/")
		from = strings.TrimSuffix(from, "/")
		tree, err := parser.ParseFile(files, file, nil, parser.ImportsOnly)
		if err != nil {
			c.failf("AST 导入校验无法解析 %s：%v", rel, err)
			return nil
		}
		checked++
		for _, imp := range tree.Imports {
			target, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				c.failf("%s:%d 导入路径无效：%v", rel, files.Position(imp.Pos()).Line, err)
				continue
			}
			to, internal := strings.CutPrefix(target, prefix)
			if internal && !slices.Contains(allowedInternalImports[from], to) {
				c.failf("%s:%d 违反 AST 导入边界：internal/%s → internal/%s",
					rel, files.Position(imp.Pos()).Line, from, to)
			}
		}
		return nil
	})
	if err != nil {
		c.failf("AST 导入校验无法遍历 internal：%v", err)
	}
	if checked == 0 {
		c.failf("AST 导入校验未发现生产 Go 文件")
	}
	return checked
}
