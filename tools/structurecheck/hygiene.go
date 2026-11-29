// 模块边界声明
// 职责 校验发布源码的文件行数和 gofmt 风格。
// 接口文档 docs/interfaces/tooling.md

package main

import (
	"bytes"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

const maxGoLines = 800

func (c *checker) checkGoFileSizes() {
	err := filepath.WalkDir(c.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git":
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		lines := bytes.Count(raw, []byte{'\n'})
		if len(raw) > 0 && raw[len(raw)-1] != '\n' {
			lines++
		}
		if lines > maxGoLines {
			c.failf("%s 有 %d 行，超过 %d 行上限。", relOf(c.root, path), lines, maxGoLines)
		}
		return nil
	})
	if err != nil {
		c.failf("无法校验 Go 文件: %v", err)
	}
}

func (c *checker) checkGoFormatting() {
	cmd := exec.Command("gofmt", "-l", ".")
	cmd.Dir = c.root
	out, err := cmd.CombinedOutput()
	files := strings.TrimSpace(string(out))
	if err != nil {
		c.failf("gofmt -l 执行失败: %v\n%s", err, files)
		return
	}
	if files != "" {
		c.failf("gofmt 未通过的文件\n%s", files)
	}
}
