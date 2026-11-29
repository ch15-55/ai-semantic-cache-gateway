// 模块边界声明
// 职责 验证与规范化缓存标签，不持有租户、索引或后端状态。
// 接口文档 docs/interfaces/tagutil.md

package tagutil

import (
	"errors"
	"regexp"
	"slices"
	"strings"
)

var validTag = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9:._/-]*$`)

// Normalize returns a canonical, case-sensitive set. Errors carry a fixed
// reason so callers can log validation failures without retaining tag text.
func Normalize(raw []string, maxTags, maxLength int) ([]string, error) {
	if len(raw) > maxTags {
		return nil, errors.New("too_many_tags")
	}
	tags := make([]string, 0, len(raw))
	for _, value := range raw {
		tag := strings.TrimSpace(value)
		switch {
		case len(tag) > maxLength:
			return nil, errors.New("tag_too_long")
		case !validTag.MatchString(tag):
			return nil, errors.New("invalid_tag")
		}
		tags = append(tags, strings.Clone(tag))
	}
	slices.Sort(tags)
	return slices.Compact(tags), nil
}
