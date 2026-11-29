// 模块边界声明
// 职责 Prometheus 样本与标签解析。
// 接口文档 docs/interfaces/registry.md

package registry

import (
	"math"
	"strconv"
	"strings"
)

// ParsePrometheusMetric 从 Prometheus 文本格式中解析指定指标的值。
//
// 之所以自己写解析而不是引入 prometheus/common/expfmt：网关只需要读几个
// gauge 值，为此引入一个较大的依赖并不划算；而且真机与 Mock 的指标格式
// 都是标准文本格式，几十行解析足够，且便于按需容忍标签顺序变化。
//
// 返回匹配到的第一条指标的值；找不到或解析失败时 ok 为 false，
// 由调用方决定是否把该信号标记为无效（而不是当成 0）。
func ParsePrometheusMetric(body string, metricName string, labelFilters map[string]string) (float64, bool) {
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, labels, value, ok := splitMetricLine(line)
		if !ok || name != metricName {
			continue
		}
		if !labelsMatch(labels, labelFilters) {
			continue
		}
		f, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			continue
		}
		return f, true
	}
	return 0, false
}

// PrometheusLabelValues returns label values present in metric samples.
func PrometheusLabelValues(body, label string) []string {
	values := make(map[string]struct{})
	for line := range strings.SplitSeq(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		_, labels, _, ok := splitMetricLine(line)
		if value, exists := labels[label]; ok && exists {
			values[value] = struct{}{}
		}
	}
	out := make([]string, 0, len(values))
	for value := range values {
		out = append(out, value)
	}
	return out
}

// splitMetricLine 解析 "name{a="b",c="d"} 1.23" 形式的一行。
func splitMetricLine(line string) (name string, labels map[string]string, value string, ok bool) {
	labels = map[string]string{}

	// 分离指标名与标签段。
	nameEnd := strings.IndexByte(line, '{')
	if nameEnd < 0 {
		// 无标签形式：name value
		parts := strings.Fields(line)
		if len(parts) < 2 {
			return "", nil, "", false
		}
		return parts[0], labels, parts[1], true
	}

	name = line[:nameEnd]
	rest := line[nameEnd+1:]

	closeIdx := strings.IndexByte(rest, '}')
	if closeIdx < 0 {
		return "", nil, "", false
	}
	labelStr := rest[:closeIdx]
	after := strings.TrimSpace(rest[closeIdx+1:])

	fields := strings.Fields(after)
	if len(fields) < 1 {
		return "", nil, "", false
	}
	value = fields[0]

	// 解析标签对。这里用简单的状态机而不是按逗号切分，
	// 因为标签值里可能包含逗号（例如某些带描述信息的标签）。
	i := 0
	for i < len(labelStr) {
		eq := strings.IndexByte(labelStr[i:], '=')
		if eq < 0 {
			break
		}
		eq += i
		key := strings.TrimSpace(labelStr[i:eq])
		if eq+1 >= len(labelStr) || labelStr[eq+1] != '"' {
			break
		}
		j := eq + 2
		var sb strings.Builder
		for j < len(labelStr) {
			c := labelStr[j]
			if c == '\\' && j+1 < len(labelStr) {
				sb.WriteByte(labelStr[j+1])
				j += 2
				continue
			}
			if c == '"' {
				break
			}
			sb.WriteByte(c)
			j++
		}
		labels[key] = sb.String()
		// 跳到下一个标签对的起点。
		comma := strings.IndexByte(labelStr[j:], ',')
		if comma < 0 {
			break
		}
		i = j + comma + 1
		for i < len(labelStr) && labelStr[i] == ' ' {
			i++
		}
	}
	return name, labels, value, true
}

// labelsMatch 判断解析出的标签是否包含全部期望的过滤条件。
func labelsMatch(labels, filters map[string]string) bool {
	for k, want := range filters {
		if labels[k] != want {
			return false
		}
	}
	return true
}
