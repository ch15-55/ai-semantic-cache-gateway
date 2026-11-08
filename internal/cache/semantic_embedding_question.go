package cache

import (
	"regexp"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

var semanticEmbeddingPreambleRE = regexp.MustCompile(`^(?:请|麻烦|烦请|劳驾|我想|想|这里有个|我有个|有个)(?:帮我|帮忙)?(?:确认|说明|了解|解释|核对|介绍|请教|咨询|配置问题)(?:一下|一个细节|一件事)?$`)
var semanticEmbeddingConfigPreambleRE = regexp.MustCompile(`^(?:按|就|针对|说到|关于|对于|围绕)(?:当前|目前|这里|这套|这项|这个|正在|使用|所|的|服务|系统|配置|设置|参数|值|而言|采用)+$`)
var semanticEmbeddingOutputRE = regexp.MustCompile(`^(?:(?:请)?(?:直接)?(?:给出|返回|说明)(?:这个|对应的|这一项|该)?(?:配置值|数值|配置参数)|请用一句话回答|只需回答这一项|请围绕这个问题作答|请给出简短说明|我只需要了解这一配置)[。.!！]?$`)
var semanticEmbeddingRoutineConditionRE = regexp.MustCompile(`^(?:默认|(?:调用|触发|进行)?(?:重排|重排器|重排接口|打分|评分|排序)(?:接口|服务)?)$`)
var semanticEmbeddingPerCallRE = regexp.MustCompile(`每次|单次|一次|每批|单批|一批|每轮|单轮|一轮`)
var semanticEmbeddingPerRecordRE = regexp.MustCompile(`每条|单条|每个|单个|一个`)
var semanticEmbeddingVectorUnitRE = regexp.MustCompile(`^(?:每条|单条|每个|单个|一个)(?:的)?(?:嵌入)?(?:向量|记录)`)

// A closed vocabulary for the existing typed-property grammar. Unknown names,
// conditions and relationships retain their original embedding model input.
var semanticEmbeddingFactTerms = func() []string {
	terms := strings.Fields(`跨副本 跨实例 进程内 本地内存 本地 进程 副本 实例 之间 共享 内存
		第一级 第二级 第三级 第四级 第一层 第二层 第三层 第四层 一级 二级 三级 四级 l1 l2 l3 l4
		嵌入向量 嵌入 向量 集合 每条 单条 每个 单个 一个 记录 条目 键值对 键值 缓存项 缓存 层 数据 键
		重排器 重排 接口 服务 候选 列表 打分 调用 请求 每次 单次 一次 每批 单批 一批
		默认情况下 默认 缺省 当前 目前 实际 现在 配置项 配置 具体 设置 采用 使用 存放 存储 保存 写入 保留 存活 有效 留在 容纳
		最多 最大 上限 有效期 有效时间 有效时长 失效窗口 过期窗口 过期时间间隔 过期时间 过期时长 存活时长 存活时间
		保留时长 保留时间 留存时长 留存时间 保存时长 失效时间 过期 失效 到期 时间间隔 时长 时间
		坐标分量 坐标个数 坐标值 坐标 维度数 维度 维数 向量长度 长度 分量
		条目数量 条目数 记录数量 记录数 数量 条数 个数 容量 输入 数值 处理 提交 带上 接收 传入 放入 发送 包含
		多少个 多少条 多少项 多少维 多少 几个 几条 几项 几维 几个坐标 多长时间 多长 多久 什么时候
		能够 允许 可以 要求 规定 采用 对应 作为 用于 用来 构成 设成 设置成 配置成 设置为 配置为
		这里 的 中 里 那 这 每 条 个 项 维 把 了 成 为 在 时 会 能 可 有 给 对 由 后 是 被 来`)
	sort.Slice(terms, func(i, j int) bool { return len(terms[i]) > len(terms[j]) })
	return terms
}()

// This helper is for embedding computation only. Raw questions, profile IDs,
// reranker inputs and every answer decision keep their existing semantics.
func semanticEmbeddingModelQuestion(query semanticEntry) string {
	original := semanticModelQuestion(query.Question)
	if query.Evidence != "" || query.Session != "" || strings.ContainsAny(query.Question, "\n\r`\"'“”‘’「」『』《》«»") {
		return original
	}
	body := strings.TrimSpace(query.Question)
	for {
		separator := strings.IndexAny(body, "，,：:")
		if separator < 0 {
			break
		}
		prefix := strings.TrimSpace(body[:separator])
		if !semanticEmbeddingPreambleRE.MatchString(prefix) && !semanticEmbeddingConfigPreambleRE.MatchString(prefix) {
			break
		}
		_, width := utf8.DecodeRuneInString(body[separator:])
		body = strings.TrimSpace(body[separator+width:])
	}
	end := strings.IndexAny(body, "?？")
	if end < 0 {
		return original
	}
	_, width := utf8.DecodeRuneInString(body[end:])
	suffix := strings.TrimSpace(body[end+width:])
	if suffix != "" && !semanticEmbeddingOutputRE.MatchString(suffix) {
		return original
	}
	body = body[:end+width]
	if semanticQuestionForm(body) != semanticFormValue {
		return original
	}
	for _, clause := range semanticClauseSplit(body) {
		if condition := semanticClauseCondition(clause); condition != "" && !semanticEmbeddingRoutineConditionRE.MatchString(condition) && !strings.HasSuffix(condition, "在默认") {
			return original
		}
	}
	for start := 0; start < len(body); {
		index := strings.Index(body[start:], "后")
		if index < 0 {
			break
		}
		index += start
		prefix := body[:index]
		if !strings.HasSuffix(prefix, "多长时间") && !strings.HasSuffix(prefix, "多久") && !strings.HasSuffix(prefix, "多少时间") {
			return original
		}
		start = index + len("后")
	}
	fact := semanticQuestionFactFrom(body)
	if fact.Ambiguous || fact.Subject == "" || strings.ContainsAny(fact.Layer, "|?") {
		return original
	}
	switch fact.Property {
	case "lifetime", "entry_capacity", "byte_capacity", "dimension", "input_candidate_limit":
	default:
		// Observed populations and per-call quantities are not stable settings.
		return original
	}
	if strings.Contains(body, "实际") || ((fact.Property == "lifetime" || fact.Property == "dimension") && semanticFactLimitRE.MatchString(body)) {
		return original
	}
	for _, marker := range []string{"当前", "目前", "现在"} {
		if strings.Contains(body, marker) && !strings.Contains(body, "配置") && !strings.Contains(body, "设置") {
			return original
		}
	}
	slots := extractSlots(query.Question)
	if quantifier := semanticRawQuantifierValue(query.Question); quantifier != "" {
		slots[string(slotQuantifier)] = quantifier
	}
	if slots[string(slotNegation)] != "false" {
		return original
	}
	if layer := slots[string(slotCacheLayer)]; layer != "" && layer != fact.Layer {
		return original
	}
	if fact.Subject != "cache" {
		for _, modifier := range []string{"缓存", "进程", "本地", "共享", "副本", "实例", "层"} {
			if strings.Contains(body, modifier) {
				return original
			}
		}
	}
	switch fact.Subject {
	case "cache", "vector_collection":
		if semanticEmbeddingPerCallRE.MatchString(body) || semanticEmbeddingPerRecordRE.MatchString(body) {
			return original
		}
	case "reranker":
		if semanticEmbeddingPerRecordRE.MatchString(body) {
			return original
		}
	case "embedding_vector":
		if semanticEmbeddingPerCallRE.MatchString(body) {
			return original
		}
		for _, location := range semanticEmbeddingPerRecordRE.FindAllStringIndex(body, -1) {
			if !semanticEmbeddingVectorUnitRE.MatchString(body[location[0]:]) {
				return original
			}
		}
	}
	for kind := range slots {
		switch semanticSlotKind(kind) {
		case slotCacheLayer, slotFact, slotNegation, slotQuantifier, slotTarget:
		default:
			return original
		}
	}
	residual := strings.ToLower(body)
	for residual != "" {
		first, width := utf8.DecodeRuneInString(residual)
		if unicode.IsSpace(first) || strings.ContainsRune("，,。；;?？", first) {
			residual = residual[width:]
			continue
		}
		matched := false
		for _, term := range semanticEmbeddingFactTerms {
			if strings.HasPrefix(residual, term) {
				residual = residual[len(term):]
				matched = true
				break
			}
		}
		if !matched {
			return original
		}
	}
	subject := map[string]string{"cache": "缓存", "embedding_vector": "嵌入向量", "vector_collection": "向量集合", "reranker": "重排接口"}[fact.Subject]
	property := map[string]string{"lifetime": "存活时长", "entry_capacity": "条目容量上限", "entry_count": "条目数量", "byte_capacity": "字节容量上限", "dimension": "维数", "vector_count": "向量数量", "vector_capacity": "向量容量上限", "input_candidate_count": "输入候选数量", "input_candidate_limit": "输入候选数量上限"}[fact.Property]
	if subject == "" || property == "" {
		return original
	}
	qualifier := ""
	if strings.Contains(body, "默认") || strings.Contains(body, "缺省") {
		qualifier += "默认"
	}
	for _, marker := range []string{"当前", "目前", "实际", "现在"} {
		if strings.Contains(body, marker) {
			qualifier += "当前"
			break
		}
	}
	return qualifier + "配置中" + strings.ToUpper(fact.Layer) + subject + "的" + property + "是多少？" + "语义限定=" + slots[string(slotQuantifier)] + "。" + suffix
}
