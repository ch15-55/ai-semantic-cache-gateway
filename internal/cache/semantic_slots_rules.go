// 模块边界声明
// 职责 槽位类型、词表和匹配规则。
// 接口文档 docs/interfaces/cache.md

package cache

import (
	"regexp"
	"sort"
	"strings"
)

// ---------------------------------------------------------------------------
// Typed key slots (the primary safety mechanism of L3)
//
// The previous implementation collected one flat bag of regex hits, so
// "退款上限 100 元" and "退款上限 200 元" both reduced to the same token set and
// looked compatible.  Measured on this machine, neither the embedding cosine
// (真改写 0.819–0.914 vs 错答对 0.873–0.980) nor the bge-reranker-base logit
// (真改写 +6.10/+6.62 vs 错答对 +1.04…+7.86) separates the two classes, so the
// typed slot gate — not the thresholds — is what makes the judgment safe.
//
// Every slot is typed and canonicalised.  A differing value of the same type, a
// differing unit, a one-sided critical slot, or a flipped negation is a hard
// conflict that returns to origin before embedding or reranking is consulted.
// ---------------------------------------------------------------------------

type semanticSlotKind string

const (
	slotAmount        semanticSlotKind = "amount"   // 100 元 / 200 美元 / $30
	slotPercent       semanticSlotKind = "percent"  // 50% / 99.99%
	slotDuration      semanticSlotKind = "duration" // 30 秒 / 5 分钟 / 200ms（统一折算成秒）
	slotQuantity      semanticSlotKind = "quantity" // 1000
	slotRequestedUnit semanticSlotKind = "requested_unit"
	slotUnit          semanticSlotKind = "unit"          // token / 字符 / 字节 / 请求
	slotMagnitude     semanticSlotKind = "magnitude"     // 百万 / 千 / 十亿（数量级）
	slotRate          semanticSlotKind = "rate"          // 每秒 / 每分钟 / 每小时
	slotQuantifier    semanticSlotKind = "quantifier"    // 只/少量/一次（限制） vs 全部/完整/任何（不限制）
	slotCacheLayer    semanticSlotKind = "cache_layer"   // L1 / L2 / 第二级 / 进程内 / 跨副本
	slotFact          semanticSlotKind = "question_fact" // requested subject/layer/property, or ambiguous
	slotTaskRelation  semanticSlotKind = "task_relation" // complete role-bound task, or ambiguous
	slotLayerOrder    semanticSlotKind = "layer_order"   // 先 L1 再 L2
	slotVersion       semanticSlotKind = "version"       // v2 / version 2 / 2.1.4 / 1.27
	slotDate          semanticSlotKind = "date"          // 2025-01-01 / 2025年1月1日
	slotWeekday       semanticSlotKind = "weekday"       // 周一 / Monday
	slotClock         semanticSlotKind = "clock"         // 10:30 / 上午 9 点
	slotEndpoint      semanticSlotKind = "endpoint"      // /admin/models / X-Cache-Layer
	slotModel         semanticSlotKind = "model"         // qwen2.5-14b-instruct / NVMe / A100 / 10Gbps / x86_64
	slotProduct       semanticSlotKind = "product"       // routecache_ / MAAS_GATEWAY_ / gateway
	slotTier          semanticSlotKind = "tier"          // P0 / info / 二级 / 金牌
	slotEntity        semanticSlotKind = "entity"        // Qdrant / 华东 / 英伟达 / 张伟
	slotLiteralEntity semanticSlotKind = "quoted_entity"
	slotAssignment    semanticSlotKind = "literal_assignment"
	slotConversion    semanticSlotKind = "unit_conversion"
	slotInlineSource  semanticSlotKind = "inline_source"
	slotNegation      semanticSlotKind = "negation" // true / false
	// slotTarget 是**名词性目标词**：一句话问的是对象的哪一面（要点 / 风险 /
	// 步骤 / 前提 …）。它**不参与命中前的硬门**，只参与命中后的目标一致性复核，
	// 原因见 semanticTargetConsistencyRules：普通名词在同义改写里经常只出现在
	// 一侧，按「一侧缺失即冲突」会打死真改写。
	slotTarget semanticSlotKind = "target"
)

// semanticSlotRule 定义每种槽位的冲突口径。
//
//	oneSided=true      —— 「关键取值」：一侧有值而另一侧没有就是冲突。
//	                      例：数值、金额、单位、日期、型号、接口路径、等级、实体。
//	                      知识库里的取值必须逐字兼容，「没提」不等于「一样」。
//	oneSidedQuery=true —— 「方向性关键取值」：只有**查询侧**出现而条目侧缺失才算
//	                      冲突。用于量词强度与缓存层级：问「只有 L1 命中会返回
//	                      旧数据吗？」时，条目若只是泛泛地说「缓存命中会返回旧
//	                      数据」，答案不覆盖这个更窄的主张；反过来，条目带限制
//	                      而查询是泛问则仍可回放（「所有副本共用吗」对「跨副本
//	                      共享」）。
//	两者皆 false       —— 「语境修饰」：只有两侧都出现且不一致才算冲突。
//	                      例：缓存层级、数量级、速率。真改写经常省略它们
//	                      （「跨副本那一层的存活时间」省掉了 L2），按一侧缺失
//	                      即拒绝会把真改写全部打成回源。
type semanticSlotRule struct {
	kind          semanticSlotKind
	oneSided      bool
	oneSidedQuery bool
}

var semanticSlotRules = []semanticSlotRule{
	{slotAmount, true, false}, {slotPercent, true, false}, {slotDuration, true, false},
	{slotQuantity, true, false}, {slotUnit, true, false}, {slotRequestedUnit, true, false},
	{slotVersion, true, false}, {slotDate, true, false}, {slotClock, true, false},
	{slotWeekday, false, false},
	{slotEndpoint, true, false}, {slotModel, true, false}, {slotProduct, true, false},
	{slotTier, true, false}, {slotLayerOrder, true, false},
	{slotMagnitude, false, false}, {slotRate, false, false},
	// quantifier 是**带程度的**量词强度，不是二值极性。「只允许降级一次」与
	// 「只放行少量探测流量」都含「只」，但 `once` 与 `some` 是强度不同的主张；
	// 「放行全部流量」与「完整缓存下来」也是 `all` 与 `complete` 的差别。
	// 压成单个布尔值就等于把这三类硬负样本放行（实测各贡献 1 条误命中）。
	{slotQuantifier, false, true},
	// cache_layer 是语境修饰，但**方向性**：查询写明了层级而条目没有，就不能回放
	// ——「L2 缓存 TTL 是 30 秒」曾被回放成一条只写了「超时时间是 30 秒」的条目
	// 的答案，这是错答级缺陷。反过来（条目写了 L2、查询省略层级）仍然放行，
	// 因为真改写会省略它。
	{slotCacheLayer, false, true},
	// unit 是「关键取值」：条目「200 请求每秒」与查询「200」不能因为都写了 200
	// 就被当成同一个问题（实测：把「租户 QPS 上限 200」回放成「网关吞吐 200 请求
	// 每秒」的答案）。代价是「每秒最多发 100 次请求」这类补上单位的问法会回源，
	// 属于保守方向的代价。
	// entity 也只在两侧都出现时比较：条目「Qdrant 集合名是 routecache-l3-dev」的
	// 真改写会说「开发环境的向量集合叫 routecache-l3-dev 吗？」——主题词 Qdrant
	// 被省略了，但型号槽位仍然把两者锁在一起。取值不同（Qdrant 对 Redis）照样拦。
	{slotEntity, false, false},
	{slotTaskRelation, true, false},
	{slotLiteralEntity, true, false}, {slotAssignment, true, false},
	{slotConversion, true, false}, {slotInlineSource, true, false},
}

// slotTarget **刻意不在 semanticSlotRules 里**：这张表是命中前的硬门口径，
// 而普通名词一旦入硬门就会按「一侧缺失即冲突」判死——同义改写里主题词经常只出现
// 在一侧（「这个主题的主要步骤有哪些」对「推进这个主题要分几步走」）。它的落点是
// 命中后的目标一致性复核，见 semanticTargetConsistencyRules。新增词表项时不要
// 顺手把它搬进上面这张表。

// slotAtomRE 一次扫描出全部原子槽位。顺序即优先级：日期、时间、金额、百分比、
// 时长、版本、层级、接口路径必须先于通用拉丁词元与裸数字，否则「100 元」会被
// 拆成 quantity=100、「/admin/models」会被拆成两个普通单词。
// 只保留命名分组，内部一律用非捕获分组，这样「第一个参与匹配的分组」就是命中的
// 槽位类型。
var slotAtomRE = regexp.MustCompile(`(?i)` +
	`(?P<date>\d{4}\s*[-/年]\s*\d{1,2}\s*[-/月]\s*\d{1,2}\s*日?)` + `|` +
	`(?P<clock>\d{1,2}\s*[:：]\s*\d{1,2})` + `|` +
	`(?P<clockcn>(?:上午|下午|凌晨|中午|晚上|早上)?\s*\d{1,2}\s*点(?:\s*\d{1,2}\s*分)?)` + `|` +
	`(?P<amount>\d+(?:\.\d+)?\s*(?:元|块钱|人民币|美元|美金|欧元|日元|港币|usd|cny|rmb|eur|jpy|hkd|\$|＄|￥))` + `|` +
	`(?P<percent>\d+(?:\.\d+)?\s*%)` + `|` +
	`(?P<duration>\d+(?:\.\d+)?\s*(?:毫秒|微秒|纳秒|皮秒|秒钟|秒|分钟|小时|天|周|个月|ms|msec|us|µs|ns|sec|secs|second|seconds|min|mins|minute|minutes|hr|hrs|hour|hours|day|days|s|h|d))` + `|` +
	`(?P<version>\b(?:版本|version|ver|v)\s*\.?\s*\d+(?:\.\d+)*\b)` + `|` +
	`(?P<semver>\b\d+(?:\.\d+){1,3}\b)` + `|` +
	`(?P<layer>\bl[1-4]\b)` + `|` +
	`(?P<path>/(?:[a-z0-9][a-z0-9._-]*/)*[a-z0-9][a-z0-9._-]*)` + `|` +
	`(?P<token>(?:[a-z][a-z0-9._+#-]*|[0-9][0-9._+#-]*[a-z][a-z0-9._+#-]*))` + `|` +
	`(?P<number>\d+(?:\.\d+)?)`)

// slotUnitRE 读取数字后面紧跟的计量单位。分类词（个/条/次…）先吃掉，再看单位
// 是否在词表里；词表之外的词一律不算单位，避免把「5 次后打开」的「后打开」当成
// 单位造成假冲突。
var slotUnitRE = regexp.MustCompile(`^\s*(?:个|条|项|只|种|次|份|张|名|位|台|块|行|页|节|层|轮|遍)?\s*([a-z]{1,12}|[\p{Han}]{1,4})`)

var slotAttachedByteValueRE = regexp.MustCompile(`^(\d+(?:\.\d+)?)([kmgt]b|bytes?)$`)

// Only this adjacent, complete mathematical statement makes "两" redundant:
// the two explicitly written endpoints already define the closed interval.
// Device endpoints, open intervals, incomplete phrases and actual values of 2
// remain ordinary quantities. The capture is the redundant numeral alone.
var semanticClosedIntervalEndpointCountRE = regexp.MustCompile(`闭区间(?:是|为)?\s*[\[［]\s*[-+]?\d+(?:\.\d+)?\s*[,，]\s*[-+]?\d+(?:\.\d+)?\s*[\]］]\s*[,，;；]\s*(两)端(?:都|均)包含\s*(?:[。；;！!?？]|$)`)

// semanticUnitTerms 把同一计量单位的不同写法归一到唯一值。
var semanticUnitTerms = map[string]string{
	"token": "token", "tokens": "token", "令牌": "token",
	"char": "字符", "chars": "字符", "character": "字符", "characters": "字符", "字符": "字符", "字": "字符",
	"byte": "字节", "bytes": "字节", "字节": "字节",
	"word": "词", "words": "词", "词": "词",
	"kb": "kb", "mb": "mb", "gb": "gb", "tb": "tb", "pb": "pb",
	"千字节": "kb", "兆字节": "mb", "吉字节": "gb", "太字节": "tb",
	"qps": "qps", "rps": "rps", "tps": "tps", "iops": "iops",
	"req": "请求", "reqs": "请求", "request": "请求", "requests": "请求", "请求": "请求",
	"query": "查询", "queries": "查询", "查询": "查询",
	"conn": "连接", "connection": "连接", "connections": "连接", "连接": "连接",
	"row": "行", "rows": "行", "行": "行", "line": "行", "lines": "行",
	"item": "条", "items": "条", "record": "条", "records": "条", "条": "条",
	"page": "页", "pages": "页", "页": "页",
	"file": "文件", "files": "文件", "文件": "文件",
	"sample": "样本", "samples": "样本", "样本": "样本",
	"epoch": "轮", "epochs": "轮", "轮": "轮", "遍": "遍",
	"batch": "批次", "batches": "批次", "批次": "批次",
	"step": "步", "steps": "步", "步": "步",
	"shard": "分片", "shards": "分片", "分片": "分片",
	"core": "核", "cores": "核", "核": "核",
	"gpu": "gpu", "gpus": "gpu", "npu": "npu",
	"node": "节点", "nodes": "节点", "节点": "节点",
	"instance": "实例", "instances": "实例", "实例": "实例",
	"replica": "副本", "replicas": "副本", "副本": "副本",
	"thread": "线程", "threads": "线程", "线程": "线程",
	"dim": "维度", "dims": "维度", "dimension": "维度", "dimensions": "维度", "维度": "维度",
	"vector": "向量", "vectors": "向量", "向量": "向量",
	"层": "层", "级": "级", "台": "台", "块": "块", "节": "节", "项": "项", "种": "种", "只": "只", "名": "名", "位": "位", "张": "张", "份": "份",
}

// semanticTechStopwords 是高频技术缩写与通用词。它们在同一类问题的不同问法里
// 经常只出现在一侧（「Embedding 模型是 …」对「向量化用的是 …」，「SSE 的完整
// 内容」对「流式响应」），当成取值槽位会造成假冲突，因此不参与硬门。
var semanticTechStopwords = map[string]struct{}{
	"ai": {}, "api": {}, "cdn": {}, "ci": {}, "cli": {}, "cpu": {}, "csv": {}, "db": {},
	"dns": {}, "ewma": {}, "gpu": {}, "grpc": {}, "html": {}, "http": {}, "https": {},
	"id": {}, "iops": {}, "ip": {}, "json": {}, "k8s": {}, "l1": {}, "l2": {}, "l3": {},
	"l4": {}, "llm": {}, "mcp": {}, "ml": {}, "npu": {}, "ocr": {}, "os": {}, "pdf": {},
	"pprof": {}, "qps": {}, "rag": {}, "ram": {}, "rest": {}, "rom": {}, "rps": {},
	"rsa": {}, "sdk": {}, "sla": {}, "sql": {}, "sse": {}, "ssl": {}, "tls": {},
	"tpot": {}, "ttft": {}, "ttl": {}, "ui": {}, "url": {}, "uri": {}, "utc": {},
	"vm": {}, "xml": {}, "yaml": {},
}

// semanticModelSynonyms 把中文写法归一到型号取值：真改写会用中文说同一个型号
// （「万兆网卡」= 10Gbps），而硬负样本换的是另一个型号。
//
// 注意「固态盘」故意不在表内：它是主题词，真改写会省略（「存储介质是 NVMe 吗？」），
// 把它当成关键取值会把真改写打成回源。
var semanticModelSynonyms = map[string]string{
	"万兆": "10gbps", "千兆": "1gbps", "百兆": "100mbps",
	"机械硬盘": "hdd", "机械盘": "hdd",
}

// semanticProductNames 是知识库自有的产品 / 组件 / 服务专名。它们必须参与硬门：
// 「组件名是 gateway」与「组件名是 routecache」是两件不同的事。
var semanticProductNames = map[string]string{
	"gateway": "gateway", "routecache": "routecache", "maas": "maas",
	"maas-smart-gateway": "maas-smart-gateway",
	"vllm-server":        "vllm-server", "mock-backend": "mock-backend", "tgi-server": "tgi-server",
}

// semanticTierNames 是等级 / 优先级 / 日志级别的取值词表。
var semanticTierNames = map[string]string{
	"p0": "p0", "p1": "p1", "p2": "p2", "p3": "p3",
	"trace": "trace", "debug": "debug", "info": "info", "warn": "warn",
	"warning": "warn", "error": "error", "fatal": "fatal",
	"金牌": "金牌", "银牌": "银牌", "铜牌": "铜牌",
}

// semanticEntityTerms 是知识库的实体词表：向量库 / 地域 / 厂商 / 联系人。
// 实体是「关键取值」——词表里的取值不同就是不同的问题。
//
// 这张表按知识库生成、随知识库演进，是 L3 唯一依赖领域词表的地方；未知实体不会
// 被误判成槽位（宁可不拦，也不拦错真改写）。生产环境应把它改成随知识库一起下发的
// 配置，这需要 M0 新增字段（已在 cache.md 的变更记录登记）。
var semanticEntityTerms = map[string][]string{
	"qdrant": {"qdrant"}, "redis": {"redis"}, "milvus": {"milvus"},
	"华东": {"华东"}, "华北": {"华北"}, "华南": {"华南"},
	"英伟达": {"英伟达"}, "华为": {"华为"}, "寒武纪": {"寒武纪"},
	"张伟": {"张伟"}, "李娜": {"李娜"}, "王强": {"王强"}, "陈静": {"陈静"},
	"赵敏": {"赵敏"}, "孙磊": {"孙磊"}, "周涛": {"周涛"},
}

// semanticTargetTerms 是「名词性目标词」词表：一句话问的是对象的哪一面。
// 「这个主题的主要步骤有哪些」与「这个主题的主要风险有哪些」在嵌入余弦与重排
// logit 上都无法区分（两个区间本来就重叠），差别只落在最后这个名词上。
//
// 词表**只服务命中后的目标一致性复核**，不进命中前的硬门（见 slotTarget 的定义）。
// 收录标准是「在问句里承担目标角色、在陈述句里罕见」的抽象名词；「数据」「信息」
// 这类在任何句子里都出现的词不收——它们参与比较只会制造假冲突。
//
// 与实体词表一样，这张表随知识库演进；生产环境应随知识库一起下发（需要 M0 新增
// 字段，已在 cache.md 的变更记录登记）。
var semanticTargetTerms = []string{
	"要点", "重点", "风险", "隐患", "步骤", "环节", "阶段", "顺序", "前提", "条件",
	"优势", "好处", "劣势", "缺点", "限制", "局限", "约束", "目的", "目标", "收益",
	"代价", "成本", "原因", "理由", "后果", "影响", "参数", "返回值", "字段", "默认值",
	"能力", "功能", "特性", "职责", "作用", "用途", "依赖", "端点", "超时", "变量",
	"结论", "章节", "更新", "口径", "标签", "容量", "延迟", "状态", "转移", "权重",
	"惩罚", "模块", "边界", "构成", "分布", "工具", "指标", "级别", "算法", "窗口",
	"哈希", "冲突", "路径", "跳数", "类型", "处理", "变更", "缺陷", "占用", "生命周期",
	"输入", "输出", "层级", "失效", "同步",
	"规则", "例外", "标识", "有效期", "头部", "比例", "偏差", "来源", "判据", "盲区",
	"瓶颈", "原理", "原则", "里程碑", "机制", "架构", "结构", "方案", "策略", "标准",
	"门槛", "阈值", "范围", "场景", "案例", "示例",
}

// slotTargetAlternation 按长度降序拼出词表交替式：长词必须在前，否则「更新周期」
// 会先被「更新」吃掉、「返回值」会先被「返回」吃掉。
func slotTargetAlternation() string {
	terms := append([]string(nil), semanticTargetTerms...)
	sort.SliceStable(terms, func(i, j int) bool {
		return len([]rune(terms[i])) > len([]rune(terms[j]))
	})
	return strings.Join(terms, "|")
}

// slotTargetCueRE / slotTargetTailRE 是 slotTarget 的两种触发形态，都刻意很窄：
//   - 修饰词直接前置：「主要步骤」「核心风险」「关键前提」；
//   - 目标词后紧跟疑问 / 列举尾：「要点是什么」「步骤有哪些」「容量是多少」。
//
// 为什么必须窄：主题词只出现在一侧是**同义改写的常态**（「这个主题的主要步骤有哪些」
// 对「推进这个主题要分几步走」），看到词表命中就产出槽位，会让 slotTarget 在命中后
// 复核里把这些真改写全部打成冲突。实测 echo32 语料 96 条留出集真改写里「主要」
// 出现 0 次，命中这两种形态的全部是普通负样本。
var (
	slotTargetCueRE  = regexp.MustCompile(`(?:主要|核心|关键|重要|常见|典型|根本|直接)(` + slotTargetAlternation() + `)`)
	slotTargetTailRE = regexp.MustCompile(`(` + slotTargetAlternation() + `)(?:是什么|有哪些|是多少|是哪些|有多少|包括哪些|包含哪些|分为哪些|有哪些方面|分别是什么)`)
	// A quantified request also names its answer target: “三个要点。”
	// Keep this narrow; an incidental noun elsewhere in a sentence is not a target.
	slotTargetCountRE = regexp.MustCompile(`(?:[0-9零〇一二两三四五六七八九十百千万]+)\s*(?:个|条|项)(` + slotTargetAlternation() + `)(?:[。？！?，,\s]|$)`)
)

// 中文数词（含组合写法）是阿拉伯数字的**等价写法**，必须归一到同一个 canonical
// 取值——否则「三个周期」与「3 个周期」会被判成不同的关键取值，把真改写打成回源。
//
// 为什么必须单独扫一遍：slotAtomRE 的 12 个分支全部基于 `\d`，中文数词此前**没有
// 任何提取路径**。运行时实测：锚点句「网关连续失败三个周期后熔断」落库的槽位只有
// `{"negation":"false"}`，于是它与「五个周期」在硬门里完全等价，语义缓存把锚点的
// 答案回放给了变异句。同样的泄漏覆盖三 / 五 / 两 / 七 / 十 / 二十 / 五百一十二 /
// 一百零三这类全部写法。
//
// 归一口径与既有槽位逐字一致：数值走 canonicalNumber、时长走 canonicalDuration、
// 单位走同一个 unitAfter / semanticUnitTerms。这样「三个」与「3 个」得到同一个
// quantity，「三分钟」与「3 分钟」得到同一个 duration，「一万」与「10000」得到同一个
// magnitude/quantity。
var (
	// 进入数词串的字。「半」刻意不在（「半开」「半死」不是数量），「兆」「吉」也不在
	// （它们只作量级字，由 slotMagnitudeRE 负责）。
	slotCNNumeralRE = regexp.MustCompile(`[零一二两三四五六七八九十百千万亿]+`)
	// 数词后紧跟的时间单位：命中即折算成 duration，**不再**产出 quantity
	// ——否则「三分钟」会被拆成 quantity=3，而同一个时长换成「180 秒」就是
	// duration，两种写法会被判成冲突。「月」只在「个月」里算时间单位，
	// 避免把「四月」当成 4 个月的时长。
	slotCNDurationRE = regexp.MustCompile(`^\s*(?:个月|毫秒|微秒|纳秒|皮秒|秒钟|分钟|小时|天|周|秒)`)
	// 串中含量级字时，量级取值由组合解析给出（一万 → 10000、三万 → 30000），
	// 不能再让 slotMagnitudeRE 只按量级字给值——那正是「一万条」与「三万条」
	// 都取 10000 的泄漏来源。
	slotCNMagnitudeRE = regexp.MustCompile(`[千万亿]`)
	// 数词后面紧跟这些词时**不是数量**：「二进制」「十进制」里的数词是词的一部分。
	// 表按语料实测补充（echo32 的 tst-prd-component-p1「编译出来的二进制叫 gateway
	// 吗？」曾因此多出 quantity=2，被硬门判成与锚点冲突而回源）。
	slotCNNumeralSkipSuffix = []string{"进制"}
)

// 中文数词的三类字：数字字、节内单位（十/百/千）、节单位（万/亿）。
var (
	cnNumeralDigits     = map[rune]int64{'零': 0, '一': 1, '二': 2, '两': 2, '三': 3, '四': 4, '五': 5, '六': 6, '七': 7, '八': 8, '九': 9}
	cnNumeralSmallUnits = map[rune]int64{'十': 10, '百': 100, '千': 1000}
	cnNumeralSections   = map[rune]int64{'万': 10000, '亿': 100000000}
)

// Recognize whole numeral chains before binding a named cache layer. Unknown
// numerals and indefinite/comparative levels cannot prove a replay's scope.
const semanticCacheLevelNumerals = "零〇○一二两兩三四五六七八九十拾百佰千仟万萬亿億兆廿卅卌壹贰貳叁參肆伍陆陸柒捌玖"

// 中文层级写法：第 X 级 / 第 X 层 → 缓存层；其他 X 级 / 两道 → 审批等级。
var (
	slotLevelRE               = regexp.MustCompile(`第[一二三四][级层]|[一二三四]级|两道`)
	slotNamedCacheLevelRE     = regexp.MustCompile(`(?:第)?([0-9` + semanticCacheLevelNumerals + `]+)\s*[级层]\s*(?:共享|本地|内存|语义)?缓存`)
	slotCacheLevelQualifierRE = regexp.MustCompile(`(?:每|各|任|任意|任何|某|随便|高|低|多|少|上|下)(?:了)?$`)
	slotCacheLevelRelativeRE  = regexp.MustCompile(`(?:前|后|次|另|另外|前面|后面|上面|下面|上方|下方|相邻|附近)(?:的)?$`)
	slotCacheLevelDeicticRE   = regexp.MustCompile(`(?:这|那|此|该|本|同|上述|前述|下述|所述)$`)
	slotLayerLevelTerm        = map[string]string{"第一级": "l1", "第一层": "l1", "第二级": "l2", "第二层": "l2", "第三级": "l3", "第三层": "l3", "第四级": "l4", "第四层": "l4"}
	slotTierLevelTerm         = map[string]string{"一级": "一级", "二级": "二级", "三级": "三级", "四级": "四级", "两道": "二级"}
	slotLayerWordRE           = regexp.MustCompile(`进程内|本地内存|跨副本|跨实例|分布式`)
	slotLayerWordTerm         = map[string]string{"进程内": "l1", "本地内存": "l1", "跨副本": "l2", "跨实例": "l2", "分布式": "l2"}
	slotMagnitudeRE           = regexp.MustCompile(`千万|百万|十亿|百亿|万亿|亿|万|千|兆|吉`)
	slotMagnitudeTerm         = map[string]string{"千万": "10000000", "百万": "1000000", "十亿": "1000000000", "百亿": "10000000000", "万亿": "1000000000000", "亿": "100000000", "万": "10000", "千": "1000", "兆": "1000000", "吉": "1000000000"}
	slotRateRE                = regexp.MustCompile(`每秒|每分钟|每小时|每天|每周|每月`)
	slotRateTerm              = map[string]string{"每秒": "秒", "每分钟": "分", "每小时": "时", "每天": "天", "每周": "周", "每月": "月"}
	// 量词强度：长词在前，避免「第一个」被拆成「第一」+「个」之类。
	slotQuantifierRE   = regexp.MustCompile(`第一个|首块|首个|唯一|单一|单独|少量|少数|部分|个别|小批|大批|一次|一遍|全部|所有|全量|全都|一律|任何|任意|完整|整体|总是|始终|从不|绝不|只|仅`)
	slotQuantifierTerm = map[string]string{
		"只": "only", "仅": "only", "唯一": "only", "单一": "only", "单独": "only",
		"少量": "some", "少数": "some", "部分": "some", "个别": "some",
		// 模糊批量：「先预热一小批请求」与「先预热一大批请求」的差别只有这一处，
		// 既不是数字也不是既有强度值，所以补一个 `many`——压成 some/all 都不准确
		// （「一大批」不是「全部」）。实测这是中文数词轴剩下的最后一条泄漏。
		"小批": "some", "大批": "many",
		"首块": "first", "首个": "first", "第一个": "first",
		"一次": "once", "一遍": "once",
		"全部": "all", "所有": "all", "全量": "all", "全都": "all", "一律": "all",
		"任何": "any", "任意": "any",
		"完整": "complete", "整体": "complete",
		"总是": "always", "始终": "always",
		"从不": "never", "绝不": "never",
	}
	// 顺序主张的提示词；没有它就不产出 layer_order。
	slotSequenceCueRE = regexp.MustCompile(`先|再|然后|之后|接着|依次|顺序|第一步|第二步`)
	// 断言边界：条件从句（…时 / …的话 / …的情况下）之后的才是被主张的内容。
	// 「所有实例都不可用时允许降级」主张的是「允许」，「不可用」只是条件。
	slotAssertionBoundaryRE = regexp.MustCompile(`的话|情况下|前提下|状态下|时`)
	// 这些词里的「时」不是条件从句标记。
	slotTimeWordBefore = map[string]struct{}{"小时": {}, "超时": {}, "同时": {}, "暂时": {}, "及时": {}, "按时": {}, "实时": {}, "此时": {}, "那时": {}, "何时": {}, "有时": {}, "耗时": {}, "定时": {}, "准时": {}, "届时": {}, "顿时": {}, "霎时": {}, "瞬时": {}}
	slotTimeWordAfter  = map[string]struct{}{"时间": {}, "时延": {}, "时长": {}, "时区": {}, "时时": {}, "时候": {}}
)

var (
	slotNegationEN     = regexp.MustCompile(`(?i)\b(?:not|no|never|without|cannot|can't|don't|doesn't|didn't|won't|isn't|aren't|shouldn't|wouldn't|couldn't|nor|none|nothing|neither|disable|disabled|disallow|disallowed|ignore|ignores|ignored|excluding|exclude|excluded|except|skip|skipped|avoid|avoids|avoided|prevent|prevents|prevented|forbid|forbidden|reject|rejects|rejected|deny|denies|denied|off|false)\b`)
	slotNegationCNChar = regexp.MustCompile(`[不无未非没否]`)
	// 否定字后紧跟这些字时不含否定语义（非常、不但、不仅、是否、未来…）。
	slotNegationCNSkip = map[string]struct{}{
		"非常": {}, "不但": {}, "不仅": {}, "不失": {}, "无论": {}, "无关": {},
		"无线": {}, "无数": {}, "是否": {}, "能否": {}, "可否": {}, "未来": {}, "未免": {}, "无偿": {},
	}
	slotAmountCCY  = regexp.MustCompile(`(?i)^\s*(\d+(?:\.\d+)?)\s*(元|块钱|人民币|美元|美金|欧元|日元|港币|usd|cny|rmb|eur|jpy|hkd|\$|＄|￥)\s*$`)
	slotDurationRE = regexp.MustCompile(`(?i)^\s*(\d+(?:\.\d+)?)\s*(毫秒|微秒|纳秒|皮秒|秒钟|秒|分钟|小时|天|周|个月|ms|msec|us|µs|ns|sec|secs|second|seconds|min|mins|minute|minutes|hr|hrs|hour|hours|day|days|s|h|d)\s*$`)
	slotVersionRE  = regexp.MustCompile(`(?i)^\s*(?:版本|version|ver|v)\s*\.?\s*(\d+(?:\.\d+)*)\s*$`)
	slotSemverRE   = regexp.MustCompile(`\d+(?:\.\d+)*`)
	slotNumberRE   = regexp.MustCompile(`^\s*(\d+(?:\.\d+)?)`)
	slotDateParts  = regexp.MustCompile(`(\d{1,4})\D+(\d{1,2})\D+(\d{1,2})`)
	slotClockParts = regexp.MustCompile(`(\d{1,2})\s*[:：]\s*(\d{1,2})`)
	slotClockCN    = regexp.MustCompile(`(\d{1,2})\s*点(?:\s*(\d{1,2})\s*分)?`)
)

var semanticWeekdayRE = regexp.MustCompile(`(?:周|星期|礼拜)[一二三四五六日天]|\b(?:monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b`)
