// 模块边界声明
// 职责 压测配置和请求长度参数。
// 接口文档 docs/interfaces/tooling.md

package main

import (
	"time"
)

// Config 是压测参数。
type Config struct {
	Control           *runControl
	BaseURL           string
	DirectTargets     []string
	DirectPhase       int
	DirectWarmupPhase int
	RequestTimeout    time.Duration
	RunID             string
	Protocol          map[string]any
	APIKey            string `json:"-"`
	Model             string

	// Concurrency 是并发请求数。仅在未启用速率控制时决定实际负载。
	Concurrency     int
	ConnectionWarm  int
	DialConcurrency int
	HTTP2           bool
	HTTP2Shards     int
	// TargetRPS 是**总**请求速率（req/s），由所有 worker 共同分摊。
	//
	// 为什么需要速率控制（开环压测）：
	//
	//	闭环压测（固定并发）下，网关因为缓存而变得更"快"，
	//	同样的 worker 会在同样的时间里发出更多请求，于是后端单位时间
	//	承接的流量反而更高，排队更深，P99 看起来更差。
	//	结果是"吞吐提升"与"延迟改善"互相干扰，无法回答
	//	"缓存到底有没有降低首字延迟"这个问题。
	//
	//	开环压测固定**供给速率**：两个面在相同时间窗内接受相同数量的请求。
	//	此时延迟差异才能干净地归因于被测系统。
	//
	// 设为 0 时退化为闭环模式（由并发数决定负载）。
	TargetRPS float64
	// DisableJitter 关闭开环模式下的派发抖动（仅用于复现问题）。
	DisableJitter bool
	// Duration 是持续时长。赛题规定 10 分钟。
	Duration time.Duration
	// Warmup 是预热时长，预热期的数据不计入统计。
	//
	// 预热的必要性：冷启动时连接未建立、实例 EWMA 信号为空、
	// 缓存未填充，这段数据会把结果系统性拉差。赛题未明确要求预热，
	// 但"先预热再分别运行"是可复现实验的基本要求。
	Warmup time.Duration

	// Drain 是阶段结束时等待在途请求跑完的宽限时长。
	//
	// 为什么需要 drain 而不是直接取消在途请求：
	//
	//	取消在途请求会让网关把"客户端离开"当成一次后端失败。
	//	实测一次窗口边界就会取消 5~10 个请求，连续 3 次即触发熔断，
	//	把一个完全健康的后端摘除 10 秒——测出来的 P99 与流量分布
	//	反映的是压测工具的行为，而不是被测系统。
	//
	// 宽限期必须有界：逐请求期限之外，阶段 drain 还限制整个阶段收尾，
	// 若某个请求永久挂起，无界等待会让压测永不结束。
	Drain time.Duration

	// RepeatRatio 是重复请求的占比。赛题规定 0.5。
	RepeatRatio float64
	// DatasetSize 是重复请求集合的大小。
	//
	// 取值很关键：太小说明热点极集中，缓存收益被高估；
	// 太大则命中率过低。用 200 条接近"高频问答"的真实形态。
	DatasetSize int

	// RepeatMode 决定「重复请求」是精确重复还是语义重复。
	//
	//	exact    —— 逐字节相同的重复（默认，历史口径）。命中的是 L1/L2 精确缓存。
	//	semantic —— 同一道题换一种说法，且整轮内 (题号, 模板) 不重复。
	//	            精确匹配必定 MISS，唯一可能命中的是语义缓存。
	//
	// 赛题原文把 50% 重复请求放在「Exploit 分支消化重复前缀」的语境下，
	// 但未排除改写形态。两种口径必须分别测量——否则会把 L1/L2 的收益
	// 误记成语义缓存的收益，得出无法复现的结论。
	RepeatMode string

	// NegativeRatio 是重复请求里「硬负样本」的占比（仅 semantic 模式生效）。
	//
	// 硬负样本 = 与某道锚点题**同主题但改了关键槽位**的请求（换个要点条数、
	// 把「要点」换成「风险」、把肯定改成否定）。它们的正确答案与锚点不同，
	// 因此**不允许**命中语义缓存。没有这一类样本时，轨迹里只有「应当命中」
	// 的改写，无法算出误命中率——而误命中（把别人的答案返回给用户）
	// 才是语义缓存真正危险的方向。
	//
	// 默认 0：保持 historical 口径（重复面全是改写），要拿到误命中率必须显式传值。
	NegativeRatio float64

	// NegativeShare 是**独立安全集**占总请求的比例（新口径，2026-09-26 新增）。
	//
	// 与 NegativeRatio 的区别（这是两种互斥的口径）：
	//
	//	NegativeRatio —— 硬负样本从**重复面内部**切分（历史口径）。
	//	                 此时 repeat 分母 = 改写 + 硬负样本，`-repeat-ratio 0.5`
	//	                 意味着"真正语义改写"只占总请求的 0.5×(1-ratio) 份。
	//	NegativeShare —— 硬负样本作为**独立安全集**，按总请求的比例**额外追加**，
	//	                 不占 `-repeat-ratio` 的份额。此时 repeat 面 100% 是真正的
	//	                 语义改写，`-repeat-ratio 0.5` 就是"真正语义改写占总请求 50%"。
	//
	// 取负值（默认 -1）表示未启用，走 NegativeRatio 的历史路径。
	//
	// 为什么需要它：上一轮把硬负样本混在 50% 重复分母里，于是同一份轨迹里
	// "标称 repeat 50.6%"与"真正语义改写 40.6%"是两个数，命中率的分母说不清。
	// 拆开之后，"真正语义改写占比"与"hard-negative 独立计量"各有一份可复算的分母。
	NegativeShare float64

	// MaxTokens 是每个请求的最大输出长度。
	//
	// ⚠️ 启用长度混合（LengthMix != nil）后它**不再参与请求构造**：
	// 那时每条请求的 max_tokens 由所属档位给出（见 length.go）。
	// 保留它是因为它是历史契约（未启用混合长度时必须逐字节不变）。
	MaxTokens int

	// LengthMix 是解析完成的输出长度档位表（-length-mix）。
	//
	//	nil = 未启用混合长度 = **历史行为**（全部请求用 MaxTokens，单一长度）。
	//
	// 为什么需要它：分池调度的命题是"长短请求互相干扰"，而单一长度的负载里
	// 根本不存在"长请求"与"短请求"这两类对象，任何分池策略都测不出差别。
	LengthMix *lengthMix
	// InputLengthMix is empty or "alternating". Empty keeps historical system prompts.
	InputLengthMix string
	// LengthMixSpec 是 -length-mix 的原始文本（写进汇总 JSON，使这批数据
	// "是什么负载构成"自解释）。
	LengthMixSpec string
	// LengthOrder controls how mixed output tiers are assigned in generated traces.
	// legacy preserves index-locked low-discrepancy order; shuffled randomizes a
	// fixed-composition tier list; balanced additionally balances each tier across
	// alternating round-robin positions.
	LengthOrder string
	// LengthConfigPath 是 -length-config 给出的档位表文件（可为空）。
	LengthConfigPath string
	// MockStatusURL 非空时，启动阶段探测该地址的 /admin/status，
	// 用后端**实际**的 tokens 区间判定各档能否被区分（见 probeLengthMixAgainstMock）。
	MockStatusURL string

	// Stream 决定用流式还是非流式。TPOT 只有流式才能测到。
	Stream bool

	// SystemPromptTokens 控制 System Prompt 长度（用重复文本近似）。
	//
	// 赛题指定 32K 上下文。用长 System Prompt 是构造"前缀可复用"
	// 场景的关键——前缀缓存复用的就是这段内容。
	SystemPromptRepeats int

	// PrefixPool 是不同 System Prompt（前缀）的数量。
	//
	// 取 1 时全部请求共享同一个前缀；取 N>1 时请求在前 N 个前缀间随机分布，
	// 这才让"前缀亲和"有可优化的对象：不加亲和时每个前缀被分散到多个实例，
	// 每个实例都得重新 prefill；加了亲和后同前缀请求收敛到同一实例，
	// 该实例的前缀缓存命中率上升、prefill 变短。
	//
	// 实测教训：PrefixPool=1 时亲和做得好与不好在数据上完全没有差别
	// （开启 479ms、关闭 451.7ms，差异在噪声内），因为每个实例服务过一次
	// 之后就都记住了那个唯一的前缀。**用单前缀负载去评估前缀亲和是无效实验。**
	PrefixPool int

	// TenantHeader 指定租户头，用于避免压测流量被限流。
	TenantHeader string

	// CSVPath 是原始数据落盘路径。
	CSVPath                 string
	LiveSink                *liveSampleWriter  `json:"-"`
	LifecycleSink           *httpLifecycleSink `json:"-"`
	PresentationSink        *presentationSink  `json:"-"`
	TokenObservationProfile string
	ResponseEvidence        *responseEvidenceSink `json:"-"`
	// DiagSink 是实时诊断事件通道（默认关闭，见 diagnostic_events.go）。
	//
	// 它是**旁路**：只登记传输错误与长等待候选，不参与任何结果统计，
	// 也不写入正式 CSV。未设置时热路径上没有任何额外开销。
	DiagSink *diagSink `json:"-"`
	// Label 是本次运行的标签（例如 baseline / gateway），写入 CSV 便于对比。
	Label string

	// TracePath 非空时进入**固定轨迹回放**模式（见 trace.go）：
	// 请求内容、顺序、计划派发时刻全部来自这份 JSONL，与墙钟无关。
	TracePath string
	// TraceCount 是轨迹里计量段的请求条数（不含预热）。
	TraceCount int
	// TraceSeed 是轨迹生成的固定随机种子。它把"输入"变成常量：
	// 同样的参数在任何时刻生成逐字节相同的轨迹。
	TraceSeed int64
	// TraceTimeout 是回放的兜底超时。轨迹模式不设窗口截断，
	// 因此需要一个上限防止单个挂死请求让整轮永不结束。
	TraceTimeout time.Duration
	// TraceSendFor stops new dispatches after this interval. Zero replays
	// the whole trace. In-flight requests keep the separate drain deadline.
	TraceSendFor time.Duration
	// TraceWorkerShards gives every worker a frozen modulo shard of the trace
	// (record position p belongs to worker p % concurrency) instead of a shared
	// FIFO queue. Closed-loop only: it makes each worker's input sequence
	// deterministic instead of timing-dependent.
	TraceWorkerShards bool
	// TraceMode 标记本次运行是否为轨迹回放（影响汇总里的口径说明）。
	TraceMode bool
	// PlannedSpan 是轨迹的计划跨度（最后一条的计划时刻）。
	PlannedSpan time.Duration
}

// requestLength 返回第 index 条请求应使用的（长度档位名, max_tokens）。
//
// 未启用 -length-mix 时返回 ("", cfg.MaxTokens)——与引入混合长度之前完全一致，
// 这是"默认值保持历史行为"在代码上的落点：**只有一个**地方决定 max_tokens，
// 三条路径（闭环 / 开环 / 轨迹）都经过它，不会各自漂移。
func (cfg Config) requestLength(index int) (string, int) {
	if cfg.LengthMix == nil {
		return "", cfg.MaxTokens
	}
	t := cfg.LengthMix.tierForIndex(index)
	return t.Name, t.MaxTokens
}
