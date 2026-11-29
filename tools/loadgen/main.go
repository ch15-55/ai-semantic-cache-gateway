// 模块边界声明
// 职责 压测命令行参数与入口。
// 接口文档 docs/interfaces/tooling.md

// Command loadgen 是赛题"开启网关优化 vs 直连后端"对照压测的测量工具。
//
// 为什么自己写而不是直接用 wrk2 / Locust：
//
//  1. **需要逐请求的 TTFT 与 TPOT**。wrk2 只能给整体延迟分位数，
//     拿不到"首 Token 到达时刻"；而 TTFT 正是决赛的核心指标，
//     也是缓存与前缀复用唯一能直接改善的量。
//
//  2. **需要混合确定性流量**。赛题规定"50% 重复请求（考察缓存）
//     + 50% 随机新请求，持续 10 分钟"。重复请求必须来自一个**固定集合**
//     （否则无法复现），新请求必须**每次不同**（否则会污染缓存的考察）。
//     通用压测工具很难表达这个约束。
//
//  3. **需要产出可复算的原始数据**。报告里的每个百分比都必须能由
//     CSV 重算，因此这里逐请求落盘：request_id、路由实例、缓存状态、
//     TTFT、TPOT、Token 数、状态码。
//
// 同时提供 Locust 脚本（tools/locustfile.py）满足"附带压测工具配置截图"
// 的交付要求；本工具用于产出报告里的精确数据。
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// version 由构建注入。
var version = "0.1.1"

var sourceRevision = "unknown"

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "压测失败: %v\n", err)
		var controlled *controlledExit
		if errors.As(err, &controlled) {
			os.Exit(controlled.code)
		}
		os.Exit(1)
	}
}

func run() error {
	var (
		controlStdin      = flag.Bool("control-stdin", false, "trace-only parent JSONL pipe control; stdout must be continuously consumed")
		responseEvidence  = flag.String("response-evidence", "", "opt-in synthetic loopback Mock HTTP entity evidence .jsonl.gz inside out-dir; requires controlled trace")
		directTargets     = flag.String("direct-targets", "", "fixed trace direct targets, ordered comma-separated URLs")
		directPhase       = flag.Int("direct-phase", 0, "measured static RR phase, global trace i-1")
		directWarmupPhase = flag.Int("direct-warmup-phase", 0, "warmup static RR phase, no index reset")
		requestTimeout    = flag.Duration("request-timeout", 2*time.Minute, "finite per-request deadline; explicitly freeze for formal runs")
		baseURL           = flag.String("url", "http://127.0.0.1:8080", "目标地址（网关或直连后端）")
		apiKey            = flag.String("key", "sk-dev-local-only", "API Key")
		keyEnv            = flag.String("key-env", "", "optional API key environment variable; overrides -key without exposing credentials in process arguments")
		tokenProfile      = flag.String("token-observation-profile", "off", "opt-in verified visible token bytes profile; adds logprobs request overhead; no automatic retries")
		model             = flag.String("model", "qwen2.5-14b-instruct", "模型名")
		conc              = flag.Int("concurrency", 8, "并发数（worker 数）")
		connectionWarm    = flag.Int("connection-warm", 0, "trace-only health connections before the replay clock, 0..4096")
		dialConcurrency   = flag.Int("dial-concurrency", 128, "simultaneous TCP dials, 0 uses 128; connection reuse bypasses this limit")
		http2Transport    = flag.Bool("http2", false, "use unencrypted HTTP/2; the target must support it")
		http2Shards       = flag.Int("http2-shards", 1, "independent HTTP/2 pools sharing the existing total connection and dial limits")
		rps               = flag.Float64("rps", 0, "【开环】总请求速率（req/s），由所有 worker 共同分摊。0 表示闭环模式（由并发决定负载）")
		noJitter          = flag.Bool("no-jitter", false, "关闭开环模式下的派发抖动（抖动用于消除 worker 同步造成的周期性突发）")
		duration          = flag.Duration("duration", 60*time.Second, "压测持续时长")
		warmup            = flag.Duration("warmup", 10*time.Second, "预热时长（数据不计入统计）")
		drain             = flag.Duration("drain", 5*time.Second, "阶段结束时等待在途请求跑完的宽限时长（避免取消请求被网关误判为后端故障）")
		repeat            = flag.Float64("repeat-ratio", 0.5, "重复请求占比（赛题规定 0.5）")
		dataset           = flag.Int("dataset-size", 200, "重复请求集合大小")
		repeatMode        = flag.String("repeat-mode", "exact", "重复请求形态：exact（逐字节相同）| semantic（同一题换说法，精确匹配必 MISS）")
		negRatio          = flag.Float64("negative-ratio", 0, "【semantic】重复请求里硬负样本的占比：同主题但改了关键槽位、应当**不**命中语义缓存的请求（默认 0 = 不构造误命中对照）")
		negShare          = flag.Float64("negative-share", -1, "【semantic】**独立安全集**占总请求的比例：硬负样本按该比例额外追加，不占 -repeat-ratio 的份额（此时 repeat 面 100% 是真正的语义改写）。负值 = 未启用，走 -negative-ratio 的历史口径")
		maxTokens         = flag.Int("max-tokens", 64, "单请求最大输出 Token 数（启用 -length-mix 后由各档位上限取代）")
		inputLengthMix    = flag.String("input-length-mix", "", "可选 alternating：奇数记录附加固定长输入。空值不改变历史轨迹")
		lengthMix         = flag.String("length-mix", "", "【混合输出长度】各档占比，如 short:0.3,medium:0.2,long:0.4,xlong:0.1；"+
			"每档可内联上限 name:share:max_tokens。留空 = 未启用（单一长度，历史行为逐字节不变）")
		lengthCfg = flag.String("length-config", "", "【混合输出长度】档位表 JSON（{\"tiers\":[{\"name\":\"short\",\"max_tokens\":96}]}）；"+
			"相对路径相对 -out-dir 解析。留空时用内置档位表（见 docs/interfaces/tooling.md）")
		mockStatusURL = flag.String("mock-status-url", "", "【混合输出长度】可选：启动时探测该地址的 /admin/status，"+
			"用后端实际 tokens 区间判定各档能否被区分（不发推理请求）")
		stream           = flag.Bool("stream", true, "是否使用流式请求（TPOT 需流式）")
		sysRepeat        = flag.Int("system-prompt-repeats", 40, "System Prompt 重复段数（模拟长前缀）")
		prefixPool       = flag.Int("prefix-pool", 1, "不同 System Prompt（前缀）的数量。>1 才能有效评估前缀亲和的价值")
		tenant           = flag.String("tenant", "loadtest", "租户头，避免被限流")
		csvPath          = flag.String("csv", "", "原始数据输出路径（CSV）；相对路径会相对 -out-dir 解析，留空则落在 -out-dir 下")
		livePath         = flag.String("live-jsonl", "", "可选实时脱敏样本JSONL；仅供演示，默认关闭")
		lifecyclePath    = flag.String("lifecycle-jsonl", "", "optional complete HTTP start/terminal events; controlled trace only")
		presentationPath = flag.String("presentation-jsonl", "", "private bounded real SSE preview; requires explicit synthetic-loopback response-evidence")
		diagEvents       = flag.String("diagnostic-events", "", "可选实时诊断事件JSONL（传输错误/长等待候选）；默认关闭，不影响CSV与统计语义")
		diagLongWait     = flag.Int("diagnostic-long-wait-ms", 0, "长等待候选阈值（毫秒）：请求写完后仍未收到首字节达到该值即登记一次候选。0=不启用该检测")
		label            = flag.String("label", "run", "本次运行标签，写入 CSV")
		quiet            = flag.Bool("quiet", false, "减少输出")
		outDir           = flag.String("out-dir", "", "产物目录（必须是绝对路径）。留空时依次取 MAAS_GATEWAY_ARTIFACTS_ROOT、可执行文件同级的 artifacts 目录")

		tracePath    = flag.String("trace", "", "【固定轨迹】回放这份 JSONL 轨迹（与 -rps/-duration 的随机流量互斥）。生成见 -trace-out")
		traceOut     = flag.String("trace-out", "", "【固定轨迹】只生成轨迹文件到该路径，不发压")
		traceCount   = flag.Int("trace-count", 0, "轨迹里计量段请求条数（0 = 按 -rps × -duration 推导）")
		traceSeed    = flag.Int64("trace-seed", 20260919, "轨迹生成的固定随机种子（与墙钟无关，保证可复现）")
		lengthOrder  = flag.String("length-order", "legacy", "轨迹长度档位顺序：legacy / shuffled / balanced（balanced 将每档尽量均匀分配到 RR 奇偶位置）")
		traceTimeout = flag.Duration("trace-timeout", 30*time.Minute, "轨迹回放的兜底超时（轨迹模式不设窗口截断，仅防单个请求挂死）")
		traceSendFor = flag.Duration("trace-send-for", 0, "闭环发送窗口；0 表示回放完整轨迹。到期后停止新派发，在途请求继续用 -drain 排空")
		traceShards  = flag.Bool("trace-worker-shards", false, "闭环轨迹按记录位置取模分片给 worker（p%concurrency），冻结每 worker 序列；仅 -trace + -rps 0 + 正 send-for 可用")
	)
	flag.Parse()
	if *responseEvidence != "" && (!*controlStdin || *tracePath == "" || *traceOut != "") {
		return fmt.Errorf("response-evidence requires controlled trace replay")
	}
	if *controlStdin && (*tracePath == "" || *traceOut != "" || *drain <= 0) {
		return fmt.Errorf("control-stdin requires trace replay and positive drain")
	}
	if *traceShards && (*tracePath == "" || *traceOut != "" || *rps > 0 || *traceSendFor <= 0) {
		return fmt.Errorf("trace-worker-shards requires trace replay, closed loop (-rps 0), and a positive trace-send-for")
	}
	if *requestTimeout <= 0 {
		return fmt.Errorf("request-timeout must be positive")
	}
	if *tokenProfile != "off" && *tokenProfile != verifiedTokenProfile {
		return fmt.Errorf("unknown token observation profile")
	}
	switch strings.TrimSpace(*inputLengthMix) {
	case "", "alternating":
	default:
		return fmt.Errorf("-input-length-mix 只能是空或 alternating，实际 %q", *inputLengthMix)
	}

	// 参数校验：硬负样本的比例必须落在 [0,1)，否则"重复面"的构成无法解释。
	if *negRatio < 0 || *negRatio >= 1 {
		return fmt.Errorf("-negative-ratio 必须落在 [0,1) 区间，实际为 %v", *negRatio)
	}
	if *negRatio > 0 && *repeatMode != "semantic" {
		// 硬负样本是相对锚点题"改一个关键槽位"的样本，只在语义重复口径下有意义。
		fmt.Fprintf(os.Stderr, "[loadgen] 提示：-negative-ratio=%.2f 仅在 -repeat-mode semantic 下生效，"+
			"当前 -repeat-mode=%s 会忽略它。\n", *negRatio, *repeatMode)
	}
	// 独立安全集的比例同样要落在 [0,1)，且只与 semantic 口径相容。
	if *negShare >= 1 {
		return fmt.Errorf("-negative-share 必须小于 1（它是相对计量条数的额外比例），实际为 %v", *negShare)
	}
	if *negShare >= 0 && *negRatio > 0 {
		fmt.Fprintf(os.Stderr, "[loadgen] 提示：-negative-share=%.2f 已启用独立安全集口径，"+
			"-negative-ratio=%.2f 将被忽略（硬负样本不再从重复面内部切分）。\n", *negShare, *negRatio)
	}
	if *negShare >= 0 && *repeatMode != "semantic" {
		fmt.Fprintf(os.Stderr, "[loadgen] 提示：-negative-share=%.2f 仅在 -repeat-mode semantic 下生效，"+
			"当前 -repeat-mode=%s 会忽略它。\n", *negShare, *repeatMode)
	}
	if *lengthOrder != "legacy" && *lengthOrder != "shuffled" && *lengthOrder != "balanced" {
		return fmt.Errorf("-length-order 必须是 legacy、shuffled 或 balanced，实际为 %q", *lengthOrder)
	}

	// 产物目录必须是绝对路径：压测可能从任意工作目录启动，
	// 用相对路径会让 CSV/轨迹散落在不可预期的地方（对应 path-and-naming-standard 的绝对路径政策）。
	artifactsDir, err := resolveArtifactsDir(*outDir)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "[loadgen] 产物目录（绝对路径）: %s\n", artifactsDir)
	if err := os.MkdirAll(artifactsDir, 0o755); err != nil {
		return err
	}

	if *csvPath == "" {
		*csvPath = filepath.Join(artifactsDir, fmt.Sprintf("load_%s.csv", *label))
	} else if !filepath.IsAbs(*csvPath) {
		*csvPath = filepath.Join(artifactsDir, *csvPath)
	}
	// 轨迹文件的相对路径同样相对产物目录解析，绝不落到当前工作目录。
	if *traceOut != "" && !filepath.IsAbs(*traceOut) {
		*traceOut = filepath.Join(artifactsDir, *traceOut)
	}
	if *tracePath != "" && !filepath.IsAbs(*tracePath) {
		*tracePath = filepath.Join(artifactsDir, *tracePath)
	}
	// 档位表文件是**输入**，但与 -trace 保持同一约定：相对路径相对产物目录解析，
	// 不落进当前工作目录（铁律 7：任何路径都不得隐式依赖 CWD）。
	lengthConfigPath := strings.TrimSpace(*lengthCfg)
	if lengthConfigPath != "" && !filepath.IsAbs(lengthConfigPath) {
		lengthConfigPath = filepath.Join(artifactsDir, lengthConfigPath)
	}
	ceilings, err := loadLengthCeilings(lengthConfigPath)
	if err != nil {
		return err
	}
	mix, err := parseLengthMix(*lengthMix, ceilings)
	if err != nil {
		return err
	}
	// 启用混合长度后 -max-tokens 不再参与请求构造（每条请求的上限由档位给出）。
	// 显式传了值就必须说清楚它被忽略了——静默忽略参数是"改完不知道为什么没生效"的常见来源。
	if mix != nil {
		explicitMax := false
		flag.Visit(func(f *flag.Flag) {
			if f.Name == "max-tokens" {
				explicitMax = true
			}
		})
		if explicitMax {
			fmt.Fprintf(os.Stderr, "[loadgen] 提示：已启用 -length-mix，-max-tokens=%d 不再参与请求构造；"+
				"每条请求的 max_tokens 由所属档位给出（要改档位上限用 -length-config 或内联 name:share:max_tokens）。\n",
				*maxTokens)
		}
	}

	resolvedKey, err := resolveAPIKey(*apiKey, *keyEnv)
	if err != nil {
		return err
	}
	if (*lifecyclePath != "" || *presentationPath != "") && !*controlStdin {
		return fmt.Errorf("acceptance observers require -control-stdin")
	}
	if *presentationPath != "" && *responseEvidence == "" {
		return fmt.Errorf("presentation requires explicit synthetic response evidence")
	}
	cfg := Config{
		DirectTargets: parseDirectTargets(*directTargets), DirectPhase: *directPhase,
		DirectWarmupPhase: *directWarmupPhase, RequestTimeout: *requestTimeout,
		BaseURL:                 strings.TrimRight(*baseURL, "/"),
		APIKey:                  resolvedKey,
		TokenObservationProfile: *tokenProfile,
		Model:                   *model,
		Concurrency:             *conc,
		ConnectionWarm:          *connectionWarm,
		DialConcurrency:         *dialConcurrency,
		HTTP2:                   *http2Transport,
		HTTP2Shards:             *http2Shards,
		TargetRPS:               *rps,
		DisableJitter:           *noJitter,
		Duration:                *duration,
		Warmup:                  *warmup,
		Drain:                   *drain,
		RepeatRatio:             *repeat,
		DatasetSize:             *dataset,
		RepeatMode:              *repeatMode,
		NegativeRatio:           *negRatio,
		NegativeShare:           *negShare,
		MaxTokens:               *maxTokens,
		Stream:                  *stream,
		SystemPromptRepeats:     *sysRepeat,
		PrefixPool:              *prefixPool,
		TenantHeader:            *tenant,
		CSVPath:                 *csvPath,
		Label:                   *label,
		TracePath:               *tracePath,
		TraceCount:              *traceCount,
		TraceSeed:               *traceSeed,
		TraceTimeout:            *traceTimeout,
		TraceSendFor:            *traceSendFor,
		TraceWorkerShards:       *traceShards,

		InputLengthMix:   strings.TrimSpace(*inputLengthMix),
		LengthMix:        mix,
		LengthMixSpec:    strings.TrimSpace(*lengthMix),
		LengthOrder:      *lengthOrder,
		LengthConfigPath: lengthConfigPath,
		MockStatusURL:    strings.TrimSpace(*mockStatusURL),
	}
	if cfg.TraceCount <= 0 && cfg.TargetRPS > 0 {
		cfg.TraceCount = int(cfg.TargetRPS * cfg.Duration.Seconds())
	}

	// 档位表 + 后端长度可控性预检：两条都在**发压之前**打印。
	// 它们的职责是把"这批负载是不是真的分了长短"变成实验前就能看到的结论，
	// 而不是等跑完一轮再从 CSV 里发现四档混在一起。
	if mix != nil {
		printLengthMixPlan(cfg, 0)
		probeLengthMixAgainstMock(cfg)
	}

	// --- 轨迹生成：只把"输入"固化成工件，不发压 ---
	//
	// 生成与回放分开，是为了让"我们测的是什么"成为一份可以被评审直接查看、
	// 逐行 diff 的文件，而不是压测工具内部的随机数状态。
	if *traceOut != "" {
		recs := buildTrace(cfg)
		if err := writeTrace(recs, *traceOut); err != nil {
			return fmt.Errorf("写轨迹失败: %w", err)
		}
		warm := warmupRecordCount(cfg)
		fmt.Printf("轨迹已生成: %s\n", *traceOut)
		fmt.Printf("  总条数=%d（预热 %d + 计量 %d）  计划速率=%.2f req/s  间隔=%.0fms\n",
			len(recs), warm, len(recs)-warm, cfg.TargetRPS, traceIntervalMS(cfg))
		if mix != nil {
			fmt.Printf("  重复请求占比=%.0f%%  重复集合=%d  前缀池=%d  max_tokens=按档位（%s）  种子=%d\n",
				cfg.RepeatRatio*100, cfg.DatasetSize, cfg.PrefixPool, mix.Spec, cfg.TraceSeed)
		} else {
			fmt.Printf("  重复请求占比=%.0f%%  重复集合=%d  前缀池=%d  max_tokens=%d  种子=%d\n",
				cfg.RepeatRatio*100, cfg.DatasetSize, cfg.PrefixPool, cfg.MaxTokens, cfg.TraceSeed)
		}
		if cfg.NegativeShare >= 0 {
			fmt.Printf("  重复形态=%s  独立安全集占比=%.0f%%（额外追加，不占上面的重复占比）\n",
				cfg.RepeatMode, cfg.NegativeShare*100)
		} else {
			fmt.Printf("  重复形态=%s  硬负样本占比=%.0f%%（从重复面内部切分，历史口径）\n",
				cfg.RepeatMode, cfg.NegativeRatio*100)
		}
		// 文件的 SHA-256 打在控制台上：确定性自查（生成两次比对哈希）
		// 因此不需要额外工具，"同一份参数生成同一份轨迹"当场可验。
		if sum, err := fileSHA256(*traceOut); err == nil {
			fmt.Printf("  文件 SHA-256=%s\n", sum)
		}
		return nil
	}

	var res *Result
	if *lifecyclePath != "" {
		path := *lifecyclePath
		if !filepath.IsAbs(path) {
			path = filepath.Join(artifactsDir, path)
		}
		cfg.LifecycleSink, err = newHTTPLifecycleSink(path)
		if err != nil {
			return err
		}
		defer cfg.LifecycleSink.close()
	}
	if *presentationPath != "" {
		path := *presentationPath
		if !filepath.IsAbs(path) {
			path = filepath.Join(artifactsDir, path)
		}
		cfg.PresentationSink, err = newPresentationSink(path)
		if err != nil {
			return err
		}
		defer cfg.PresentationSink.close()
	}
	if *livePath != "" {
		path := *livePath
		if !filepath.IsAbs(path) {
			path = filepath.Join(artifactsDir, path)
		}
		cfg.LiveSink, err = newLiveSampleWriter(path)
		if err != nil {
			return err
		}
		defer cfg.LiveSink.close()
	}
	// 实时诊断事件通道：默认关闭。启用后与正式 CSV **并行**存在，
	// 关闭时它对请求热路径的影响只有一次 nil 判断。
	if *diagEvents != "" {
		path := *diagEvents
		if !filepath.IsAbs(path) {
			path = filepath.Join(artifactsDir, path)
		}
		if *diagLongWait < 0 {
			return fmt.Errorf("-diagnostic-long-wait-ms must not be negative")
		}
		cfg.DiagSink, err = newDiagSink(path, time.Duration(*diagLongWait)*time.Millisecond)
		if err != nil {
			return err
		}
		defer func() {
			if cfg.Control == nil {
				cfg.DiagSink.close()
			}
		}()
	}
	if *controlStdin {
		if *responseEvidence != "" {
			if err := validateResponseEvidenceTargets(cfg); err != nil {
				return err
			}
			cfg.ResponseEvidence, err = newResponseEvidenceSink(*responseEvidence, artifactsDir)
			if err != nil {
				return err
			}
			if cfg.PresentationSink != nil {
				cfg.ResponseEvidence.requestLimit = presentationEvidenceRequestLimit
			}
			defer cfg.ResponseEvidence.close()
		}
		cfg.Control = newRunControl(cfg.Drain, os.Stdout)
		go cfg.Control.read(os.Stdin)
		res, err = RunTrace(context.Background(), cfg, true)
		if err != nil {
			cfg.LiveSink.close()
			cfg.DiagSink.close()
			cfg.ResponseEvidence.close()
			return cfg.Control.failRun(err)
		}
		return cfg.Control.finalize(res, cfg)
	}
	// err 已在上方解析产物目录时声明，这里直接复用。
	if cfg.TracePath != "" {
		res, err = RunTrace(context.Background(), cfg, *quiet)
	} else {
		res, err = Run(context.Background(), cfg, *quiet)
	}
	if err != nil {
		return err
	}

	PrintResult(res, *quiet)
	if err := cfg.LiveSink.failure(); err != nil {
		return fmt.Errorf("实时样本写入失败: %w", err)
	}
	if err := cfg.DiagSink.failure(); err != nil {
		return fmt.Errorf("诊断事件写入失败: %w", err)
	}

	if err := writeCSV(res, cfg.CSVPath); err != nil {
		return fmt.Errorf("写 CSV 失败: %w", err)
	}
	if !*quiet {
		fmt.Printf("\n原始数据已写入: %s（%d 条请求级记录）\n", cfg.CSVPath, len(res.Samples))
	}

	// 汇总也落盘一份 JSON，便于后续脚本自动绘图与对比。
	summaryPath := strings.TrimSuffix(cfg.CSVPath, ".csv") + "_summary.json"
	if err := writeSummary(res, summaryPath); err != nil {
		return fmt.Errorf("写汇总失败: %w", err)
	}
	if !*quiet {
		fmt.Printf("汇总已写入: %s\n", summaryPath)
	}
	return nil
}

// fileSHA256 返回文件的 SHA-256（小写十六进制）。
//
// 轨迹的确定性自查靠它：同一份参数生成两次，两个哈希相同即"逐字节可复现"。
func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// resolveArtifactsDir 解析产物目录，保证结果落在绝对路径上。
// 优先级：-out-dir（必须绝对）> MAAS_GATEWAY_ARTIFACTS_ROOT（必须绝对）> 可执行文件同级的 artifacts。
//
// 刻意不使用当前工作目录：压测既可能从仓库根调用，也可能由测试脚本从别处拉起，
// 用 CWD 相对路径会让 CSV 与轨迹落到不可预期的位置，事后无法保证"报告能由原始数据重算"。
func resolveArtifactsDir(explicit string) (string, error) {
	if v := strings.TrimSpace(explicit); v != "" {
		if !filepath.IsAbs(v) {
			return "", fmt.Errorf("-out-dir 必须是绝对路径，实际为 %q", v)
		}
		return filepath.Clean(v), nil
	}
	if v := strings.TrimSpace(os.Getenv("MAAS_GATEWAY_ARTIFACTS_ROOT")); v != "" {
		if !filepath.IsAbs(v) {
			return "", fmt.Errorf("环境变量 MAAS_GATEWAY_ARTIFACTS_ROOT 必须是绝对路径，实际为 %q", v)
		}
		return filepath.Clean(v), nil
	}
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("无法通过可执行文件定位默认产物目录，请显式传入 -out-dir: %w", err)
	}
	return filepath.Join(filepath.Dir(exe), "artifacts"), nil
}
