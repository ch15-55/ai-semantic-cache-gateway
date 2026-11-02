using System.Collections.ObjectModel;
using System.Globalization;
using System.Net;
using System.Net.Http;
using System.Text.Json;
using RouteCache.Desktop.Models;
using RouteCache.Desktop.Services;

namespace RouteCache.Desktop.ViewModels;

public sealed record Choice(string Value, string Label);

public sealed class MainViewModel : ObservableObject, IDisposable
{
    private readonly SessionStore store;
    private readonly LocalSession session;
    private readonly ModelDiscoverySession discoverySession = new();
    private readonly ManagementConnection management;
    private readonly LocalMockRuntime localRuntime = new();
    private bool localRuntimeConnected;
    private bool disposed;
    private AcceptanceApi? api => management.Api;
    private CancellationTokenSource? observation;
    private HealthInfo? health;
    private TaskInfo? activeTask;
    private Snapshot? latest;
    private IReadOnlyList<string>? importedPrompts;
    private string? nextHistoryCursor;
    private long lastSequence;
    private bool pendingChartGap;
    private string chartContinuity = "图表仅连接连续观测，缺测保留空档。";
    private string page = "mock-demo", serverUrl, token, notice = "连接验收服务器，开始配置测试。", connectionStatus = "未连接";
    private string inputText = "", inputSummary = "多行编辑器内容作为一条输入，保留内部换行。", concurrency = "4", duration = "60";
    private string modelBaseUrl = "", manualModelId = "", modelMessage = "尚未配置模型服务。发现不可用时，可填写模型 ID 直接验证。";
    private bool connected, busy, pending, isImported, recentMetrics, showPrimary = true, showSecondary = true, showTertiary = true;
    private Choice selectedMode, selectedKind;
    private ModelInfo? selectedModel;
    private TaskInfo? selectedHistory;
    private int rangeSeconds = 60;
    private string inputPreview = "", historySummary = "暂无历史记录。";
    private string requestStatus = "选择请求查看时间线。展示流最多采集前 8 个 trace 身份，统计覆盖全部请求。", requestTimeline = "尚未选择请求。", requestDetailJson = "", gatewayQueueSummary = "网关排队耗时：未提供。Mock 内部排队另列，不混用。";
    private string? requestCursor;
    private string? displayedRequestsBefore;
    private RequestSample? selectedRequest;
    private bool pollingRequests;
    private bool refreshingRequestSelection;
    private string responseText = "", responseProgress = "未收到正文；不会提前生成内容。", requestInputText = "输入来源未提供。", mockStagesSummary = "Mock 阶段：未提供。";
    private string reportAssessment = "结果有效性以报告 sealed / audit 为准。可导出表示报告可用，不代表审计或正式性能通过。";
    private string systemPrompt = "";
    private Choice selectedMockPreset = new("轻量正常服务", "轻量正常服务");
    public MainViewModel() : this(new SessionStore(), new ManagementConnection()) { }
    internal MainViewModel(SessionStore store, ManagementConnection management, LocalMockRuntime? runtime = null)
    {
        this.store = store; this.management = management;
        if (runtime is not null) localRuntime = runtime;
        session = store.Load();
        serverUrl = session.ServerUrl;
        token = session.ManagementToken;
        pending = !string.IsNullOrEmpty(session.PendingKey);
        selectedMode = Modes[0]; selectedKind = Kinds[0];
        Mock.PropertyChanged += (_, _) => { OnPropertyChanged(nameof(RunSummary)); OnPropertyChanged(nameof(PrefixHint)); };
        NavigateCommand = new RelayCommand(p => Page = p?.ToString() ?? "configure");
        ConnectCommand = new AsyncCommand(ConnectAsync, () => !Busy && MockDemo?.IsWorking != true, HandleError);
        RefreshModelsCommand = new AsyncCommand(RefreshModelsAsync, () => Connected && !Busy, HandleError);
        StartCommand = new AsyncCommand(StartAsync, () => Connected && !Busy && !HasAnyActiveTask && Standard?.HasPendingExecution != true && MockDemo?.HasPendingComparison != true && MockDemo?.IsWorking != true, HandleError);
        StopCommand = new AsyncCommand(StopAsync, () => Connected && HasActiveTask && !Busy, HandleError);
        HistoryCommand = new AsyncCommand(() => LoadHistoryAsync(false), () => Connected && !Busy, HandleError);
        MoreHistoryCommand = new AsyncCommand(() => LoadHistoryAsync(true), () => Connected && nextHistoryCursor is not null && !Busy, HandleError);
        OpenHistoryCommand = new AsyncCommand(OpenHistoryAsync, () => Connected && SelectedHistory is not null && !Busy && !ConfigurationLocked, HandleError);
        ValidateInputCommand = new RelayCommand(_ => ValidateInput(), () => ConfigurationEnabled);
        ClearImportCommand = new RelayCommand(_ => { if (ConfigurationLocked) return; importedPrompts = null; IsImported = false; InputSummary = "已回到多行编辑器，每次提交一条完整内容。"; InputPreview = ""; }, () => ConfigurationEnabled);
        ReplayCommand = new AsyncCommand(ReplayAsync, () => Connected && ClientTaskPolicy.IsClosedReplaySource(SelectedHistory) && !ConfigurationLocked && !Busy, HandleError);
        ReuseHistoryCommand = new AsyncCommand(ReuseHistoryAsync, () => SelectedHistory is not null && !ConfigurationLocked && !Busy, HandleError);
        MoreRequestsCommand = new AsyncCommand(async () => { displayedRequestsBefore = requestCursor; await RefreshRequestsAsync(); }, () => Connected && requestCursor is not null && !pollingRequests, HandleError);
        LocalModels = new LocalModelsViewModel(() => api, () => Connected && !Busy, () => ConfigurationEnabled, value => Busy = value, HandleError, RefreshModelsAsync);
        Standard = new StandardViewModel(() => api, () => Connected && !Busy, () => ConfigurationEnabled, value => Busy = value, HandleError, store, session);
        Standard.PropertyChanged += (_, e) => { if (e.PropertyName is nameof(Standard.HasActiveRun) or nameof(Standard.HasPendingExecution)) RefreshTask(); };
        MockDemo = new MockDemoViewModel(() => api, () => !Busy && !ConfigurationLocked, EnsureLocalMockAsync, CreateDemoTaskAsync, AttachTaskAsync, RefreshTask, HandleError, store, session, () => !Busy && !HasAnyActiveTask && !PendingCreate && Standard.HasPendingExecution != true, ClearIdleLocalReferences);
        Mock.IsLocked = ConfigurationLocked;
    }

    public IReadOnlyList<Choice> Modes { get; } = [new("real", "真实模型"), new("mock", "Mock · 网关实测")];
    public IReadOnlyList<Choice> Kinds { get; } = [new("custom", "自定义测试"), new("standard", "标准 D/O 对照")];
    public IReadOnlyList<int> Ranges { get; } = [60, 300, 900, 3600];
    public ObservableCollection<ModelInfo> Models { get; } = [];
    public ObservableCollection<ModelInfo> DiscoveredModels { get; } = [];
    public IEnumerable<ModelInfo> ModelChoices => Models.Where(m => m.Mode == SelectedMode.Value);
    public ObservableCollection<TaskInfo> History { get; } = [];
    public ObservableCollection<MetricPoint> Points { get; } = [];
    public ObservableCollection<RequestSample> Requests { get; } = [];
    public ObservableCollection<FlowNode> FlowNodes { get; } = [];
    public MockSettingsViewModel Mock { get; } = new();
    public LocalModelsViewModel LocalModels { get; }
    public StandardViewModel Standard { get; }
    public MockDemoViewModel MockDemo { get; }
    public IReadOnlyList<Choice> MockPresets { get; } = [new("轻量正常服务", "轻量正常服务"), new("较高首字延迟", "较高首字延迟"), new("慢速生成", "慢速生成"), new("负载退化", "负载退化")];
    public RelayCommand NavigateCommand { get; }
    public AsyncCommand ConnectCommand { get; }
    public AsyncCommand RefreshModelsCommand { get; }
    public AsyncCommand StartCommand { get; }
    public AsyncCommand StopCommand { get; }
    public AsyncCommand HistoryCommand { get; }
    public AsyncCommand MoreHistoryCommand { get; }
    public AsyncCommand OpenHistoryCommand { get; }
    public RelayCommand ValidateInputCommand { get; }
    public RelayCommand ClearImportCommand { get; }
    public AsyncCommand ReplayCommand { get; }
    public AsyncCommand ReuseHistoryCommand { get; }
    public AsyncCommand MoreRequestsCommand { get; }

    public string Page { get => page; set { if (Set(ref page, value)) { OnPropertyChanged(nameof(PageLabel)); if (value == "requests") _ = RefreshRequestsAsync(); if (value == "models" && LocalModels.RefreshCommand.CanExecute(null)) LocalModels.RefreshCommand.Execute(null); if (value == "standard" && Standard.RefreshCommand.CanExecute(null)) Standard.RefreshCommand.Execute(null); } } }
    public string PageLabel => Page switch { "mock-demo" => "Mock 测试演示", "connect" => "服务器连接", "configure" => "配置测试", "progress" => "任务进度", "dashboard" => "实时面板", "history" => "历史结果", "models" => "服务器本地模型", "standard" => "标准批准与准入", "requests" => "请求链路", _ => "指标说明" };
    public string ServerUrl
    {
        get => serverUrl;
        set { if (ConfigurationLocked) { OnPropertyChanged(); return; } if (Set(ref serverUrl, value)) InvalidateConnection(); }
    }
    public string Token
    {
        get => token;
        set { if (ConfigurationLocked) { OnPropertyChanged(); return; } if (Set(ref token, value)) InvalidateConnection(); }
    }
    public string Notice { get => notice; set => Set(ref notice, value); }
    public string ConnectionStatus { get => connectionStatus; private set => Set(ref connectionStatus, value); }
    public bool Connected { get => connected; private set { Set(ref connected, value); RefreshCommands(); } }
    public bool Busy { get => busy; private set { Set(ref busy, value); RefreshCommands(); } }
    public bool PendingCreate { get => pending; private set { Set(ref pending, value); OnPropertyChanged(nameof(StartLabel)); RefreshCommands(); } }
    public string StartLabel => PendingCreate ? "恢复同一创建请求" : "开始测试";
    public bool HasActiveTask => activeTask?.IsActive == true;
    public bool HasAnyActiveTask => HasActiveTask || Standard?.HasActiveRun == true || MockDemo?.HasActiveComparison == true;
    public bool HasUnconfirmedCreation => PendingCreate || Standard?.HasPendingExecution == true || MockDemo?.HasPendingComparison == true;
    public bool HasTask => activeTask is not null;
    public bool HasSnapshot => latest is not null;
    public bool CanExport => activeTask?.ReportAvailable == true && Connected;
    public bool ConfigurationEnabled => Connected && !Busy && !ConfigurationLocked;
    private bool ConfigurationLocked => HasAnyActiveTask || HasUnconfirmedCreation || MockDemo?.IsWorking == true;
    public bool ConnectionSettingsEnabled => !Busy && !ConfigurationLocked;
    public bool IsLocalMockConnection => localRuntimeConnected;
    public string ActualConnectedTarget => management.VerifiedTarget is string target ? $"已验证目标：{target}" : "当前没有已验证连接";
    public string TaskId => activeTask?.Id ?? "—";
    public string TaskState => activeTask?.StateLabel ?? "无活动任务";
    public string ActivityState => MockDemo?.HasPendingComparison == true ? "演示比较身份待核对" : MockDemo?.HasActiveComparison == true ? "Mock 串行比较运行中" : Standard?.HasPendingExecution == true ? "标准执行身份待核对" : Standard?.HasActiveRun == true ? "标准运行 · 服务器执行中" : TaskState;
    public string ActivityModeBadge => Standard?.HasActiveRun == true || Standard?.HasPendingExecution == true ? "标准 D/O · 查看标准页" : ModeBadge;
    public string ModeBadge => activeTask?.ModeLabel ?? SelectedMode.Label;
    public string TaskDescription => activeTask is null ? "任务由服务器执行。页面切换与重连不会重新发起测试。" : $"{activeTask.Model} · 配置并发 {activeTask.Concurrency} · 发送 {activeTask.DurationSeconds} 秒";
    public string TaskMessage => activeTask?.Message ?? "尚未开始测试。";
    public string ServerDescription => health is null ? "等待连接" : $"服务版本 {health.Version} · {health.ServerMode} · {health.Status}";
    public string CapabilityDescription => health?.Message ?? "真实启动默认关闭，接入独立资源并通过所有权检查后由服务器开放。";
    public int MaximumConcurrency => SelectedMode.Value == "mock" ? ClientTaskPolicy.MockConcurrencyLimit(health?.MaxConcurrency ?? 0) : ClientTaskPolicy.ConcurrencyLimit(health?.MaxConcurrency ?? 0);
    public string ConcurrencyHint => $"整数 1–{MaximumConcurrency} · 当前服务器上限；Mock 后端在途阈值独立配置，仍最多 200。";
    public string BudgetDescription => $"发送上限：{health?.MaxRequests?.ToString("N0") ?? "未提供"} 个请求 / 最长 {Duration} 秒，先到者停止发送。轨迹预算 {ByteBudget(health?.MaxTraceBytes)}，单任务存储预算 {ByteBudget(health?.MaxTaskBytes)}；到达时停止发送并保留未派发账目。";
    public bool CanConfigureModel => ConfigurationEnabled && health?.ModelConnectionEnabled == true;
    public string ModelCapability => health?.ModelConnectionEnabled == true ? "已开放独立模型接入。验证请求经过网关，并取得与测试相同的资源租约。" : "模型接入探测未开放。服务端须先配置独立资源；此处不会探测当前正式压测目标。";
    public string ModeDescription => SelectedMode.Value switch
    {
        "mock" => "独立 Mock 后端，经真实网关和 Go loadgen 执行。工作单位不是 tokenizer token。",
        "replay" => "只回放已封存样例，不发送请求。所有曲线始终显示回放标识。",
        _ => "测试请求全部经过已配置网关。没有真实数据时保持空状态。"
    };
    public string AdmissionDescription => SelectedKind.Value == "standard"
        ? "标准 D/O 对照需批准的 50% REPEAT + 50% NEW 配对输入、准入和审计。请到标准准入页导入批准包；这里不会用自由输入创建标准任务。"
        : "自由输入展示本次结果，不自动获得冻结协议的正式验收结论。";
    public Choice SelectedMode
    {
        get => selectedMode;
        set
        {
            if (HasActiveTask || PendingCreate) return;
            if (value is null || !Set(ref selectedMode, value)) return;
            OnPropertyChanged(nameof(ModelChoices)); OnPropertyChanged(nameof(MaximumConcurrency)); OnPropertyChanged(nameof(ConcurrencyHint)); OnPropertyChanged(nameof(ModeDescription)); OnPropertyChanged(nameof(ModeBadge));
            SelectedModel = ModelChoices.FirstOrDefault();
            activeTask = null; latest = null; Points.Clear(); Requests.Clear(); FlowNodes.Clear();
            observation?.Cancel(); session.RunId = null; store.Save(session);
            importedPrompts = null; IsImported = false; InputText = ""; InputPreview = ""; SystemPrompt = "";
            ReportAssessment = "尚无本来源的结果报告；不沿用上一任务的有效性结论。";
            Concurrency = "4"; Duration = "60"; SelectedMockPreset = MockPresets[0]; Mock.ApplyPreset("轻量正常服务");
            OnPropertyChanged(nameof(IsMockConfiguration)); RefreshTask(); RefreshMetrics(); OnPropertyChanged(nameof(RunSummary));
        }
    }
    public Choice SelectedKind { get => selectedKind; set { if (ConfigurationLocked) return; if (value is not null && Set(ref selectedKind, value)) OnPropertyChanged(nameof(AdmissionDescription)); } }
    public ModelInfo? SelectedModel { get => selectedModel; set { if (ConfigurationLocked) return; Set(ref selectedModel, value); OnPropertyChanged(nameof(RunSummary)); OnPropertyChanged(nameof(TokenObservationSummary)); } }
    public string Concurrency { get => concurrency; set { if (ConfigurationLocked) { OnPropertyChanged(); return; } Set(ref concurrency, value); OnPropertyChanged(nameof(RunSummary)); } }
    public string Duration { get => duration; set { if (ConfigurationLocked) { OnPropertyChanged(); return; } Set(ref duration, value); OnPropertyChanged(nameof(RunSummary)); OnPropertyChanged(nameof(BudgetDescription)); } }
    public string InputText { get => inputText; set { if (ConfigurationLocked) { OnPropertyChanged(); return; } Set(ref inputText, value); if (!IsImported) InputSummary = "内容已更改，开始前将重新校验。"; } }
    public string SystemPrompt
    {
        get => systemPrompt;
        set { if (ConfigurationLocked) { OnPropertyChanged(); return; } Set(ref systemPrompt, value); OnPropertyChanged(nameof(PrefixHint)); OnPropertyChanged(nameof(RunSummary)); }
    }
    public string PrefixHint
    {
        get
        {
            try
            {
                int bytes = InputParser.SystemPromptBytes(SystemPrompt);
                if (bytes == 0) return "未填写共享系统前缀；本次 Mock 前缀容量及命中系数不生效。不会自动附加内容。";
                return $"显式共享系统前缀 {bytes:N0} 字节，原字符串完整参与请求。" + (IsMockConfiguration && Mock.PrefixCacheCapacity == "0" ? "前缀容量为 0，Mock 前缀缓存已关闭。" : "是否命中以实际观测为准，不保证缓存命中。");
            }
            catch (FormatException ex) { return ex.Message; }
        }
    }
    public string InputSummary { get => inputSummary; private set => Set(ref inputSummary, value); }
    public string InputPreview { get => inputPreview; private set => Set(ref inputPreview, value); }
    public bool IsImported { get => isImported; private set { Set(ref isImported, value); OnPropertyChanged(nameof(EditorEnabled)); } }
    public bool EditorEnabled => !IsImported && ConfigurationEnabled;
    public string ModelBaseUrl
    {
        get => modelBaseUrl;
        set
        {
            if (ConfigurationLocked) return;
            if (!Set(ref modelBaseUrl, value)) return;
            discoverySession.Clear(); DiscoveredModels.Clear();
            ModelMessage = "模型服务地址已更改，请填写认证信息后重新发现，或填写明确模型 ID 验证。";
        }
    }
    public string ManualModelId { get => manualModelId; set { if (!ConfigurationLocked) Set(ref manualModelId, value); } }
    public string ModelMessage { get => modelMessage; private set => Set(ref modelMessage, value); }
    public string HistorySummary { get => historySummary; private set => Set(ref historySummary, value); }
    public TaskInfo? SelectedHistory { get => selectedHistory; set { Set(ref selectedHistory, value); OpenHistoryCommand.Refresh(); ReuseHistoryCommand.Refresh(); ReplayCommand.Refresh(); } }
    public Choice SelectedMockPreset { get => selectedMockPreset; set { if (ConfigurationLocked) return; if (value is not null && Set(ref selectedMockPreset, value)) Mock.ApplyPreset(value.Value); } }
    public bool IsMockConfiguration => SelectedMode.Value == "mock";
    public string RunSummary => $"即将创建：{SelectedMode.Label} · {SelectedModel?.Id ?? "待选模型"} · 并发 {Concurrency} · {Duration} 秒" + (IsMockConfiguration ? $" · 种子 {Mock.Seed} · 首字 {Mock.PrefillMs} ms · 生成 {Mock.DecodeMs} ms/工作单位" : SelectedModel?.TokenObservationProfile == "visible-logprobs-bytes-v1" ? " · logprobs:true 观测含额外返回/计算开销" : " · 未启用可靠 token 观测") + (SystemPrompt.Length == 0 ? " · 系统前缀为空" : " · 含显式系统前缀（字节数见下方）") + "。活动期间配置锁定。";
    public string MockConstraints => "首字 0–10,000 ms；生成 1–1,000 ms/工作单位；输出 1–4,096 且上限≥下限；退化阈值 0–200、斜率 0–1、倍率 1–16；排队阈值 0–200、增量 0–1,000 ms、上限 0–10,000 ms；前缀容量 0–4,096、系数 0–1；后端在途 1–200；失败比例之和≤1。前缀系数仅影响实际前缀命中。";
    public string FailureBreakdown => DisplayMetrics is null ? "—" : $"429: {DisplayMetrics.Http429:N0} · 503: {DisplayMetrics.Http503:N0} · 其他: {DisplayMetrics.OtherFailures:N0}";
    public string MockDecodeSummary => latest?.Mode != "mock" ? "" : $"Mock decode P99：{Number(DisplayMetrics?.MockDecode?.P99Ms)} ms/工作单位 · {QuantileDetail(DisplayMetrics?.MockDecode)} · 与客户端生成窗口分开";
    public string RequestStatus { get => requestStatus; private set => Set(ref requestStatus, value); }
    public string RequestTimeline { get => requestTimeline; private set => Set(ref requestTimeline, value); }
    public string RequestDetailJson { get => requestDetailJson; private set => Set(ref requestDetailJson, value); }
    public string GatewayQueueSummary { get => gatewayQueueSummary; private set => Set(ref gatewayQueueSummary, value); }
    public string ResponseText { get => responseText; private set => Set(ref responseText, value); }
    public string ResponseProgress { get => responseProgress; private set => Set(ref responseProgress, value); }
    public string RequestInputText { get => requestInputText; private set => Set(ref requestInputText, value); }
    public string MockStagesSummary { get => mockStagesSummary; private set => Set(ref mockStagesSummary, value); }
    public string ReportAssessment { get => reportAssessment; private set => Set(ref reportAssessment, value); }
    public bool HasSelectedRequest => SelectedRequest is not null;
    public RequestSample? SelectedRequest
    {
        get => selectedRequest;
        set
        {
            if (!Set(ref selectedRequest, value)) return;
            OnPropertyChanged(nameof(HasSelectedRequest));
            if (value is null) { ResponseText = ""; ResponseProgress = "未选择请求。"; RequestInputText = "输入来源未提供。"; }
            if (!refreshingRequestSelection) _ = RefreshRequestDetailAsync();
        }
    }
    public bool RecentMetrics { get => recentMetrics; set { if (Set(ref recentMetrics, value)) RefreshMetrics(); } }
    public int RangeSeconds { get => rangeSeconds; set => Set(ref rangeSeconds, value); }
    public bool ShowPrimary { get => showPrimary; set => Set(ref showPrimary, value); }
    public bool ShowSecondary { get => showSecondary; set => Set(ref showSecondary, value); }
    public bool ShowTertiary { get => showTertiary; set => Set(ref showTertiary, value); }
    private MetricSet? DisplayMetrics => RecentMetrics ? latest?.Rolling60s : latest?.Cumulative;
    public string MetricScope => RecentMetrics ? "最近 60 秒滚动" : "本次任务累计";
    public string TtftPercentiles => $"P50 {Number(DisplayMetrics?.Ttft?.P50Ms)} / P95 {Number(DisplayMetrics?.Ttft?.P95Ms)} / P99 {Number(DisplayMetrics?.Ttft?.P99Ms)} ms";
    public string TtftP99 => Number(DisplayMetrics?.Ttft?.P99Ms);
    public string TtftDetail => QuantileDetail(DisplayMetrics?.Ttft);
    public bool UsingTpot => ClientTaskPolicy.HasReliableTpot(latest, DisplayMetrics);
    public string GenerationTitle => UsingTpot ? "TPOT P99 · 接收时序估算" : "生成窗口 P99";
    public string GenerationP99 => Number(UsingTpot ? DisplayMetrics?.Tpot?.P99Ms : DisplayMetrics?.Generation?.P99Ms);
    public string GenerationUnit => UsingTpot ? DisplayMetrics?.Tpot?.Unit ?? "ms/token" : "ms";
    public string GenerationDetail => UsingTpot ? QuantileDetail(DisplayMetrics?.Tpot) + " · " + DisplayMetrics?.Tpot?.Label : QuantileDetail(DisplayMetrics?.Generation) + " · 无可靠 token 观测时不计算 TPOT" + (DisplayMetrics?.TpotUnavailableReasons?.Count > 0 ? " · " + string.Join("；", DisplayMetrics.TpotUnavailableReasons.OrderBy(p => p.Key).Select(p => $"{p.Key}: {p.Value:N0}")) : "");
    public string TokenObservationSummary => latest?.Mode == "mock" || (latest is null && SelectedMode.Value == "mock") ? "Mock 按工作单位观测，不提供真实 tokenizer TPOT。" :
        latest?.Mode == "replay" ? $"封存回放保留源任务 token 观测 {latest.TokenObservationProfile} 与原始观测开销；本次不发送模型请求或重新计算 token。可靠 TPOT 仍为源任务内容事件接收时序估算，不能当逐 token 精确生成时钟。" :
        $"服务端 token 观测：{latest?.TokenObservationProfile ?? SelectedModel?.TokenObservationProfile ?? "off"}。" +
        ((latest?.TokenObservationProfile ?? SelectedModel?.TokenObservationProfile) == "visible-logprobs-bytes-v1" ? "此已登记模型给请求加 logprobs:true，核对 token bytes，含额外返回/计算开销；能力可尝试不等于已有可靠样本。时序仍为分块接收估算，不能当逐 token 精确生成时钟。" : "未确认可靠观测能力时保留生成窗口，不添加 logprobs，不在不支持时自动重发，桌面不通过勾选信任未知模型。");
    public string SuccessRps => Number(DisplayMetrics?.SuccessRps);
    public string RpsDetail => $"发起 {Number(DisplayMetrics?.StartedRps)} / 完成 {Number(DisplayMetrics?.CompletedRps)} req/s";
    public string ErrorRate => Percent(DisplayMetrics?.ErrorRate);
    public string ActualInflight => DisplayMetrics?.HttpInflight?.ToString("N0") ?? "—";
    public string CountSummary => DisplayMetrics is null ? "— / — / —" : $"{DisplayMetrics.Succeeded:N0} / {DisplayMetrics.Failed:N0} / {DisplayMetrics.Unfinished:N0}";
    public string AccountingSummary => latest is null ? "等待服务器提供请求账本。" : $"计划 {latest.Cumulative.Planned:N0} · 授予 {latest.Cumulative.Granted:N0} · 已发起 {latest.Cumulative.Started:N0} · 已终态 {latest.Cumulative.Completed:N0} · 未派发 {latest.Cumulative.NotDispatched:N0}";
    public string RepeatSummary => $"计划 REPEAT {Percent(latest?.PlannedRepeatRatio)}　　实际缓存命中 {Percent(latest?.ActualCacheHitRatio)}";
    public string CacheLayerSummary => DisplayMetrics is null ? "缓存命中层级：等待实际观测。" : DisplayMetrics.CacheHitsByLayer is null && DisplayMetrics.UnknownLayerHits is null ? "服务器未提供缓存层级分解；不从 HIT 推断为 L3。" :
        "实际缓存命中层级：" + string.Join(" · ", new[] { "L1", "L2", "L3" }.Select(layer => layer + " " + (DisplayMetrics.CacheHitsByLayer is null ? "未提供" : DisplayMetrics.CacheHitsByLayer.GetValueOrDefault(layer).ToString("N0")))) + $" · 层级未知 {DisplayMetrics.UnknownLayerHits?.ToString("N0") ?? "未提供"}。缺少层级的 HIT 不推断为 L3。";
    public string Elapsed => latest is null ? "—" : TimeSpan.FromSeconds(Math.Max(0, latest.ElapsedSeconds)).ToString(@"hh\:mm\:ss");
    public double Progress => latest is null || activeTask is null || activeTask.DurationSeconds == 0 ? 0 : Math.Min(100, latest.ElapsedSeconds / activeTask.DurationSeconds * 100);
    public string StatisticsStatus => latest is null ? "暂无观测数据" : latest.Provisional ? "暂定统计 · 等待排空、归账和审计" : "统计已关闭 · 有效性以报告 sealed / audit 为准，不代表正式性能 PASS";
    public string UpdatedAt => latest is null ? "—" : latest.At.ToLocalTime().ToString("HH:mm:ss");
    public string ChartGenerationKind => UsingTpot ? "tpot" : "generation";
    public string ChartGenerationTitle => UsingTpot ? "TPOT P99 · " + GenerationUnit : "生成窗口 P99 · ms";
    public string ChartContinuity { get => chartContinuity; private set => Set(ref chartContinuity, value); }

    public async Task ConnectAsync()
    {
        Busy = true;
        observation?.Cancel();
        Connected = false; ConnectionStatus = "正在连接";
        try
        {
            if ((HasAnyActiveTask || HasUnconfirmedCreation || (activeTask is null && !string.IsNullOrEmpty(session.RunId))) && !SameServer(ServerUrl, session.ServerUrl))
                throw new FormatException("仍有关联任务或未确认的创建请求。请先连接原服务器核对任务，再更换地址。");
            if (!SameServer(ServerUrl, session.ServerUrl)) { session.RunId = null; Standard.ClearSavedReference(); MockDemo.ClearClosedReference(); }
            health = await management.ConnectAsync(ServerUrl, Token);
            discoverySession.Clear();
            DiscoveredModels.Clear();
            ModelMessage = "服务器连接已刷新，临时认证会话已清除。新接入请填写认证信息后发现或验证。";
            Connected = true; ConnectionStatus = "已连接";
            session.ServerUrl = ServerUrl; session.ManagementToken = Token;
            store.Save(session);
            await RefreshModelsAsync();
            await Standard.RestoreAsync();
            RefreshServer();
            Notice = "连接成功。模型状态与安装状态分别显示。";
            if (localRuntimeConnected && session.MockComparisonId is not null) { await MockDemo.RestoreAsync(); Page = "mock-demo"; }
            else if (!string.IsNullOrEmpty(session.RunId)) await AttachTaskAsync(await api!.TaskAsync(session.RunId));
            else Page = localRuntimeConnected ? "mock-demo" : "configure";
        }
        catch { InvalidateConnection(); throw; }
        finally { Busy = false; }
    }

    private void InvalidateConnection()
    {
        localRuntimeConnected = false;
        observation?.Cancel(); management.Invalidate(); discoverySession.Clear(); LocalModels?.Reset(); Standard?.Reset();
        health = null; Connected = false; ConnectionStatus = "未连接 · 设置需重新验证";
        Models.Clear(); DiscoveredModels.Clear();
        OnPropertyChanged(nameof(ModelChoices));
        RefreshServer();
        Notice = "连接设置已改变或验证失败。旧连接已失效，重新验证前不会发送创建请求。";
    }

    private static bool SameServer(string a, string b) => string.Equals(a.TrimEnd('/'), b.TrimEnd('/'), StringComparison.Ordinal);
    private async Task RefreshModelsAsync()
    {
        if (api is not AcceptanceApi source) return;
        var result = await source.ModelsAsync();
        if (source != api) return;
        string? selectedId = SelectedModel?.Id;
        Models.Clear(); foreach (var item in result.Items.Take(10000)) Models.Add(item);
        OnPropertyChanged(nameof(ModelChoices));
        SelectedModel = ClientTaskPolicy.ChooseModel(ModelChoices, result.DefaultModelId, selectedId);
        if (Models.Count == 0) Notice = result.Message ?? "服务安装完成，模型待配置。";
    }

    public async Task RestoreLocalMockAsync()
    {
        if (localRuntime.HasDescriptor && (session.RunId is not null || session.MockComparisonId is not null || PendingCreate || MockDemo.HasPendingComparison)) await EnsureLocalMockAsync();
    }
    internal async Task EnsureLocalMockAsync()
    {
        bool requiresOriginalServer = HasAnyActiveTask || HasUnconfirmedCreation || (activeTask is null && session.RunId is not null) || MockDemo.HasUnresolvedReference;
        if ((requiresOriginalServer) && !localRuntimeConnected && (Connected || !localRuntime.HasDescriptor))
            throw new FormatException("原服务器仍有活动任务或待确认请求。请先恢复并完成原任务，再切换本机演示。");
        MockDemo.RuntimeStatus = "正在校验本机组件与进程归属，最多等待 35 秒。";
        try
        {
            var connection = await localRuntime.EnsureAsync();
            if (requiresOriginalServer && !SameServer(session.ServerUrl, connection.Url)) throw new FormatException("待恢复身份属于原服务器，不能切换为本机演示。请连接原服务器核对。");
            if (Connected && localRuntimeConnected && SameServer(ServerUrl, connection.Url)) { MockDemo.RuntimeStatus = "本机 Mock runtime 已验证 · 无需 API Key"; return; }
            if (requiresOriginalServer && !SameServer(ServerUrl, connection.Url)) throw new FormatException("活动身份属于其他服务器，禁止切换本机 runtime。");
            if (!SameServer(session.ServerUrl, connection.Url)) { session.RunId = null; Standard.ClearSavedReference(); }
            serverUrl = connection.Url; token = connection.Token; localRuntimeConnected = true;
            OnPropertyChanged(nameof(ServerUrl)); OnPropertyChanged(nameof(Token));
            await ConnectAsync();
            MockDemo.RuntimeStatus = "本机 Mock runtime 已验证 · 无需 API Key";
        }
        catch (Exception ex) { MockDemo.RuntimeStatus = ex is FormatException ? ex.Message : "本机组件连接失败；请检查安装、数据目录权限与原服务状态后重试。"; throw; }
    }
    private void ClearIdleLocalReferences()
    {
        if (HasAnyActiveTask || HasUnconfirmedCreation) throw new FormatException("仍有活动或未确认身份，不能清除本机服务引用。");
        // Only an authenticated idle shutdown acknowledgement permits clearing closed references.
        session.RunId = null; Standard.ClearSavedReference(); MockDemo.ClearClosedReference(); store.Save(session);
        InvalidateConnection();
    }
    private async Task CreateDemoTaskAsync(CreateTaskRequest request)
    {
        if (api is null || HasAnyActiveTask || HasUnconfirmedCreation) throw new FormatException("已有活动或待确认身份，未另建演示任务。");
        MockDemo.ClearClosedReference();
        session.PendingKey = Guid.NewGuid().ToString("N"); session.PendingRequestJson = JsonSerializer.Serialize(request, ApiJson.Options); store.Save(session); PendingCreate = true;
        // All task creation, persistence and observation use the existing single controller.
        await StartAsync(); Page = "mock-demo";
    }

    private async Task StartAsync()
    {
        if (api is not AcceptanceApi source || HasAnyActiveTask || Standard.HasPendingExecution) return;
        Busy = true;
        try
        {
            if (!PendingCreate)
            {
                MockDemo.ClearClosedReference();
                var inputs = GetInputs();
                InputParser.SystemPromptBytes(SystemPrompt);
                var refreshedHealth = await source.HealthAsync();
                if (source != api || !Connected) throw new FormatException("连接已改变，请重新验证服务器；没有保存待确认身份或发送创建请求。");
                health = refreshedHealth; RefreshServer();
                (int c, int seconds) = InputParser.ParseExecution(Concurrency, Duration, MaximumConcurrency);
                ClientTaskPolicy.ValidateInputBudget(inputs.Prompts.Count, health.MaxRequests);
                if (SelectedKind.Value == "standard") throw new FormatException("标准对照只能使用独立批准包和受信执行器；请到标准准入页查看逐项阻塞。没有用自定义输入创建标准任务。");
                bool enabled = SelectedMode.Value switch { "real" => health.RealStartEnabled, "mock" => health.MockAvailable, "replay" => health.ReplayAvailable, _ => false };
                if (!enabled) throw new FormatException("所选模式尚未开放。服务器须配置独立资源；没有发送新负载。");
                if (SelectedModel is null) throw new FormatException("请选择服务器已注册的模型；没有模型时请先完成接入。");
                var request = new CreateTaskRequest { Mode = SelectedMode.Value, Kind = SelectedKind.Value, Model = SelectedModel.Id, Concurrency = c, DurationSeconds = seconds, Inputs = inputs.Prompts, SystemPrompt = SystemPrompt, MockConfig = IsMockConfiguration ? Mock.Build() : null };
                session.PendingKey = Guid.NewGuid().ToString("N");
                session.PendingRequestJson = JsonSerializer.Serialize(request, ApiJson.Options);
                store.Save(session); PendingCreate = true;
            }
            if (session.PendingKey is null || session.PendingRequestJson is null) throw new FormatException("本地幂等请求不完整，请核对服务器历史后再继续。");
            Notice = "正在创建任务；重复点击与网络重试使用同一请求身份。";
            if (!SameServer(ServerUrl, session.ServerUrl)) throw new FormatException("待确认任务的服务器身份不匹配，未发送创建请求。");
            TaskInfo task = await management.CreateAsync(session.PendingRequestJson, session.PendingKey);
            session.RunId = task.Id; session.PendingKey = null; session.PendingRequestJson = null;
            store.Save(session); PendingCreate = false;
            await AttachTaskAsync(task); Page = "progress";
            Notice = "任务已由服务器接管。可留在进度页，或进入实时面板。";
        }
        catch (ApiException ex) when (ClientTaskPolicy.CreationDefinitelyRejected(ex))
        {
            session.PendingKey = null; session.PendingRequestJson = null; store.Save(session); PendingCreate = false;
            throw;
        }
        finally { Busy = false; }
    }

    public async Task StopAsync()
    {
        if (api is null || activeTask is null || !HasActiveTask) return;
        Busy = true;
        try
        {
            SetTask(await api.StopAsync(activeTask.Id));
            Notice = "已请求停止发送。服务器继续排空、归账和封存；可以继续观察。";
        }
        finally { Busy = false; }
    }

    private async Task AttachTaskAsync(TaskInfo task)
    {
        if (api is null) return;
        observation?.Cancel(); observation?.Dispose();
        observation = new CancellationTokenSource();
        Requests.Clear(); FlowNodes.Clear(); SelectedRequest = null; GatewayQueueSummary = "网关排队耗时：未提供。Mock 内部排队另列，不混用。"; MockStagesSummary = "Mock 阶段：未提供。"; displayedRequestsBefore = null; requestCursor = null;
        lastSequence = -1; latest = null; Points.Clear(); pendingChartGap = false;
        ChartContinuity = "图表仅连接连续观测，缺测保留空档。"; SetTask(task); RefreshMetrics();
        session.RunId = task.Id; store.Save(session);
        await RecoverChartAsync(task.Id, observation.Token, false);
        ApplySnapshot(await api.SnapshotAsync(task.Id, observation.Token));
        await RefreshReportAssessmentAsync(task.Id, observation.Token);
        _ = ObserveAsync(task.Id, observation.Token);
    }

    private async Task ObserveAsync(string id, CancellationToken ct)
    {
        int failures = 0;
        while (!ct.IsCancellationRequested && api is not null)
        {
            try
            {
                if (failures > 0) await RecoverChartAsync(id, ct, true);
                await foreach (var snapshot in api.SubscribeAsync(id, lastSequence, ct))
                {
                    if (ct.IsCancellationRequested || TaskId != id) return;
                    if (snapshot.TaskId != id) throw new FormatException("服务器返回的任务身份不匹配。");
                    ApplySnapshot(snapshot); failures = 0; ConnectionStatus = "已连接 · 实时订阅";
                    if (snapshot.State is "finalized" or "failed" or "interrupted")
                    {
                        SetTask(await api.TaskAsync(id, ct));
                        await RefreshReportAssessmentAsync(id, ct);
                        Notice = snapshot.State == "finalized" ? "任务已关闭归账，可查看可用结果报告；sealed / audit 有效性不等于正式性能达标。" : "任务未正常完成；失败及未知请求保留，可用诊断报告不代表 sealed / audit 通过。";
                        return;
                    }
                }
                if (!ct.IsCancellationRequested) throw new IOException("指标订阅已断开。");
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested) { return; }
            catch (ApiException ex) when (ex.Status is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
            {
                Connected = false; ConnectionStatus = "认证失效"; Notice = ex.Message + "服务器任务继续运行；重新连接会恢复原任务。"; return;
            }
            catch (Exception ex) when (ex is HttpRequestException or IOException or OperationCanceledException or FormatException or JsonException)
            {
                failures++;
                ConnectionStatus = "连接中断 · 正在恢复";
                Notice = "实时数据暂不可用。保留最后观测，按原任务身份重连，不重新派发。";
                try { await Task.Delay(TimeSpan.FromSeconds(Math.Min(15, failures * 2)), ct); }
                catch (OperationCanceledException) { return; }
            }
        }
    }

    private void ApplySnapshot(Snapshot snapshot)
    {
        if (snapshot.Sequence <= lastSequence) return;
        lastSequence = snapshot.Sequence; latest = snapshot;
        if (activeTask is not null) { activeTask.State = snapshot.State; if (!string.IsNullOrEmpty(snapshot.Message)) activeTask.Message = snapshot.Message; }
        if (snapshot.Point is not null)
        {
            bool advances = Points.Count == 0 || snapshot.Point.ElapsedSeconds > Points[^1].ElapsedSeconds;
            if (ChartHistory.Append(Points, snapshot.Point, pendingChartGap && advances)) ChartContinuity = "趋势包含观测缺口；缺口两侧没有连线，不能据此补推中间值。";
            if (advances) pendingChartGap = false;
        }
        RefreshTask(); RefreshMetrics();
        if (Page is "requests" or "mock-demo") _ = RefreshRequestsAsync();
    }

    private async Task RecoverChartAsync(string id, CancellationToken ct, bool recovering)
    {
        if (api is null) return;
        long? after = recovering && Points.Count > 0 && Points[^1].Sequence is > 0 ? Points[^1].Sequence : null;
        try
        {
            PointHistoryPage page;
            try { page = await api.PointsAsync(id, ct, after); }
            catch (ApiException ex) when (ex.Code == "point_cursor_ahead") { page = await api.PointsAsync(id, ct); }
            if (TaskId != id || ct.IsCancellationRequested) return;
            if (!string.IsNullOrEmpty(page.TaskId) && page.TaskId != id) throw new FormatException("历史点任务身份不匹配。");
            bool gap = ChartHistory.Merge(Points, page, recovering);
            if (page.Items.Count > 0 && page.SequenceAvailable && page.HistoryAvailable && !page.GapBeforeFirst) pendingChartGap = false;
            if (page.GapBeforeFirst && page.Items.Count == 0) pendingChartGap = true;
            if (page.Items.Count == 0 && (!page.HistoryAvailable || !page.SequenceAvailable))
            {
                pendingChartGap |= recovering || page.SnapshotSequence > 0;
                ChartContinuity = pendingChartGap ? "服务器暂未提供可核对的历史点；丢失边界保持缺口，不按 snapshot 序号补造曲线。" : "暂无历史观测，等待首次真实数据；没有生成替代曲线。";
                return;
            }
            if (gap) ChartContinuity = !page.SequenceAvailable ? "旧格式历史没有可核对序号；恢复边界标为未知缺口，图表不跨边界连线。" : "已恢复保留窗口内的观测；窗口外缺失区间明确留空，不连接缺口。";
            else if (recovering) ChartContinuity = "已按序号恢复服务器保留的观测并去重；未重新派发任务。";
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception ex) when (ex is ApiException or IOException or HttpRequestException or OperationCanceledException or JsonException or FormatException)
        {
            pendingChartGap = true;
            ChartContinuity = "历史区间暂无法恢复，下一观测前显式留空；不会连接丢失区间或生成替代数据。";
        }
    }

    private async Task LoadHistoryAsync(bool more)
    {
        if (api is null) return;
        Busy = true;
        try
        {
            var result = await api.HistoryAsync(more ? nextHistoryCursor : null);
            History.Clear(); foreach (var item in result.Items.Take(50)) History.Add(item);
            nextHistoryCursor = result.NextCursor;
            HistorySummary = History.Count == 0 ? "服务器暂无历史。完成一次测试后，结果将保存在服务器。" : $"本页 {History.Count} 条 · 每页最多 50 条 · 点击记录查看";
            Page = "history"; MoreHistoryCommand.Refresh();
        }
        finally { Busy = false; }
    }

    private async Task OpenHistoryAsync()
    {
        if (api is null || SelectedHistory is null) return;
        if (HasAnyActiveTask && SelectedHistory.Id != TaskId) throw new FormatException("请先完成当前任务。其间可在历史列表查看概要，避免丢失活动任务的观察入口。");
        Busy = true;
        try { await AttachTaskAsync(await api.TaskAsync(SelectedHistory.Id)); Page = "dashboard"; }
        finally { Busy = false; }
    }

    private InputPreview GetInputs() => importedPrompts is null ? InputParser.ParseEditor(InputText) : new InputPreview(importedPrompts, InputSummary);
    public void ValidateInput()
    {
        if (ConfigurationLocked) return;
        try
        {
            var result = GetInputs(); InputSummary = result.Summary;
            InputPreview = string.Join(Environment.NewLine, result.Prompts.Take(100).Select((v, i) => $"{i + 1}. {(v.Length <= 240 ? v : v[..240] + " … [仅预览缩略]")}"));
            Notice = "输入校验通过。预览最多 100 条；执行保留全部有效输入。";
        }
        catch (Exception ex) when (ex is FormatException or System.Text.EncoderFallbackException) { InputSummary = ex.Message; Notice = ex.Message; }
    }

    public async Task ImportAsync(string path)
    {
        if (!ConfigurationEnabled) { Notice = "当前任务或待确认请求已锁定输入，未导入文件。"; return; }
        Busy = true;
        try
        {
            var file = await InputParser.ReadFileAsync(path);
            var parsed = InputParser.ParseText(file.Text, file.JsonLines);
            if (ConfigurationLocked) return;
            importedPrompts = parsed.Prompts; IsImported = true; InputSummary = parsed.Summary;
            ValidateInput();
        }
        catch (Exception ex) when (ex is FormatException or IOException or UnauthorizedAccessException) { HandleError(ex); }
        finally { Busy = false; }
    }

    public async Task DiscoverAsync(string key)
    {
        if (api is null || !CanConfigureModel) return;
        Busy = true;
        try
        {
            ValidateModelUrl();
            discoverySession.Clear();
            var result = await api.DiscoverAsync(ModelBaseUrl, key);
            discoverySession.Remember(result.DiscoveryId, ModelBaseUrl, session.ServerUrl, result.SessionExpiresAt);
            DiscoveredModels.Clear(); foreach (var model in result.Items.Take(10000)) DiscoveredModels.Add(model);
            ModelMessage = result.DiscoveryAvailable ? $"发现 {DiscoveredModels.Count} 个模型。选择后仍需经过网关流式验证。" : "发现接口不可用，请填写明确模型 ID 后验证接入。";
            ModelMessage += string.IsNullOrEmpty(result.DiscoveryId) ? " 服务未提供临时认证会话；需要认证的模型请在验证前重新填写认证信息。" : " 已取得服务器临时认证会话，可直接选择模型并验证；10 分钟内有效，密钥未保存在桌面。";
            if (!string.IsNullOrEmpty(result.Message)) ModelMessage += " " + result.Message;
        }
        catch (ApiException ex) { ModelMessage = ex.Message + " 若仅发现接口不可用，可填写模型 ID 继续验证。"; }
        finally { Busy = false; }
    }

    public async Task RegisterAsync(string key)
    {
        if (api is null || !CanConfigureModel) return;
        Busy = true;
        string? credentialSession = null;
        try
        {
            ValidateModelUrl();
            if (string.IsNullOrWhiteSpace(ManualModelId)) throw new FormatException("请选择或填写模型 ID。");
            bool hadSession = discoverySession.HasReference;
            credentialSession = string.IsNullOrEmpty(key) ? discoverySession.Get(ModelBaseUrl, session.ServerUrl, DateTimeOffset.UtcNow) : null;
            if (string.IsNullOrEmpty(key) && hadSession && credentialSession is null) throw new FormatException("临时认证会话已过期，请重新填写认证信息后验证接入。");
            ModelMessage = "正在配置默认路由并经网关验证认证与流式内容…";
            var result = await api.RegisterAsync(ModelBaseUrl, key, ManualModelId.Trim(), discoveryId: credentialSession);
            discoverySession.Clear();
            ModelMessage = result.Message; await RefreshModelsAsync();
        }
        catch (ApiException ex) when (ex.Code == "credential_session_expired")
        { discoverySession.Clear(); ModelMessage = "临时认证会话已过期或不可用，请重新填写认证信息后发现或验证接入。"; }
        catch (Exception ex) when (ex is FormatException or ApiException or HttpRequestException or OperationCanceledException)
        {
            ModelMessage = UserError(ex);
            if (!string.IsNullOrEmpty(credentialSession)) { discoverySession.Clear(); ModelMessage += " 临时会话可能已使用；再次验证时请重新填写认证信息。"; }
        }
        finally { Busy = false; }
    }

    private void ValidateModelUrl()
    {
        if (!Uri.TryCreate(ModelBaseUrl, UriKind.Absolute, out var u) || u.Scheme is not ("http" or "https") || !string.IsNullOrEmpty(u.UserInfo)) throw new FormatException("请输入模型服务的 Base URL，不要将密钥写入地址。");
    }

    public async Task ExportAsync(string path)
    {
        if (api is null || activeTask?.ReportAvailable != true) throw new FormatException("结果报告尚不可用，暂不能导出。");
        byte[] report = await api.ReportAsync(TaskId);
        ReportAssessment = ClientTaskPolicy.DescribeReport(JsonSerializer.Deserialize<ReportValidity>(report, ApiJson.Options) ?? new ReportValidity());
        await File.WriteAllBytesAsync(path, report); Notice = "已导出结果报告。可导出不代表 sealed / audit 通过；失败报告保留诊断及完整分母。";
    }

    private async Task RefreshReportAssessmentAsync(string id, CancellationToken ct)
    {
        if (api is null || activeTask?.ReportAvailable != true) return;
        try
        {
            byte[] report = await api.ReportAsync(id, ct);
            if (TaskId == id) ReportAssessment = ClientTaskPolicy.DescribeReport(JsonSerializer.Deserialize<ReportValidity>(report, ApiJson.Options) ?? new ReportValidity());
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception ex) when (ex is ApiException or IOException or HttpRequestException or OperationCanceledException or JsonException or FormatException)
        { if (TaskId == id) ReportAssessment = "报告当前未能读取，有效性未知。可导出状态不代表审计通过。"; }
    }

    private async Task ReplayAsync()
    {
        if (api is null || !ClientTaskPolicy.IsClosedReplaySource(SelectedHistory)) return;
        Busy = true;
        try
        {
            health = await api.HealthAsync();
            if (!health.ReplayAvailable) throw new FormatException("服务器尚未开放历史观测回放。");
            var source = await api.TaskAsync(SelectedHistory!.Id);
            var original = await api.ConfigurationAsync(source.Id);
            var request = ClientTaskPolicy.ReplayRequest(source, original);
            session.PendingKey = Guid.NewGuid().ToString("N");
            session.PendingRequestJson = JsonSerializer.Serialize(request, ApiJson.Options);
            store.Save(session); PendingCreate = true;
            await StartAsync();
        }
        finally { Busy = false; }
    }

    private async Task ReuseHistoryAsync()
    {
        if (api is null || SelectedHistory is null || ConfigurationLocked) return;
        Busy = true;
        try
        {
            var source = await api.ConfigurationAsync(SelectedHistory.Id);
            if (source.Mode == "replay") { Notice = "请选原真实或 Mock 来源任务复用参数，回放任务保持独立历史入口。"; return; }
            SelectedMode = Modes.FirstOrDefault(m => m.Value == source.Mode) ?? Modes[0];
            SelectedModel = ModelChoices.FirstOrDefault(m => m.Id == source.Model);
            Concurrency = source.Concurrency.ToString(CultureInfo.InvariantCulture); Duration = source.DurationSeconds.ToString(CultureInfo.InvariantCulture);
            SelectedKind = Kinds.FirstOrDefault(k => k.Value == source.Kind) ?? Kinds[0];
            if (source.MockConfig is not null)
            {
                selectedMockPreset = MockPresets.FirstOrDefault(p => p.Value == source.MockConfig.Preset) ?? MockPresets[0];
                OnPropertyChanged(nameof(SelectedMockPreset)); Mock.Apply(source.MockConfig);
            }
            importedPrompts = source.Inputs.ToArray(); IsImported = true;
            SystemPrompt = source.SystemPrompt;
            InputSummary = $"已复用原始 {importedPrompts.Count:N0} 条完整输入，保留所有换行与记录。"; ValidateInput();
            Page = "configure"; Notice = "已复用原配置及完整输入。开始时生成全新任务与幂等身份，原结果不变。";
        }
        finally { Busy = false; }
    }

    private async Task RefreshRequestsAsync()
    {
        if (api is null || activeTask is null || Page is not ("requests" or "mock-demo") || pollingRequests) return;
        string id = TaskId; long? selected = SelectedRequest?.TraceIndex;
        pollingRequests = true;
        try
        {
            var result = await api.RequestsAsync(id, displayedRequestsBefore);
            if (TaskId != id) return;
            Requests.Clear(); foreach (var item in result.Items.Take(100)) Requests.Add(item);
            requestCursor = result.NextCursor;
            refreshingRequestSelection = true;
            try { SelectedRequest = Requests.FirstOrDefault(r => r.TraceIndex == selected) ?? Requests.FirstOrDefault(); }
            finally { refreshingRequestSelection = false; }
            RequestStatus = $"当前页 {Requests.Count} 条请求 · 展示流最多前 8 个 trace 身份 · 指标覆盖全部请求，不采样";
            if (SelectedRequest is not null) await RefreshRequestDetailAsync();
        }
        catch (Exception ex) when (ex is ApiException or IOException or HttpRequestException or OperationCanceledException or JsonException or FormatException)
        { RequestStatus = "请求详情暂不可用。" + UserError(ex); }
        finally { pollingRequests = false; MoreRequestsCommand.Refresh(); }
    }

    private async Task RefreshRequestDetailAsync()
    {
        if (api is null || SelectedRequest is null || Page is not ("requests" or "mock-demo")) return;
        string id = TaskId; var sample = SelectedRequest;
        try
        {
            JsonElement detail = await api.RequestDetailAsync(id, sample.TraceIndex);
            if (TaskId != id || SelectedRequest?.TraceIndex != sample.TraceIndex) return;
            string json = JsonSerializer.Serialize(detail, new JsonSerializerOptions { WriteIndented = true });
            RequestDetailJson = json.Length <= 96 * 1024 ? json : json[..(96 * 1024)] + "\n[本视图仅预览 96 KiB，下载可取得完整已采集记录]";
            var timeline = new List<string>(); bool started = false, terminal = false, content = false;
            if (detail.TryGetProperty("lifecycle", out var lifecycle) && lifecycle.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in lifecycle.EnumerateArray().Take(20))
                {
                    string name = StringField(item, "event");
                    if (name == "http_start") started = true;
                    if (name == "http_terminal") terminal = true;
                    string elapsed = item.TryGetProperty("event_elapsed_ns", out var ns) && ns.TryGetDouble(out double n) ? $"{n / 1e6:0.###} ms（loadgen 时钟）" : "时间未提供";
                    timeline.Add($"{name}　{elapsed}");
                }
            }
            int boundaries = 0;
            long contentCharacters = 0;
            bool done = false;
            string firstContentAt = "未观测";
            var body = new System.Text.StringBuilder();
            if (detail.TryGetProperty("presentation", out var presentation) && presentation.ValueKind == JsonValueKind.Array)
            {
                boundaries = presentation.GetArrayLength();
                foreach (var item in presentation.EnumerateArray())
                {
                    string delta = StringField(item, "content");
                    if (!string.IsNullOrEmpty(delta))
                    {
                        if (!content)
                        {
                            firstContentAt = DateTimeOffset.TryParse(StringField(item, "at"), out var at) ? at.ToLocalTime().ToString("HH:mm:ss.fff") : "时间字段未提供";
                            content = true;
                        }
                        contentCharacters += delta.Length;
                        int room = Math.Max(0, 32768 - body.Length);
                        if (room > 0) body.Append(delta.AsSpan(0, Math.Min(room, delta.Length)));
                    }
                    if (item.TryGetProperty("done", out var d) && d.ValueKind == JsonValueKind.True) done = true;
                }
                timeline.Add($"已到达 SSE data 事件 {boundaries:N0} 个（不是 token 数）");
            }
            bool mockObserved = detail.TryGetProperty("mock_stages", out var stages) && (stages.ValueKind == JsonValueKind.Object || (stages.ValueKind == JsonValueKind.Array && stages.GetArrayLength() > 0));
            JsonElement stage = mockObserved && stages.ValueKind == JsonValueKind.Array ? stages.EnumerateArray().Last() : stages;
            double? queueMs = NumberField(stage, "queue_wall_ms"), prefillMs = NumberField(stage, "prefill_wall_ms"), decodeMs = NumberField(stage, "decode_wall_ms"), workUnits = NumberField(stage, "output_work_units");
            MockStagesSummary = activeTask?.Mode == "mock" ? $"Mock 实测：内部排队 {Number(queueMs)} ms · Prefill {Number(prefillMs)} ms · Decode {Number(decodeMs)} ms · 输出 {Number(workUnits)} 工作单位。均来自阶段记录，缺测不使用配置替代。" : "Mock 阶段：此来源不适用。";
            ResponseText = body.ToString() + (contentCharacters > 32768 ? "\n[正文视图只预览 32,768 个 UTF-16 字符，完整已采集内容可下载]" : "");
            ResponseProgress = $"首个正文到达：{firstContentAt} · 已收到 {boundaries:N0} 个 SSE data 事件（不是 token） · 正文 {contentCharacters:N0} 字符 · " + (done ? "已观测结束标记" : terminal ? "HTTP 已终态" : "继续接收中") +
                (activeTask?.Mode == "mock" ? $" · 已观测输出 {Number(workUnits ?? sample.OutputUnits)} 工作单位（终态收据）；流中工作单位进度未提供，不显示百分比。" : " · 目标 token 数与流中 token 进度未提供，不显示百分比。");
            if (detail.TryGetProperty("input", out var input) && input.ValueKind == JsonValueKind.Object)
                RequestInputText = $"源记录 {Number(NumberField(input, "source_index"))} · SHA256 {StringField(input, "sha256")}\n" + StringField(input, "text");
            else RequestInputText = "输入来源未提供。";
            GatewayQueueSummary = "网关排队耗时：" + (detail.TryGetProperty("gateway_queue_ms", out var queue) && queue.ValueKind == JsonValueKind.Number ? queue.GetDouble().ToString("N2") + " ms" : "未提供") + "；Mock 内部排队仅来自 mock_stages。";
            bool failed = sample.Status is >= 400 || new[] { "fail", "error", "cancel", "timeout", "incomplete", "abort", "expired" }.Any(word => sample.TerminalClass.Contains(word, StringComparison.OrdinalIgnoreCase));
            string failureReason = StringField(detail, "terminal_failure_reason");
            string terminalTone = failed ? "error" : terminal ? "normal" : "warn";
            FlowNodes.Clear();
            FlowNodes.Add(new("客户端", started ? "HTTP 已开始" : "未提供", started));
            FlowNodes.Add(new("网关接入", sample.Status is > 0 ? $"收到 HTTP {sample.Status}" : "接入阶段未提供", sample.Status is > 0, sample.Status is >= 400 ? "error" : "normal"));
            FlowNodes.Add(new("网关准入 / 排队", NumberField(detail, "gateway_queue_ms") is double gm ? $"实测 {gm:N2} ms" : "未提供", NumberField(detail, "gateway_queue_ms") is not null));
            if (sample.CacheStatus.Equals("HIT", StringComparison.OrdinalIgnoreCase)) FlowNodes.Add(new("缓存返回", "实测 HIT · " + (string.IsNullOrEmpty(sample.CacheLayer) ? "命中层级未提供" : sample.CacheLayer), true));
            else
            {
                FlowNodes.Add(new("缓存 / 路由", string.IsNullOrEmpty(sample.CacheStatus) ? "未提供" : sample.CacheStatus, !string.IsNullOrEmpty(sample.CacheStatus)));
                FlowNodes.Add(new(activeTask?.Mode == "mock" ? "Mock 后端" : "模型后端", mockObserved ? "有 Mock 阶段记录" : "阶段未提供", mockObserved));
                if (activeTask?.Mode == "mock")
                {
                    FlowNodes.Add(new("Mock 内部队列", queueMs is null ? "未提供" : Number(queueMs) + " ms", queueMs is not null));
                    FlowNodes.Add(new("Mock Prefill", prefillMs is null ? "未提供" : Number(prefillMs) + " ms", prefillMs is not null));
                    FlowNodes.Add(new("Mock Decode", decodeMs is null ? "未提供" : Number(decodeMs) + " ms", decodeMs is not null));
                }
            }
            FlowNodes.Add(new("流式返回 / 终态", failed ? $"失败 · {sample.TerminalClass}" : content ? "已收到正文" : terminal ? "HTTP 已终态，无正文" : "等待观测", content || terminal, terminalTone));
            RequestTimeline = $"请求 #{sample.TraceIndex} · TTFT {Number(sample.TtftMs)} ms · 生成 {Number(sample.GenerationMs)} ms\n" + string.Join("\n", timeline) +
                (failed ? $"\n失败分类：{sample.TerminalClass}；安全原因：{(failureReason.Length == 0 ? "未提供" : failureReason)}。原始上游错误未提供。" : "") +
                (boundaries == 0 ? "\n此请求暂无展示流；只有前 8 个身份采集展示，不影响全量指标。" : "");
        }
        catch (Exception ex) when (ex is ApiException or IOException or HttpRequestException or OperationCanceledException or JsonException or FormatException)
        { RequestTimeline = "请求详情暂不可用。" + UserError(ex); }
    }
    private static string StringField(JsonElement element, string name) => element.ValueKind == JsonValueKind.Object && element.TryGetProperty(name, out var property) && property.ValueKind == JsonValueKind.String ? property.GetString() ?? "" : "";
    private static double? NumberField(JsonElement element, string name) => element.ValueKind == JsonValueKind.Object && element.TryGetProperty(name, out var property) && property.ValueKind == JsonValueKind.Number && property.TryGetDouble(out double value) && double.IsFinite(value) ? value : null;
    public async Task DownloadRequestAsync(string path)
    {
        if (api is null || SelectedRequest is null) return;
        await api.DownloadRequestToAsync(TaskId, SelectedRequest.TraceIndex, path);
        Notice = "已保存该请求实际采集的展示记录；SSE 事件数不代表 token 数。";
    }

    public async Task<bool> StopAndWaitAsync()
    {
        if (MockDemo.HasActiveComparison)
        {
            try { return await MockDemo.StopAndWaitAsync(); }
            catch (Exception ex) { HandleError(ex); return false; }
        }
        if (Standard.HasActiveRun)
        {
            try { return await Standard.StopAndWaitAsync(); }
            catch (Exception ex) { HandleError(ex); return false; }
        }
        if (api is null || activeTask is null) return false;
        try
        {
            await StopAsync();
            for (int i = 0; i < 60; i++)
            {
                var task = await api.TaskAsync(TaskId); SetTask(task);
                if (!task.IsActive) return true;
                await Task.Delay(1000);
            }
            Notice = "已停止发送，但服务器仍在排空或等待归账。窗口保持打开，可继续观察。";
        }
        catch (Exception ex) { HandleError(ex); }
        return false;
    }

    public void HandleError(Exception ex) => Notice = UserError(ex) + (PendingCreate ? " 创建结果尚未确认；再次开始将恢复同一请求，请勿另建任务。" : "");
    private static string UserError(Exception ex) => ex switch
    {
        ApiException => ex.Message,
        FormatException => ex.Message,
        HttpRequestException => "无法连接服务器。请检查地址、TLS 证书和网络。",
        OperationCanceledException => "请求超时或连接中断。任务状态以服务器为准。",
        UnauthorizedAccessException => "无法访问所选文件或本地用户配置目录。",
        IOException => "读取或保存文件失败，请检查可用空间和文件访问权限。",
        _ => "操作未完成，请重试或查看服务器状态。"
    };
    private static string Number(double? value) => value is null || !double.IsFinite(value.Value) ? "—" : value.Value.ToString("N2");
    private static string Percent(double? value) => value is null ? "—" : (value.Value * 100).ToString("N1") + "%";
    private static string ByteBudget(long? value) => value is null ? "未提供" : $"{value.Value / (1024d * 1024):N1} MiB";
    private static string QuantileDetail(Quantiles? q) => q is null ? "无有效样本" : $"N={q.Samples:N0} · {q.Algorithm}" + (q.Samples < 100 ? " · 尾部样本有限" : "");
    internal void SetTask(TaskInfo task)
    {
        if (activeTask?.Id != task.Id) ReportAssessment = "结果有效性待报告检查。可导出状态不代表 accounting_sealed / performance_valid 为 true。";
        activeTask = task;
        if (task.State is "failed" or "interrupted") ReportAssessment = "任务失败或中断；诊断报告保留失败与未知请求，不推断审计或正式性能通过。";
        RefreshTask();
    }
    private void RefreshTask()
    {
        foreach (string property in new[] { nameof(HasActiveTask), nameof(HasAnyActiveTask), nameof(HasUnconfirmedCreation), nameof(HasTask), nameof(CanExport), nameof(TaskId), nameof(TaskState), nameof(ActivityState), nameof(ActivityModeBadge), nameof(ModeBadge), nameof(TaskDescription), nameof(TaskMessage) }) OnPropertyChanged(property);
        RefreshCommands();
    }
    private void RefreshMetrics()
    {
        foreach (string property in new[] { nameof(HasSnapshot), nameof(MetricScope), nameof(TtftP99), nameof(TtftPercentiles), nameof(TtftDetail), nameof(GenerationTitle), nameof(GenerationP99), nameof(GenerationUnit), nameof(GenerationDetail), nameof(SuccessRps), nameof(RpsDetail), nameof(ErrorRate), nameof(ActualInflight), nameof(CountSummary), nameof(AccountingSummary), nameof(RepeatSummary), nameof(Elapsed), nameof(Progress), nameof(StatisticsStatus), nameof(UpdatedAt), nameof(UsingTpot), nameof(ChartGenerationKind), nameof(ChartGenerationTitle), nameof(FailureBreakdown), nameof(MockDecodeSummary), nameof(TokenObservationSummary), nameof(CacheLayerSummary) }) OnPropertyChanged(property);
    }
    private void RefreshServer()
    {
        foreach (string property in new[] { nameof(ServerDescription), nameof(CapabilityDescription), nameof(CanConfigureModel), nameof(ModelCapability), nameof(BudgetDescription), nameof(ActualConnectedTarget), nameof(IsLocalMockConnection), nameof(MaximumConcurrency), nameof(ConcurrencyHint) }) OnPropertyChanged(property);
    }
    private void RefreshCommands()
    {
        ConnectCommand?.Refresh(); RefreshModelsCommand?.Refresh(); StartCommand?.Refresh(); StopCommand?.Refresh(); HistoryCommand?.Refresh(); MoreHistoryCommand?.Refresh(); OpenHistoryCommand?.Refresh(); ValidateInputCommand?.Refresh();
        ReplayCommand?.Refresh(); ReuseHistoryCommand?.Refresh(); MoreRequestsCommand?.Refresh();
        ClearImportCommand?.Refresh(); Mock.IsLocked = ConfigurationLocked;
        LocalModels?.RefreshAccess(); Standard?.RefreshAccess(); MockDemo?.RefreshAccess();
        OnPropertyChanged(nameof(EditorEnabled)); OnPropertyChanged(nameof(CanConfigureModel)); OnPropertyChanged(nameof(CanExport)); OnPropertyChanged(nameof(ConfigurationEnabled)); OnPropertyChanged(nameof(ConnectionSettingsEnabled));
    }
    public void Dispose() { if (disposed) return; disposed = true; observation?.Cancel(); observation?.Dispose(); observation = null; LocalModels.Dispose(); Standard.Dispose(); MockDemo.Dispose(); management.Dispose(); }
}

public sealed record FlowNode(string Name, string Detail, bool Observed, string Tone = "normal");
