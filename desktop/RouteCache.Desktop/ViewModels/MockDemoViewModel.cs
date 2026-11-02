using System.Collections.ObjectModel;
using System.Globalization;
using System.Text.Json;
using RouteCache.Desktop.Models;
using RouteCache.Desktop.Services;
namespace RouteCache.Desktop.ViewModels;

public sealed record MockDemoScenario(string Value, string Label, string Description);

/// <summary>Configuration and M17 orchestration only; task measurements remain in MainViewModel.</summary>
public sealed class MockDemoViewModel : ObservableObject, IDisposable
{
    private readonly Func<AcceptanceApi?> getApi;
    private readonly Func<bool> canEdit;
    private readonly Func<bool> canRecover;
    private readonly Action runtimeShutdown;
    private readonly Func<Task> connect;
    private readonly Func<CreateTaskRequest, Task> start;
    private readonly Func<TaskInfo, Task> attach;
    private readonly Action refresh;
    private readonly Action<Exception> error;
    private readonly SessionStore store;
    private readonly LocalSession session;
    private CancellationTokenSource? watching;
    private MockDemoCapabilities? capabilities;
    private MockDemoComparison? comparison;
    private MockDemoComparison? selectedComparison;
    private MockDemoScenario selectedScenario;
    private Choice selectedPath;
    private string inputText = "解释 RouteCache 如何处理重复请求。\n为本次产品演示生成简短欢迎语。", concurrency = "2", duration = "30", maxRequests = "64", repeatRatio = "0.5";
    private string status = "本机内置演示，无需外网、GPU、模型或 API Key。", runtimeStatus = "组件将在开始时自动校验并连接。", planSummary = "预览由管理服务生成；NEW 文本附带可见编号，随后精确引用重复。";
    private IReadOnlyList<string>? imported;
    private bool working;
    public MockDemoViewModel(Func<AcceptanceApi?> getApi, Func<bool> canEdit, Func<Task> connect, Func<CreateTaskRequest, Task> start, Func<TaskInfo, Task> attach, Action refresh, Action<Exception> error, SessionStore store, LocalSession session, Func<bool>? canRecover = null, Action? runtimeShutdown = null)
    {
        this.getApi = getApi; this.canEdit = canEdit; this.canRecover = canRecover ?? canEdit; this.runtimeShutdown = runtimeShutdown ?? (() => { }); this.connect = connect; this.start = start; this.attach = attach; this.refresh = refresh; this.error = error; this.store = store; this.session = session;
        selectedScenario = Scenarios[1]; selectedPath = Paths[1];
        Settings.Apply(DemoDefaults());
        PreviewCommand = new AsyncCommand(PreviewAsync, () => Editable, HandleError);
        StartCommand = new AsyncCommand(StartAsync, () => Editable, HandleError);
        CompareCommand = new AsyncCommand(CompareAsync, () => Editable || HasPendingComparison && !working && this.canRecover(), HandleError);
        StopCommand = new AsyncCommand(async () => { await StopAndWaitAsync(); }, () => HasActiveComparison && !working, HandleError);
        ShutdownCommand = new AsyncCommand(ShutdownAsync, () => getApi() is not null && capabilities?.RuntimeOwned == true && Editable, HandleError);
        HistoryCommand = new AsyncCommand(HistoryAsync, () => getApi() is not null && !working, HandleError);
        OpenComparisonCommand = new AsyncCommand(OpenSelectedAsync, () => SelectedComparison is not null && !working && !HasActiveComparison && !HasPendingComparison && canEdit(), HandleError);
        UseEditorCommand = new RelayCommand(_ => { if (!Editable) return; imported = null; ChangedInput(); Status = "使用多条手动输入：每行一条；内部换行可通过 JSONL 导入。"; }, () => Editable);
        ScenarioCommand = new RelayCommand(value => { if (value is MockDemoScenario scenario) SelectedScenario = scenario; }, () => Editable);
    }
    public IReadOnlyList<MockDemoScenario> Scenarios { get; } = [new("normal", "正常响应", "低并发、全部 NEW，观察首字及生成"), new("cache", "缓存命中", "先 NEW 后重复，对照真实 HIT 与工作单位"), new("backpressure", "排队与背压", "8 路请求、容量 2，观察实际等待和 503"), new("failure", "受控失败", "受控 429/503 注入，保留全部失败分母")];
    public IReadOnlyList<Choice> Paths { get; } = [new("direct", "直连本任务自有 Mock"), new("gateway", "经过本机 RouteCache 网关")];
    public MockSettingsViewModel Settings { get; } = new();
    private static MockConfig DemoDefaults() => new() { PrefillMs = 30, DecodeMs = 2, TokensMin = 16, TokensMax = 32, QueueCapMs = 100, PrefixCacheCapacity = 0 };
    public ObservableCollection<MockDemoPlanEntry> PlanEntries { get; } = [];
    public ObservableCollection<MockDemoComparison> Comparisons { get; } = [];
    public MockDemoComparison? SelectedComparison { get => selectedComparison; set { Set(ref selectedComparison, value); OpenComparisonCommand.Refresh(); } }
    public AsyncCommand PreviewCommand { get; }
    public AsyncCommand StartCommand { get; }
    public AsyncCommand CompareCommand { get; }
    public AsyncCommand StopCommand { get; }
    public AsyncCommand HistoryCommand { get; }
    public AsyncCommand ShutdownCommand { get; }
    public AsyncCommand OpenComparisonCommand { get; }
    public RelayCommand UseEditorCommand { get; }
    public RelayCommand ScenarioCommand { get; }
    public bool HasActiveComparison => comparison?.IsActive == true;
    public bool HasUnresolvedReference => comparison is null && session.MockComparisonId is not null;
    public bool HasPendingComparison => !string.IsNullOrEmpty(session.MockComparisonKey);
    public bool IsWorking => working;
    public bool Editable => canEdit() && !working;
    public string StartLabel => "一键开始演示";
    public string InputText { get => inputText; set { if (Editable && Set(ref inputText, value)) { imported = null; ChangedInput(); } } }
    public string Concurrency { get => concurrency; set { if (Editable && Set(ref concurrency, value)) InvalidatePreview(); } }
    public string Duration { get => duration; set { if (Editable && Set(ref duration, value)) InvalidatePreview(); } }
    public string MaxRequests { get => maxRequests; set { if (Editable && Set(ref maxRequests, value)) InvalidatePreview(); } }
    public string RepeatRatio { get => repeatRatio; set { if (Editable && Set(ref repeatRatio, value)) InvalidatePreview(); } }
    public string Status { get => status; private set => Set(ref status, value); }
    public string RuntimeStatus { get => runtimeStatus; internal set => Set(ref runtimeStatus, value); }
    public string PlanSummary { get => planSummary; private set => Set(ref planSummary, value); }
    public string LimitHint => $"并发 1–{ClientTaskPolicy.MockConcurrencyLimit(capabilities?.MaxConcurrency ?? 0)} · 总请求 1–{Math.Min(capabilities?.MaxRequests is > 0 ? capabilities.MaxRequests : 100000, 100000):N0} · 参数超限会拒绝";
    public string ComparisonSummary => comparison is null ? "可串行比较直连与网关；这不是冻结协议 D/O 正式验收。" : $"{comparison.Id} · {comparison.State} · comparable={comparison.Comparable.ToString().ToLowerInvariant()}\n直连 {comparison.DirectTaskId ?? "尚未启动"} → 网关 {comparison.GatewayTaskId ?? "尚未启动"}\n" + (comparison.Comparable ? string.Join(" · ", comparison.ImprovementPercent.Select(kv => kv.Key + " 改善 " + (kv.Value is double value ? value.ToString("N2") + "%" : "—"))) : string.Join("；", (comparison.Reasons ?? []))) + "\n负改善原样保留；停止、部分分母或审计问题不能给出可比结论。";
    public MockDemoScenario SelectedScenario
    {
        get => selectedScenario;
        set
        {
            if (!Editable || value is null || !Set(ref selectedScenario, value)) return;
            Settings.Apply(DemoDefaults());
            Concurrency = value.Value == "backpressure" ? "8" : "2"; RepeatRatio = value.Value == "normal" ? "0" : "0.5";
            if (value.Value == "backpressure") { Settings.MaxInflight = "2"; Settings.QueueThreshold = "1"; Settings.QueueSlopeMs = "100"; Settings.QueueCapMs = "500"; }
            if (value.Value == "failure") { Settings.ErrorRate = "0"; Settings.OverloadRate = "0.2"; Settings.UnavailableRate = "0.2"; }
            InvalidatePreview();
        }
    }
    public Choice SelectedPath { get => selectedPath; set { if (Editable && value is not null && Set(ref selectedPath, value)) InvalidatePreview(); } }
    public void RefreshAccess()
    {
        Settings.IsLocked = !Editable;
        foreach (var command in new[] { PreviewCommand, StartCommand, CompareCommand, StopCommand, HistoryCommand, OpenComparisonCommand, ShutdownCommand }) command?.Refresh();
        UseEditorCommand?.Refresh(); ScenarioCommand?.Refresh(); OnPropertyChanged(nameof(Editable)); OnPropertyChanged(nameof(HasActiveComparison)); OnPropertyChanged(nameof(HasPendingComparison)); OnPropertyChanged(nameof(ComparisonSummary));
    }
    private void Working(bool value) { working = value; OnPropertyChanged(nameof(IsWorking)); RefreshAccess(); refresh(); }
    private void ChangedInput() { InvalidatePreview(); OnPropertyChanged(nameof(InputText)); }
    private void InvalidatePreview() { PlanEntries.Clear(); PlanSummary = "配置已更改；开始前将重新向管理服务校验完整计划。"; }
    private async Task PrepareAsync()
    {
        await connect(); var api = getApi() ?? throw new FormatException("本机管理服务尚未连接。请检查组件状态后重试。");
        capabilities = await api.MockDemoCapabilitiesAsync();
        if (!capabilities.Available || !capabilities.RuntimeOwned) throw new FormatException("连接的管理服务不是本应用已验证的本机 Mock runtime；未派发请求。");
        OnPropertyChanged(nameof(LimitHint));
    }
    internal CreateTaskRequest BuildRequest()
    {
        var inputs = imported ?? InputParser.ParseText(InputText).Prompts;
        var (workers, seconds) = InputParser.ParseExecution(Concurrency, Duration, ClientTaskPolicy.MockConcurrencyLimit(capabilities?.MaxConcurrency ?? 0));
        int maximum = Math.Min(capabilities?.MaxRequests is > 0 ? capabilities.MaxRequests : 100000, 100000);
        if (!int.TryParse(MaxRequests, NumberStyles.None, CultureInfo.InvariantCulture, out int count) || count < 1 || count > maximum) throw new FormatException($"请求上限必须为 1–{maximum} 的整数；没有截断输入。");
        if (!double.TryParse(RepeatRatio, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out double ratio) || !double.IsFinite(ratio) || ratio < 0 || ratio >= 1) throw new FormatException("重复比率必须为 0（含）到 1（不含）的小数。");
        return new CreateTaskRequest { Mode = "mock", Kind = "custom", Model = capabilities?.ModelId ?? "", Concurrency = workers, DurationSeconds = seconds, Inputs = inputs, MockConfig = Settings.Build(), MockDemo = new() { Scenario = SelectedScenario.Value, Path = SelectedPath.Value, MaxRequests = count, RepeatRatio = ratio } };
    }
    private async Task<MockDemoPreview> PreviewCoreAsync()
    {
        var preview = await getApi()!.PreviewMockDemoAsync(BuildRequest());
        if (preview.FormalAcceptance || preview.NormalizedRequest.MockDemo is null || preview.Plan.Planned <= 0) throw new FormatException("管理服务返回了不符合 Mock 演示契约的计划，未创建任务。");
        PlanEntries.Clear(); foreach (var entry in preview.Plan.Entries.Take(1000)) PlanEntries.Add(entry);
        PlanSummary = $"服务端计划 {preview.Plan.Planned:N0}：NEW {preview.Plan.NewRequests:N0} / REPEAT {preview.Plan.RepeatRequests:N0} · 实际计划重复 {preview.Plan.RepeatRatio:P1}（不是缓存 HIT）\n先 NEW 后重复 · 重复计划起点 {preview.Plan.RepeatStartMs:N0} ms · SHA256 {preview.Plan.PlanSha256}\n显示前 {PlanEntries.Count:N0} 条，计划本身未截断。";
        return preview;
    }
    public async Task PreviewAsync() { if (!Editable) throw new FormatException("活动或待确认期间不能预览新计划。"); Working(true); try { await PrepareAsync(); await PreviewCoreAsync(); Status = "计划预览已更新。编号及重复身份由管理服务生成。"; } finally { Working(false); } }
    public async Task StartAsync() { if (!Editable) throw new FormatException("已有活动或待确认身份，不能另建演示。"); Working(true); try { await PrepareAsync(); var preview = await PreviewCoreAsync(); await start(preview.NormalizedRequest); Status = "演示任务已交由管理服务执行。实时面板与请求链路显示实际采集数据。"; } finally { Working(false); } }
    public async Task CompareAsync()
    {
        if (!Editable && !(HasPendingComparison && canRecover())) throw new FormatException("已有活动或待确认身份，不能另建比较。");
        Working(true);
        try
        {
            await PrepareAsync();
            if (!HasPendingComparison)
            {
                var preview = await PreviewCoreAsync(); session.MockComparisonKey = Guid.NewGuid().ToString("N"); session.MockComparisonRequest = JsonSerializer.Serialize(preview.NormalizedRequest, ApiJson.Options); store.Save(session); refresh();
            }
            if (session.MockComparisonRequest is null) throw new FormatException("串行比较请求记录不完整；请核对原服务器，不能另建比较。");
            var result = await getApi()!.CreateMockComparisonAsync(session.MockComparisonRequest, session.MockComparisonKey!);
            session.MockComparisonId = result.Id; session.MockComparisonKey = null; session.MockComparisonRequest = null; store.Save(session); ApplyComparison(result); Watch();
            Status = "管理服务串行执行直连与网关两臂；完整关闭前不显示改善率。";
        }
        catch (ApiException ex) when (ClientTaskPolicy.CreationDefinitelyRejected(ex)) { session.MockComparisonKey = null; session.MockComparisonRequest = null; store.Save(session); throw; }
        finally { Working(false); }
    }
    private void ApplyComparison(MockDemoComparison value) { comparison = value; OnPropertyChanged(nameof(ComparisonSummary)); RefreshAccess(); refresh(); }
    public void ClearClosedReference()
    {
        if (HasActiveComparison || HasPendingComparison) return;
        watching?.Cancel(); comparison = null; session.MockComparisonId = null; OnPropertyChanged(nameof(ComparisonSummary));
    }
    public async Task RestoreAsync()
    {
        if (session.MockComparisonId is not null) { ApplyComparison(await getApi()!.MockComparisonAsync(session.MockComparisonId)); Watch(); }
        RefreshAccess();
    }
    private void Watch() { watching?.Cancel(); watching?.Dispose(); watching = new(); _ = WatchAsync(watching.Token); }
    private async Task WatchAsync(CancellationToken ct)
    {
        string? observed = null;
        try
        {
            while (!ct.IsCancellationRequested && comparison is not null && getApi() is AcceptanceApi api)
            {
                var updated = await api.MockComparisonAsync(comparison.Id, ct); ApplyComparison(updated);
                string? taskId = updated.GatewayTaskId ?? updated.DirectTaskId;
                if (taskId is not null && taskId != observed) { await attach(await api.TaskAsync(taskId, ct)); observed = taskId; }
                if (!updated.IsActive) { Status = "比较已关闭；原始失败、未完成和不可比原因保留。"; return; }
                await Task.Delay(1000, ct);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception ex) { Status = "比较观察中断，活动身份继续锁定。重新连接仅恢复同一比较。"; error(ex); }
    }
    public async Task<bool> StopAndWaitAsync()
    {
        if (comparison is null || getApi() is not AcceptanceApi api) return false;
        ApplyComparison(await api.StopMockComparisonAsync(comparison.Id));
        for (int i = 0; i < 60; i++) { ApplyComparison(await api.MockComparisonAsync(comparison.Id)); if (!HasActiveComparison) return true; await Task.Delay(1000); }
        Status = "已请求停止；仍在排空或归账，保留窗口和运行身份。"; return false;
    }
    public async Task ImportAsync(string path)
    {
        if (!Editable) throw new FormatException("活动或待确认请求期间不能更改输入。");
        var file = await InputParser.ReadFileAsync(path); var parsed = InputParser.ParseText(file.Text, file.JsonLines); imported = parsed.Prompts; inputText = string.Join("\n", imported); ChangedInput(); Status = $"已导入 {imported.Count:N0} 条原始模板；不截断、不丢弃。";
    }
    internal async Task ShutdownAsync()
    {
        if (!Editable) throw new FormatException("仍有活动、待确认身份或操作正在完成；请先等待停止排空和归账，再关闭本机服务。");
        if (getApi() is not AcceptanceApi api || capabilities?.RuntimeOwned != true) throw new FormatException("当前没有已验证的所属本机服务连接，未发送关闭请求。");
        Working(true);
        try
        {
            var acknowledgement = await api.ShutdownMockRuntimeAsync();
            if (!acknowledgement.TryGetProperty("state", out var state) || state.GetString() != "stopping") throw new FormatException("本机服务关闭响应缺少 stopping 确认；保留原服务身份，请核对运行记录。");
            runtimeShutdown();
            RuntimeStatus = "所属服务已接受空闲关闭，已断开本机观察连接。请等待运行记录移除后升级；再次演示会重新验证并启动。";
        }
        finally { Working(false); }
    }
    public async Task HistoryAsync() { var items = await getApi()!.MockComparisonsAsync(); Comparisons.Clear(); foreach (var item in items.Items) Comparisons.Add(item); OnPropertyChanged(nameof(SelectedComparison)); OpenComparisonCommand.Refresh(); }
    private async Task OpenSelectedAsync() { if (SelectedComparison is null) return; session.MockComparisonId = SelectedComparison.Id; store.Save(session); ApplyComparison(await getApi()!.MockComparisonAsync(SelectedComparison.Id)); Watch(); }
    private void HandleError(Exception ex) { Status = ex is FormatException or ApiException ? ex.Message : "操作未完成，请检查本机组件状态与服务连接后重试。"; error(ex); }
    public void Dispose() { watching?.Cancel(); watching?.Dispose(); }
}
