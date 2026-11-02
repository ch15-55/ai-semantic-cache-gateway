using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Windows;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Media;
using System.Windows.Media.Imaging;
using System.Windows.Threading;
using RouteCache.Desktop.Models;
using RouteCache.Desktop.ViewModels;

namespace RouteCache.Desktop.Services;

/// <summary>Opt-in hosted-CI fixture, real native visuals and real dedicated gateway/loadgen observations.</summary>
public static class UiScenarioRunner
{
    public const string FixtureId = "routecache-ci-ui-dedicated-v1";
    public sealed class Configuration
    {
        public string FixtureId { get; set; } = "";
        public string ServerUrl { get; set; } = "";
        public string TokenFile { get; set; } = "";
        public string OutputDir { get; set; } = "";
        public string? SessionFile { get; set; }
        public int Width { get; set; } = 1366;
        public int Height { get; set; } = 768;
        public int RenderDpi { get; set; } = 96;
        public string Phase { get; set; } = "before";
        public string Mode { get; set; } = "full";
        public string? ExpectedTaskId { get; set; }
        public int? PreviousProcessId { get; set; }
    }

    private sealed record Capture(string Name, string File, string Sha256, string Page, string TaskState,
        double ViewportWidthDip, double ViewportHeightDip, int PixelWidth, int PixelHeight,
        double ActualWindowDpiX, double ActualWindowDpiY, int RequestedRenderDpi, DateTimeOffset At,
        int OuterWidthPx, int OuterHeightPx, int ClientWidthPx, int ClientHeightPx, double OuterWidthDip, double OuterHeightDip, bool WindowGeometryVerified);

    public static async Task<int> RunAsync(string configurationPath)
    {
        // These checks precede all fixture reads, token reads, windows, requests and captures.
        if (Environment.GetEnvironmentVariable("GITHUB_ACTIONS") != "true" || Environment.GetEnvironmentVariable("ROUTECACHE_CI_UI_FIXTURE") != FixtureId) return 2;
        Configuration? config = null;
        MainWindow? window = null;
        MainViewModel? vm = null;
        CiWindowGeometry? geometry = null;
        CiWindowGeometry.Measurement? measured = null;
        var captures = new List<Capture>();
        var failures = new List<string>();
        var diagnostics = new List<object>();
        var runtimeChecks = new List<object>();
        void VerifyRuntime(string name, bool passed, string evidence)
        {
            runtimeChecks.Add(new { name, status = passed ? "passed" : "failed", evidence });
            if (!passed) failures.Add("runtime_check_failed:" + name);
        }
        string? taskId = null;
        ReportValidity? actualReport = null;
        bool reportValid = false, stepsComplete = false, stopCompleted = false, restartedHistory = false;
        DateTimeOffset started = DateTimeOffset.UtcNow;
        try
        {
            RequireAbsolute(configurationPath);
            if (new FileInfo(configurationPath).Length > 65536) throw new FormatException("CI 场景配置超过上限。");
            config = JsonSerializer.Deserialize<Configuration>(await File.ReadAllBytesAsync(configurationPath), ApiJson.Options) ?? throw new FormatException("场景配置为空。");
            Validate(config);
            Directory.CreateDirectory(config.OutputDir);
            if (new FileInfo(config.TokenFile).Length > 4096) throw new FormatException("CI 令牌文件超过上限。");
            string token = (await File.ReadAllTextAsync(config.TokenFile, new UTF8Encoding(false, true))).Trim();
            using var checkApi = new AcceptanceApi(config.ServerUrl, token);
            HealthInfo health = await checkApi.HealthAsync();
            if (!health.MockAvailable || !health.ServerMode.StartsWith("dedicated", StringComparison.Ordinal)) throw new FormatException("仅允许当前 CI fixture 的独立 Mock 管理服务。");
            string sessionFile = config.SessionFile ?? Path.Combine(Path.GetDirectoryName(config.TokenFile)!, "desktop-ui-session.dpapi");
            RequireAbsolute(sessionFile);
            vm = new MainViewModel(new SessionStore(sessionFile), new ManagementConnection());
            window = new MainWindow(vm) { Width = config.Width, Height = config.Height };
            geometry = new CiWindowGeometry(window, config.Width, config.Height);
            window.Show();
            await SettleAsync(window);
            measured = await geometry.EnsureAsync();
            if (!measured.Verified) throw new InvalidOperationException("CI native window did not reach requested outer dimensions.");
            vm.ServerUrl = config.ServerUrl; vm.Token = token;
            token = ""; // No token in arguments, receipts, screenshots, logs or persisted ordinary config.
            await vm.ConnectAsync();
            vm.Page = "connect";
            await CaptureAsync("01-connection", window, vm, config, captures);

            if (config.Mode == "restart_history")
            {
                if (string.IsNullOrEmpty(config.ExpectedTaskId) || config.PreviousProcessId is null || config.PreviousProcessId == Environment.ProcessId)
                    throw new FormatException("重启验证需要上一进程 ID 和任务 ID。");
                taskId = config.ExpectedTaskId;
                vm.HistoryCommand.Execute(null);
                await WaitAsync(() => vm.Page == "history" && vm.History.Any(t => t.Id == taskId), 30, "重启后历史未恢复。");
                await CaptureAsync("08-history-after-process-restart", window, vm, config, captures);
                actualReport = JsonSerializer.Deserialize<ReportValidity>(await checkApi.ReportAsync(taskId), ApiJson.Options) ?? new ReportValidity();
                reportValid = ClientTaskPolicy.IsUiScenarioReportValid(actualReport);
                if (!reportValid) failures.Add("actual_report_accounting_not_valid: recovered report has incomplete accounting or audit errors");
                restartedHistory = true; stopCompleted = !vm.HasActiveTask; stepsComplete = true;
            }
            else
            {
                vm.Page = "models";
                await WaitAsync(() => !vm.Busy && vm.LocalModels.LastRefreshSucceeded, 35, "服务器本地模型整页刷新失败或没有完整返回。");
                VerifyRuntime("local_model_readonly_page_has_no_generic_operation_failure", vm.Notice != "操作未完成，请重试或查看服务器状态。", "The entire hardware/model-list refresh completed, including empty or null optional resource collections; no generic operation failure was displayed.");
                await CaptureAsync("01b-local-models-readonly", window, vm, config, captures);
                vm.Page = "standard";
                await WaitAsync(() => !vm.Busy && vm.Standard.CapabilitySummary != "等待服务器能力查询。", 35, "标准能力只读查询没有返回。");
                VerifyRuntime("standard_execution_remains_disabled_without_independent_admission", !vm.Standard.ExecuteCommand.CanExecute(null), "The dedicated Mock fixture has no independent standard deployment admission; the native execute command stays disabled.");
                await CaptureAsync("01c-standard-admission-readonly", window, vm, config, captures);
                vm.SelectedMode = vm.Modes.Single(m => m.Value == "mock");
                vm.SelectedModel = vm.ModelChoices.FirstOrDefault() ?? throw new FormatException("未注册专属 Mock 模型。");
                vm.Concurrency = "2"; vm.Duration = "60";
                vm.SelectedMockPreset = vm.MockPresets[0];
                vm.Mock.PrefillMs = "500"; vm.Mock.DecodeMs = "15"; vm.Mock.TokensMin = "20"; vm.Mock.TokensMax = "40";
                vm.Mock.Seed = "20261102";
                vm.SystemPrompt = "CI fixture explicit shared prefix. This is an actual configured request prefix.";
                int records = (int)Math.Min(80, health.MaxRequests is > 0 ? health.MaxRequests.Value : 80);
                if (records < 2) throw new FormatException("CI 请求预算不足以验证真实链路。");
                int unique = (records + 1) / 2;
                string identity = Guid.NewGuid().ToString("N");
                string[] prompts = Enumerable.Range(0, records).Select(i => $"RouteCache native CI {identity}: request {i % unique}. Return the fixture response through the gateway.").ToArray();
                string inputs = Path.Combine(config.OutputDir, "scenario-inputs.jsonl");
                await File.WriteAllLinesAsync(inputs, prompts.Select(p => JsonSerializer.Serialize(new { prompt = p })), new UTF8Encoding(false));
                await vm.ImportAsync(inputs);
                vm.Page = "configure";
                await CaptureAsync("02-input-configuration", window, vm, config, captures);
                var advanced = Descendants<Expander>(window).FirstOrDefault(e => e.IsVisible && e.Header?.ToString()?.Contains("高级参数") == true);
                if (advanced is null) throw new FormatException("未找到原生 Mock 高级设置。");
                advanced.IsExpanded = true;
                advanced.BringIntoView();
                await CaptureAsync("03-mock-settings", window, vm, config, captures);

                if (!vm.StartCommand.CanExecute(null)) throw new FormatException("开始控件未就绪。");
                string previousTaskId = vm.TaskId;
                vm.StartCommand.Execute(null);
                vm.StartCommand.Execute(null); // A second real UI command must remain idempotent/disabled while busy.
                await WaitAsync(() => vm.HasTask && vm.TaskId != previousTaskId && !vm.Busy && !vm.PendingCreate, 40, "实际任务创建未完成。");
                taskId = vm.TaskId;
                if (!vm.ModeBadge.Contains("Mock")) throw new FormatException("实际来源未标识 Mock。");
                var accepted = await checkApi.ConfigurationAsync(taskId);
                if (accepted.Mode != "mock" || accepted.Concurrency != 2 || accepted.DurationSeconds != 60 || !accepted.Inputs.SequenceEqual(prompts) || accepted.SystemPrompt != vm.SystemPrompt)
                    throw new FormatException("服务端接受配置与真实 UI 输入不一致。");
                string lockedServer = vm.ServerUrl, lockedToken = vm.Token, lockedInput = vm.InputText, lockedSystem = vm.SystemPrompt, lockedSeed = vm.Mock.Seed;
                string lockedPrefill = vm.Mock.PrefillMs, lockedDecode = vm.Mock.DecodeMs, lockedPreview = vm.InputPreview;
                bool taskWasActive = vm.HasActiveTask;
                vm.ServerUrl = "http://127.0.0.1:1/"; vm.Token = "ci-must-not-replace-token";
                vm.InputText = "ci-must-not-replace-input"; vm.SystemPrompt = "ci-must-not-replace-system";
                vm.Concurrency = "200"; vm.Duration = "3600"; vm.Mock.Seed = "7";
                vm.Mock.PrefillMs = "9999"; vm.Mock.DecodeMs = "999"; vm.SelectedMockPreset = vm.MockPresets[2];
                vm.ClearImportCommand.Execute(null); vm.ValidateInput();
                var afterLockedEdits = await checkApi.ConfigurationAsync(taskId);
                VerifyRuntime("active_task_blocks_connection_input_and_mock_edits", taskWasActive && vm.HasActiveTask &&
                    vm.ServerUrl == lockedServer && vm.Token == lockedToken && vm.InputText == lockedInput && vm.SystemPrompt == lockedSystem &&
                    vm.Concurrency == "2" && vm.Duration == "60" && vm.Mock.Seed == lockedSeed && vm.Mock.PrefillMs == lockedPrefill && vm.Mock.DecodeMs == lockedDecode &&
                    vm.InputPreview == lockedPreview && vm.IsImported && !vm.ConnectionSettingsEnabled && !vm.EditorEnabled &&
                    JsonSerializer.Serialize(accepted, ApiJson.Options) == JsonSerializer.Serialize(afterLockedEdits, ApiJson.Options),
                    "Assignments were attempted in the real active ViewModel; authenticated GET configuration before/after is identical. No replacement token is recorded.");
                vm.Page = "dashboard";
                await WaitAsync(() => vm.HasSnapshot && vm.Points.Count > 0 && vm.TtftP99 != "—", 35, "未收到真实请求指标。");
                ScrollTop(window);
                await CaptureAsync("04-live-dashboard", window, vm, config, captures);
                if (window.FindName("TtftChart") is FrameworkElement chart) chart.BringIntoView();
                await CaptureAsync("04b-native-trends", window, vm, config, captures);

                vm.Page = "requests";
                await WaitAsync(() => vm.Requests.Count > 0, 30, "未收到实际请求列表。");
                vm.SelectedRequest = vm.Requests.Where(r => r.TraceIndex <= 8).OrderBy(r => r.TraceIndex).FirstOrDefault() ?? vm.Requests.OrderBy(r => r.TraceIndex).First();
                await WaitAsync(() => !string.IsNullOrEmpty(vm.ResponseText), 35, "前八身份暂无已采集实际正文。");
                ScrollTop(window);
                await CaptureAsync("05-request-chain", window, vm, config, captures);
                FindId(window, "ReceivedContent")?.BringIntoView();
                await CaptureAsync("05b-actual-received-content", window, vm, config, captures);

                if (vm.HasActiveTask) await vm.StopAsync();
                await WaitAsync(() => !vm.HasActiveTask && vm.CanExport, 90, "停止、排空或结果报告未关闭。");
                stopCompleted = true;
                vm.Page = "progress";
                string reportPath = Path.Combine(config.OutputDir, "actual-result-report.json");
                await vm.ExportAsync(reportPath);
                actualReport = JsonSerializer.Deserialize<ReportValidity>(await File.ReadAllBytesAsync(reportPath), ApiJson.Options) ?? new ReportValidity();
                reportValid = ClientTaskPolicy.IsUiScenarioReportValid(actualReport);
                if (!reportValid) failures.Add("actual_report_accounting_not_valid: see accounting, control and audit fields in actual-result-report.json");
                await CaptureAsync("06-stop-and-accounting", window, vm, config, captures);
                try
                {
                    string responsePath = Path.Combine(config.OutputDir, "actual-selected-response.sse.txt");
                    await vm.DownloadRequestAsync(responsePath);
                    if (!File.Exists(responsePath) || new FileInfo(responsePath).Length == 0) throw new FormatException("已采集 SSE 下载为空。");
                }
                catch (Exception ex) { failures.Add("response_download_failed:" + ex.GetType().Name); diagnostics.Add(CheckDiagnostics.Describe(ex, "response_download")); }
                vm.HistoryCommand.Execute(null);
                await WaitAsync(() => vm.Page == "history" && vm.History.Any(t => t.Id == taskId), 30, "结果未出现在服务器历史。");
                await CaptureAsync("07-history", window, vm, config, captures);
                vm.SelectedMode = vm.Modes.Single(m => m.Value == "real");
                VerifyRuntime("mock_to_real_draft_clears_old_observations", !vm.HasTask && vm.Points.Count == 0 && vm.Requests.Count == 0 && vm.TtftP99 == "—" &&
                    vm.InputText == "" && vm.SystemPrompt == "" && !vm.IsImported && vm.Mock.PrefillMs == "120" && vm.Mock.DecodeMs == "8",
                    "Only a draft mode changed after the closed task; real-model requests were never started.");
                vm.Page = "dashboard";
                vm.Notice = vm.ModelChoices.Any() ? "真实模式草稿为空，未创建或发送真实请求。" : "真实模型未接入；当前仅验证空状态，未创建或发送真实请求。";
                ScrollTop(window);
                await CaptureAsync("09-empty-real-draft", window, vm, config, captures);
                vm.SelectedMode = vm.Modes.Single(m => m.Value == "mock");
                VerifyRuntime("real_to_mock_draft_starts_empty_with_default_mock", !vm.HasTask && vm.Points.Count == 0 && vm.Requests.Count == 0 && vm.TtftP99 == "—" &&
                    vm.InputText == "" && !vm.IsImported && vm.Mock.PrefillMs == "120" && vm.Mock.DecodeMs == "8" && vm.Mock.Seed == "20261102",
                    "The second draft switch also cleared old observations and restored effective defaults without a new create.");
                var beforeStandard = await checkApi.HistoryAsync();
                vm.SelectedKind = vm.Kinds.Single(k => k.Value == "standard");
                vm.InputText = "CI fixture standard admission must reject this custom input.";
                vm.StartCommand.Execute(null);
                await WaitAsync(() => !vm.Busy, 30, "标准拒绝检查没有返回。");
                var afterStandard = await checkApi.HistoryAsync();
                VerifyRuntime("standard_not_admitted_click_creates_no_task", !vm.HasTask && !vm.PendingCreate &&
                    vm.Notice.Contains("标准对照只能使用独立批准包") &&
                    beforeStandard.Items.Select(t => t.Id).SequenceEqual(afterStandard.Items.Select(t => t.Id)),
                    "The real Start command rejected standard kind before pending identity or create; authenticated task history is unchanged.");
                vm.SelectedKind = vm.Kinds.Single(k => k.Value == "custom"); vm.InputText = "";
                stepsComplete = true;
            }
        }
        catch (Exception ex)
        {
            failures.Add("scenario_failed:" + ex.GetType().Name);
            diagnostics.Add(CheckDiagnostics.Describe(ex, "after_" + (captures.LastOrDefault()?.Name ?? "bootstrap")));
            if (vm is not null && vm.HasActiveTask)
            {
                try { stopCompleted = await vm.StopAndWaitAsync(); }
                catch (Exception cleanup) { failures.Add("owned_task_stop_failed:" + cleanup.GetType().Name); diagnostics.Add(CheckDiagnostics.Describe(cleanup, "owned_task_stop")); }
            }
        }
        finally
        {
            if (config is not null && Path.IsPathFullyQualified(config.OutputDir) && Directory.Exists(config.OutputDir))
            {
                var receipt = new
                {
                    version = "0.3.0", fixture_id = FixtureId, phase = config.Phase, mode = config.Mode,
                    success = stepsComplete && reportValid && failures.Count == 0, steps_completed = stepsComplete,
                    run_report_valid = reportValid, stop_completed = stopCompleted, restarted_history_verified = restartedHistory,
                    run_report_basis = "sealed accounting without audit errors; a complete active stop can validate the UI flow while performance_valid remains false",
                    report_accounting_sealed = actualReport?.AccountingSealed, report_performance_valid = actualReport?.PerformanceValid,
                    report_diagnostic = actualReport?.DiagnosticReport, report_control_outcome = actualReport?.Control?.Outcome,
                    report_audit_errors = actualReport?.AuditErrors,
                    task_id = taskId, process_id = Environment.ProcessId, previous_process_id = config.PreviousProcessId,
                    source_commit = Environment.GetEnvironmentVariable("GITHUB_SHA"), started_at = started, finished_at = DateTimeOffset.UtcNow,
                    requested_width = config.Width, requested_height = config.Height, requested_render_dpi = config.RenderDpi,
                    capture_kind = "native-wpf-app-render", screen_capture_verified = false,
                    actual_window_dpi = captures.LastOrDefault()?.ActualWindowDpiX,
                    high_dpi_system_verified = config.RenderDpi > 96 && captures.Any(c => Math.Abs(c.ActualWindowDpiX - config.RenderDpi) < .1),
                    keyboard_navigation_verified = false, closing_dialog_verified = false,
                    geometry_verified = measured?.Verified == true && captures.All(c => c.WindowGeometryVerified),
                    measured_window = measured,
                    data_source = "dedicated CI Mock -> actual gateway -> existing Go loadgen -> manager aggregate",
                    metric_data_fabricated = false, last_completed_stage = captures.LastOrDefault()?.Name,
                    final_task_state = vm?.TaskState, screenshots = captures, runtime_checks = runtimeChecks, failures, diagnostics
                };
                await File.WriteAllTextAsync(Path.Combine(config.OutputDir, "scenario-receipt.json"), JsonSerializer.Serialize(receipt, new JsonSerializerOptions { WriteIndented = true, PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower }));
            }
            geometry?.Dispose();
            window?.CloseForCiScenario();
        }
        return stepsComplete && reportValid && failures.Count == 0 ? 0 : 1;
    }

    private static void Validate(Configuration config)
    {
        if (config.FixtureId != FixtureId) throw new FormatException("未指定认可的 CI fixture。");
        if (!Uri.TryCreate(config.ServerUrl, UriKind.Absolute, out var uri) || !uri.IsLoopback || uri.Scheme is not ("http" or "https")) throw new FormatException("CI 场景只可连接专属 loopback 服务。");
        RequireAbsolute(config.TokenFile); RequireAbsolute(config.OutputDir);
        if (config.Width is < 1000 or > 2560 || config.Height is < 640 or > 1600 || config.RenderDpi is not (96 or 144 or 192)) throw new FormatException("CI 场景尺寸或导出 DPI 无效。");
        if (config.Mode is not ("full" or "restart_history") || config.Phase is not ("before" or "after")) throw new FormatException("CI 场景模式无效。");
    }
    private static void RequireAbsolute(string path) { if (!Path.IsPathFullyQualified(path)) throw new FormatException("CI 场景路径必须是绝对路径。"); }
    private static async Task WaitAsync(Func<bool> condition, int seconds, string failure)
    {
        DateTimeOffset end = DateTimeOffset.UtcNow.AddSeconds(seconds);
        while (!condition())
        {
            if (DateTimeOffset.UtcNow >= end) throw new TimeoutException(failure);
            await Task.Delay(200);
        }
    }
    private static async Task SettleAsync(Window window)
    {
        window.UpdateLayout();
        await window.Dispatcher.InvokeAsync(() => { }, DispatcherPriority.ApplicationIdle);
        await Task.Delay(180);
        window.UpdateLayout();
    }
    private static async Task CaptureAsync(string name, MainWindow window, MainViewModel vm, Configuration config, List<Capture> captures)
    {
        await SettleAsync(window);
        if (window.Content is not FrameworkElement root || root.ActualWidth <= 0 || root.ActualHeight <= 0) throw new InvalidOperationException("原生窗口未完成布局。");
        var actualDpi = VisualTreeHelper.GetDpi(root);
        int width = (int)Math.Ceiling(root.ActualWidth * config.RenderDpi / 96d), height = (int)Math.Ceiling(root.ActualHeight * config.RenderDpi / 96d);
        var bitmap = new RenderTargetBitmap(width, height, config.RenderDpi, config.RenderDpi, PixelFormats.Pbgra32);
        var native = MeasureWindow(window, config);
        if (!native.Verified) throw new InvalidOperationException("Native window dimensions changed before capture.");
        var composed = new DrawingVisual();
        using (var drawing = composed.RenderOpen())
        {
            drawing.DrawRectangle(new SolidColorBrush(Color.FromRgb(242, 246, 248)), null, new Rect(0, 0, width * 96d / config.RenderDpi, height * 96d / config.RenderDpi));
            drawing.DrawRectangle(new VisualBrush(root) { Stretch = Stretch.None, AlignmentX = AlignmentX.Left, AlignmentY = AlignmentY.Top }, null, new Rect(0, 0, root.ActualWidth, root.ActualHeight));
        }
        bitmap.Render(composed);
        var encoder = new PngBitmapEncoder(); encoder.Frames.Add(BitmapFrame.Create(bitmap));
        string file = name + ".png", path = Path.Combine(config.OutputDir, file);
        await using (var stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None)) encoder.Save(stream);
        string hash = Convert.ToHexString(SHA256.HashData(await File.ReadAllBytesAsync(path))).ToLowerInvariant();
        captures.Add(new Capture(name, file, hash, vm.Page, vm.TaskState, root.ActualWidth, root.ActualHeight, width, height, actualDpi.PixelsPerInchX, actualDpi.PixelsPerInchY, config.RenderDpi, DateTimeOffset.UtcNow,
            native.OuterWidthPx, native.OuterHeightPx, native.ClientWidthPx, native.ClientHeightPx, native.OuterWidthDip, native.OuterHeightDip, native.Verified));
    }
    private static CiWindowGeometry.Measurement MeasureWindow(Window window, Configuration config)
    {
        using var check = new CiWindowGeometry(window, config.Width, config.Height);
        return check.Measure();
    }
    private static IEnumerable<T> Descendants<T>(DependencyObject root) where T : DependencyObject
    {
        if (root is T item) yield return item;
        for (int i = 0; i < VisualTreeHelper.GetChildrenCount(root); i++)
            foreach (var child in Descendants<T>(VisualTreeHelper.GetChild(root, i))) yield return child;
    }
    private static FrameworkElement? FindId(DependencyObject window, string id) => Descendants<FrameworkElement>(window).FirstOrDefault(e => e.IsVisible && AutomationProperties.GetAutomationId(e) == id);
    private static void ScrollTop(Window window)
    {
        foreach (var scroll in Descendants<ScrollViewer>(window).Where(s => s.IsVisible)) scroll.ScrollToTop();
    }
}
