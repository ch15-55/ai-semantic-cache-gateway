using System.Security.Cryptography;
using System.Text.Json;
using System.Windows;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Media;
using System.Windows.Media.Imaging;
using System.Windows.Threading;
using RouteCache.Desktop.ViewModels;
namespace RouteCache.Desktop.Services;

/// <summary>Explicit CI-only installed-bundle native UI acceptance; normal app startup never enters it.</summary>
public static class MockDemoScenarioRunner
{
    public static async Task<int> RunAsync(string output)
    {
        if (Environment.GetEnvironmentVariable("GITHUB_ACTIONS") != "true" || Environment.GetEnvironmentVariable("ROUTECACHE_CI_UI_FIXTURE") != UiScenarioRunner.FixtureId) return 2;
        if (!Path.IsPathFullyQualified(output)) return 2;
        Directory.CreateDirectory(output);
        string privateDir = Path.Combine(output, "private"), evidence = Path.Combine(output, "evidence"); Directory.CreateDirectory(evidence);
        var checks = new Dictionary<string, bool>(); var screenshots = new List<object>(); var errors = new List<string>();
        MainWindow? window = null; MainViewModel? vm = null;
        try
        {
            vm = new MainViewModel(new SessionStore(Path.Combine(privateDir, "session.dpapi")), new ManagementConnection(), new LocalMockRuntime(AppContext.BaseDirectory, Path.Combine(privateDir, "runtime")));
            window = new MainWindow(vm); Application.Current.MainWindow = window; window.Show(); await SettleAsync(window);
            checks["visible_entry"] = vm.Page == "mock-demo" && Find(window, "MockDemoNavigation") is { IsVisible: true } && Find(window, "MockDemoTitle") is { IsVisible: true };
            if (!checks["visible_entry"]) throw new FormatException("原生一级 Mock 入口不可见。");
            await CaptureAsync("01-mock-home", window, vm, evidence, screenshots);
            vm.MockDemo.Concurrency = "201";
            try { vm.MockDemo.BuildRequest(); throw new InvalidOperationException("201 未被拒绝。"); } catch (FormatException) { checks["limits"] = true; }
            vm.MockDemo.Concurrency = "2";
            try { await new LocalMockRuntime(Path.Combine(privateDir, "missing-bundle"), Path.Combine(privateDir, "missing-runtime")).EnsureAsync(); throw new InvalidOperationException("组件缺失未被拒绝。"); }
            catch (FormatException ex) { checks["specific_startup_failure"] = ex.Message.Contains("runtime-manifest.json") && ex.Message.Contains("安装"); }
            await vm.MockDemo.PreviewAsync(); checks["runtime_ready"] = vm.Connected;
            foreach (var scenario in vm.MockDemo.Scenarios)
            {
                vm.MockDemo.SelectedScenario = scenario;
                await vm.MockDemo.PreviewAsync();
                if (vm.MockDemo.PlanEntries.Count != 64) throw new FormatException($"{scenario.Label} 默认完整计划未被服务端接受。");
            }
            checks["default_scenario_plans"] = true;
            vm.MockDemo.SelectedScenario = vm.MockDemo.Scenarios[1]; await vm.MockDemo.PreviewAsync();
            checks["preview"] = vm.MockDemo.PlanEntries.Count > 0 && vm.MockDemo.PlanEntries.Any(e => e.Kind.Equals("NEW", StringComparison.OrdinalIgnoreCase)) && vm.MockDemo.PlanEntries.Any(e => e.Prompt.Contains("[RouteCache demo sample "));
            if (!checks["preview"]) throw new FormatException("计划未包含实际 NEW 编号。");
            await CaptureAsync("02-mock-preview", window, vm, evidence, screenshots);
            await vm.MockDemo.StartAsync();
            await WaitAsync(() => vm.HasSnapshot && vm.Points.Count > 0 && vm.Requests.Count > 0, 30);
            checks["native_observations"] = vm.Points.Count > 0 && vm.Requests.Count > 0;
            await Task.Delay(1200); await CaptureAsync("03-mock-live", window, vm, evidence, screenshots);
            checks["stop_drained"] = await vm.StopAndWaitAsync();
            if (!checks["stop_drained"]) throw new FormatException("本任务未完成停止排空。");
            await WaitAsync(() => vm.CanExport, 20);
            string report = Path.Combine(evidence, "mock-demo-ui-report.json"); await vm.ExportAsync(report); checks["export"] = File.Exists(report);
            if (vm.HistoryCommand.CanExecute(null)) vm.HistoryCommand.Execute(null);
            await WaitAsync(() => vm.History.Any(t => t.Id == vm.TaskId), 15); checks["history"] = true;
            vm.Page = "mock-demo"; await CaptureAsync("04-mock-sealed", window, vm, evidence, screenshots);
            if (vm.MockDemo.ShutdownCommand.CanExecute(null)) vm.MockDemo.ShutdownCommand.Execute(null);
            await WaitAsync(() => !File.Exists(Path.Combine(privateDir, "runtime", "runtime.json")), 15); checks["runtime_shutdown"] = true;
        }
        catch (Exception ex) { errors.Add(ex is FormatException or TimeoutException ? ex.Message : ex.GetType().Name + ": " + ex.Message); }
        finally
        {
            bool success = errors.Count == 0 && checks.Count >= 10 && checks.Values.All(v => v);
            await File.WriteAllTextAsync(Path.Combine(output, "mock-demo-scenario-receipt.json"), JsonSerializer.Serialize(new { schema = "routecache-mock-demo-native-ui-v1", version = "0.3.0", success, process_id = Environment.ProcessId, checks, screenshots, errors, comparison_four_scenarios = "not_run_by_ui_scenario", formal_acceptance = false, screenshot_kind = "native-wpf-app-render" }, new JsonSerializerOptions { WriteIndented = true }));
            window?.CloseForCiScenario(); vm?.Dispose();
        }
        return errors.Count == 0 && checks.Count >= 10 && checks.Values.All(v => v) ? 0 : 1;
    }
    private static async Task WaitAsync(Func<bool> condition, int seconds) { var deadline = DateTimeOffset.UtcNow.AddSeconds(seconds); while (!condition()) { if (DateTimeOffset.UtcNow >= deadline) throw new TimeoutException("等待原生场景真实状态超时。"); await Task.Delay(200); } }
    private static async Task SettleAsync(Window window) { window.UpdateLayout(); await window.Dispatcher.InvokeAsync(() => { }, DispatcherPriority.ApplicationIdle); await Task.Delay(150); window.UpdateLayout(); }
    private static FrameworkElement? Find(DependencyObject element, string id) { if (element is FrameworkElement view && AutomationProperties.GetAutomationId(view) == id) return view; for (int i = 0; i < VisualTreeHelper.GetChildrenCount(element); i++) { var found = Find(VisualTreeHelper.GetChild(element, i), id); if (found is not null) return found; } return null; }
    private static async Task CaptureAsync(string name, MainWindow window, MainViewModel vm, string directory, List<object> captures)
    {
        await SettleAsync(window); var root = (FrameworkElement)window.Content; var dpi = VisualTreeHelper.GetDpi(root);
        int width = (int)Math.Ceiling(root.ActualWidth), height = (int)Math.Ceiling(root.ActualHeight);
        var bitmap = new RenderTargetBitmap(width, height, 96, 96, PixelFormats.Pbgra32); bitmap.Render(root);
        var encoder = new PngBitmapEncoder(); encoder.Frames.Add(BitmapFrame.Create(bitmap)); string file = name + ".png";
        using (var stream = File.Create(Path.Combine(directory, file))) encoder.Save(stream);
        captures.Add(new { file = "evidence/" + file, sha256 = Convert.ToHexStringLower(SHA256.HashData(await File.ReadAllBytesAsync(Path.Combine(directory, file)))), page = vm.Page, task_state = vm.TaskState, viewport_width_dip = root.ActualWidth, viewport_height_dip = root.ActualHeight, pixel_width = width, pixel_height = height, actual_window_dpi_x = dpi.PixelsPerInchX, actual_window_dpi_y = dpi.PixelsPerInchY, render_dpi = 96 });
    }
}
