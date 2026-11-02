using System.Windows;

namespace RouteCache.Desktop;

public partial class App : Application
{
    protected override async void OnStartup(StartupEventArgs e)
    {
        int check = Array.IndexOf(e.Args, "--self-check");
        if (check >= 0)
        {
            ShutdownMode = ShutdownMode.OnExplicitShutdown;
            string? output = check + 1 < e.Args.Length ? e.Args[check + 1] : null;
            DispatcherUnhandledException += (_, args) =>
            {
                Services.CheckDiagnostics.TryWriteFatal(output, args.Exception, "self_check_dispatcher");
                args.Handled = true;
                Shutdown(1);
            };
            AppDomain.CurrentDomain.UnhandledException += (_, args) =>
            {
                if (args.ExceptionObject is Exception error) Services.CheckDiagnostics.TryWriteFatal(output, error, "self_check_unhandled");
            };
            int result = 2;
            try
            {
                if (output is null) throw new ArgumentException("Self-check output path required.");
                result = await Services.SelfChecks.RunAsync(output);
            }
            catch (Exception ex) { Services.CheckDiagnostics.TryWriteFatal(output, ex, "self_check_startup"); result = 1; }
            Shutdown(result);
            return;
        }
        int mockScenario = Array.IndexOf(e.Args, "--ci-mock-demo-scenario");
        if (mockScenario >= 0)
        {
            ShutdownMode = ShutdownMode.OnExplicitShutdown;
            int result = mockScenario + 1 < e.Args.Length ? await Services.MockDemoScenarioRunner.RunAsync(e.Args[mockScenario + 1]) : 2;
            Shutdown(result); return;
        }
        int scenario = Array.IndexOf(e.Args, "--ci-ui-scenario");
        if (scenario >= 0)
        {
            ShutdownMode = ShutdownMode.OnExplicitShutdown;
            int result = scenario + 1 < e.Args.Length ? await Services.UiScenarioRunner.RunAsync(e.Args[scenario + 1]) : 2;
            Shutdown(result);
            return;
        }
        base.OnStartup(e);
        DispatcherUnhandledException += (_, args) =>
        {
            MessageBox.Show("操作未完成。请检查服务器连接后重试；运行任务仍由服务器管理。", "RouteCache", MessageBoxButton.OK, MessageBoxImage.Error);
            args.Handled = true;
        };
        var window = new MainWindow();
        MainWindow = window;
        window.Show();
    }
}
