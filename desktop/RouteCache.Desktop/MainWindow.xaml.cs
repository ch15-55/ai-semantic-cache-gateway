using System.ComponentModel;
using System.Windows;
using System.Windows.Controls;
using Microsoft.Win32;
using RouteCache.Desktop.Models;
using RouteCache.Desktop.ViewModels;

namespace RouteCache.Desktop;

public partial class MainWindow : Window
{
    private readonly MainViewModel viewModel;
    private bool approvedClose;
    private bool closingDecision;
    public MainWindow() : this(new MainViewModel()) { }
    internal MainWindow(MainViewModel model)
    {
        InitializeComponent();
        viewModel = model;
        DataContext = viewModel;
        Rect workArea = SystemParameters.WorkArea;
        MinWidth = Math.Min(MinWidth, workArea.Width);
        MinHeight = Math.Min(MinHeight, workArea.Height);
        Width = Math.Min(Width, workArea.Width);
        Height = Math.Min(Height, workArea.Height);
        ManagementToken.Password = viewModel.Token;
        string[] arguments = Environment.GetCommandLineArgs();
        int server = Array.IndexOf(arguments, "--server");
        if (server >= 0 && server + 1 < arguments.Length) viewModel.ServerUrl = arguments[server + 1];
        Closed += (_, _) => viewModel.Dispose();
        Loaded += async (_, _) => await RunUiAsync(viewModel.RestoreLocalMockAsync);
    }
    internal void CloseForCiScenario()
    {
        if (Environment.GetEnvironmentVariable("GITHUB_ACTIONS") != "true" || Environment.GetEnvironmentVariable("ROUTECACHE_CI_UI_FIXTURE") != Services.UiScenarioRunner.FixtureId)
            throw new InvalidOperationException("CI 场景未授权。");
        approvedClose = true;
        Close();
    }
    private void ManagementToken_Changed(object sender, RoutedEventArgs e)
    {
        if (DataContext is MainViewModel vm) vm.Token = ((PasswordBox)sender).Password;
    }
    private async void Import_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new OpenFileDialog { Filter = "UTF-8 请求集 (*.txt;*.jsonl)|*.txt;*.jsonl", Multiselect = false, Title = "导入请求内容" };
        if (dialog.ShowDialog(this) == true) await RunUiAsync(() => viewModel.ImportAsync(dialog.FileName));
    }
    private async void ImportMockDemo_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new OpenFileDialog { Filter = "UTF-8 请求集 (*.txt;*.jsonl)|*.txt;*.jsonl", Multiselect = false, Title = "导入 Mock 演示输入模板" };
        if (dialog.ShowDialog(this) == true) await RunUiAsync(() => viewModel.MockDemo.ImportAsync(dialog.FileName));
    }
    private async void ImportStandard_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new OpenFileDialog { Filter = "标准批准包 UTF-8 JSON (*.json)|*.json", Multiselect = false, Title = "导入完整标准签名包（最大 8 MiB）" };
        if (dialog.ShowDialog(this) == true) await RunUiAsync(() => viewModel.Standard.ImportAsync(dialog.FileName));
    }
    private async void Export_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new SaveFileDialog { Filter = "JSON 报告 (*.json)|*.json", FileName = $"routecache-{viewModel.TaskId}.json", Title = "导出结果报告", AddExtension = true };
        if (dialog.ShowDialog(this) == true) await RunUiAsync(() => viewModel.ExportAsync(dialog.FileName));
    }
    private async void DownloadRequest_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new SaveFileDialog { Filter = "SSE 文本记录 (*.sse.txt)|*.sse.txt", FileName = "routecache-request.sse.txt", Title = "保存实际采集的完整 SSE 展示记录", AddExtension = true };
        if (dialog.ShowDialog(this) == true) await RunUiAsync(() => viewModel.DownloadRequestAsync(dialog.FileName));
    }
    private async void Discover_Click(object sender, RoutedEventArgs e)
    {
        string secret = ModelApiKey.Password;
        ModelApiKey.Clear();
        await RunUiAsync(() => viewModel.DiscoverAsync(secret));
    }
    private async void Register_Click(object sender, RoutedEventArgs e)
    {
        string secret = ModelApiKey.Password;
        ModelApiKey.Clear();
        await RunUiAsync(() => viewModel.RegisterAsync(secret));
    }
    private void Discovered_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (((ComboBox)sender).SelectedItem is ModelInfo model) viewModel.ManualModelId = model.Id;
    }
    private async Task RunUiAsync(Func<Task> operation)
    {
        try { await operation(); }
        catch (Exception ex) { viewModel.HandleError(ex); }
    }
    private async void Window_Closing(object? sender, CancelEventArgs e)
    {
        if (approvedClose || (!viewModel.HasAnyActiveTask && !viewModel.HasUnconfirmedCreation)) return;
        e.Cancel = true;
        if (closingDecision) return;
        closingDecision = true;
        try
        {
            var dialog = new CloseTaskDialog(viewModel.HasAnyActiveTask) { Owner = this };
            dialog.ShowDialog();
            if (dialog.Decision == CloseDecision.Background)
            {
                approvedClose = true; Close();
            }
            else if (dialog.Decision == CloseDecision.Stop)
            {
                if (await viewModel.StopAndWaitAsync()) { approvedClose = true; Close(); }
            }
        }
        finally { closingDecision = false; }
    }
}

internal enum CloseDecision { Cancel, Background, Stop }
internal sealed class CloseTaskDialog : Window
{
    public CloseDecision Decision { get; private set; }
    public CloseTaskDialog(bool canStop)
    {
        Title = "关闭验收工作台"; Width = 540; SizeToContent = SizeToContent.Height; ResizeMode = ResizeMode.NoResize;
        WindowStartupLocation = WindowStartupLocation.CenterOwner; ShowInTaskbar = false;
        var panel = new StackPanel { Margin = new Thickness(24) };
        panel.Children.Add(new TextBlock { Text = canStop ? "服务器上仍有活动任务" : "创建结果尚未确认", FontSize = 22, FontWeight = FontWeights.SemiBold });
        panel.Children.Add(new TextBlock { Text = "选择后台继续时，服务器继续运行；下次连接恢复原任务。选择停止时，先停止发送并等待排空，不能无提示终止测试。", Margin = new Thickness(0, 14, 0, 22), TextWrapping = TextWrapping.Wrap });
        var background = new Button { Content = "后台继续，关闭窗口", Margin = new Thickness(0, 0, 0, 10), HorizontalContentAlignment = HorizontalAlignment.Center };
        var stop = new Button { Content = "停止发送并排空后关闭", Margin = new Thickness(0, 0, 0, 10), IsEnabled = canStop };
        var cancel = new Button { Content = "取消关闭", IsCancel = true, IsDefault = true, Margin = new Thickness(0) };
        background.Click += (_, _) => { Decision = CloseDecision.Background; Close(); };
        stop.Click += (_, _) => { Decision = CloseDecision.Stop; Close(); };
        cancel.Click += (_, _) => { Decision = CloseDecision.Cancel; Close(); };
        panel.Children.Add(background); panel.Children.Add(stop); panel.Children.Add(cancel); Content = panel;
    }
}
