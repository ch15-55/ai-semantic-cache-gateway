using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using RouteCache.Desktop.Models;

namespace RouteCache.Desktop.Services;

/// <summary>Starts only the installed M17 bootstrap. Never owns a load generator or kills a PID.</summary>
public sealed class LocalMockRuntime
{
    public sealed record Connection(string Url, string Token, string ResourceId);
    private readonly string bundle, state;
    public LocalMockRuntime() : this(AppContext.BaseDirectory, Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "RouteCache", "Desktop", "MockDemo")) { }
    internal LocalMockRuntime(string bundle, string state) { this.bundle = Path.GetFullPath(bundle); this.state = Path.GetFullPath(state); }
    internal int EnsureAttempts { get; private set; }
    public bool HasDescriptor => File.Exists(Path.Combine(state, "runtime.json"));
    public async Task<Connection> EnsureAsync(CancellationToken ct = default)
    {
        EnsureAttempts++;
        string manifestPath = Path.Combine(bundle, "local-demo", "runtime-manifest.json");
        if (!File.Exists(manifestPath)) throw new FormatException("本机演示组件缺失：local-demo/runtime-manifest.json。请修复或重新安装 RouteCache 0.3.0 完整安装包。");
        byte[] manifestBytes = await ReadBoundedAsync(manifestPath, 65536, ct);
        using var manifest = JsonDocument.Parse(manifestBytes);
        var root = manifest.RootElement;
        if (Text(root, "schema") != "routecache_local_demo_runtime_v1" || Text(root, "version") != "0.3.0") throw new FormatException("本机演示组件版本不匹配。请修复安装，不能混用旧版运行组件。");
        var paths = new Dictionary<string, string>();
        var hashes = new Dictionary<string, string>();
        foreach (var file in root.GetProperty("files").EnumerateArray())
        {
            string role = Text(file, "role"), path = Inside(bundle, Text(file, "path"));
            if (!File.Exists(path)) throw new FormatException($"本机演示组件缺失：{Path.GetFileName(path)}。请修复安装。");
            string hash = await HashAsync(path, ct);
            if (!string.Equals(hash, Text(file, "sha256"), StringComparison.OrdinalIgnoreCase) || (file.TryGetProperty("bytes", out var bytes) && new FileInfo(path).Length != bytes.GetInt64()))
                throw new FormatException($"本机演示组件校验失败：{Path.GetFileName(path)}。请修复安装；未启动服务。");
            paths.Add(role, path); hashes.Add(role, hash);
        }
        if (new[] { "manager", "gateway", "mock", "loadgen" }.Any(role => !paths.ContainsKey(role))) throw new FormatException("本机演示包不完整：需要 manager、gateway、mock、loadgen 四个已校验组件。请修复安装。");
        string descriptor = Path.Combine(state, "runtime.json");
        string manifestHash = Convert.ToHexStringLower(SHA256.HashData(manifestBytes));
        if (File.Exists(descriptor)) return await VerifyAsync(descriptor, paths, hashes, manifestHash, ct);
        Directory.CreateDirectory(state);
        var errors = new StringBuilder();
        using var process = new Process { StartInfo = new ProcessStartInfo(paths["manager"]) { UseShellExecute = false, CreateNoWindow = true, RedirectStandardError = true, WorkingDirectory = bundle } };
        process.StartInfo.ArgumentList.Add("-desktop-mock"); process.StartInfo.ArgumentList.Add("-desktop-state"); process.StartInfo.ArgumentList.Add(state); process.StartInfo.ArgumentList.Add("-desktop-bundle"); process.StartInfo.ArgumentList.Add(bundle);
        process.ErrorDataReceived += (_, e) => { if (e.Data is null) return; lock (errors) { if (errors.Length < 4096) errors.AppendLine(e.Data); } };
        try
        {
            if (!process.Start()) throw new FormatException("本机管理服务未能启动。请检查安装目录读取和本地数据目录写入权限。");
            process.BeginErrorReadLine();
            for (int i = 0; i < 140; i++)
            {
                ct.ThrowIfCancellationRequested();
                if (File.Exists(descriptor)) return await VerifyAsync(descriptor, paths, hashes, manifestHash, ct);
                if (process.HasExited)
                {
                    process.WaitForExit();
                    string detail; lock (errors) detail = errors.ToString().Trim();
                    throw new FormatException($"本机演示启动失败（退出 {process.ExitCode}）：{(detail.Length == 0 ? "服务未写入就绪记录" : detail)}。请核对组件校验、数据目录权限和归属冲突，修复后重试。");
                }
                await Task.Delay(250, ct);
            }
            throw new FormatException("本机演示启动超过 35 秒，尚无就绪记录。进程未被强杀；请检查本地数据目录中的运行记录及权限，核对已有服务后重试。");
        }
        catch (System.ComponentModel.Win32Exception ex) { throw new FormatException($"无法启动本机演示组件（Windows {ex.NativeErrorCode}）。请修复安装并检查执行权限。", ex); }
    }
    private async Task<Connection> VerifyAsync(string path, Dictionary<string, string> paths, Dictionary<string, string> hashes, string manifestHash, CancellationToken ct)
    {
        using var document = JsonDocument.Parse(await ReadBoundedAsync(path, 65536, ct)); var d = document.RootElement;
        if (Text(d, "schema") != "routecache_desktop_mock_runtime_v1" || Text(d, "version") != "0.3.0" || Text(d, "state") != "ready" || !string.Equals(Text(d, "manifest_sha256"), manifestHash, StringComparison.OrdinalIgnoreCase))
            throw new FormatException("已有本机演示记录未通过版本、状态或安装包校验。保留原记录；请修复安装并由所属服务正常退出后重试。");
        VerifyProcess(d, "manager", paths["manager"], hashes["manager"]); VerifyProcess(d, "gateway", paths["gateway"], hashes["gateway"]);
        string url = Text(d, "manager_url");
        if (!Uri.TryCreate(url, UriKind.Absolute, out var address) || address.Scheme != "http" || !address.IsLoopback) throw new FormatException("本机演示记录包含非 loopback 管理地址，已拒绝连接。请检查安装与归属记录。");
        string tokenPath = Inside(state, Text(d, "management_token_file"));
        string token = Encoding.UTF8.GetString(await ReadBoundedAsync(tokenPath, 4096, ct)).Trim();
        using var api = new AcceptanceApi(url, token);
        var health = await api.HealthAsync(ct); var capability = await api.MockDemoCapabilitiesAsync(ct);
        string resource = Text(d, "resource_id");
        if (!capability.RuntimeOwned || !capability.Available || health.ResourceId != resource || string.IsNullOrWhiteSpace(resource)) throw new FormatException("本机演示服务未通过认证资源归属检查。没有接管现有服务，请核对所属 runtime 后重试。");
        return new(url, token, resource);
    }
    private static void VerifyProcess(JsonElement descriptor, string role, string executable, string hash)
    {
        try
        {
            using var process = Process.GetProcessById(descriptor.GetProperty(role + "_pid").GetInt32());
            string startedText = Regex.Replace(Text(descriptor, role + "_started_at"), @"(\.\d{7})\d+(Z|[+-]\d{2}:\d{2})$", "$1$2");
            if (!DateTimeOffset.TryParse(startedText, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var started) || process.HasExited || Math.Abs((process.StartTime.ToUniversalTime() - started.UtcDateTime).TotalMilliseconds) > 2 ||
                !string.Equals(Path.GetFullPath(process.MainModule!.FileName), executable, StringComparison.OrdinalIgnoreCase) ||
                !string.Equals(Path.GetFullPath(Text(descriptor, role + "_executable")), executable, StringComparison.OrdinalIgnoreCase) || !string.Equals(Text(descriptor, role + "_sha256"), hash, StringComparison.OrdinalIgnoreCase))
                throw new FormatException($"已有 {role} 进程归属或启动时间不匹配。已保留记录，未接管或终止任何进程；请核对原服务后重试。");
        }
        catch (Exception ex) when (ex is ArgumentException or InvalidOperationException or System.ComponentModel.Win32Exception)
        { throw new FormatException($"无法证明已有 {role} 进程归属。已保留记录，未启动第二个服务；请检查进程权限和原服务状态后重试。", ex); }
    }
    private static string Text(JsonElement e, string name) => e.GetProperty(name).GetString() ?? "";
    private static string Inside(string root, string value)
    {
        string resolved = Path.GetFullPath(Path.IsPathRooted(value) ? value : Path.Combine(root, value));
        if (!resolved.StartsWith(root.TrimEnd(Path.DirectorySeparatorChar) + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase)) throw new FormatException("本机演示记录包含安装或数据目录外路径，已拒绝访问。请修复安装。");
        return resolved;
    }
    private static async Task<byte[]> ReadBoundedAsync(string path, int limit, CancellationToken ct)
    {
        if (!File.Exists(path) || new FileInfo(path).Length > limit) throw new FormatException($"本机演示记录缺失或超过读取上限：{Path.GetFileName(path)}。请修复安装或核对原服务。");
        byte[] bytes = await File.ReadAllBytesAsync(path, ct);
        if (bytes.Length > limit) throw new FormatException("本机演示记录在读取期间超出上限。"); return bytes;
    }
    private static async Task<string> HashAsync(string path, CancellationToken ct) { await using var stream = File.OpenRead(path); return Convert.ToHexStringLower(await SHA256.HashDataAsync(stream, ct)); }
}
