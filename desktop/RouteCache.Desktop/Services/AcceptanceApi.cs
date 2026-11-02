using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using RouteCache.Desktop.Models;

namespace RouteCache.Desktop.Services;

public sealed class ApiException(string message, string code, HttpStatusCode status) : Exception(message)
{
    public string Code { get; } = code;
    public HttpStatusCode Status { get; } = status;
}

public sealed class AcceptanceApi : IDisposable
{
    private readonly HttpClient client;
    public AcceptanceApi(string baseUrl, string token) : this(baseUrl, token, null) { }
    internal AcceptanceApi(string baseUrl, string token, HttpMessageHandler? handler)
    {
        if (!Uri.TryCreate(baseUrl.TrimEnd('/') + "/", UriKind.Absolute, out var uri) || uri.Scheme is not ("https" or "http") || !string.IsNullOrEmpty(uri.UserInfo) || !string.IsNullOrEmpty(uri.Query) || !string.IsNullOrEmpty(uri.Fragment))
            throw new FormatException("请输入有效的 HTTP(S) 管理服务地址；不要包含凭据、查询参数或片段。");
        if (uri.Scheme != "https" && !uri.IsLoopback) throw new FormatException("远程连接必须使用 HTTPS，避免泄露管理令牌。");
        if (string.IsNullOrWhiteSpace(token) || token.Any(char.IsWhiteSpace)) throw new FormatException("请输入有效管理令牌。");
        client = new HttpClient(handler ?? new SocketsHttpHandler { AllowAutoRedirect = false, ConnectTimeout = TimeSpan.FromSeconds(10), MaxConnectionsPerServer = 4 })
        {
            BaseAddress = uri, Timeout = Timeout.InfiniteTimeSpan, MaxResponseContentBufferSize = 8 * 1024 * 1024
        };
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        client.DefaultRequestHeaders.UserAgent.ParseAdd("RouteCache-Desktop/0.3.0");
    }

    public Task<MockDemoCapabilities> MockDemoCapabilitiesAsync(CancellationToken ct = default) => SendAsync<MockDemoCapabilities>(HttpMethod.Get, "mock-demo/capabilities", null, null, ct);
    public Task<MockDemoPreview> PreviewMockDemoAsync(CreateTaskRequest request, CancellationToken ct = default) => SendAsync<MockDemoPreview>(HttpMethod.Post, "mock-demo/preview", JsonSerializer.Serialize(request, ApiJson.Options), null, ct);
    public Task<MockDemoComparison> CreateMockComparisonAsync(string json, string key, CancellationToken ct = default) => SendAsync<MockDemoComparison>(HttpMethod.Post, "mock-demo/comparisons", json, key, ct);
    public Task<ItemPage<MockDemoComparison>> MockComparisonsAsync(CancellationToken ct = default) => SendAsync<ItemPage<MockDemoComparison>>(HttpMethod.Get, "mock-demo/comparisons", null, null, ct);
    public Task<MockDemoComparison> MockComparisonAsync(string id, CancellationToken ct = default) => SendAsync<MockDemoComparison>(HttpMethod.Get, "mock-demo/comparisons/" + Escape(id), null, null, ct);
    public Task<MockDemoComparison> StopMockComparisonAsync(string id, CancellationToken ct = default) => SendAsync<MockDemoComparison>(HttpMethod.Post, "mock-demo/comparisons/" + Escape(id) + "/stop", "{}", null, ct);
    public Task<System.Text.Json.JsonElement> ShutdownMockRuntimeAsync(CancellationToken ct = default) => SendAsync<System.Text.Json.JsonElement>(HttpMethod.Post, "mock-demo/runtime/shutdown", "{}", null, ct);
    public Task<HealthInfo> HealthAsync(CancellationToken ct = default) => SendAsync<HealthInfo>(HttpMethod.Get, "health", null, null, ct);
    public Task<ItemPage<ModelInfo>> ModelsAsync(CancellationToken ct = default) => SendAsync<ItemPage<ModelInfo>>(HttpMethod.Get, "models", null, null, ct);
    public Task<ServerHardware> HardwareAsync(CancellationToken ct = default) => SendAsync<ServerHardware>(HttpMethod.Get, "local-models/hardware", null, null, ct);
    public Task<LocalModelPage> LocalModelsAsync(CancellationToken ct = default) => SendAsync<LocalModelPage>(HttpMethod.Get, "local-models", null, null, ct);
    public Task<LocalModelScan> ScanLocalModelsAsync(string root, int limit, int maxDepth, CancellationToken ct = default) => SendAsync<LocalModelScan>(HttpMethod.Post, "local-models/scan", JsonSerializer.Serialize(new { root, limit, max_depth = maxDepth }), null, ct);
    public Task<LocalModelRecord> RegisterLocalModelAsync(RegisterLocalModelRequest request, CancellationToken ct = default) => SendAsync<LocalModelRecord>(HttpMethod.Post, "local-models/register", JsonSerializer.Serialize(request, ApiJson.Options), null, ct);
    public Task<LocalModelRecord> StartLocalModelAsync(string id, CancellationToken ct = default) => SendAsync<LocalModelRecord>(HttpMethod.Post, "local-models/" + Escape(id) + "/start", "{}", null, ct);
    public Task<LocalModelRecord> StopLocalModelAsync(string id, CancellationToken ct = default) => SendAsync<LocalModelRecord>(HttpMethod.Post, "local-models/" + Escape(id) + "/stop", "{}", null, ct);
    public async Task RemoveLocalModelAsync(string id, CancellationToken ct = default) { await SendAsync<JsonElement>(HttpMethod.Delete, "local-models/" + Escape(id), null, null, ct); }
    public Task<LocalModelLogs> LocalModelLogsAsync(string id, string? cursor, CancellationToken ct = default) => SendAsync<LocalModelLogs>(HttpMethod.Get, "local-models/" + Escape(id) + "/logs" + (cursor is null ? "" : "?cursor=" + Escape(cursor)), null, null, ct);
    public Task<StandardCapabilities> StandardCapabilitiesAsync(CancellationToken ct = default) => SendAsync<StandardCapabilities>(HttpMethod.Get, "standard/capabilities", null, null, ct);
    public Task<ItemPage<StandardApproval>> StandardApprovalsAsync(CancellationToken ct = default) => SendAsync<ItemPage<StandardApproval>>(HttpMethod.Get, "standard/approvals", null, null, ct);
    public Task<StandardApproval> ImportStandardAsync(string bundleJson, CancellationToken ct = default) => SendAsync<StandardApproval>(HttpMethod.Post, "standard/import", bundleJson, null, ct);
    public Task<StandardRun> ExecuteStandardAsync(string approvalId, string key, CancellationToken ct = default) => SendAsync<StandardRun>(HttpMethod.Post, "standard/approvals/" + Escape(approvalId) + "/execute", "{}", key, ct);
    public Task<ItemPage<StandardRun>> StandardRunsAsync(CancellationToken ct = default) => SendAsync<ItemPage<StandardRun>>(HttpMethod.Get, "standard/runs", null, null, ct);
    public Task<StandardRun> StandardRunAsync(string id, CancellationToken ct = default) => SendAsync<StandardRun>(HttpMethod.Get, "standard/runs/" + Escape(id), null, null, ct);
    public Task<StandardRun> StopStandardRunAsync(string id, CancellationToken ct = default) => SendAsync<StandardRun>(HttpMethod.Post, "standard/runs/" + Escape(id) + "/stop", "{}", null, ct);
    public Task<JsonElement> StandardResultAsync(string id, CancellationToken ct = default) => SendAsync<JsonElement>(HttpMethod.Get, "standard/runs/" + Escape(id) + "/result", null, null, ct);
    public Task<TaskInfo> CreateAsync(string requestJson, string key, CancellationToken ct = default) => SendAsync<TaskInfo>(HttpMethod.Post, "tasks", requestJson, key, ct);
    public Task<TaskInfo> TaskAsync(string id, CancellationToken ct = default) => SendAsync<TaskInfo>(HttpMethod.Get, "tasks/" + Escape(id), null, null, ct);
    public Task<CreateTaskRequest> ConfigurationAsync(string id, CancellationToken ct = default) => SendAsync<CreateTaskRequest>(HttpMethod.Get, "tasks/" + Escape(id) + "/configuration", null, null, ct);
    public Task<TaskInfo> StopAsync(string id, CancellationToken ct = default) => SendAsync<TaskInfo>(HttpMethod.Post, "tasks/" + Escape(id) + "/stop", "{}", null, ct);
    public Task<Snapshot> SnapshotAsync(string id, CancellationToken ct = default) => SendAsync<Snapshot>(HttpMethod.Get, "tasks/" + Escape(id) + "/snapshot", null, null, ct);
    public Task<PointHistoryPage> PointsAsync(string id, CancellationToken ct = default, long? afterSequence = null) => SendAsync<PointHistoryPage>(HttpMethod.Get, "tasks/" + Escape(id) + "/points?limit=3600" + (afterSequence is null ? "" : "&after_sequence=" + afterSequence.Value.ToString(System.Globalization.CultureInfo.InvariantCulture)), null, null, ct);
    public Task<ItemPage<TaskInfo>> HistoryAsync(string? before = null, CancellationToken ct = default) => SendAsync<ItemPage<TaskInfo>>(HttpMethod.Get, "tasks?limit=50" + (string.IsNullOrEmpty(before) ? "" : "&before=" + Escape(before)), null, null, ct);
    public Task<ItemPage<RequestSample>> RequestsAsync(string id, string? before = null, CancellationToken ct = default) => SendAsync<ItemPage<RequestSample>>(HttpMethod.Get, "tasks/" + Escape(id) + "/requests?limit=100" + (before is null ? "" : "&before=" + Escape(before)), null, null, ct);
    public Task<JsonElement> RequestDetailAsync(string id, long index, CancellationToken ct = default) => SendAsync<JsonElement>(HttpMethod.Get, $"tasks/{Escape(id)}/requests/{index}", null, null, ct);
    public async Task DownloadRequestToAsync(string id, long index, string destination, CancellationToken ct = default)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromMinutes(2));
        using var request = new HttpRequestMessage(HttpMethod.Get, $"api/v1/tasks/{Escape(id)}/requests/{index}/download");
        using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token);
        await RequireSuccessAsync(response, timeout.Token);
        string temporary = destination + ".partial-" + Guid.NewGuid().ToString("N");
        const long limit = 256L * 1024 * 1024;
        try
        {
            if (response.Content.Headers.ContentLength > limit) throw new FormatException("已采集展示记录超过 256 MiB 下载上限，未覆盖原文件。");
            await using (var source = await response.Content.ReadAsStreamAsync(timeout.Token))
            await using (var target = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None, 16384, true))
            {
                byte[] buffer = new byte[16384]; long total = 0; int n;
                while ((n = await source.ReadAsync(buffer, timeout.Token)) != 0)
                {
                    total += n;
                    if (total > limit) throw new FormatException("已采集展示记录超过 256 MiB 下载上限，未覆盖原文件。");
                    await target.WriteAsync(buffer.AsMemory(0, n), timeout.Token);
                }
            }
            File.Move(temporary, destination, true);
        }
        finally { if (File.Exists(temporary)) File.Delete(temporary); }
    }
    public Task<ItemPage<ModelInfo>> DiscoverAsync(string baseUrl, string apiKey, CancellationToken ct = default) => SendAsync<ItemPage<ModelInfo>>(HttpMethod.Post, "model-connections/discover", JsonSerializer.Serialize(new { base_url = baseUrl, api_key = apiKey }), null, ct);
    public Task<ModelConnectionResult> RegisterAsync(string baseUrl, string apiKey, string model, CancellationToken ct = default, string? discoveryId = null) => SendAsync<ModelConnectionResult>(HttpMethod.Post, "model-connections", JsonSerializer.Serialize(new { base_url = baseUrl, api_key = apiKey, model_id = model, default_route = true, discovery_id = discoveryId }, new JsonSerializerOptions { DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull }), null, ct);

    public async Task<byte[]> ReportAsync(string id, CancellationToken ct = default)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        using var request = new HttpRequestMessage(HttpMethod.Get, "api/v1/tasks/" + Escape(id) + "/report");
        using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token);
        await RequireSuccessAsync(response, timeout.Token);
        return await BoundedReadAsync(response.Content, 8 * 1024 * 1024, timeout.Token);
    }

    private async Task<T> SendAsync<T>(HttpMethod method, string path, string? json, string? key, CancellationToken ct)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(path.StartsWith("model-connections") ? 90 : 25));
        using var request = new HttpRequestMessage(method, "api/v1/" + path);
        if (json is not null) request.Content = new StringContent(json, Encoding.UTF8, "application/json");
        if (key is not null) request.Headers.Add("Idempotency-Key", key);
        using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token);
        await RequireSuccessAsync(response, timeout.Token);
        if (response.StatusCode == HttpStatusCode.NoContent) return default!;
        byte[] bytes = await BoundedReadAsync(response.Content, 8 * 1024 * 1024, timeout.Token);
        return JsonSerializer.Deserialize<T>(bytes, ApiJson.Options) ?? throw new FormatException("服务返回了空内容。");
    }

    private static async Task RequireSuccessAsync(HttpResponseMessage response, CancellationToken ct)
    {
        if (response.IsSuccessStatusCode) return;
        string message = response.StatusCode switch { HttpStatusCode.Unauthorized => "管理令牌无效或已过期，请重新连接。", HttpStatusCode.Forbidden => "此操作未获服务器授权。", HttpStatusCode.Conflict => "资源忙碌或幂等请求冲突；没有另建测试。", _ => $"服务返回 HTTP {(int)response.StatusCode}。" };
        string code = "http_error";
        try
        {
            using var doc = JsonDocument.Parse(await BoundedReadAsync(response.Content, 64 * 1024, ct));
            if (doc.RootElement.TryGetProperty("message", out var detail) && detail.ValueKind == JsonValueKind.String) message = detail.GetString() ?? message;
            if (doc.RootElement.TryGetProperty("code", out var c)) code = c.GetString() ?? code;
            if (doc.RootElement.TryGetProperty("line", out var line) && line.ValueKind == JsonValueKind.Number) message += $"（第 {line.GetInt32()} 行）";
        }
        catch (Exception ex) when (ex is JsonException or IOException or FormatException) { }
        throw new ApiException(message, code, response.StatusCode);
    }

    private static async Task<byte[]> BoundedReadAsync(HttpContent content, int limit, CancellationToken ct)
    {
        if (content.Headers.ContentLength > limit) throw new FormatException("服务响应超过客户端安全上限。");
        await using var stream = await content.ReadAsStreamAsync(ct);
        using var result = new MemoryStream();
        byte[] buffer = new byte[16 * 1024];
        int count;
        while ((count = await stream.ReadAsync(buffer, ct)) != 0)
        {
            if (result.Length + count > limit) throw new FormatException("服务响应超过客户端安全上限。");
            result.Write(buffer, 0, count);
        }
        return result.ToArray();
    }

    public async IAsyncEnumerable<Snapshot> SubscribeAsync(string id, long sequence, [EnumeratorCancellation] CancellationToken ct)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, "api/v1/tasks/" + Escape(id) + "/events");
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("text/event-stream"));
        if (sequence > 0) request.Headers.Add("Last-Event-ID", sequence.ToString(System.Globalization.CultureInfo.InvariantCulture));
        using var connect = CancellationTokenSource.CreateLinkedTokenSource(ct);
        connect.CancelAfter(TimeSpan.FromSeconds(15));
        using var response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, connect.Token);
        await RequireSuccessAsync(response, ct);
        await using var stream = await response.Content.ReadAsStreamAsync(ct);
        using var reader = new StreamReader(stream, new UTF8Encoding(false, true), false, 4096);
        var line = new StringBuilder();
        var data = new StringBuilder();
        string eventName = "";
        char[] buffer = new char[4096];
        while (!ct.IsCancellationRequested)
        {
            using var idle = CancellationTokenSource.CreateLinkedTokenSource(ct);
            idle.CancelAfter(TimeSpan.FromSeconds(30));
            int n = await reader.ReadAsync(buffer.AsMemory(), idle.Token);
            if (n == 0) yield break;
            for (int i = 0; i < n; i++)
            {
                char ch = buffer[i];
                if (ch != '\n')
                {
                    if (ch != '\r') line.Append(ch);
                    if (line.Length > 512 * 1024) throw new FormatException("指标事件超过上限。");
                    continue;
                }
                string value = line.ToString(); line.Clear();
                if (value.Length == 0)
                {
                    if (eventName == "snapshot" && data.Length != 0)
                    {
                        var snapshot = JsonSerializer.Deserialize<Snapshot>(data.ToString(), ApiJson.Options);
                        if (snapshot is not null) yield return snapshot;
                    }
                    data.Clear(); eventName = "";
                }
                else if (value.StartsWith("event:")) eventName = value[6..].TrimStart();
                else if (value.StartsWith("data:"))
                {
                    data.Append(value[5..].TrimStart()).Append('\n');
                    if (data.Length > 1024 * 1024) throw new FormatException("指标事件超过上限。");
                }
            }
        }
    }
    private static string Escape(string text) => Uri.EscapeDataString(text);
    public void Dispose() => client.Dispose();
}
