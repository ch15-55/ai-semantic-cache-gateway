using System.Text.Json;
using System.Text.Json.Serialization;

namespace RouteCache.Desktop.Models;

public static class ApiJson
{
    public static readonly JsonSerializerOptions Options = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        PropertyNameCaseInsensitive = false,
        MaxDepth = 32
    };
}

public sealed class HealthInfo
{
    public string Version { get; set; } = "";
    public string Status { get; set; } = "";
    public string ServerMode { get; set; } = "";
    public string ResourceId { get; set; } = "";
    public bool RealStartEnabled { get; set; }
    public bool ModelConnectionEnabled { get; set; }
    public bool StandardStartEnabled { get; set; }
    public bool MockAvailable { get; set; }
    public bool ReplayAvailable { get; set; }
    public int MaxConcurrency { get; set; }
    public long? MaxRequests { get; set; }
    public long? MaxTraceBytes { get; set; }
    public long? MaxTaskBytes { get; set; }
    public string Message { get; set; } = "";
}

public sealed class ModelInfo
{
    public string Id { get; set; } = "";
    public string Mode { get; set; } = "real";
    public string Status { get; set; } = "";
    public string TokenObservationProfile { get; set; } = "off";
    public bool RealTpotCapable { get; set; }
    [JsonIgnore] public string Display => $"{Id} · {Labels.Mode(Mode)} · {Status}";
}

public sealed class ItemPage<T>
{
    public List<T> Items { get; set; } = [];
    public string? NextCursor { get; set; }
    public string? Message { get; set; }
    public bool DiscoveryAvailable { get; set; }
    public string? DefaultModelId { get; set; }
    public string? DiscoveryId { get; set; }
    public DateTimeOffset? SessionExpiresAt { get; set; }
}

public sealed class CreateTaskRequest
{
    public string Mode { get; set; } = "real";
    public string Kind { get; set; } = "custom";
    public string Model { get; set; } = "";
    public int Concurrency { get; set; }
    public int DurationSeconds { get; set; }
    public IReadOnlyList<string> Inputs { get; set; } = [];
    public string SystemPrompt { get; set; } = "";
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] public string? ReplayId { get; set; }
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] public MockConfig? MockConfig { get; set; }
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] public MockDemoOptions? MockDemo { get; set; }
}

public sealed class TaskInfo
{
    public string Id { get; set; } = "";
    public string State { get; set; } = "";
    public string Mode { get; set; } = "";
    public string Kind { get; set; } = "";
    public string Model { get; set; } = "";
    public int Concurrency { get; set; }
    public int DurationSeconds { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
    public string Message { get; set; } = "";
    public bool ReportAvailable { get; set; }
    public MockConfig? MockConfig { get; set; }
    public string TokenObservationProfile { get; set; } = "off";
    [JsonIgnore] public bool IsActive => State is "queued" or "running" or "stop_requested" or "draining";
    [JsonIgnore] public string StateLabel => Labels.State(State);
    [JsonIgnore] public string ModeLabel => Labels.Mode(Mode);
    [JsonIgnore] public string KindLabel => Kind == "standard" ? "标准对照" : "自定义";
    [JsonIgnore] public string CreatedLabel => CreatedAt.ToLocalTime().ToString("MM-dd HH:mm:ss");
}

public sealed class Quantiles
{
    public double? P50Ms { get; set; }
    public double? P95Ms { get; set; }
    public double? P99Ms { get; set; }
    public long Samples { get; set; }
    public string Algorithm { get; set; } = "nearest_rank";
    public string Unit { get; set; } = "ms";
    public string Label { get; set; } = "";
}

public sealed class MetricSet
{
    public long Planned { get; set; }
    public long Granted { get; set; }
    public long Started { get; set; }
    public long Completed { get; set; }
    public long Succeeded { get; set; }
    public long Failed { get; set; }
    public long Unfinished { get; set; }
    public long NotDispatched { get; set; }
    [JsonPropertyName("http_429")] public long Http429 { get; set; }
    [JsonPropertyName("http_503")] public long Http503 { get; set; }
    public long OtherFailures { get; set; }
    public long? HttpInflight { get; set; }
    public double? StartedRps { get; set; }
    public double? CompletedRps { get; set; }
    public double? SuccessRps { get; set; }
    public double? ErrorRate { get; set; }
    public Quantiles Ttft { get; set; } = new();
    public Quantiles Generation { get; set; } = new();
    public Quantiles? Tpot { get; set; }
    public Quantiles? MockDecode { get; set; }
    public Dictionary<string, long>? TpotUnavailableReasons { get; set; }
    public Dictionary<string, long>? CacheHitsByLayer { get; set; }
    public long? UnknownLayerHits { get; set; }
}

public sealed class MetricPoint
{
    public long? Sequence { get; set; }
    public bool GapBefore { get; set; }
    public double ElapsedSeconds { get; set; }
    public double? TtftP50Ms { get; set; }
    public double? TtftP95Ms { get; set; }
    public double? TtftP99Ms { get; set; }
    public double? GenerationP99Ms { get; set; }
    public double? TpotP99Ms { get; set; }
    public double? StartedRps { get; set; }
    public double? CompletedRps { get; set; }
    public double? SuccessRps { get; set; }
    public long? HttpInflight { get; set; }
    public long? Errors { get; set; }
}

public sealed class PointHistoryPage
{
    public string TaskId { get; set; } = "";
    public List<MetricPoint> Items { get; set; } = [];
    public long SnapshotSequence { get; set; }
    public long? OldestRetainedSequence { get; set; }
    public long? NewestRetainedSequence { get; set; }
    public double? OldestRetainedElapsedSeconds { get; set; }
    public double? NewestRetainedElapsedSeconds { get; set; }
    public bool SequenceAvailable { get; set; }
    public bool HistoryAvailable { get; set; }
    public bool HistoryTruncated { get; set; }
    public bool GapBeforeFirst { get; set; }
}

public sealed class Snapshot
{
    public string TokenObservationProfile { get; set; } = "off";
    public string TaskId { get; set; } = "";
    public long Sequence { get; set; }
    public DateTimeOffset At { get; set; }
    public string Mode { get; set; } = "";
    public string State { get; set; } = "";
    public bool Provisional { get; set; }
    public double ElapsedSeconds { get; set; }
    public int ConfiguredConcurrency { get; set; }
    public double? PlannedRepeatRatio { get; set; }
    public double? ActualCacheHitRatio { get; set; }
    public MetricSet Cumulative { get; set; } = new();
    [JsonPropertyName("rolling_60s")] public MetricSet Rolling60s { get; set; } = new();
    public MetricPoint? Point { get; set; }
    public string Message { get; set; } = "";
}

public sealed class ModelConnectionResult
{
    public string Id { get; set; } = "";
    public string Status { get; set; } = "";
    public string Message { get; set; } = "";
}

public sealed class MockConfig
{
    public string Preset { get; set; } = "轻量正常服务";
    public long Seed { get; set; } = 20261102;
    public int PrefillMs { get; set; } = 120;
    public int DecodeMs { get; set; } = 8;
    public int TokensMin { get; set; } = 20;
    public int TokensMax { get; set; } = 80;
    public int BatchThreshold { get; set; }
    public double BatchSlope { get; set; }
    public double BatchMax { get; set; } = 1;
    public int QueueThreshold { get; set; } = 16;
    public int QueueSlopeMs { get; set; } = 40;
    public int QueueCapMs { get; set; } = 1500;
    public int PrefixCacheCapacity { get; set; } = 64;
    public double PrefixHitFactor { get; set; } = .25;
    public int MaxInflight { get; set; } = 200;
    public double ErrorRate { get; set; }
    public double OverloadRate { get; set; }
    public double UnavailableRate { get; set; }
}

public sealed class RequestSample
{
    public long TraceIndex { get; set; }
    public int? Status { get; set; }
    public string TerminalClass { get; set; } = "";
    public double? TtftMs { get; set; }
    public double? GenerationMs { get; set; }
    public string BackendId { get; set; } = "";
    public string CacheStatus { get; set; } = "";
    public string CacheLayer { get; set; } = "";
    public long? OutputUnits { get; set; }
}

public sealed class ReportValidity
{
    public bool? AccountingSealed { get; set; }
    public bool? PerformanceValid { get; set; }
    public bool? DiagnosticReport { get; set; }
    public List<string>? AuditErrors { get; set; }
    public long? UnknownRequests { get; set; }
    public ReportControl? Control { get; set; }
}

public sealed class ReportControl
{
    public string State { get; set; } = "";
    public string Outcome { get; set; } = "";
    public bool? PerformanceValid { get; set; }
    public bool? AccountingComplete { get; set; }
    public bool? OutputsFlushed { get; set; }
    public bool? ControlAccepted { get; set; }
    public bool? DrainTimedOut { get; set; }
    public long? Planned { get; set; }
    public long? NotDispatched { get; set; }
    public long? Granted { get; set; }
    public long? TerminalCount { get; set; }
    public long? GrantedAfterStop { get; set; }
    public Dictionary<string, long>? Terminals { get; set; }
    public List<string>? Errors { get; set; }
}

public static class Labels
{
    public static string Mode(string value) => value switch { "real" => "真实运行", "mock" => "Mock · 网关实测", "replay" => "封存回放", _ => "未选择" };
    public static string State(string value) => value switch
    {
        "queued" => "准备中", "running" => "发送中", "stop_requested" => "正在停止发送", "draining" => "排空与归账中",
        "finalized" => "已归账", "failed" => "失败", "interrupted" => "中断 · 待人工核对", _ => "无任务"
    };
}
