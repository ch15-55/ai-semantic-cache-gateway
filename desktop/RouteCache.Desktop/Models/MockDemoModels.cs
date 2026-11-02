using System.Text.Json.Serialization;
namespace RouteCache.Desktop.Models;

public sealed class MockDemoOptions
{
    public string Scenario { get; set; } = "cache";
    public string Path { get; set; } = "gateway";
    public int MaxRequests { get; set; } = 64;
    public double RepeatRatio { get; set; } = .5;
}
public sealed class MockDemoCapabilities
{
    public string Version { get; set; } = "";
    public bool Available { get; set; }
    public string ModelId { get; set; } = "";
    public int MaxConcurrency { get; set; }
    public int MaxRequests { get; set; }
    public bool RuntimeOwned { get; set; }
    public bool ComparisonBusy { get; set; }
}
public sealed class MockDemoPreview
{
    public CreateTaskRequest NormalizedRequest { get; set; } = new();
    public MockDemoPlan Plan { get; set; } = new();
    public bool FormalAcceptance { get; set; }
}
public sealed class MockDemoPlan
{
    public long Planned { get; set; }
    public long NewRequests { get; set; }
    public long RepeatRequests { get; set; }
    public double RepeatRatio { get; set; }
    public string PlanSha256 { get; set; } = "";
    public double RepeatStartMs { get; set; }
    public List<MockDemoPlanEntry> Entries { get; set; } = [];
}
public sealed class MockDemoPlanEntry
{
    public long Index { get; set; }
    public string Kind { get; set; } = "";
    public long SourceIndex { get; set; }
    public long IdentityIndex { get; set; }
    public string Prompt { get; set; } = "";
    public double AtMs { get; set; }
}
public sealed class MockDemoComparison
{
    public string Id { get; set; } = "";
    public string State { get; set; } = "";
    public string? DirectTaskId { get; set; }
    public string? GatewayTaskId { get; set; }
    public bool StopRequested { get; set; }
    public bool Comparable { get; set; }
    public List<string> Reasons { get; set; } = [];
    public Snapshot? DirectSnapshot { get; set; }
    public Snapshot? GatewaySnapshot { get; set; }
    public Dictionary<string, double?> ImprovementPercent { get; set; } = [];
    [JsonIgnore] public bool IsActive => State is "queued" or "running_direct" or "running_gateway";
    [JsonIgnore] public string Display => $"{Id} · {State}";
}
