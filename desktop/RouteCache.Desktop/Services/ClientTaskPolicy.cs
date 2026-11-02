using System.Net;
using RouteCache.Desktop.Models;

namespace RouteCache.Desktop.Services;

public static class ClientTaskPolicy
{
    public static int MockConcurrencyLimit(int advertised) => Math.Min(ConcurrencyLimit(advertised), 200);
    public static int ConcurrencyLimit(int advertised) => advertised <= 0 ? 200 : Math.Min(advertised, 300);
    public static bool HasReliableTpot(Snapshot? snapshot, MetricSet? metrics) => snapshot?.Mode is "real" or "replay" &&
        snapshot.TokenObservationProfile == "visible-logprobs-bytes-v1" && metrics?.Tpot is { Samples: > 0, Unit: "ms/token" } &&
        metrics.Tpot.P99Ms is double p99 && double.IsFinite(p99) && p99 >= 0;
    public static void ValidateInputBudget(int count, long? maximum)
    {
        if (maximum is > 0 && count > maximum.Value)
            throw new FormatException($"输入共有 {count:N0} 条，超过服务器本次请求预算 {maximum.Value:N0} 条。请减少输入或由服务端调整预算；不会截断或丢弃记录。");
    }
    private static readonly HashSet<string> PreCreationRejections = new(StringComparer.Ordinal)
    {
        "standard_not_admitted", "reconciliation_required", "history_capacity", "resource_not_dedicated",
        "resource_busy", "model_not_ready", "resource_or_plan_error"
    };
    public static bool CreationDefinitelyRejected(ApiException error) =>
        error.Status is HttpStatusCode.BadRequest or HttpStatusCode.Forbidden or HttpStatusCode.UnprocessableEntity ||
        (error.Status == HttpStatusCode.Conflict && PreCreationRejections.Contains(error.Code));

    public static bool IsClosedReplaySource(TaskInfo? task) => task is not null && task.Mode != "replay" && (task.State is "finalized" or "failed");

    public static bool IsUiScenarioReportValid(ReportValidity report)
    {
        if (report.AccountingSealed != true || report.DiagnosticReport != false || report.AuditErrors is not { Count: 0 } || report.UnknownRequests != 0 ||
            report.Control is not { State: "FINALIZED", AccountingComplete: true, OutputsFlushed: true, ControlAccepted: true,
                DrainTimedOut: false, GrantedAfterStop: 0, Errors.Count: 0, Planned: > 0, NotDispatched: >= 0, Granted: > 0, TerminalCount: > 0, Terminals: not null } control)
            return false;
        if (control.Planned.Value - control.NotDispatched.Value != control.Granted.Value || control.Granted != control.TerminalCount ||
            control.Terminals.Values.Any(count => count < 0) || control.Terminals.Values.Sum(count => (decimal)count) != control.Granted.Value)
            return false;
        return control.Outcome == "aborted" && report.PerformanceValid == false && control.PerformanceValid == false ||
            control.Outcome == "completed" && report.PerformanceValid == true && control.PerformanceValid == true;
    }

    public static string DescribeReport(ReportValidity report)
    {
        static string Flag(bool? value) => value is null ? "未提供" : value.Value ? "true" : "false";
        string scope = report.DiagnosticReport == true || report.AccountingSealed == false || report.AuditErrors is { Count: > 0 } || report.UnknownRequests is > 0 || report.Control?.Errors is { Count: > 0 }
            ? "诊断结果 · 归账未封存或仍有审计问题"
            : report.AccountingSealed == true && report.Control is { Outcome: "aborted", AccountingComplete: true }
            ? "已停止并完整归账；性能窗口未完成，不形成正式性能结论"
            : report.AccountingSealed == true && report.Control is { Outcome: "drain_timeout", AccountingComplete: true }
            ? "排空超时结果已完整归账；性能有效性未通过，失败分母保留"
            : report.AccountingSealed == true && report.PerformanceValid == false
            ? "归账已封存；本次性能有效性未通过，不形成正式性能结论"
            : report.AccountingSealed == true && report.PerformanceValid == true ? "本次请求归账与有效性检查通过" : "报告有效性字段未齐全";
        return $"{scope}；accounting_sealed={Flag(report.AccountingSealed)}，performance_valid={Flag(report.PerformanceValid)}，diagnostic_report={Flag(report.DiagnosticReport)}，未知请求 {report.UnknownRequests?.ToString("N0") ?? "未提供"}，审计问题 {report.AuditErrors?.Count.ToString() ?? "未提供"}。均不代表冻结协议的正式性能 PASS。";
    }

    public static ModelInfo? ChooseModel(IEnumerable<ModelInfo> available, string? defaultId, string? previousId)
    {
        var items = available.ToArray();
        return items.FirstOrDefault(m => m.Id == defaultId) ?? items.FirstOrDefault(m => m.Id == previousId) ?? items.FirstOrDefault();
    }

    public static CreateTaskRequest ReplayRequest(TaskInfo source, CreateTaskRequest original)
    {
        if (!IsClosedReplaySource(source)) throw new FormatException("只能回放已关闭的历史任务；活动或未核对的中断任务不能作为回放来源。");
        return new CreateTaskRequest
        {
            Mode = "replay", Kind = original.Kind, Model = original.Model, Concurrency = original.Concurrency,
            DurationSeconds = original.DurationSeconds, Inputs = original.Inputs.ToArray(), SystemPrompt = original.SystemPrompt, ReplayId = source.Id, MockConfig = null
        };
    }
}
