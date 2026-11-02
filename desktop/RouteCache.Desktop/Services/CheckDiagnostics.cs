using System.Diagnostics;
using System.Text.Json;

namespace RouteCache.Desktop.Services;

public static class CheckDiagnostics
{
    public static object Describe(Exception error, string stage)
    {
        var innerTypes = new List<string>();
        for (Exception? current = error; current is not null && innerTypes.Count < 8; current = current.InnerException) innerTypes.Add(current.GetType().FullName ?? current.GetType().Name);
        return new
        {
            stage, exception_type = error.GetType().FullName, hresult = error.HResult, inner_types = innerTypes,
            stack_methods = new StackTrace(error, false).GetFrames()?.Take(24).Select(frame =>
            {
                var method = frame.GetMethod(); return (method?.DeclaringType?.FullName ?? "unknown") + "." + (method?.Name ?? "unknown");
            }).ToArray() ?? [],
            exception_message_omitted = true, file_paths_omitted = true
        };
    }
    public static void Write(string output, object receipt)
    {
        string path = Path.GetFullPath(output);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        string temporary = path + ".writing";
        File.WriteAllText(temporary, JsonSerializer.Serialize(receipt, new JsonSerializerOptions { WriteIndented = true }));
        File.Move(temporary, path, true);
    }
    public static bool TryWriteFatal(string? output, Exception error, string stage)
    {
        var receipt = new { version = "0.3.0", scope = "pure-client-contract-checks", completed = false, status = "fatal", failures = 1, fatal = Describe(error, stage), process_id = Environment.ProcessId, interactive_ui_verified = false, e2e_verified = false };
        if (output is not null)
        {
            try { Write(output, receipt); return true; }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException) { }
        }
        try
        {
            Write(Path.Combine(Path.GetTempPath(), $"routecache-self-check-fatal-{Environment.ProcessId}.json"), receipt);
            Console.Error.WriteLine($"RouteCache self-check fatal: {error.GetType().Name}; stage={stage}; fallback receipt written.");
            return false;
        }
        catch { return false; }
    }
}
