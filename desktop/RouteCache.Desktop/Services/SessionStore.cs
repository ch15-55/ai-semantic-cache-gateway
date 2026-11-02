using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;

namespace RouteCache.Desktop.Services;

public sealed class LocalSession
{
    public string ServerUrl { get; set; } = "https://localhost:9443/";
    public string ManagementToken { get; set; } = "";
    public string? RunId { get; set; }
    public string? PendingKey { get; set; }
    public string? PendingRequestJson { get; set; }
    public string? StandardPendingApprovalId { get; set; }
    public string? StandardPendingKey { get; set; }
    public string? StandardRunId { get; set; }
    public string? MockComparisonId { get; set; }
    public string? MockComparisonKey { get; set; }
    public string? MockComparisonRequest { get; set; }
}

/// <summary>Windows user-scoped DPAPI; no tokens in plain settings or logs.</summary>
public sealed class SessionStore
{
    private readonly string path;
    public SessionStore() : this(Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "RouteCache", "Desktop", "session.dpapi")) { }
    internal SessionStore(string path) => this.path = Path.GetFullPath(path);
    public LocalSession Load()
    {
        if (!File.Exists(path)) return new LocalSession();
        try
        {
            byte[] decrypted = Unprotect(File.ReadAllBytes(path));
            try { return JsonSerializer.Deserialize<LocalSession>(decrypted) ?? new LocalSession(); }
            finally { System.Security.Cryptography.CryptographicOperations.ZeroMemory(decrypted); }
        }
        catch (Exception ex) when (ex is IOException or System.ComponentModel.Win32Exception or JsonException) { return new LocalSession(); }
    }
    public void Save(LocalSession session)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        byte[] raw = JsonSerializer.SerializeToUtf8Bytes(session);
        try
        {
            byte[] encrypted = Protect(raw);
            string temporary = path + ".new";
            File.WriteAllBytes(temporary, encrypted);
            File.Move(temporary, path, true);
        }
        finally { System.Security.Cryptography.CryptographicOperations.ZeroMemory(raw); }
    }
    [StructLayout(LayoutKind.Sequential)] private struct Blob { public int Length; public IntPtr Data; }
    [DllImport("crypt32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
    [return: MarshalAs(UnmanagedType.Bool)] private static extern bool CryptProtectData(ref Blob input, string? description, IntPtr entropy, IntPtr reserved, IntPtr prompt, int flags, out Blob output);
    [DllImport("crypt32.dll", SetLastError = true, CharSet = CharSet.Unicode)]
    [return: MarshalAs(UnmanagedType.Bool)] private static extern bool CryptUnprotectData(ref Blob input, IntPtr description, IntPtr entropy, IntPtr reserved, IntPtr prompt, int flags, out Blob output);
    [DllImport("kernel32.dll")] private static extern IntPtr LocalFree(IntPtr pointer);
    private static byte[] Protect(byte[] data) => Transform(data, true);
    private static byte[] Unprotect(byte[] data) => Transform(data, false);
    private static byte[] Transform(byte[] data, bool protect)
    {
        var input = new Blob { Length = data.Length, Data = Marshal.AllocHGlobal(data.Length) };
        Blob output = default;
        try
        {
            Marshal.Copy(data, 0, input.Data, data.Length);
            bool ok = protect ? CryptProtectData(ref input, "RouteCache Desktop", IntPtr.Zero, IntPtr.Zero, IntPtr.Zero, 1, out output)
                              : CryptUnprotectData(ref input, IntPtr.Zero, IntPtr.Zero, IntPtr.Zero, IntPtr.Zero, 1, out output);
            if (!ok) throw new System.ComponentModel.Win32Exception(Marshal.GetLastWin32Error());
            byte[] result = new byte[output.Length];
            Marshal.Copy(output.Data, result, 0, output.Length);
            return result;
        }
        finally
        {
            for (int i = 0; i < input.Length; i++) Marshal.WriteByte(input.Data, i, 0);
            Marshal.FreeHGlobal(input.Data);
            if (output.Data != IntPtr.Zero)
            {
                for (int i = 0; i < output.Length; i++) Marshal.WriteByte(output.Data, i, 0);
                LocalFree(output.Data);
            }
        }
    }
}
