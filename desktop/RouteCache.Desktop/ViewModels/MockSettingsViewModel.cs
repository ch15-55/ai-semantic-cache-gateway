using System.Globalization;
using System.Runtime.CompilerServices;
using RouteCache.Desktop.Models;

namespace RouteCache.Desktop.ViewModels;

public sealed class MockSettingsViewModel : ObservableObject
{
    private readonly Dictionary<string, string> fields = new();
    private string preset = "轻量正常服务";
    public bool IsLocked { get; set; }
    private string Get([CallerMemberName] string name = "") => fields.GetValueOrDefault(name, "");
    private void Put(string value, [CallerMemberName] string name = "") { if (IsLocked) { OnPropertyChanged(name); return; } fields[name] = value; OnPropertyChanged(name); }
    public MockSettingsViewModel() => Apply(new MockConfig());
    public string Seed { get => Get(); set => Put(value); }
    public string PrefillMs { get => Get(); set => Put(value); }
    public string DecodeMs { get => Get(); set => Put(value); }
    public string TokensMin { get => Get(); set => Put(value); }
    public string TokensMax { get => Get(); set => Put(value); }
    public string BatchThreshold { get => Get(); set => Put(value); }
    public string BatchSlope { get => Get(); set => Put(value); }
    public string BatchMax { get => Get(); set => Put(value); }
    public string QueueThreshold { get => Get(); set => Put(value); }
    public string QueueSlopeMs { get => Get(); set => Put(value); }
    public string QueueCapMs { get => Get(); set => Put(value); }
    public string PrefixCacheCapacity { get => Get(); set => Put(value); }
    public string PrefixHitFactor { get => Get(); set => Put(value); }
    public string MaxInflight { get => Get(); set => Put(value); }
    public string ErrorRate { get => Get(); set => Put(value); }
    public string OverloadRate { get => Get(); set => Put(value); }
    public string UnavailableRate { get => Get(); set => Put(value); }
    public void ApplyPreset(string name)
    {
        if (IsLocked) return;
        var config = new MockConfig { Preset = name };
        if (name == "较高首字延迟") config.PrefillMs = 800;
        if (name == "慢速生成") config.DecodeMs = 40;
        if (name == "负载退化") { config.BatchThreshold = 6; config.BatchSlope = .08; config.BatchMax = 4; }
        Apply(config);
    }
    public void Apply(MockConfig c)
    {
        if (IsLocked) return;
        preset = c.Preset;
        Seed = c.Seed.ToString(CultureInfo.InvariantCulture); PrefillMs = Invariant(c.PrefillMs); DecodeMs = Invariant(c.DecodeMs);
        TokensMin = Invariant(c.TokensMin); TokensMax = Invariant(c.TokensMax); BatchThreshold = Invariant(c.BatchThreshold);
        BatchSlope = Invariant(c.BatchSlope); BatchMax = Invariant(c.BatchMax); QueueThreshold = Invariant(c.QueueThreshold);
        QueueSlopeMs = Invariant(c.QueueSlopeMs); QueueCapMs = Invariant(c.QueueCapMs); PrefixCacheCapacity = Invariant(c.PrefixCacheCapacity);
        PrefixHitFactor = Invariant(c.PrefixHitFactor); MaxInflight = Invariant(c.MaxInflight); ErrorRate = Invariant(c.ErrorRate); OverloadRate = Invariant(c.OverloadRate); UnavailableRate = Invariant(c.UnavailableRate);
    }
    private static string Invariant(double value) => value.ToString(CultureInfo.InvariantCulture);
    public MockConfig Build()
    {
        if (!long.TryParse(Seed, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long seed)) throw new FormatException("Mock 随机种子必须是 64 位整数。");
        var result = new MockConfig
        {
            Preset = preset, Seed = seed, PrefillMs = Integer(PrefillMs, "基础首字延迟", 0, 10000), DecodeMs = Integer(DecodeMs, "生成间隔", 1, 1000),
            TokensMin = Integer(TokensMin, "输出下限", 1, 4096), TokensMax = Integer(TokensMax, "输出上限", 1, 4096),
            BatchThreshold = Integer(BatchThreshold, "批量退化阈值", 0, 200), BatchSlope = Decimal(BatchSlope, "退化斜率", 0, 1), BatchMax = Decimal(BatchMax, "退化上限", 1, 16),
            QueueThreshold = Integer(QueueThreshold, "排队阈值", 0, 200), QueueSlopeMs = Integer(QueueSlopeMs, "排队增量", 0, 1000), QueueCapMs = Integer(QueueCapMs, "排队上限", 0, 10000),
            PrefixCacheCapacity = Integer(PrefixCacheCapacity, "前缀缓存容量", 0, 4096), PrefixHitFactor = Decimal(PrefixHitFactor, "前缀延迟系数", 0, 1),
            MaxInflight = Integer(MaxInflight, "后端最大在途", 1, 200), ErrorRate = Decimal(ErrorRate, "500 注入比例", 0, 1), OverloadRate = Decimal(OverloadRate, "429 注入比例", 0, 1), UnavailableRate = Decimal(UnavailableRate, "503 注入比例", 0, 1)
        };
        if (result.TokensMax < result.TokensMin) throw new FormatException("Mock 输出上限不能小于下限。");
        if (result.ErrorRate + result.OverloadRate + result.UnavailableRate > 1) throw new FormatException("Mock 500、429 与 503 注入比例之和不能超过 1。");
        return result;
    }
    private static int Integer(string value, string name, int min, int max)
    {
        if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out int result) || result < min || result > max) throw new FormatException($"Mock {name}必须是 {min}–{max} 的整数。");
        return result;
    }
    private static double Decimal(string value, string name, double min, double max)
    {
        if (!double.TryParse(value, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out double result) || !double.IsFinite(result) || result < min || result > max) throw new FormatException($"Mock {name}必须在 {min}–{max} 之间，使用小数点。");
        return result;
    }
}
