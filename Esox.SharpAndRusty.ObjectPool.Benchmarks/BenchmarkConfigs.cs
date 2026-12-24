using BenchmarkDotNet.Columns;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Environments;
using BenchmarkDotNet.Exporters;
using BenchmarkDotNet.Exporters.Csv;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Loggers;
using BenchmarkDotNet.Order;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks;

/// <summary>
/// Controls whether parameterized benchmarks run the fast smoke-test matrix or the full comprehensive matrix.
/// Communicated across BenchmarkDotNet child processes via the <see cref="EnvVarName"/> environment variable.
/// </summary>
public static class BenchmarkRuntimeMode
{
    public const string EnvVarName = "ESOX_BENCH_MODE";
    public const string SmokeValue = "smoke";
    public const string ComprehensiveValue = "comprehensive";

    public static bool IsSmoke =>
        string.Equals(Environment.GetEnvironmentVariable(EnvVarName), SmokeValue, StringComparison.OrdinalIgnoreCase);

    public static IEnumerable<int> PoolSizes =>
        IsSmoke ? [16, 256] : [1, 16, 64, 256, 4096];

    public static IEnumerable<int> ConcurrencyLevels =>
        IsSmoke ? [1, 8] : [1, 4, 8, 16, 32, 64];
}

/// <summary>
/// Shared diagnosers, statistical columns, and exporters used by both smoke and comprehensive configurations.
/// </summary>
public abstract class BasePoolBenchmarkConfig : ManualConfig
{
    protected BasePoolBenchmarkConfig(Job job)
    {
        AddJob(job);
        AddLogger(ConsoleLogger.Default);
        AddColumnProvider(DefaultColumnProviders.Instance);
        AddDiagnoser(MemoryDiagnoser.Default);
        AddDiagnoser(ThreadingDiagnoser.Default);
        AddColumn(
            StatisticColumn.Median,
            StatisticColumn.P90,
            StatisticColumn.P95,
            StatisticColumn.OperationsPerSecond);
        AddExporter(MarkdownExporter.GitHub, CsvExporter.Default);
        WithOrderer(new DefaultOrderer(SummaryOrderPolicy.Declared));
    }
}

/// <summary>
/// Fast smoke-test configuration for quick local verification and CI sanity checks.
/// </summary>
public sealed class SmokeBenchmarkConfig : BasePoolBenchmarkConfig
{
    public SmokeBenchmarkConfig()
        : base(Job.ShortRun
            .WithId("Smoke")
            .WithLaunchCount(1)
            .WithWarmupCount(2)
            .WithIterationCount(3)
            .WithEnvironmentVariable(BenchmarkRuntimeMode.EnvVarName, BenchmarkRuntimeMode.SmokeValue))
    {
    }
}

/// <summary>
/// Comprehensive benchmark configuration with full parameter matrices and default BenchmarkDotNet precision.
/// </summary>
public sealed class ComprehensiveBenchmarkConfig : BasePoolBenchmarkConfig
{
    public ComprehensiveBenchmarkConfig()
        : base(Job.Default
            .WithId("Comprehensive")
            .WithEnvironmentVariable(BenchmarkRuntimeMode.EnvVarName, BenchmarkRuntimeMode.ComprehensiveValue))
    {
    }
}
