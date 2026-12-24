using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Running;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks;

public static class Program
{
    public static void Main(string[] args)
    {
        var isSmoke = args.Any(a => string.Equals(a, "--smoke", StringComparison.OrdinalIgnoreCase));
        var isComprehensive = args.Any(a => string.Equals(a, "--comprehensive", StringComparison.OrdinalIgnoreCase));

        var filteredArgs = args
            .Where(a => !string.Equals(a, "--smoke", StringComparison.OrdinalIgnoreCase) &&
                        !string.Equals(a, "--comprehensive", StringComparison.OrdinalIgnoreCase))
            .ToArray();

        if (isSmoke)
        {
            Environment.SetEnvironmentVariable(BenchmarkRuntimeMode.EnvVarName, BenchmarkRuntimeMode.SmokeValue);
        }
        else if (isComprehensive)
        {
            Environment.SetEnvironmentVariable(BenchmarkRuntimeMode.EnvVarName, BenchmarkRuntimeMode.ComprehensiveValue);
        }

        IConfig config = isSmoke
            ? new SmokeBenchmarkConfig()
            : new ComprehensiveBenchmarkConfig();

        BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(filteredArgs, config);
    }
}
