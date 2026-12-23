using BenchmarkDotNet.Running;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks;

public static class Program
{
    public static void Main(string[] args)
    {
        BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
    }
}
