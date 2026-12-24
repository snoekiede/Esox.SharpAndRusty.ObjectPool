using BenchmarkDotNet.Attributes;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using MsObjectPool = Microsoft.Extensions.ObjectPool;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks.Benchmarks;

/// <summary>
/// Single-threaded acquisition and return benchmarks across parameterized pool sizes,
/// comparing fixed-size and dynamic Esox pools against <see cref="MsObjectPool.DefaultObjectPool{T}"/>.
/// </summary>
public class FixedAndDynamicPoolBenchmarks
{
    public static IEnumerable<int> PoolSizes => BenchmarkRuntimeMode.PoolSizes;

    [ParamsSource(nameof(PoolSizes))]
    public int PoolSize { get; set; }

    private MsObjectPool.ObjectPool<PooledBuffer> _msPool = null!;
    private ObjectPool<PooledBuffer> _fixedPool = null!;
    private DynamicObjectPool<PooledBuffer> _dynamicPool = null!;

    private long _fixedCompleted;
    private long _dynamicCompleted;

    [GlobalSetup]
    public void Setup()
    {
        var provider = new MsObjectPool.DefaultObjectPoolProvider { MaximumRetained = PoolSize };
        _msPool = provider.Create(new MsObjectPool.DefaultPooledObjectPolicy<PooledBuffer>());

        // Pre-warm Microsoft pool so steady-state hits retained objects.
        var warmup = new PooledBuffer[PoolSize];
        for (var i = 0; i < PoolSize; i++) warmup[i] = _msPool.Get();
        for (var i = 0; i < PoolSize; i++) _msPool.Return(warmup[i]);

        var fixedItems = Enumerable.Range(0, PoolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _fixedPool = new ObjectPool<PooledBuffer>(fixedItems, new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = PoolSize,
            MaxActiveObjects = PoolSize
        });

        var dynamicItems = Enumerable.Range(0, PoolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _dynamicPool = new DynamicObjectPool<PooledBuffer>(
            () => new PooledBuffer(),
            dynamicItems,
            new PoolConfiguration<PooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize
            });

        _fixedCompleted = 0;
        _dynamicCompleted = 0;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        if (_fixedCompleted > 0)
        {
            var stats = _fixedPool.Statistics;
            if (stats.TotalObjectsRetrieved != _fixedCompleted || stats.TotalObjectsReturned != _fixedCompleted || stats.CurrentActiveObjects != 0)
            {
                throw new InvalidOperationException(
                    $"Fixed pool count mismatch: completed={_fixedCompleted}, retrieved={stats.TotalObjectsRetrieved}, returned={stats.TotalObjectsReturned}, active={stats.CurrentActiveObjects}");
            }
        }

        if (_dynamicCompleted > 0)
        {
            var stats = _dynamicPool.Statistics;
            if (stats.TotalObjectsRetrieved != _dynamicCompleted || stats.TotalObjectsReturned != _dynamicCompleted || stats.CurrentActiveObjects != 0)
            {
                throw new InvalidOperationException(
                    $"Dynamic pool count mismatch: completed={_dynamicCompleted}, retrieved={stats.TotalObjectsRetrieved}, returned={stats.TotalObjectsReturned}, active={stats.CurrentActiveObjects}");
            }
        }

        _fixedPool.Dispose();
        _dynamicPool.Dispose();
    }

    [Benchmark(Baseline = true)]
    public int MicrosoftExtensions_DefaultObjectPool()
    {
        var item = _msPool.Get();
        var id = item.Id;
        _msPool.Return(item);
        return id;
    }

    [Benchmark]
    public int Esox_FixedObjectPool_Sync()
    {
        var result = _fixedPool.GetObject();
        if (result.IsFailure)
        {
            throw new InvalidOperationException("Unexpected acquisition failure in fixed pool benchmark.");
        }

        using var lease = result.Unwrap();
        var id = lease.Unwrap().Id;
        _fixedCompleted++;
        return id;
    }

    [Benchmark]
    public int Esox_DynamicObjectPool_Sync()
    {
        var result = _dynamicPool.GetObject();
        if (result.IsFailure)
        {
            throw new InvalidOperationException("Unexpected acquisition failure in dynamic pool benchmark.");
        }

        using var lease = result.Unwrap();
        var id = lease.Unwrap().Id;
        _dynamicCompleted++;
        return id;
    }
}
