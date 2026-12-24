using BenchmarkDotNet.Attributes;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using MsObjectPool = Microsoft.Extensions.ObjectPool;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks.Benchmarks;

/// <summary>
/// Multi-threaded contention benchmarks using pre-spawned worker threads synchronized via barriers.
/// Pool capacity is sized to at least <see cref="Concurrency"/> so every acquisition succeeds,
/// preventing failed acquisitions from skewing timing results.
/// </summary>
public class ConcurrentPoolBenchmarks
{
    private const int OperationsPerThread = 256;

    public static IEnumerable<int> ConcurrencyLevels => BenchmarkRuntimeMode.ConcurrencyLevels;

    [ParamsSource(nameof(ConcurrencyLevels))]
    public int Concurrency { get; set; }

    private ConcurrentWorkerHarness _harness = null!;
    private MsObjectPool.ObjectPool<PooledBuffer> _msPool = null!;
    private ObjectPool<PooledBuffer> _fixedPool = null!;
    private DynamicObjectPool<PooledBuffer> _dynamicPool = null!;
    private QueryableObjectPool<PooledBuffer> _queryablePool = null!;

    private long _fixedCompleted;
    private long _dynamicCompleted;
    private long _queryableCompleted;

    [GlobalSetup]
    public void Setup()
    {
        var poolSize = Math.Max(64, Concurrency);
        _harness = new ConcurrentWorkerHarness(Concurrency);

        var provider = new MsObjectPool.DefaultObjectPoolProvider { MaximumRetained = poolSize };
        _msPool = provider.Create(new MsObjectPool.DefaultPooledObjectPolicy<PooledBuffer>());
        var warmup = new PooledBuffer[poolSize];
        for (var i = 0; i < poolSize; i++) warmup[i] = _msPool.Get();
        for (var i = 0; i < poolSize; i++) _msPool.Return(warmup[i]);

        var fixedItems = Enumerable.Range(0, poolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _fixedPool = new ObjectPool<PooledBuffer>(fixedItems, new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = poolSize,
            MaxActiveObjects = poolSize
        });

        var dynamicItems = Enumerable.Range(0, poolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _dynamicPool = new DynamicObjectPool<PooledBuffer>(
            () => new PooledBuffer(),
            dynamicItems,
            new PoolConfiguration<PooledBuffer>
            {
                MaxPoolSize = poolSize,
                MaxActiveObjects = poolSize
            });

        var queryableItems = Enumerable.Range(0, poolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _queryablePool = new QueryableObjectPool<PooledBuffer>(queryableItems, new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = poolSize,
            MaxActiveObjects = poolSize
        });

        _fixedCompleted = 0;
        _dynamicCompleted = 0;
        _queryableCompleted = 0;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        VerifyPoolStats("Fixed", _fixedPool, _fixedCompleted);
        VerifyPoolStats("Dynamic", _dynamicPool, _dynamicCompleted);
        VerifyPoolStats("Queryable", _queryablePool, _queryableCompleted);

        _harness.Dispose();
        _fixedPool.Dispose();
        _dynamicPool.Dispose();
        _queryablePool.Dispose();
    }

    private static void VerifyPoolStats(string name, ObjectPool<PooledBuffer> pool, long completed)
    {
        if (completed == 0) return;
        var stats = pool.Statistics;
        if (stats.TotalObjectsRetrieved != completed || stats.TotalObjectsReturned != completed || stats.CurrentActiveObjects != 0)
        {
            throw new InvalidOperationException(
                $"{name} concurrent count mismatch: completed={completed}, retrieved={stats.TotalObjectsRetrieved}, returned={stats.TotalObjectsReturned}, active={stats.CurrentActiveObjects}");
        }
    }

    [Benchmark(Baseline = true, OperationsPerInvoke = OperationsPerThread)]
    public void MicrosoftExtensions_DefaultObjectPool_Concurrent()
    {
        _harness.Run(() =>
        {
            for (var i = 0; i < OperationsPerThread; i++)
            {
                var item = _msPool.Get();
                _msPool.Return(item);
            }
        });
    }

    [Benchmark(OperationsPerInvoke = OperationsPerThread)]
    public void Esox_FixedObjectPool_Concurrent()
    {
        _harness.Run(() =>
        {
            var localCount = 0;
            for (var i = 0; i < OperationsPerThread; i++)
            {
                var result = _fixedPool.GetObject();
                if (result.IsFailure)
                {
                    throw new InvalidOperationException("Unexpected failure in fixed concurrent benchmark.");
                }

                using var lease = result.Unwrap();
                localCount++;
            }

            Interlocked.Add(ref _fixedCompleted, localCount);
        });
    }

    [Benchmark(OperationsPerInvoke = OperationsPerThread)]
    public void Esox_DynamicObjectPool_Concurrent()
    {
        _harness.Run(() =>
        {
            var localCount = 0;
            for (var i = 0; i < OperationsPerThread; i++)
            {
                var result = _dynamicPool.GetObject();
                if (result.IsFailure)
                {
                    throw new InvalidOperationException("Unexpected failure in dynamic concurrent benchmark.");
                }

                using var lease = result.Unwrap();
                localCount++;
            }

            Interlocked.Add(ref _dynamicCompleted, localCount);
        });
    }

    [Benchmark(OperationsPerInvoke = OperationsPerThread)]
    public void Esox_QueryableObjectPool_Concurrent()
    {
        _harness.Run(() =>
        {
            var localCount = 0;
            for (var i = 0; i < OperationsPerThread; i++)
            {
                var result = _queryablePool.GetObject();
                if (result.IsFailure)
                {
                    throw new InvalidOperationException("Unexpected failure in queryable concurrent benchmark.");
                }

                using var lease = result.Unwrap();
                localCount++;
            }

            Interlocked.Add(ref _queryableCompleted, localCount);
        });
    }
}
