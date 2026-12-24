using BenchmarkDotNet.Attributes;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.Types;
using MsObjectPool = Microsoft.Extensions.ObjectPool;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks.Benchmarks;

/// <summary>
/// Measures on-demand factory creation cost when no pre-existing pooled object is available.
/// </summary>
public class DynamicFactoryCreationBenchmarks
{
    private MsObjectPool.ObjectPool<PooledBuffer> _msEmptyPool = null!;
    private DynamicObjectPool<PooledBuffer> _dynamicFactoryOnlyPool = null!;
    private long _createdCount;

    [GlobalSetup]
    public void Setup()
    {
        // MaximumRetained = 0 ensures every Get() invokes the policy's Create().
        var provider = new MsObjectPool.DefaultObjectPoolProvider { MaximumRetained = 0 };
        _msEmptyPool = provider.Create(new MsObjectPool.DefaultPooledObjectPolicy<PooledBuffer>());

        // ValidateOnReturn always fails so each returned item is retired and every GetObject() invokes the factory.
        _dynamicFactoryOnlyPool = new DynamicObjectPool<PooledBuffer>(
            () => new PooledBuffer(),
            new PoolConfiguration<PooledBuffer>
            {
                MaxPoolSize = 1,
                MaxActiveObjects = 16,
                ValidateOnReturn = true,
                ValidationFunction = _ => ExtendedResult<Unit, Error>.Err(Error.New("force-create"))
            });

        _createdCount = 0;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        if (_createdCount > 0)
        {
            var stats = _dynamicFactoryOnlyPool.Statistics;
            if (stats.TotalObjectsRetrieved != _createdCount || stats.CurrentActiveObjects != 0)
            {
                throw new InvalidOperationException(
                    $"Factory creation count mismatch: expected={_createdCount}, retrieved={stats.TotalObjectsRetrieved}, active={stats.CurrentActiveObjects}");
            }
        }

        _dynamicFactoryOnlyPool.Dispose();
    }

    [Benchmark(Baseline = true)]
    public PooledBuffer Direct_NewPooledBuffer()
    {
        return new PooledBuffer();
    }

    [Benchmark]
    public int MicrosoftExtensions_ColdCreate_AndDiscard()
    {
        var item = _msEmptyPool.Get();
        var id = item.Id;
        _msEmptyPool.Return(item);
        return id;
    }

    [Benchmark]
    public int Esox_DynamicObjectPool_ColdCreate_AndRetire()
    {
        var result = _dynamicFactoryOnlyPool.GetObject();
        if (result.IsFailure)
        {
            throw new InvalidOperationException("Unexpected failure during dynamic factory creation benchmark.");
        }

        using var lease = result.Unwrap();
        var id = lease.Unwrap().Id;
        _createdCount++;
        return id;
    }
}
