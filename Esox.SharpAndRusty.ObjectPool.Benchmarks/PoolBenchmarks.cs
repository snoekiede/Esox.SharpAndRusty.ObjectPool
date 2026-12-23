using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Order;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.Types;
using MsObjectPool = Microsoft.Extensions.ObjectPool;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks;

public sealed class PooledBuffer
{
    public int Id { get; set; }
    public byte[] Data { get; } = new byte[256];
}

[MemoryDiagnoser]
[Orderer(SummaryOrderPolicy.FastestToSlowest)]
public class SingleThreadedRentReturnBenchmarks
{
    private const int PoolSize = 64;

    private MsObjectPool.ObjectPool<PooledBuffer> _msPool = null!;
    private ObjectPool<PooledBuffer> _objectPool = null!;
    private DynamicObjectPool<PooledBuffer> _dynamicPool = null!;
    private DynamicObjectPool<PooledBuffer> _dynamicPoolWithValidationAndHooks = null!;
    private QueryableObjectPool<PooledBuffer> _queryablePool = null!;

    [GlobalSetup]
    public void Setup()
    {
        var provider = new MsObjectPool.DefaultObjectPoolProvider { MaximumRetained = PoolSize };
        _msPool = provider.Create(new MsObjectPool.DefaultPooledObjectPolicy<PooledBuffer>());

        // Pre-warm MS pool
        var warmup = new PooledBuffer[PoolSize];
        for (var i = 0; i < PoolSize; i++) warmup[i] = _msPool.Get();
        for (var i = 0; i < PoolSize; i++) _msPool.Return(warmup[i]);

        var initialForObjectPool = Enumerable.Range(0, PoolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _objectPool = new ObjectPool<PooledBuffer>(initialForObjectPool, new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = PoolSize,
            MaxActiveObjects = PoolSize
        });

        var initialForDynamic = Enumerable.Range(0, PoolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _dynamicPool = new DynamicObjectPool<PooledBuffer>(
            () => new PooledBuffer(),
            initialForDynamic,
            new PoolConfiguration<PooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize
            });

        var initialForDynamicHooks = Enumerable.Range(0, PoolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _dynamicPoolWithValidationAndHooks = new DynamicObjectPool<PooledBuffer>(
            () => new PooledBuffer(),
            initialForDynamicHooks,
            new PoolConfiguration<PooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize,
                ValidateOnReturn = true,
                ValidationFunction = _ => Unit.Value,
                LifecycleHooks = new LifecycleHooks<PooledBuffer>
                {
                    OnAcquire = _ => { },
                    OnReturn = _ => { }
                }
            });

        var initialForQueryable = Enumerable.Range(0, PoolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _queryablePool = new QueryableObjectPool<PooledBuffer>(initialForQueryable, new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = PoolSize,
            MaxActiveObjects = PoolSize
        });
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _objectPool.Dispose();
        _dynamicPool.Dispose();
        _dynamicPoolWithValidationAndHooks.Dispose();
        _queryablePool.Dispose();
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
    public int Esox_ObjectPool()
    {
        using var lease = _objectPool.GetObject().Unwrap();
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int Esox_DynamicObjectPool()
    {
        using var lease = _dynamicPool.GetObject().Unwrap();
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int Esox_DynamicObjectPool_ValidationAndHooks()
    {
        using var lease = _dynamicPoolWithValidationAndHooks.GetObject().Unwrap();
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int Esox_QueryableObjectPool()
    {
        using var lease = _queryablePool.GetObject().Unwrap();
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public async Task<int> Esox_ObjectPool_Async()
    {
        var lease = (await _objectPool.GetObjectAsync()).Unwrap();
        var id = lease.Unwrap().Id;
        await _objectPool.ReturnObjectAsync(lease);
        return id;
    }
}

[MemoryDiagnoser]
[Orderer(SummaryOrderPolicy.FastestToSlowest)]
public class ConcurrentContentionBenchmarks
{
    private const int PoolSize = 64;
    private const int OperationsPerThread = 250;

    [Params(4, 8)]
    public int Concurrency { get; set; }

    private MsObjectPool.ObjectPool<PooledBuffer> _msPool = null!;
    private ObjectPool<PooledBuffer> _objectPool = null!;
    private DynamicObjectPool<PooledBuffer> _dynamicPool = null!;
    private QueryableObjectPool<PooledBuffer> _queryablePool = null!;

    [GlobalSetup]
    public void Setup()
    {
        var provider = new MsObjectPool.DefaultObjectPoolProvider { MaximumRetained = PoolSize };
        _msPool = provider.Create(new MsObjectPool.DefaultPooledObjectPolicy<PooledBuffer>());

        var initialForObjectPool = Enumerable.Range(0, PoolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _objectPool = new ObjectPool<PooledBuffer>(initialForObjectPool, new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = PoolSize,
            MaxActiveObjects = PoolSize
        });

        var initialForDynamic = Enumerable.Range(0, PoolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _dynamicPool = new DynamicObjectPool<PooledBuffer>(
            () => new PooledBuffer(),
            initialForDynamic,
            new PoolConfiguration<PooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize
            });

        var initialForQueryable = Enumerable.Range(0, PoolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _queryablePool = new QueryableObjectPool<PooledBuffer>(initialForQueryable, new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = PoolSize,
            MaxActiveObjects = PoolSize
        });
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _objectPool.Dispose();
        _dynamicPool.Dispose();
        _queryablePool.Dispose();
    }

    [Benchmark(Baseline = true)]
    public void MicrosoftExtensions_DefaultObjectPool_Concurrent()
    {
        Parallel.For(0, Concurrency, _ =>
        {
            for (var i = 0; i < OperationsPerThread; i++)
            {
                var item = _msPool.Get();
                _msPool.Return(item);
            }
        });
    }

    [Benchmark]
    public void Esox_ObjectPool_Concurrent()
    {
        Parallel.For(0, Concurrency, _ =>
        {
            for (var i = 0; i < OperationsPerThread; i++)
            {
                var result = _objectPool.GetObject();
                if (result.IsSuccess)
                {
                    result.Unwrap().Dispose();
                }
            }
        });
    }

    [Benchmark]
    public void Esox_DynamicObjectPool_Concurrent()
    {
        Parallel.For(0, Concurrency, _ =>
        {
            for (var i = 0; i < OperationsPerThread; i++)
            {
                var result = _dynamicPool.GetObject();
                if (result.IsSuccess)
                {
                    result.Unwrap().Dispose();
                }
            }
        });
    }

    [Benchmark]
    public void Esox_QueryableObjectPool_Concurrent()
    {
        Parallel.For(0, Concurrency, _ =>
        {
            for (var i = 0; i < OperationsPerThread; i++)
            {
                var result = _queryablePool.GetObject();
                if (result.IsSuccess)
                {
                    result.Unwrap().Dispose();
                }
            }
        });
    }
}
