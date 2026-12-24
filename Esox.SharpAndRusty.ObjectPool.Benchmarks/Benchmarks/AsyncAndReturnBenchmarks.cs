using BenchmarkDotNet.Attributes;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks.Benchmarks;

/// <summary>
/// Compares synchronous vs asynchronous return paths, immediate async acquisition,
/// <c>await using</c> lease disposal, and asynchronous acquisition under genuine waiter-queue contention.
/// </summary>
public class AsyncAndReturnBenchmarks
{
    private ObjectPool<PooledBuffer> _pool = null!;
    private ObjectPool<PooledBuffer> _contendedPool = null!;
    private long _completed;
    private long _contendedCompleted;

    [GlobalSetup]
    public void Setup()
    {
        var items = Enumerable.Range(0, 64).Select(i => new PooledBuffer { Id = i }).ToList();
        _pool = new ObjectPool<PooledBuffer>(items, new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = 64,
            MaxActiveObjects = 64
        });

        _contendedPool = new ObjectPool<PooledBuffer>([new PooledBuffer { Id = 1 }], new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = 1,
            MaxActiveObjects = 1,
            DefaultTimeout = TimeSpan.FromSeconds(5)
        });

        _completed = 0;
        _contendedCompleted = 0;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        if (_completed > 0)
        {
            var stats = _pool.Statistics;
            if (stats.TotalObjectsRetrieved != _completed || stats.TotalObjectsReturned != _completed || stats.CurrentActiveObjects != 0)
            {
                throw new InvalidOperationException(
                    $"Async/return count mismatch: completed={_completed}, retrieved={stats.TotalObjectsRetrieved}, returned={stats.TotalObjectsReturned}, active={stats.CurrentActiveObjects}");
            }
        }

        if (_contendedCompleted > 0)
        {
            var stats = _contendedPool.Statistics;
            if (stats.TotalObjectsRetrieved != _contendedCompleted || stats.TotalObjectsReturned != _contendedCompleted || stats.CurrentActiveObjects != 0)
            {
                throw new InvalidOperationException(
                    $"Contended async count mismatch: completed={_contendedCompleted}, retrieved={stats.TotalObjectsRetrieved}, returned={stats.TotalObjectsReturned}, active={stats.CurrentActiveObjects}");
            }
        }

        _pool.Dispose();
        _contendedPool.Dispose();
    }

    [Benchmark(Baseline = true)]
    public int Sync_GetAndReturn_Explicit()
    {
        var result = _pool.GetObject();
        if (result.IsFailure) throw new InvalidOperationException("Unexpected failure.");

        var lease = result.Unwrap();
        var id = lease.Unwrap().Id;
        var ret = _pool.ReturnObject(lease);
        if (ret.IsFailure) throw new InvalidOperationException("Unexpected return failure.");

        _completed++;
        return id;
    }

    [Benchmark]
    public int Sync_GetAndUsingDispose()
    {
        var result = _pool.GetObject();
        if (result.IsFailure) throw new InvalidOperationException("Unexpected failure.");

        using var lease = result.Unwrap();
        _completed++;
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public async ValueTask<int> Async_GetImmediate_AndReturnObjectAsync()
    {
        var result = await _pool.GetObjectAsync().ConfigureAwait(false);
        if (result.IsFailure) throw new InvalidOperationException("Unexpected failure.");

        var lease = result.Unwrap();
        var id = lease.Unwrap().Id;
        var ret = await _pool.ReturnObjectAsync(lease).ConfigureAwait(false);
        if (ret.IsFailure) throw new InvalidOperationException("Unexpected return failure.");

        _completed++;
        return id;
    }

    [Benchmark]
    public async ValueTask<int> Async_GetImmediate_AndAwaitUsing()
    {
        var result = await _pool.GetObjectAsync().ConfigureAwait(false);
        if (result.IsFailure) throw new InvalidOperationException("Unexpected failure.");

        await using var lease = result.Unwrap();
        _completed++;
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public async Task<int> Async_GetUnderGenuineContention_WaiterHandOff()
    {
        // Hold the sole object so GetObjectAsync genuinely suspends on AsyncWaiterQueue.
        var holderResult = _contendedPool.GetObject();
        if (holderResult.IsFailure) throw new InvalidOperationException("Unexpected holder failure.");
        var holder = holderResult.Unwrap();

        var waiterTask = _contendedPool.GetObjectAsync(TimeSpan.FromSeconds(5));

        // Release holder synchronously after waiter has registered on AsyncWaiterQueue, waking the waiter.
        holder.Dispose();

        var acquiredResult = await waiterTask.ConfigureAwait(false);
        if (acquiredResult.IsFailure) throw new InvalidOperationException("Unexpected contended waiter failure.");

        await using var lease = acquiredResult.Unwrap();
        _contendedCompleted += 2;
        return lease.Unwrap().Id;
    }
}
