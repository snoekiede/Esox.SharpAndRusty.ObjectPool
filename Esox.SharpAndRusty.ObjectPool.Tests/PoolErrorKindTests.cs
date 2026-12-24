using System.Diagnostics;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.CircuitBreaker;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

public class PoolErrorKindTests
{
    [Fact]
    public async Task AllPoolErrorKinds_AreTaggedOnReturnedErrors()
    {
        // Exhausted
        using (var pool = new ObjectPool<int>([]))
        {
            var res = pool.GetObject();
            Assert.True(res.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.Exhausted, err.GetPoolErrorKind());
            Assert.True(err.IsRetryableInAsyncWait());
        }

        // CapacityReached (MaxActiveObjects)
        using (var pool = new ObjectPool<int>([1, 2], new PoolConfiguration<int> { MaxActiveObjects = 1 }))
        {
            using var held = pool.GetObject().Unwrap();
            var res = pool.GetObject();
            Assert.True(res.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.CapacityReached, err.GetPoolErrorKind());
            Assert.True(err.IsRetryableInAsyncWait());
        }

        // ValidationFailed
        using (var pool = new ObjectPool<int>([1], new PoolConfiguration<int>
        {
            ValidateOnReturn = true,
            ValidationFunction = _ => Error.New("bad")
        }))
        {
            var lease = pool.GetObject().Unwrap();
            var res = pool.ReturnObject(lease);
            Assert.True(res.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.ValidationFailed, err.GetPoolErrorKind());
            Assert.False(err.IsRetryableInAsyncWait());
        }

        // InvalidLease
        using (var pool = new ObjectPool<int>([1]))
        {
            var fake = new PoolModel<int>(1, pool);
            var res = pool.ReturnObject(fake);
            Assert.True(res.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.InvalidLease, err.GetPoolErrorKind());
        }

        // Timeout
        using (var pool = new ObjectPool<int>([]))
        {
            var res = await pool.GetObjectAsync(TimeSpan.FromMilliseconds(20));
            Assert.True(res.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.Timeout, err.GetPoolErrorKind());
        }

        // Disposed
        var disposedPool = new ObjectPool<int>([1]);
        disposedPool.Dispose();
        {
            var res = disposedPool.GetObject();
            Assert.True(res.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.Disposed, err.GetPoolErrorKind());
            Assert.False(err.IsRetryableInAsyncWait());
        }
    }

    [Fact]
    public async Task GetObjectAsync_WhenCircuitBreakerIsOpen_ReturnsImmediatelyWithoutWaitingForTimeout()
    {
        var config = new PoolConfiguration<object>
        {
            CircuitBreakerConfiguration = new CircuitBreakerConfiguration
            {
                FailureThreshold = 1,
                OpenDuration = TimeSpan.FromMinutes(1)
            }
        };
        await using var pool = new DynamicObjectPool<object>(() => new object(), config);
        pool.TripCircuitBreaker();

        var sw = Stopwatch.StartNew();
        var result = await pool.GetObjectAsync(timeout: TimeSpan.FromSeconds(5));
        sw.Stop();

        Assert.True(result.IsFailure);
        Assert.True(result.TryGetError(out var error));
        Assert.Equal(PoolErrorKind.CircuitBreakerOpen, error.GetPoolErrorKind());
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(1), $"Expected immediate return on open circuit breaker, but took {sw.Elapsed}.");
    }

    [Fact]
    public async Task GetObjectAsync_WhenFactoryThrows_ReturnsImmediatelyWithFactoryFailure()
    {
        var factoryCalls = 0;
        await using var pool = new DynamicObjectPool<object>(() =>
        {
            Interlocked.Increment(ref factoryCalls);
            throw new InvalidOperationException("Database unreachable");
        });

        var sw = Stopwatch.StartNew();
        var result = await pool.GetObjectAsync(timeout: TimeSpan.FromSeconds(5));
        sw.Stop();

        Assert.True(result.IsFailure);
        Assert.True(result.TryGetError(out var error));
        Assert.Equal(PoolErrorKind.FactoryFailure, error.GetPoolErrorKind());
        Assert.Equal(1, factoryCalls);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(1), $"Expected immediate return on factory failure, but took {sw.Elapsed}.");
    }

    [Theory]
    [InlineData(false, PoolErrorKind.Exhausted)]
    [InlineData(true, PoolErrorKind.CapacityReached)]
    public async Task GetObjectAsync_WhenExhaustedOrAtCapacity_StillWaitsAndSucceedsOnReturn(
        bool atCapacity, PoolErrorKind expectedError)
    {
        var config = new PoolConfiguration<int>
        {
            MaxPoolSize = 2,
            MaxActiveObjects = atCapacity ? 1 : 2
        };
        await using var pool = new ObjectPool<int>(atCapacity ? [1, 2] : [1], config);

        using var held = pool.GetObject().Unwrap();
        var unavailable = pool.GetObject();
        Assert.True(unavailable.TryGetError(out var error));
        Assert.Equal(expectedError, error.GetPoolErrorKind());

        var waitTask = pool.GetObjectAsync(timeout: TimeSpan.FromSeconds(30));
        Assert.False(waitTask.IsCompleted);

        held.Dispose();
        var acquired = await waitTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(acquired.IsSuccess);
        acquired.Unwrap().Dispose();
    }

    [Fact]
    public async Task QueryableObjectPool_InheritsObjectPoolAndAsyncDisposal()
    {
        await using var pool = new QueryableObjectPool<int>([1, 2, 3]);
        Assert.IsAssignableFrom<ObjectPool<int>>(pool);

        var metrics = pool.ExportMetrics();
        Assert.Equal("queryable", metrics["pool_type"]);
    }
}
