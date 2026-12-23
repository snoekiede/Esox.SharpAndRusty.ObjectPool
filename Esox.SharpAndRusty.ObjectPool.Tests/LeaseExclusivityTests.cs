using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

public class LeaseExclusivityTests
{
    [Fact]
    public void ObjectPool_ExplicitReturnThenDispose_DoesNotReturnSecondLeaseObject()
    {
        var shared = new object();
        using var pool = new ObjectPool<object>([shared]);

        var first = pool.GetObject().Unwrap();
        Assert.True(pool.ReturnObject(first).IsSuccess);

        var second = pool.GetObject().Unwrap();
        Assert.Same(shared, second.Unwrap());

        // Disposing the already-returned first lease must NOT affect second's ownership.
        first.Dispose();

        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
        Assert.True(pool.GetObject().IsFailure);
        Assert.Throws<ObjectDisposedException>(() => first.Unwrap());

        // Returning second succeeds and restores availability.
        second.Dispose();
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
    }

    [Fact]
    public async Task ObjectPool_ExplicitAsyncReturnThenDispose_DoesNotReturnSecondLeaseObject()
    {
        var shared = new object();
        await using var pool = new ObjectPool<object>([shared]);

        var first = pool.GetObject().Unwrap();
        Assert.True((await pool.ReturnObjectAsync(first)).IsSuccess);

        var second = pool.GetObject().Unwrap();
        Assert.Same(shared, second.Unwrap());

        first.Dispose();
        Assert.True(pool.ReturnObject(first).IsFailure);
        Assert.True((await pool.ReturnObjectAsync(first)).IsFailure);

        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);

        second.Dispose();
        Assert.Equal(1, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task ObjectPool_DisposeThenExplicitReturns_DoesNotReturnSecondLeaseObject()
    {
        var shared = new object();
        await using var pool = new ObjectPool<object>([shared]);

        var first = pool.GetObject().Unwrap();
        first.Dispose();

        var second = pool.GetObject().Unwrap();
        Assert.Same(shared, second.Unwrap());

        Assert.True(pool.ReturnObject(first).IsFailure);
        Assert.True((await pool.ReturnObjectAsync(first)).IsFailure);

        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);

        second.Dispose();
        Assert.Equal(1, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task DynamicObjectPool_ExplicitReturnAndAsyncReturnThenDispose_PreservesExclusivity()
    {
        var shared = new object();
        await using var pool = new DynamicObjectPool<object>(() => new object(), [shared]);

        // Sync return -> reacquire -> dispose stale lease
        var first = pool.GetObject().Unwrap();
        Assert.True(pool.ReturnObject(first).IsSuccess);

        var second = pool.GetObject().Unwrap();
        Assert.Same(shared, second.Unwrap());

        first.Dispose();
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);

        // Async return -> reacquire -> dispose stale lease
        Assert.True((await pool.ReturnObjectAsync(second)).IsSuccess);

        var third = pool.GetObject().Unwrap();
        Assert.Same(shared, third.Unwrap());

        second.Dispose();
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);

        third.Dispose();
        Assert.Equal(1, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task QueryableObjectPool_ExplicitReturnAndAsyncReturnThenDispose_PreservesExclusivity()
    {
        var shared = new object();
        using var pool = new QueryableObjectPool<object>([shared]);

        var first = pool.GetObject(x => ReferenceEquals(x, shared)).Unwrap();
        Assert.True(pool.ReturnObject(first).IsSuccess);

        var second = pool.GetObject().Unwrap();
        Assert.Same(shared, second.Unwrap());

        first.Dispose();
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);

        Assert.True((await pool.ReturnObjectAsync(second)).IsSuccess);

        Assert.True(pool.TryGetObject(out var third).IsSuccess);
        Assert.Same(shared, third!.Unwrap());

        second.Dispose();
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);

        third.Dispose();
        Assert.Equal(1, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task ForgedPoolModel_CannotReturnAnotherLeasesActiveObject()
    {
        var shared = new object();
        await using var pool = new ObjectPool<object>([shared]);

        using var activeLease = pool.GetObject().Unwrap();
        var forged = new PoolModel<object>(shared, pool);

        // Forged model has no valid lease ID and must not release activeLease's object.
        Assert.True(pool.ReturnObject(forged).IsFailure);
        Assert.True((await pool.ReturnObjectAsync(forged)).IsFailure);
        forged.Dispose();

        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
    }

    [Fact]
    public async Task ConcurrentReturnAndDisposeRace_SucceedsExactlyOnce()
    {
        var shared = new object();
        await using var pool = new ObjectPool<object>([shared]);

        for (var round = 0; round < 50; round++)
        {
            var lease = pool.GetObject().Unwrap();
            using var barrier = new Barrier(3);
            var returnSuccesses = 0;

            var t1 = Task.Factory.StartNew(() =>
            {
                barrier.SignalAndWait();
                if (pool.ReturnObject(lease).IsSuccess)
                {
                    Interlocked.Increment(ref returnSuccesses);
                }
            }, TaskCreationOptions.LongRunning);

            var t2 = Task.Factory.StartNew(async () =>
            {
                barrier.SignalAndWait();
                if ((await pool.ReturnObjectAsync(lease)).IsSuccess)
                {
                    Interlocked.Increment(ref returnSuccesses);
                }
            }, TaskCreationOptions.LongRunning).Unwrap();

            var t3 = Task.Factory.StartNew(() =>
            {
                barrier.SignalAndWait();
                lease.Dispose();
            }, TaskCreationOptions.LongRunning);

            await Task.WhenAll(t1, t2, t3);

            // Exactly one return happened (either t1, t2, or t3 via Dispose), never more than one.
            Assert.True(returnSuccesses <= 1);
            Assert.Equal(1, pool.AvailableObjectCount);
            Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        }
    }
}
