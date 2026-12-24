using System.Runtime.CompilerServices;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Disposal;

/// <summary>
/// Regression tests verifying that <see cref="PoolModel{T}"/> does not rely on finalization
/// and that garbage collection of an abandoned lease wrapper can never break resource exclusivity,
/// dispose a still-referenced resource, run user callbacks on the finalizer thread, or violate capacity limits.
/// </summary>
public class AbandonedLeaseOwnershipTests
{
    private static void CollectUntilDead(WeakReference weakRef)
    {
        for (var i = 0; i < 6 && weakRef.IsAlive; i++)
        {
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference AcquireUnwrapAndDropLease(
        ObjectPool<InstrumentedPooledResource> pool,
        out InstrumentedPooledResource resource)
    {
        var lease = pool.GetObject().Unwrap();
        resource = lease.Unwrap();
        return new WeakReference(lease);
    }

    [Fact]
    public void AbandonedLease_CannotMakeUnderlyingResourceAvailableToAnotherConsumer()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        using var pool = new ObjectPool<InstrumentedPooledResource>([resource], new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 1,
            MaxActiveObjects = 1
        });

        var leaseRef = AcquireUnwrapAndDropLease(pool, out var unwrapped);
        Assert.Same(resource, unwrapped);

        CollectUntilDead(leaseRef);
        Assert.False(leaseRef.IsAlive);

        // The resource must NOT have been returned to the pool, and capacity must remain accounted for.
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(0, pool.Statistics.TotalObjectsReturned);

        var secondAttempt = pool.GetObject();
        Assert.True(secondAttempt.IsFailure);
        Assert.True(secondAttempt.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.CapacityReached, err.GetPoolErrorKind());

        Assert.False(unwrapped.IsDisposed);
        GC.KeepAlive(unwrapped);
    }

    [Fact]
    public void StronglyReferencedResource_RemainsUndisposedWhenLeaseWrapperIsCollected()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        using var pool = new DynamicObjectPool<InstrumentedPooledResource>(
            () => tracker.Create(),
            [resource],
            new PoolConfiguration<InstrumentedPooledResource>
            {
                MaxPoolSize = 1,
                MaxActiveObjects = 2
            });

        var leaseRef = AcquireUnwrapAndDropLease(pool, out var unwrapped);
        Assert.Same(resource, unwrapped);

        // Even after pool disposal + forced GC, the strongly referenced resource must not be disposed.
        pool.Dispose();
        CollectUntilDead(leaseRef);

        Assert.False(leaseRef.IsAlive);
        Assert.False(unwrapped.IsDisposed);
        Assert.Equal(0, unwrapped.TotalDisposeCount);
        GC.KeepAlive(unwrapped);
    }

    [Fact]
    public void ForcedGC_DoesNotInvokeValidationCallbacksOrLifecycleHooks()
    {
        var tracker = new InstrumentedResourceTracker();
        var validationCalls = 0;
        var returnHookCalls = 0;
        var disposeHookCalls = 0;

        using var pool = new DynamicObjectPool<InstrumentedPooledResource>(
            () => tracker.Create(),
            new PoolConfiguration<InstrumentedPooledResource>
            {
                MaxPoolSize = 2,
                MaxActiveObjects = 2,
                ValidateOnReturn = true,
                ValidationFunction = _ =>
                {
                    Interlocked.Increment(ref validationCalls);
                    return Unit.Value;
                },
                LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
                {
                    OnReturn = _ => Interlocked.Increment(ref returnHookCalls),
                    OnDispose = _ => Interlocked.Increment(ref disposeHookCalls)
                }
            });

        var leaseRef = AcquireUnwrapAndDropLease(pool, out var unwrapped);

        CollectUntilDead(leaseRef);

        Assert.False(leaseRef.IsAlive);
        Assert.Equal(0, validationCalls);
        Assert.Equal(0, returnHookCalls);
        Assert.Equal(0, disposeHookCalls);
        Assert.False(unwrapped.IsDisposed);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
        GC.KeepAlive(unwrapped);
    }

    [Fact]
    public void AbandonedLease_RetainsCapacityAccountingWithoutViolatingMaxActiveObjects()
    {
        var tracker = new InstrumentedResourceTracker();
        using var pool = new DynamicObjectPool<InstrumentedPooledResource>(
            () => tracker.Create(),
            new PoolConfiguration<InstrumentedPooledResource>
            {
                MaxPoolSize = 2,
                MaxActiveObjects = 2
            });

        var leaseRef = AcquireUnwrapAndDropLease(pool, out var abandonedResource);
        CollectUntilDead(leaseRef);
        Assert.False(leaseRef.IsAlive);

        // One slot is occupied by the abandoned lease; only 1 additional slot may be acquired.
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
        using var secondLease = pool.GetObject().Unwrap();
        Assert.Equal(2, pool.Statistics.CurrentActiveObjects);

        var thirdAttempt = pool.GetObject();
        Assert.True(thirdAttempt.IsFailure);
        Assert.True(thirdAttempt.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.CapacityReached, err.GetPoolErrorKind());

        GC.KeepAlive(abandonedResource);
    }

    [Fact(Timeout = 10_000)]
    public async Task NormalSyncAndAsyncDisposal_ReturnResourceExactlyOnce_AndConcurrentReturnRemainsSafe()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        var returnHookCount = 0;

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(
            () => tracker.Create(),
            [resource],
            new PoolConfiguration<InstrumentedPooledResource>
            {
                MaxPoolSize = 2,
                MaxActiveObjects = 2,
                LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
                {
                    OnReturn = _ => Interlocked.Increment(ref returnHookCount),
                    OnReturnAsync = _ =>
                    {
                        Interlocked.Increment(ref returnHookCount);
                        return Task.CompletedTask;
                    }
                }
            });

        // 1. Normal sync Dispose
        using (var lease = pool.GetObject().Unwrap())
        {
            Assert.Same(resource, lease.Unwrap());
        }
        Assert.Equal(1, returnHookCount);
        Assert.Equal(1, pool.AvailableObjectCount);

        // 2. Normal async DisposeAsync
        await using (var lease = (await pool.GetObjectAsync()).Unwrap())
        {
            Assert.Same(resource, lease.Unwrap());
        }
        Assert.Equal(2, returnHookCount);
        Assert.Equal(1, pool.AvailableObjectCount);

        // 3. Concurrent explicit return + sync Dispose + async DisposeAsync
        var contendedLease = pool.GetObject().Unwrap();
        using var barrier = new Barrier(3);
        var t1 = Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            contendedLease.Dispose();
        }, TaskCreationOptions.LongRunning);
        var t2 = Task.Factory.StartNew(async () =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            await contendedLease.DisposeAsync();
        }, TaskCreationOptions.LongRunning).Unwrap();
        var t3 = Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            _ = pool.ReturnObject(contendedLease);
        }, TaskCreationOptions.LongRunning);

        await Task.WhenAll(t1, t2, t3).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(3, returnHookCount);
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Throws<ObjectDisposedException>(() => contendedLease.Unwrap());

        // 4. Stale lease disposal cannot affect subsequent acquisition
        using var nextLease = pool.GetObject().Unwrap();
        Assert.Same(resource, nextLease.Unwrap());
        contendedLease.Dispose();
        await contendedLease.DisposeAsync();
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
        Assert.False(resource.IsDisposed);

        nextLease.Dispose();
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }
}
