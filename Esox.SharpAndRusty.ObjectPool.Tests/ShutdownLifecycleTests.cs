using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

/// <summary>
/// Deterministic regression tests for thread-safe shutdown and disposal lifecycle management
/// across ObjectPool, DynamicObjectPool, and QueryableObjectPool.
/// </summary>
public class ShutdownLifecycleTests
{
    private sealed class TrackedResource : IDisposable, IAsyncDisposable
    {
        private int _syncDisposeCount;
        private int _asyncDisposeCount;

        public int SyncDisposeCount => Volatile.Read(ref _syncDisposeCount);
        public int AsyncDisposeCount => Volatile.Read(ref _asyncDisposeCount);
        public int TotalDisposeCount => SyncDisposeCount + AsyncDisposeCount;
        public bool IsDisposed => TotalDisposeCount > 0;

        public void Dispose() => Interlocked.Increment(ref _syncDisposeCount);

        public async ValueTask DisposeAsync()
        {
            await Task.Yield();
            Interlocked.Increment(ref _asyncDisposeCount);
        }
    }

    [Fact]
    public async Task ConcurrentDispose_RetiresEveryResourceExactlyOnce()
    {
        const int resourceCount = 20;
        const int callers = 12;
        var resources = Enumerable.Range(0, resourceCount).Select(_ => new TrackedResource()).ToList();
        var pool = new ObjectPool<TrackedResource>(resources);

        using var barrier = new Barrier(callers);
        var tasks = Enumerable.Range(0, callers).Select(_ => Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait();
            pool.Dispose();
        }, TaskCreationOptions.LongRunning)).ToArray();

        await Task.WhenAll(tasks);

        Assert.True(pool.GetObject().IsFailure);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.All(resources, r => Assert.Equal(1, r.TotalDisposeCount));
    }

    [Fact]
    public async Task ConcurrentDisposeAsync_RetiresEveryResourceExactlyOnce()
    {
        const int resourceCount = 20;
        const int callers = 12;
        var resources = Enumerable.Range(0, resourceCount).Select(_ => new TrackedResource()).ToList();
        var pool = new ObjectPool<TrackedResource>(resources);

        using var barrier = new Barrier(callers);
        var tasks = Enumerable.Range(0, callers).Select(_ => Task.Factory.StartNew(async () =>
        {
            barrier.SignalAndWait();
            await pool.DisposeAsync();
        }, TaskCreationOptions.LongRunning).Unwrap()).ToArray();

        await Task.WhenAll(tasks);

        Assert.True(pool.GetObject().IsFailure);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.All(resources, r => Assert.Equal(1, r.AsyncDisposeCount));
        Assert.All(resources, r => Assert.Equal(0, r.SyncDisposeCount));
    }

    [Fact]
    public async Task ConcurrentDisposeAndDisposeAsync_IdempotentAndExactlyOnceRetirement()
    {
        const int resourceCount = 20;
        const int callers = 12;
        var resources = Enumerable.Range(0, resourceCount).Select(_ => new TrackedResource()).ToList();
        var pool = new DynamicObjectPool<TrackedResource>(() => new TrackedResource(), resources);

        using var barrier = new Barrier(callers);
        var tasks = Enumerable.Range(0, callers).Select(i => Task.Factory.StartNew(async () =>
        {
            barrier.SignalAndWait();
            if (i % 2 == 0)
            {
                pool.Dispose();
            }
            else
            {
                await pool.DisposeAsync();
            }
        }, TaskCreationOptions.LongRunning).Unwrap()).ToArray();

        await Task.WhenAll(tasks);

        Assert.True(pool.GetObject().IsFailure);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.All(resources, r => Assert.Equal(1, r.TotalDisposeCount));
    }

    [Fact]
    public async Task ShutdownDuringFactoryExecution_RetiresCreatedResourceOnceAndFailsAcquisition()
    {
        using var enteredFactory = new ManualResetEventSlim(false);
        using var allowFactoryExit = new ManualResetEventSlim(false);
        TrackedResource? createdDuringShutdown = null;

        var pool = new DynamicObjectPool<TrackedResource>(() =>
        {
            enteredFactory.Set();
            allowFactoryExit.Wait(TimeSpan.FromSeconds(5));
            createdDuringShutdown = new TrackedResource();
            return createdDuringShutdown;
        });

        var getTask = Task.Run(() => pool.GetObject());

        // Wait until GetObject is deterministically blocked inside the factory.
        Assert.True(enteredFactory.Wait(TimeSpan.FromSeconds(5)));

        // Start and complete shutdown while factory is in flight.
        await pool.DisposeAsync();
        Assert.True(pool.GetObject().IsFailure);

        // Release factory; the newly created resource must be retired once and never leased or pooled.
        allowFactoryExit.Set();
        var result = await getTask;

        Assert.True(result.IsFailure);
        Assert.True(result.TryGetError(out var error));
        Assert.Equal(PoolErrorKind.Disposed, error.GetPoolErrorKind());
        Assert.NotNull(createdDuringShutdown);
        Assert.Equal(1, createdDuringShutdown!.TotalDisposeCount);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
    }

    [Fact]
    public async Task ShutdownDuringAsyncValidation_RetiresResourceOnceWithoutReintroducing()
    {
        var enteredValidation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowValidationComplete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var resource = new TrackedResource();
        var config = new PoolConfiguration<TrackedResource>
        {
            ValidateOnReturn = true,
            UseAsyncDisposal = true,
            AsyncValidationFunction = async _ =>
            {
                enteredValidation.TrySetResult();
                await allowValidationComplete.Task;
                return Unit.Value;
            }
        };

        var pool = new DynamicObjectPool<TrackedResource>(() => new TrackedResource(), [resource], config);
        var lease = pool.GetObject().Unwrap();

        var returnTask = pool.ReturnObjectAsync(lease).AsTask();

        // Wait until ReturnObjectAsync is paused inside AsyncValidationFunction.
        await enteredValidation.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Dispose pool while async validation is in flight.
        await pool.DisposeAsync();
        Assert.False(resource.IsDisposed);

        // Allow validation to succeed; resource must still be retired (not pushed to AvailableObjects).
        allowValidationComplete.TrySetResult();
        var returnResult = await returnTask;

        Assert.True(returnResult.IsSuccess);
        Assert.Equal(1, resource.AsyncDisposeCount);
        Assert.Equal(0, resource.SyncDisposeCount);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
    }

    [Fact]
    public async Task ShutdownDuringWarmUp_CancelsWarmUpAndRetiresAllCreatedResourcesOnce()
    {
        var firstFactoryEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseFactory = new ManualResetEventSlim(false);
        var created = new ConcurrentBag<TrackedResource>();
        var factoryCalls = 0;

        await using var pool = new DynamicObjectPool<TrackedResource>(() =>
        {
            if (Interlocked.Increment(ref factoryCalls) == 1)
            {
                firstFactoryEntered.TrySetResult();
                releaseFactory.Wait();
            }
            var r = new TrackedResource();
            created.Add(r);
            return r;
        }, new PoolConfiguration<TrackedResource> { MaxPoolSize = 16 });

        var warmupTask = pool.WarmUpAsync(8);

        Task disposeTask;
        try
        {
            await firstFactoryEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Initiate shutdown while warm-up batch is in flight.
            disposeTask = pool.DisposeAsync().AsTask();
        }
        finally
        {
            releaseFactory.Set();
            await warmupTask.WaitAsync(TimeSpan.FromSeconds(30));
        }

        await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));
        var warmupResult = await warmupTask;

        Assert.True(warmupResult.IsFailure);
        Assert.True(warmupResult.TryGetError(out var error));
        Assert.Equal(PoolErrorKind.Disposed, error.GetPoolErrorKind());
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.NotEmpty(created);
        Assert.All(created, r => Assert.Equal(1, r.TotalDisposeCount));
    }

    [Fact]
    public async Task ShutdownDuringBackgroundEviction_WaitsCleanlyAndRetiresEveryResourceOnce()
    {
        using var enteredEvictionPredicate = new ManualResetEventSlim(false);
        using var allowEvictionContinue = new ManualResetEventSlim(false);

        var r1 = new TrackedResource();
        var r2 = new TrackedResource();

        var config = new PoolConfiguration<TrackedResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EvictionInterval = TimeSpan.FromMilliseconds(15),
                DisposeEvictedObjects = true,
                EnableBackgroundEviction = true,
                CustomEvictionPredicate = (obj, _) =>
                {
                    enteredEvictionPredicate.Set();
                    allowEvictionContinue.Wait(TimeSpan.FromSeconds(5));
                    return ReferenceEquals(obj, r1);
                }
            }
        };

        var pool = new DynamicObjectPool<TrackedResource>(() => new TrackedResource(), [r1, r2], config);

        // Wait until the background eviction timer callback is paused inside CustomEvictionPredicate.
        Assert.True(enteredEvictionPredicate.Wait(TimeSpan.FromSeconds(5)));

        // Start DisposeAsync while background eviction is in flight; it must wait cleanly before completing.
        var disposeTask = pool.DisposeAsync().AsTask();

        // Release the eviction callback.
        allowEvictionContinue.Set();

        await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(pool.GetObject().IsFailure);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, r1.TotalDisposeCount);
        Assert.Equal(1, r2.TotalDisposeCount);
    }

    [Fact]
    public async Task ShutdownWithOutstandingLeases_DoesNotDisposeActiveAndRetiresOnReturn()
    {
        var r1 = new TrackedResource();
        var r2 = new TrackedResource();
        var r3 = new TrackedResource();
        var pool = new ObjectPool<TrackedResource>([r1, r2, r3]);

        // Acquire two leases, leaving one available in the pool.
        var lease1 = pool.GetObject().Unwrap();
        var lease2 = pool.GetObject().Unwrap();
        var active1 = lease1.Unwrap();
        var active2 = lease2.Unwrap();
        var available = new[] { r1, r2, r3 }.Single(r => !ReferenceEquals(r, active1) && !ReferenceEquals(r, active2));

        // Shutdown synchronously.
        pool.Dispose();

        // Available resource retired immediately; active leases untouched while held.
        Assert.Equal(1, available.TotalDisposeCount);
        Assert.Equal(0, active1.TotalDisposeCount);
        Assert.Equal(0, active2.TotalDisposeCount);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(2, pool.Statistics.CurrentActiveObjects);

        // Return first lease via Dispose() -> retired synchronously, not reintroduced.
        lease1.Dispose();
        Assert.Equal(1, active1.SyncDisposeCount);
        Assert.Equal(0, active1.AsyncDisposeCount);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);

        // Return second lease via ReturnObjectAsync() -> retired asynchronously, not reintroduced.
        var asyncReturn = await pool.ReturnObjectAsync(lease2);
        Assert.True(asyncReturn.IsSuccess);
        Assert.Equal(1, active2.AsyncDisposeCount);
        Assert.Equal(0, active2.SyncDisposeCount);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        // Attempting to return an already-returned or forged lease after shutdown fails with Disposed.
        var secondReturn = pool.ReturnObject(lease2);
        Assert.True(secondReturn.IsFailure);
        Assert.True(secondReturn.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.Disposed, err.GetPoolErrorKind());

        var forgedReturn = pool.ReturnObject(new PoolModel<TrackedResource>(new TrackedResource(), pool));
        Assert.True(forgedReturn.IsFailure);
        Assert.True(forgedReturn.TryGetError(out var forgedErr));
        Assert.Equal(PoolErrorKind.Disposed, forgedErr.GetPoolErrorKind());
    }

    [Fact]
    public async Task PendingAsyncWaiters_CompletePromptlyWithDisposedError()
    {
        // Standard ObjectPool waiters
        var pool = new ObjectPool<int>([1]);
        var held = pool.GetObject().Unwrap();

        var waiters = Enumerable.Range(0, 6)
            .Select(_ => pool.GetObjectAsync(TimeSpan.FromSeconds(10)))
            .ToArray();

        await Task.Delay(25);
        await pool.DisposeAsync();

        var results = await Task.WhenAll(waiters).WaitAsync(TimeSpan.FromSeconds(2));
        Assert.All(results, r =>
        {
            Assert.True(r.IsFailure);
            Assert.True(r.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.Disposed, err.GetPoolErrorKind());
        });

        held.Dispose();

        // QueryableObjectPool predicate waiters
        var qPool = new QueryableObjectPool<int>([1, 2]);
        var qHeld = qPool.GetObject(x => x == 2).Unwrap();

        var qWaiter = qPool.GetObjectAsync(x => x == 2, TimeSpan.FromSeconds(10));
        await Task.Delay(25);
        await qPool.DisposeAsync();

        var qResult = await qWaiter.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(qResult.IsFailure);
        Assert.True(qResult.TryGetError(out var qErr));
        Assert.Equal(PoolErrorKind.Disposed, qErr.GetPoolErrorKind());

        qHeld.Dispose();
    }

    [Fact]
    public async Task NoSuccessfulAcquisitionAfterShutdownBegins_AcrossAllPoolTypes()
    {
        var objectPool = new ObjectPool<int>([1, 2, 3]);
        var dynamicPool = new DynamicObjectPool<object>(() => new object(), [new object()]);
        var queryablePool = new QueryableObjectPool<int>([1, 2, 3]);

        await objectPool.DisposeAsync();
        await dynamicPool.DisposeAsync();
        await queryablePool.DisposeAsync();

        AssertDisposed(objectPool.GetObject());
        AssertDisposed(await objectPool.GetObjectAsync(TimeSpan.FromSeconds(1)));

        AssertDisposed(dynamicPool.GetObject());
        AssertDisposed(await dynamicPool.GetObjectAsync(TimeSpan.FromSeconds(1)));
        var warmupRes = await dynamicPool.WarmUpAsync(5);
        Assert.True(warmupRes.IsFailure);
        Assert.True(warmupRes.TryGetError(out var wErr));
        Assert.Equal(PoolErrorKind.Disposed, wErr.GetPoolErrorKind());

        AssertDisposed(queryablePool.GetObject());
        AssertDisposed(queryablePool.GetObject(x => x > 0));
        AssertDisposed(await queryablePool.GetObjectAsync(TimeSpan.FromSeconds(1)));
        AssertDisposed(await queryablePool.GetObjectAsync(x => x > 0, TimeSpan.FromSeconds(1)));

        var tryGet = queryablePool.TryGetObject(out var m1);
        Assert.Null(m1);
        Assert.True(tryGet.IsFailure);
        Assert.True(tryGet.TryGetError(out var tErr1));
        Assert.Equal(PoolErrorKind.Disposed, tErr1.GetPoolErrorKind());

        var tryGetQuery = queryablePool.TryGetObject(x => x > 0, out var m2);
        Assert.Null(m2);
        Assert.True(tryGetQuery.IsFailure);
        Assert.True(tryGetQuery.TryGetError(out var tErr2));
        Assert.Equal(PoolErrorKind.Disposed, tErr2.GetPoolErrorKind());

        static void AssertDisposed<T>(ExtendedResult<PoolModel<T>, Error> result) where T : notnull
        {
            Assert.True(result.IsFailure);
            Assert.True(result.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.Disposed, err.GetPoolErrorKind());
        }
    }

    private sealed class BlockingAsyncDisposable(
        TaskCompletionSource enteredDispose,
        TaskCompletionSource allowComplete) : IAsyncDisposable
    {
        private int _disposeCount;
        public int DisposeCount => Volatile.Read(ref _disposeCount);

        public async ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            enteredDispose.TrySetResult();
            await allowComplete.Task.ConfigureAwait(false);
        }
    }

    private sealed class ReentrantBlockingDisposable(
        Action onEntered,
        ManualResetEventSlim allowComplete) : IDisposable
    {
        private int _disposeCount;
        public int DisposeCount => Volatile.Read(ref _disposeCount);

        public void Dispose()
        {
            Interlocked.Increment(ref _disposeCount);
            onEntered();
            allowComplete.Wait(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task ConcurrentDisposeAsync_SecondaryCallerAwaitsPrimaryShutdownCompletion()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowComplete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resource = new BlockingAsyncDisposable(entered, allowComplete);
        var pool = new ObjectPool<BlockingAsyncDisposable>([resource]);

        var primaryDispose = pool.DisposeAsync().AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Secondary DisposeAsync must wait until primary shutdown completes (not return early while Disposing).
        var secondaryDispose = pool.DisposeAsync().AsTask();
        await Task.Delay(30);
        Assert.False(secondaryDispose.IsCompleted);

        // Concurrent sync Dispose must NOT block synchronously on an async DisposeAsync (no sync-over-async deadlock).
        await Task.Factory.StartNew(() => pool.Dispose(), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)
            .WaitAsync(TimeSpan.FromSeconds(10));

        allowComplete.TrySetResult();
        await Task.WhenAll(primaryDispose, secondaryDispose).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(1, resource.DisposeCount);
        Assert.Equal(0, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task ConcurrentSyncDispose_WaitsForPrimaryAndAllowsReentrantDisposeWithoutDeadlock()
    {
        using var entered = new ManualResetEventSlim(false);
        using var allowComplete = new ManualResetEventSlim(false);
        ObjectPool<ReentrantBlockingDisposable>? pool = null;

        var resource = new ReentrantBlockingDisposable(() =>
        {
            // Re-entrant Dispose() on the same thread must not self-deadlock.
            pool!.Dispose();
            entered.Set();
        }, allowComplete);

        pool = new ObjectPool<ReentrantBlockingDisposable>([resource]);

        var primaryTask = Task.Factory.StartNew(() => pool.Dispose(), TaskCreationOptions.LongRunning);
        Assert.True(entered.Wait(TimeSpan.FromSeconds(5)));

        // Secondary sync Dispose() on another thread waits for primary sync shutdown to complete.
        var secondaryTask = Task.Factory.StartNew(() => pool.Dispose(), TaskCreationOptions.LongRunning);
        await Task.Delay(30);
        Assert.False(secondaryTask.IsCompleted);

        allowComplete.Set();
        await Task.WhenAll(primaryTask, secondaryTask).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(1, resource.DisposeCount);
        Assert.Equal(0, pool.AvailableObjectCount);
    }

    [Fact]
    public void AbandonedLeaseAfterShutdown_GarbageCollectionDoesNotDisposeStillReferencedResource()
    {
        var resource = new TrackedResource();
        var pool = new ObjectPool<TrackedResource>([resource]);

        var leaseRef = AcquireUnwrapAndAbandonLease(pool, out var unwrapped);
        Assert.Same(resource, unwrapped);

        // Pool shutdown must not dispose an actively leased resource.
        pool.Dispose();

        // Force garbage collection until the abandoned PoolModel<T> wrapper is collected.
        for (var i = 0; i < 5 && leaseRef.IsAlive; i++)
        {
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        }

        Assert.False(leaseRef.IsAlive);
        // Consumer still holds a strong reference to the unwrapped resource: GC must never dispose it.
        Assert.Equal(0, unwrapped.TotalDisposeCount);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
        GC.KeepAlive(unwrapped);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference AcquireUnwrapAndAbandonLease(ObjectPool<TrackedResource> pool, out TrackedResource resource)
    {
        var lease = pool.GetObject().Unwrap();
        resource = lease.Unwrap();
        return new WeakReference(lease);
    }
}
