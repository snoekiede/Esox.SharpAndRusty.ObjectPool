using System.Collections.Concurrent;
using System.Diagnostics;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.CircuitBreaker;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;
using Esox.SharpAndRusty.ObjectPool.Warmup;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

/// <summary>
/// Deterministic interleaving tests exercising concurrency, lifecycle, and ownership invariants
/// using controlled synchronization primitives and bounded timeouts.
/// </summary>
public class DeterministicConcurrencyInvariantsTests
{
    [Fact(Timeout = 10_000)]
    public async Task FactoryExecutionOverlappingShutdown_RetiresCreatedResourceOnceAndNeverLeases()
    {
        using var enteredFactory = new ManualResetEventSlim(false);
        using var allowFactoryExit = new ManualResetEventSlim(false);
        var tracker = new InstrumentedResourceTracker();

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(() =>
        {
            enteredFactory.Set();
            allowFactoryExit.Wait(PoolTestSync.DefaultTimeout);
            return tracker.Create();
        });

        var acquireTask = Task.Run(() => pool.GetObject());
        Assert.True(enteredFactory.Wait(PoolTestSync.DefaultTimeout));

        await pool.DisposeAsync();
        allowFactoryExit.Set();

        var result = await acquireTask.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(result.IsFailure);
        Assert.True(result.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.Disposed, err.GetPoolErrorKind());

        Assert.Equal(1, tracker.CreationCount);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task FactoryFailureWithRegisteredAsyncWaiters_ReleasesCapacityAndPreservesExclusivity()
    {
        using var enteredFirstFactory = new ManualResetEventSlim(false);
        using var releaseFirstFactory = new ManualResetEventSlim(false);
        var tracker = new InstrumentedResourceTracker();
        var attempts = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxActiveObjects = 1,
            MaxPoolSize = 2,
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnAcquire = r => r.RecordAcquire(),
                OnReturn = r => r.RecordReturn()
            }
        };

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(() =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                enteredFirstFactory.Set();
                releaseFirstFactory.Wait(PoolTestSync.DefaultTimeout);
                throw new InvalidOperationException("Transient failure");
            }
            return tracker.Create();
        }, config);

        var syncTask = Task.Run(() => pool.GetObject());
        Assert.True(enteredFirstFactory.Wait(PoolTestSync.DefaultTimeout));

        var waiter1 = Task.Run(async () =>
        {
            var res = await pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
            Assert.True(res.IsSuccess);
            using var lease = res.Unwrap();
            using var _ = lease.Unwrap().EnterUse();
            await Task.Yield();
        });

        var waiter2 = Task.Run(async () =>
        {
            var res = await pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
            Assert.True(res.IsSuccess);
            using var lease = res.Unwrap();
            using var _ = lease.Unwrap().EnterUse();
            await Task.Yield();
        });

        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 2);

        releaseFirstFactory.Set();
        var syncResult = await syncTask.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(syncResult.IsFailure);
        Assert.True(syncResult.TryGetError(out var syncErr));
        Assert.Equal(PoolErrorKind.FactoryFailure, syncErr.GetPoolErrorKind());

        await Task.WhenAll(waiter1, waiter2).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.True(pool.Statistics.PeakActiveObjects <= 1);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task AsyncValidationOverlappingShutdown_RetiresResourceOnceWithoutReintroducing()
    {
        var enteredValidation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowValidationExit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            ValidateOnReturn = true,
            UseAsyncDisposal = true,
            AsyncValidationFunction = async _ =>
            {
                enteredValidation.TrySetResult();
                await allowValidationExit.Task.ConfigureAwait(false);
                return Unit.Value;
            }
        };

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [resource], config);
        var lease = pool.GetObject().Unwrap();
        var returnTask = pool.ReturnObjectAsync(lease).AsTask();

        await enteredValidation.Task.WaitAsync(PoolTestSync.DefaultTimeout);

        await pool.DisposeAsync();
        Assert.False(resource.IsDisposed);

        allowValidationExit.TrySetResult();
        var returnResult = await returnTask.WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.True(returnResult.IsSuccess);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(1, resource.AsyncDisposeCount);
        Assert.Equal(0, resource.SyncDisposeCount);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ConcurrentSyncAndAsyncReturns_RespectMaxPoolSizeAndRetireOverflowExactlyOnce()
    {
        const int maxPoolSize = 4;
        const int totalLeases = 12;
        var tracker = new InstrumentedResourceTracker();

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = maxPoolSize,
            MaxActiveObjects = totalLeases
        };

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, config);
        var leases = Enumerable.Range(0, totalLeases).Select(_ => pool.GetObject().Unwrap()).ToList();

        Assert.Equal(totalLeases, pool.Statistics.CurrentActiveObjects);

        using var barrier = new Barrier(totalLeases);
        var returnSuccesses = 0;
        var capacityErrors = 0;

        var tasks = leases.Select((lease, idx) => Task.Factory.StartNew(async () =>
        {
            using (lease.Unwrap().EnterUse())
            {
                barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            }

            var res = idx % 2 == 0
                ? pool.ReturnObject(lease)
                : await pool.ReturnObjectAsync(lease);

            if (res.IsSuccess)
            {
                Interlocked.Increment(ref returnSuccesses);
            }
            else if (res.TryGetError(out var err) && err.GetPoolErrorKind() == PoolErrorKind.CapacityReached)
            {
                Interlocked.Increment(ref capacityErrors);
            }
        }, TaskCreationOptions.LongRunning).Unwrap()).ToArray();

        await Task.WhenAll(tasks).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(maxPoolSize, returnSuccesses);
        Assert.Equal(totalLeases - maxPoolSize, capacityErrors);
        Assert.Equal(maxPoolSize, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(totalLeases - maxPoolSize, tracker.Created.Count(r => r.TotalDisposeCount == 1));
        Assert.Equal(maxPoolSize, tracker.Created.Count(r => r.TotalDisposeCount == 0));

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ExplicitReturnRacingWithLeaseDisposal_AndStaleLeaseCannotAffectNextHolder()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        var first = pool.GetObject().Unwrap();
        using var barrier = new Barrier(3);
        var explicitSuccesses = 0;

        var t1 = Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            if (pool.ReturnObject(first).IsSuccess) Interlocked.Increment(ref explicitSuccesses);
        }, TaskCreationOptions.LongRunning);

        var t2 = Task.Factory.StartNew(async () =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            if ((await pool.ReturnObjectAsync(first)).IsSuccess) Interlocked.Increment(ref explicitSuccesses);
        }, TaskCreationOptions.LongRunning).Unwrap();

        var t3 = Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            first.Dispose();
        }, TaskCreationOptions.LongRunning);

        await Task.WhenAll(t1, t2, t3).WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(explicitSuccesses <= 1);
        Assert.Equal(1, pool.AvailableObjectCount);

        // Reacquire the same underlying resource under a new lease and hold active usage.
        var second = pool.GetObject().Unwrap();
        Assert.Same(resource, second.Unwrap());

        using (second.Unwrap().EnterUse())
        {
            // Stale lease operations must be completely ignored and never affect second.
            first.Dispose();
            Assert.True(pool.ReturnObject(first).IsFailure);
            Assert.True((await pool.ReturnObjectAsync(first)).IsFailure);
            Assert.Equal(0, pool.AvailableObjectCount);
            Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
            Assert.False(resource.IsDisposed);
        }

        second.Dispose();
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ConcurrentPoolDisposal_DefersActiveLeasesAndRetiresAvailableExactlyOnce()
    {
        var tracker = new InstrumentedResourceTracker();
        var initial = Enumerable.Range(0, 8).Select(_ => tracker.Create()).ToList();
        var pool = new ObjectPool<InstrumentedPooledResource>(initial);

        var active1 = pool.GetObject().Unwrap();
        var active2 = pool.GetObject().Unwrap();

        using var use1 = active1.Unwrap().EnterUse();
        using var use2 = active2.Unwrap().EnterUse();

        using var barrier = new Barrier(8);
        var disposeTasks = Enumerable.Range(0, 8).Select(i => Task.Factory.StartNew(async () =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            if (i % 2 == 0) pool.Dispose();
            else await pool.DisposeAsync();
        }, TaskCreationOptions.LongRunning).Unwrap()).ToArray();

        await Task.WhenAll(disposeTasks).WaitAsync(PoolTestSync.DefaultTimeout);

        // Active leases must not be disposed while in use; all 6 available must be retired once.
        Assert.False(active1.Unwrap().IsDisposed);
        Assert.False(active2.Unwrap().IsDisposed);
        Assert.Equal(6, tracker.Created.Count(r => r.TotalDisposeCount == 1));
        Assert.Equal(0, pool.AvailableObjectCount);

        // New acquisitions must fail with Disposed.
        var postDisposeGet = pool.GetObject();
        Assert.True(postDisposeGet.IsFailure);
        Assert.True(postDisposeGet.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.Disposed, err.GetPoolErrorKind());

        use1.Dispose();
        use2.Dispose();

        // Returning outstanding leases retires each exactly once without reintroducing into pool.
        active1.Dispose();
        Assert.True((await pool.ReturnObjectAsync(active2)).IsSuccess);

        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task BackgroundEvictionRacingWithAcquisition_NeverDisposesActiveLease()
    {
        using var enteredPredicate = new ManualResetEventSlim(false);
        using var allowEvictionContinue = new ManualResetEventSlim(false);
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();

        var shouldExpire = false;
        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EvictionInterval = TimeSpan.FromMilliseconds(10),
                DisposeEvictedObjects = true,
                EnableBackgroundEviction = true,
                CustomEvictionPredicate = (obj, _) =>
                {
                    if (Volatile.Read(ref shouldExpire))
                    {
                        enteredPredicate.Set();
                        allowEvictionContinue.Wait(PoolTestSync.DefaultTimeout);
                        return true;
                    }
                    return false;
                }
            }
        };

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [resource], config);

        // Trigger predicate inside background eviction and pause before ownership claim.
        Volatile.Write(ref shouldExpire, true);
        Assert.True(enteredPredicate.Wait(PoolTestSync.DefaultTimeout));

        // While background eviction is paused, acquire the resource (temporarily mark non-expired so GetObject takes it).
        Volatile.Write(ref shouldExpire, false);
        var lease = pool.GetObject().Unwrap();
        Assert.Same(resource, lease.Unwrap());

        using (resource.EnterUse())
        {
            // Resume background eviction: TryClaimAvailableObject must fail and NOT dispose our active lease!
            allowEvictionContinue.Set();
            await Task.Yield();
            Assert.False(resource.IsDisposed);
            Assert.Equal(0, resource.DisposedWhileInUseCount);
        }

        lease.Dispose();
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 20_000)]
    public async Task WarmUpCancellationDuringFactoryExecution_RetiresBatchResourcesOnce()
    {
        const int targetSize = 4;
        var firstFactoryEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseFactory = new ManualResetEventSlim(false);
        var pausedFirst = 0;
        var inFlightFactories = 0;
        var tracker = new InstrumentedResourceTracker();

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(() =>
        {
            Interlocked.Increment(ref inFlightFactories);
            try
            {
                if (Interlocked.Exchange(ref pausedFirst, 1) == 0)
                {
                    firstFactoryEntered.TrySetResult();
                    releaseFactory.Wait(TimeSpan.FromSeconds(15));
                }
                return tracker.Create();
            }
            finally
            {
                Interlocked.Decrement(ref inFlightFactories);
            }
        }, new PoolConfiguration<InstrumentedPooledResource> { MaxPoolSize = 16 });

        using var cts = new CancellationTokenSource();
        var warmupTask = pool.WarmUpAsync(targetSize, cts.Token);

        try
        {
            await firstFactoryEntered.Task.WaitAsync(TimeSpan.FromSeconds(15));
            await cts.CancelAsync();
        }
        finally
        {
            releaseFactory.Set();
        }

        var result = await warmupTask.WaitAsync(TimeSpan.FromSeconds(15));
        Assert.True(result.IsFailure);
        Assert.Equal(WarmupState.Cancelled, pool.GetWarmupStatus().State);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(0, Volatile.Read(ref inFlightFactories));
        Assert.InRange(tracker.CreationCount, 1, targetSize);

        // Verify no active or available capacity reservations were leaked by the cancelled warm-up.
        var postCancel = pool.GetObject();
        Assert.True(postCancel.IsSuccess);
        postCancel.Unwrap().Dispose();
        Assert.Equal(1, pool.AvailableObjectCount);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task DuplicateResourceCreation_ConcurrentFactories_PreservesOwnershipAndCapacity()
    {
        const int contenders = 8;
        var tracker = new InstrumentedResourceTracker();
        var shared = tracker.Create();
        var useFresh = 0;

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(
            () => Volatile.Read(ref useFresh) == 0 ? shared : tracker.Create(),
            new PoolConfiguration<InstrumentedPooledResource> { MaxPoolSize = contenders, MaxActiveObjects = contenders });

        using var barrier = new Barrier(contenders);
        var winners = new ConcurrentBag<PoolModel<InstrumentedPooledResource>>();
        var duplicateCount = 0;

        var tasks = Enumerable.Range(0, contenders).Select(_ => Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            var res = pool.GetObject();
            if (res.IsSuccess) winners.Add(res.Unwrap());
            else if (res.TryGetError(out var err) && err.GetPoolErrorKind() == PoolErrorKind.DuplicateResource)
                Interlocked.Increment(ref duplicateCount);
        }, TaskCreationOptions.LongRunning)).ToArray();

        await Task.WhenAll(tasks).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Single(winners);
        Assert.Equal(contenders - 1, duplicateCount);
        var winnerLease = winners.Single();
        Assert.Same(shared, winnerLease.Unwrap());
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);

        var extraLeases = new List<PoolModel<InstrumentedPooledResource>>();
        using (shared.EnterUse())
        {
            Assert.False(shared.IsDisposed);

            // Verify capacity was rolled back for all 7 rejected duplicates: all remaining slots must succeed.
            Volatile.Write(ref useFresh, 1);
            for (var i = 0; i < contenders - 1; i++)
            {
                var lease = pool.GetObject().Unwrap();
                extraLeases.Add(lease);
            }
            Assert.Equal(contenders, pool.Statistics.CurrentActiveObjects);

            // Next acquisition must hit CapacityReached, confirming exact accounting.
            var overflow = pool.GetObject();
            Assert.True(overflow.IsFailure);
            Assert.True(overflow.TryGetError(out var overflowErr));
            Assert.Equal(PoolErrorKind.CapacityReached, overflowErr.GetPoolErrorKind());

            foreach (var lease in extraLeases)
            {
                lease.Dispose();
            }
        }

        winnerLease.Dispose();
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 20_000)]
    public async Task QueryablePredicateFailureAndRestoration_WakesContendedWaiterAndPreservesOwnership()
    {
        using var enteredPredicate = new ManualResetEventSlim(false);
        using var allowThrow = new ManualResetEventSlim(false);

        var tracker = new InstrumentedResourceTracker();
        var r1 = tracker.Create();
        var r2 = tracker.Create();

        // r2 is pushed last -> on top of stack; scan pops r2 into tempStack, then pauses on r1.
        var pool = new QueryableObjectPool<InstrumentedPooledResource>([r1, r2]);

        var throwingTask = Task.Factory.StartNew(() =>
        {
            Assert.Throws<InvalidOperationException>(() => pool.GetObject(r =>
            {
                if (ReferenceEquals(r, r1))
                {
                    enteredPredicate.Set();
                    allowThrow.Wait(TimeSpan.FromSeconds(15));
                    throw new InvalidOperationException("Predicate boom");
                }
                return false;
            }));
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

        Assert.True(enteredPredicate.Wait(TimeSpan.FromSeconds(15)));

        var waiterTask = pool.GetObjectAsync(r => r.Id == r2.Id, TimeSpan.FromSeconds(15));
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, TimeSpan.FromSeconds(15));

        allowThrow.Set();
        await throwingTask.WaitAsync(TimeSpan.FromSeconds(15));

        var waiterRes = await waiterTask.WaitAsync(TimeSpan.FromSeconds(15));
        Assert.True(waiterRes.IsSuccess);
        using (var lease = waiterRes.Unwrap())
        {
            Assert.Same(r2, lease.Unwrap());
            using var _ = r2.EnterUse();
        }

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        Assert.Equal(2, pool.AvailableObjectCount);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task WaiterCancellationRacingWithNotification_ForwardsSignalAndLeaksZeroWaiters()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        var held = pool.GetObject().Unwrap();

        using var cts1 = new CancellationTokenSource();
        var w1 = pool.GetObjectAsync(PoolTestSync.DefaultTimeout, cts1.Token);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1);

        var w2 = pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 2);

        await cts1.CancelAsync();
        held.Dispose();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => w1);

        var r2 = await w2.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(r2.IsSuccess);
        using (var lease = r2.Unwrap())
        {
            using var _ = lease.Unwrap().EnterUse();
        }

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task CircuitBreakerTransitionsDuringAcquisition_FastFailsAsyncAndRecovers()
    {
        var tracker = new InstrumentedResourceTracker();
        var shouldFail = 1;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 4,
            MaxActiveObjects = 2,
            CircuitBreakerConfiguration = new CircuitBreakerConfiguration
            {
                FailureThreshold = 2,
                SuccessThreshold = 2,
                OpenDuration = TimeSpan.FromMilliseconds(250)
            }
        };

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(() =>
        {
            if (Volatile.Read(ref shouldFail) == 1)
            {
                throw new InvalidOperationException("Downstream unavailable");
            }
            return tracker.Create();
        }, config);

        // 2 failures trip circuit breaker Closed -> Open; active capacity must be rolled back after each.
        for (var i = 0; i < 2; i++)
        {
            var res = pool.GetObject();
            Assert.True(res.IsFailure);
            Assert.True(res.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.FactoryFailure, err.GetPoolErrorKind());
        }

        Assert.Equal(CircuitState.Open, pool.GetCircuitBreakerStatistics()?.State);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        // Async acquisition must fail fast with CircuitBreakerOpen without waiting or leaking waiters.
        var sw = Stopwatch.StartNew();
        var openRes = await pool.GetObjectAsync(TimeSpan.FromSeconds(5));
        sw.Stop();
        Assert.True(openRes.IsFailure);
        Assert.True(openRes.TryGetError(out var openErr));
        Assert.Equal(PoolErrorKind.CircuitBreakerOpen, openErr.GetPoolErrorKind());
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(1));
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));

        // Wait for OpenDuration to elapse so breaker transitions Open -> HalfOpen -> Closed across 2 factory successes.
        await Task.Delay(300);
        Volatile.Write(ref shouldFail, 0);

        var recovered1 = await pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
        Assert.True(recovered1.IsSuccess);
        using (var lease1 = recovered1.Unwrap())
        {
            Assert.Equal(CircuitState.HalfOpen, pool.GetCircuitBreakerStatistics()?.State);
            using var _ = lease1.Unwrap().EnterUse();

            var recovered2 = await pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
            Assert.True(recovered2.IsSuccess);
            using var lease2 = recovered2.Unwrap();
            using var __ = lease2.Unwrap().EnterUse();
            Assert.Equal(CircuitState.Closed, pool.GetCircuitBreakerStatistics()?.State);
        }
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }
}
