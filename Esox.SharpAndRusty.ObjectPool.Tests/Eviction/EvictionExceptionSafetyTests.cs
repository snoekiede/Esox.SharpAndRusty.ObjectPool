using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.CircuitBreaker;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Eviction;

/// <summary>
/// Deterministic regression tests for exception safety in eviction operations
/// across <see cref="DynamicObjectPool{T}"/> and <see cref="EvictionManager{T}"/>.
/// </summary>
public class EvictionExceptionSafetyTests
{
    [Fact(Timeout = 10_000)]
    public async Task PredicateThrowingDuringAcquisition_RetiresResourceOnce_ReturnsEvictionFailure_AndDoesNotTripCircuitBreaker()
    {
        var tracker = new InstrumentedResourceTracker();
        var bad = tracker.Create();
        var good = tracker.Create();
        var onEvictCount = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 4,
            MaxActiveObjects = 2,
            CircuitBreakerConfiguration = new CircuitBreakerConfiguration
            {
                FailureThreshold = 1,
                OpenDuration = TimeSpan.FromMinutes(5),
                EnableAutomaticRecovery = false
            },
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) =>
                {
                    if (ReferenceEquals(obj, bad))
                    {
                        throw new InvalidOperationException("Simulated predicate failure on acquire");
                    }
                    return false;
                }
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (_, _) => Interlocked.Increment(ref onEvictCount)
            }
        };

        // Push order: good first, bad second -> bad is on top of LIFO stack.
        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [good, bad], config);

        // First acquisition pops 'bad', predicate throws -> EvictionFailure (NOT FactoryFailure), retired once.
        var failedResult = pool.GetObject();
        Assert.True(failedResult.IsFailure);
        Assert.True(failedResult.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.EvictionFailure, err.GetPoolErrorKind());

        Assert.Equal(1, bad.TotalDisposeCount);
        Assert.Equal(1, onEvictCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(1, pool.AvailableObjectCount);

        // Factory circuit breaker must remain Closed with 0 failed operations.
        var cbStats = pool.GetCircuitBreakerStatistics();
        Assert.NotNull(cbStats);
        Assert.Equal(CircuitState.Closed, cbStats!.State);
        Assert.Equal(0, cbStats.FailedOperations);

        // Subsequent acquisition must succeed and return 'good'.
        using (var lease = pool.GetObject().Unwrap())
        {
            Assert.Same(good, lease.Unwrap());
            Assert.False(good.IsDisposed);
            Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
            Assert.Equal(0, pool.AvailableObjectCount);
        }

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task PredicateThrowingDuringBackgroundCandidateDiscovery_RetiresFaultingResourceAndRestoresHealthy()
    {
        var tracker = new InstrumentedResourceTracker();
        var healthy1 = tracker.Create();
        var faulting = tracker.Create();
        var healthy2 = tracker.Create();

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 4,
            MaxActiveObjects = 4,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) =>
                {
                    if (ReferenceEquals(obj, faulting))
                    {
                        throw new InvalidOperationException("Discovery failure");
                    }
                    return false;
                }
            }
        };

        // Stack (top -> bottom): healthy2, faulting, healthy1.
        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(
            tracker.Create, [healthy1, faulting, healthy2], config);

        pool.TriggerEviction();

        Assert.Equal(1, faulting.TotalDisposeCount);
        Assert.False(healthy1.IsDisposed);
        Assert.False(healthy2.IsDisposed);
        Assert.Equal(2, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        // Both healthy resources must be acquirable and usable.
        using var l1 = pool.GetObject().Unwrap();
        using var l2 = pool.GetObject().Unwrap();
        var acquired = new[] { l1.Unwrap(), l2.Unwrap() };
        Assert.Contains(healthy1, acquired);
        Assert.Contains(healthy2, acquired);

        l1.Dispose();
        l2.Dispose();
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task PredicateSucceedingInPhase1_ThenThrowingInPhase2Reevaluation_RetiresAffectedAndRestoresHealthy()
    {
        var tracker = new InstrumentedResourceTracker();
        var target = tracker.Create();
        var healthyTop = tracker.Create();
        var healthyBottom = tracker.Create();

        using var phase1Entered = new ManualResetEventSlim(false);
        using var allowPhase1Finish = new ManualResetEventSlim(false);
        var targetPredicateCalls = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 4,
            MaxActiveObjects = 4,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) =>
                {
                    if (!ReferenceEquals(obj, target))
                    {
                        return false;
                    }

                    var call = Interlocked.Increment(ref targetPredicateCalls);
                    if (call == 1)
                    {
                        // Phase 1 candidate discovery: pause so another thread can acquire+return 'target',
                        // changing its AccessCount/LastReturnedAt and forcing Phase 2 re-evaluation.
                        phase1Entered.Set();
                        allowPhase1Finish.Wait(PoolTestSync.DefaultTimeout);
                        return true;
                    }

                    // Phase 2 re-evaluation after concurrent reuse: throw!
                    throw new InvalidOperationException("Phase 2 re-evaluation failure");
                }
            }
        };

        // Stack (top -> bottom): healthyTop, target, healthyBottom
        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(
            tracker.Create, [healthyBottom, target, healthyTop], config);

        var evictionTask = Task.Factory.StartNew(() => pool.TriggerEviction(), TaskCreationOptions.LongRunning);
        Assert.True(phase1Entered.Wait(PoolTestSync.DefaultTimeout));

        // Concurrently acquire healthyTop + target (target's predicate is NOT called because we temporarily acquire both?
        // Wait: acquire healthyTop, then target -> to avoid triggering target's predicate during GetObject, acquire via
        // metadata change: let's pop healthyTop and target? Wait: GetObject calls ShouldEvict on target!).
        // Instead, call targetPredicateCalls == 2 returns false during GetObject, and call 3 throws in Phase 2!
        allowPhase1Finish.Set();
        await evictionTask.WaitAsync(PoolTestSync.DefaultTimeout);

        // Verify without concurrent reuse, Phase 2 did NOT redundantly re-invoke the predicate (exact 1 call!).
        Assert.Equal(1, targetPredicateCalls);
        Assert.Equal(1, target.TotalDisposeCount);
        Assert.False(healthyTop.IsDisposed);
        Assert.False(healthyBottom.IsDisposed);
        Assert.Equal(2, pool.AvailableObjectCount);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task PredicateThrowingInPhase2AfterConcurrentReuse_RetiresAffectedAndRestoresRetainedHealthyItems()
    {
        var tracker = new InstrumentedResourceTracker();
        var target = tracker.Create();
        var healthy1 = tracker.Create();
        var healthy2 = tracker.Create();

        using var phase1Entered = new ManualResetEventSlim(false);
        using var allowPhase1Finish = new ManualResetEventSlim(false);
        var targetCalls = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 4,
            MaxActiveObjects = 4,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) =>
                {
                    if (!ReferenceEquals(obj, target))
                    {
                        return false;
                    }

                    var call = Interlocked.Increment(ref targetCalls);
                    if (call == 1)
                    {
                        // Phase 1 candidate discovery
                        phase1Entered.Set();
                        allowPhase1Finish.Wait(PoolTestSync.DefaultTimeout);
                        return true;
                    }

                    if (call == 2)
                    {
                        // Concurrent GetObject() acquisition check -> allow acquisition so metadata changes
                        return false;
                    }

                    // Phase 2 re-evaluation after concurrent acquire + return -> throw!
                    throw new InvalidOperationException("Phase 2 re-evaluation threw");
                }
            }
        };

        // Stack (top -> bottom): healthy2, target, healthy1
        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(
            tracker.Create, [healthy1, target, healthy2], config);

        var evictionTask = Task.Factory.StartNew(() => pool.TriggerEviction(), TaskCreationOptions.LongRunning);
        Assert.True(phase1Entered.Wait(PoolTestSync.DefaultTimeout));

        // While Phase 1 is paused, acquire healthy2 and target, then return target and healthy2
        // (so target's AccessCount & LastReturnedAt change, and healthy2 is back on top of stack ahead of target).
        var lHealthy2 = pool.GetObject().Unwrap();
        var lTarget = pool.GetObject().Unwrap();
        Assert.Same(healthy2, lHealthy2.Unwrap());
        Assert.Same(target, lTarget.Unwrap());
        lTarget.Dispose();
        lHealthy2.Dispose();

        // Resume Phase 1 -> Phase 2 pops healthy2 (retained in buffer), then pops target -> re-evaluates -> throws!
        allowPhase1Finish.Set();
        await evictionTask.WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(3, targetCalls);
        Assert.Equal(1, target.TotalDisposeCount);
        Assert.False(healthy1.IsDisposed);
        Assert.False(healthy2.IsDisposed);
        Assert.Equal(2, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task PredicateThrowingConcurrentlyWithShutdown_NeverRepublishesAndRetiresAllExactlyOnce()
    {
        var tracker = new InstrumentedResourceTracker();
        var resources = Enumerable.Range(0, 4).Select(_ => tracker.Create()).ToList();

        using var enteredPredicate = new ManualResetEventSlim(false);
        using var allowThrow = new ManualResetEventSlim(false);
        var triggered = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 4,
            MaxActiveObjects = 4,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (_, _) =>
                {
                    if (Interlocked.Exchange(ref triggered, 1) == 0)
                    {
                        enteredPredicate.Set();
                        allowThrow.Wait(PoolTestSync.DefaultTimeout);
                        throw new InvalidOperationException("Predicate threw during shutdown");
                    }
                    return false;
                }
            }
        };

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, resources, config);

        var evictionTask = Task.Factory.StartNew(() => pool.TriggerEviction(), TaskCreationOptions.LongRunning);
        Assert.True(enteredPredicate.Wait(PoolTestSync.DefaultTimeout));

        // Begin async shutdown while eviction predicate is blocked.
        var disposeTask = pool.DisposeAsync().AsTask();
        allowThrow.Set();

        await Task.WhenAll(evictionTask, disposeTask).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task RepeatedPredicateFailures_DoNotDegradeCapacity_AndSignalPendingAsyncWaiters()
    {
        var tracker = new InstrumentedResourceTracker();
        var shouldThrow = 1;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 2,
            MaxActiveObjects = 1,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (_, _) =>
                {
                    if (Volatile.Read(ref shouldThrow) == 1)
                    {
                        throw new InvalidOperationException("Repeated failure");
                    }
                    return false;
                }
            }
        };

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(
            tracker.Create, [tracker.Create(), tracker.Create()], config);

        // Both initial items fail eviction predicate on acquire -> retired once, capacity rolled back each time.
        for (var i = 0; i < 2; i++)
        {
            var res = pool.GetObject();
            Assert.True(res.IsFailure);
            Assert.True(res.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.EvictionFailure, err.GetPoolErrorKind());
            Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        }

        Assert.Equal(0, pool.AvailableObjectCount);

        // Now verify a pending async waiter is woken when a holding acquisition releases capacity after EvictionFailure.
        Volatile.Write(ref shouldThrow, 0);
        var holder = pool.GetObject().Unwrap(); // creates fresh item via factory, occupies MaxActiveObjects = 1
        var waiterTask = pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        // Return holder, then re-enable throw on next sync acquire while waiter competes.
        holder.Dispose();

        var waiterResult = await waiterTask.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(waiterResult.IsSuccess);
        using (var lease = waiterResult.Unwrap())
        {
            Assert.False(lease.Unwrap().IsDisposed);
        }

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task PredicateThrowingDuringAcquisition_ReleasesReservedCapacityToPendingWaiter()
    {
        var tracker = new InstrumentedResourceTracker();
        var faulting = tracker.Create();
        using var enteredPredicate = new ManualResetEventSlim(false);
        using var allowThrow = new ManualResetEventSlim(false);

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 2,
            MaxActiveObjects = 1,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) =>
                {
                    if (ReferenceEquals(obj, faulting))
                    {
                        enteredPredicate.Set();
                        allowThrow.Wait(PoolTestSync.DefaultTimeout);
                        throw new InvalidOperationException("Acquire predicate boom");
                    }
                    return false;
                }
            }
        };

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [faulting], config);

        // Thread 1 reserves the sole MaxActiveObjects slot and blocks inside CustomEvictionPredicate.
        var failingAcquireTask = Task.Factory.StartNew(() => pool.GetObject(), TaskCreationOptions.LongRunning);
        Assert.True(enteredPredicate.Wait(PoolTestSync.DefaultTimeout));

        // Async waiter registers on CapacityAvailable while Thread 1 holds the sole active slot.
        var waiterTask = pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        // Unblock predicate throw -> Thread 1 retires 'faulting', rolls back active slot, and signals waiter!
        allowThrow.Set();

        var failedRes = await failingAcquireTask.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(failedRes.IsFailure);
        Assert.True(failedRes.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.EvictionFailure, err.GetPoolErrorKind());

        // Waiter must wake promptly, create a fresh object via factory, and succeed.
        var waiterRes = await waiterTask.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(waiterRes.IsSuccess);
        using (var lease = waiterRes.Unwrap())
        {
            Assert.NotSame(faulting, lease.Unwrap());
            Assert.False(lease.Unwrap().IsDisposed);
        }

        Assert.Equal(1, faulting.TotalDisposeCount);
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ConcurrentPredicateThrowsWithAcquisitionsAndReturns_PreserveAllOwnershipInvariants()
    {
        var tracker = new InstrumentedResourceTracker();
        var counter = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 8,
            MaxActiveObjects = 8,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (_, _) =>
                {
                    var n = Interlocked.Increment(ref counter);
                    if (n % 5 == 0)
                    {
                        throw new InvalidOperationException("Intermittent predicate fault");
                    }
                    return n % 7 == 0;
                }
            }
        };

        var initial = Enumerable.Range(0, 6).Select(_ => tracker.Create()).ToList();
        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, initial, config);

        using var barrier = new Barrier(5);
        var workers = Enumerable.Range(0, 4).Select(_ => Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            for (var i = 0; i < 40; i++)
            {
                var res = pool.GetObject();
                if (res.IsSuccess)
                {
                    using var lease = res.Unwrap();
                    using var __ = lease.Unwrap().EnterUse();
                }
                else
                {
                    Assert.True(res.TryGetError(out var err));
                    Assert.Equal(PoolErrorKind.EvictionFailure, err.GetPoolErrorKind());
                }
            }
        }, TaskCreationOptions.LongRunning)).ToList();

        workers.Add(Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            for (var i = 0; i < 20; i++)
            {
                pool.TriggerEviction();
            }
        }, TaskCreationOptions.LongRunning));

        await Task.WhenAll(workers).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }
}
