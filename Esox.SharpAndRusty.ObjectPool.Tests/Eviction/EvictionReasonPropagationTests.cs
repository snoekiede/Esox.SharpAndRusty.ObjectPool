using System.Collections.Concurrent;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Eviction;

public class EvictionReasonPropagationTests
{
    [Fact]
    public async Task TtlOnlyEviction_ReportsTimeToLiveReason_AcrossManualAndAcquire()
    {
        var tracker = new InstrumentedResourceTracker();
        var manualItem = tracker.Create();
        var acquireItem = tracker.Create();
        var reasons = new ConcurrentDictionary<InstrumentedPooledResource, List<EvictionReason>>();

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(25),
                EnableBackgroundEviction = false
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (obj, reason) =>
                    reasons.GetOrAdd(obj, _ => []).Add(reason)
            }
        };

        // 1. Manual TriggerEviction()
        await using (var manualPool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [manualItem], config))
        {
            await Task.Delay(50);
            manualPool.TriggerEviction();

            Assert.Equal([EvictionReason.TimeToLive], reasons[manualItem]);
            Assert.Equal(1, manualPool.GetEvictionStatistics()?.TtlEvictions);
            Assert.Equal(0, manualPool.GetEvictionStatistics()?.IdleEvictions);
            Assert.Equal(0, manualPool.GetEvictionStatistics()?.CustomEvictions);
            Assert.Equal(1, manualPool.GetEvictionStatistics()?.TotalEvictions);
        }

        // 2. Acquisition-time eviction
        await using (var acquirePool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [acquireItem], config))
        {
            await Task.Delay(50);
            using var freshLease = acquirePool.GetObject().Unwrap();
            Assert.NotSame(acquireItem, freshLease.Unwrap());

            Assert.Equal([EvictionReason.TimeToLive], reasons[acquireItem]);
            Assert.Equal(1, acquirePool.GetEvictionStatistics()?.TtlEvictions);
            Assert.Equal(1, acquirePool.GetEvictionStatistics()?.TotalEvictions);
        }

        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact]
    public async Task IdleTimeoutOnlyEviction_ReportsIdleTimeoutReason_AcrossManualAndAcquire()
    {
        var tracker = new InstrumentedResourceTracker();
        var manualItem = tracker.Create();
        var acquireItem = tracker.Create();
        var reasons = new ConcurrentDictionary<InstrumentedPooledResource, List<EvictionReason>>();

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.IdleTimeout,
                IdleTimeout = TimeSpan.FromMilliseconds(25),
                EnableBackgroundEviction = false
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (obj, reason) =>
                    reasons.GetOrAdd(obj, _ => []).Add(reason)
            }
        };

        // 1. Manual TriggerEviction()
        await using (var manualPool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [manualItem], config))
        {
            await Task.Delay(50);
            manualPool.TriggerEviction();

            Assert.Equal([EvictionReason.IdleTimeout], reasons[manualItem]);
            Assert.Equal(0, manualPool.GetEvictionStatistics()?.TtlEvictions);
            Assert.Equal(1, manualPool.GetEvictionStatistics()?.IdleEvictions);
            Assert.Equal(0, manualPool.GetEvictionStatistics()?.CustomEvictions);
            Assert.Equal(1, manualPool.GetEvictionStatistics()?.TotalEvictions);
        }

        // 2. Acquisition-time eviction
        await using (var acquirePool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [acquireItem], config))
        {
            await Task.Delay(50);
            using var freshLease = acquirePool.GetObject().Unwrap();
            Assert.NotSame(acquireItem, freshLease.Unwrap());

            Assert.Equal([EvictionReason.IdleTimeout], reasons[acquireItem]);
            Assert.Equal(1, acquirePool.GetEvictionStatistics()?.IdleEvictions);
            Assert.Equal(1, acquirePool.GetEvictionStatistics()?.TotalEvictions);
        }

        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact]
    public async Task CustomPredicateOnlyEviction_ReportsCustomPredicateReason_AcrossManualAndAcquire()
    {
        var tracker = new InstrumentedResourceTracker();
        var manualItem = tracker.Create();
        var acquireItem = tracker.Create();
        var predicateCalls = 0;
        var reasons = new ConcurrentDictionary<InstrumentedPooledResource, List<EvictionReason>>();

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) =>
                {
                    Interlocked.Increment(ref predicateCalls);
                    return ReferenceEquals(obj, manualItem) || ReferenceEquals(obj, acquireItem);
                }
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (obj, reason) =>
                    reasons.GetOrAdd(obj, _ => []).Add(reason)
            }
        };

        await using (var manualPool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [manualItem], config))
        {
            manualPool.TriggerEviction();

            Assert.Equal([EvictionReason.CustomPredicate], reasons[manualItem]);
            Assert.Equal(1, predicateCalls); // Not re-evaluated solely to determine EvictionReason
            Assert.Equal(0, manualPool.GetEvictionStatistics()?.TtlEvictions);
            Assert.Equal(1, manualPool.GetEvictionStatistics()?.CustomEvictions);
            Assert.Equal(1, manualPool.GetEvictionStatistics()?.TotalEvictions);
        }

        await using (var acquirePool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [acquireItem], config))
        {
            using var freshLease = acquirePool.GetObject().Unwrap();
            Assert.NotSame(acquireItem, freshLease.Unwrap());

            Assert.Equal([EvictionReason.CustomPredicate], reasons[acquireItem]);
            Assert.Equal(2, predicateCalls); // Exactly once for manualItem, once for acquireItem
            Assert.Equal(1, acquirePool.GetEvictionStatistics()?.CustomEvictions);
            Assert.Equal(1, acquirePool.GetEvictionStatistics()?.TotalEvictions);
        }

        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact]
    public async Task SimultaneousTtlAndIdleExpiration_ReportsTimeToLiveByPrecedence_AndTracksBothStatistics()
    {
        var tracker = new InstrumentedResourceTracker();
        var item = tracker.Create();
        var observedReasons = new List<EvictionReason>();

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.Combined,
                TimeToLive = TimeSpan.FromMilliseconds(20),
                IdleTimeout = TimeSpan.FromMilliseconds(20),
                EnableBackgroundEviction = false
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (_, reason) => observedReasons.Add(reason)
            }
        };

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [item], config);
        await Task.Delay(50);

        pool.TriggerEviction();

        Assert.Equal([EvictionReason.TimeToLive], observedReasons);
        var stats = pool.GetEvictionStatistics();
        Assert.NotNull(stats);
        Assert.Equal(1, stats.TotalEvictions);
        Assert.Equal(1, stats.TtlEvictions);
        Assert.Equal(1, stats.IdleEvictions);
        Assert.Equal(0, stats.CustomEvictions);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact]
    public async Task SimultaneousTtlAndCustomPredicate_ReportsTimeToLiveByPrecedence_AndTracksBothStatistics()
    {
        var tracker = new InstrumentedResourceTracker();
        var item = tracker.Create();
        var observedReasons = new List<EvictionReason>();

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(20),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (_, _) => true
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (_, reason) => observedReasons.Add(reason)
            }
        };

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [item], config);
        await Task.Delay(50);

        pool.TriggerEviction();

        Assert.Equal([EvictionReason.TimeToLive], observedReasons);
        var stats = pool.GetEvictionStatistics();
        Assert.NotNull(stats);
        Assert.Equal(1, stats.TotalEvictions);
        Assert.Equal(1, stats.TtlEvictions);
        Assert.Equal(1, stats.CustomEvictions);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact]
    public async Task ThrowingCustomPredicate_ReportsCustomPredicateFailedReason_AcrossManualAndAcquire()
    {
        var tracker = new InstrumentedResourceTracker();
        var manualItem = tracker.Create();
        var acquireItem = tracker.Create();
        var reasons = new ConcurrentDictionary<InstrumentedPooledResource, List<EvictionReason>>();

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (_, _) => throw new InvalidOperationException("Predicate fault")
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (obj, reason) => reasons.GetOrAdd(obj, _ => []).Add(reason)
            }
        };

        await using (var manualPool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [manualItem], config))
        {
            manualPool.TriggerEviction();
            Assert.Equal([EvictionReason.CustomPredicateFailed], reasons[manualItem]);
            Assert.Equal(1, manualPool.GetEvictionStatistics()?.CustomEvictions);
            Assert.Equal(1, manualPool.GetEvictionStatistics()?.TotalEvictions);
        }

        await using (var acquirePool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [acquireItem], config))
        {
            var res = acquirePool.GetObject();
            Assert.True(res.IsFailure);
            Assert.Equal(PoolErrorKind.EvictionFailure, res.TryGetError(out var err) ? err.GetPoolErrorKind() : null);
            Assert.Equal([EvictionReason.CustomPredicateFailed], reasons[acquireItem]);
            Assert.Equal(1, acquirePool.GetEvictionStatistics()?.CustomEvictions);
            Assert.Equal(1, acquirePool.GetEvictionStatistics()?.TotalEvictions);
        }

        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task BackgroundTimerEviction_PropagatesActualIdleReason()
    {
        var tracker = new InstrumentedResourceTracker();
        var item = tracker.Create();
        var evictedTcs = new TaskCompletionSource<EvictionReason>(TaskCreationOptions.RunContinuationsAsynchronously);

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.IdleTimeout,
                IdleTimeout = TimeSpan.FromMilliseconds(25),
                EvictionInterval = TimeSpan.FromMilliseconds(20),
                EnableBackgroundEviction = true
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (_, reason) => evictedTcs.TrySetResult(reason)
            }
        };

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [item], config);

        var observedReason = await evictedTcs.Task.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.Equal(EvictionReason.IdleTimeout, observedReason);
        Assert.Equal(1, item.TotalDisposeCount);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ConcurrentReuseBetweenPhase1AndPhase2_PropagatesUpdatedConfirmedReason()
    {
        var tracker = new InstrumentedResourceTracker();
        var target = tracker.Create();
        var phase1Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var allowPhase2 = new ManualResetEventSlim(false);
        var observedReasons = new List<EvictionReason>();
        var evalNumber = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.Combined,
                TimeToLive = TimeSpan.FromHours(1),
                IdleTimeout = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, meta) =>
                {
                    if (!ReferenceEquals(obj, target)) return false;

                    var call = Interlocked.Increment(ref evalNumber);
                    if (call == 1)
                    {
                        // Phase 1 discovery: returns true (CustomPredicate) and pauses so a consumer can reuse target.
                        phase1Done.TrySetResult();
                        allowPhase2.Wait(PoolTestSync.DefaultTimeout);
                        return true;
                    }

                    if (call == 2)
                    {
                        // Consumer acquisition while Phase 1 is paused -> Keep so consumer acquires and returns target!
                        return false;
                    }

                    // Phase 2 re-evaluation (because AccessCount / LastReturnedAt changed) -> throws -> CustomPredicateFailed!
                    throw new InvalidOperationException("Updated failure in Phase 2");
                }
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (_, reason) => observedReasons.Add(reason)
            }
        };

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [target], config);

        var evictionTask = Task.Factory.StartNew(() => pool.TriggerEviction(), TaskCreationOptions.LongRunning);
        try
        {
            await phase1Done.Task.WaitAsync(PoolTestSync.DefaultTimeout);

            // Acquire and immediately return target so its metadata changes before Phase 2 confirms.
            using (var lease = pool.GetObject().Unwrap())
            {
                Assert.Same(target, lease.Unwrap());
            }
        }
        finally
        {
            allowPhase2.Set();
        }

        await evictionTask.WaitAsync(PoolTestSync.DefaultTimeout);

        // Final confirmed reason must be CustomPredicateFailed (from Phase 2 re-evaluation), NOT CustomPredicate (stale Phase 1)!
        Assert.Equal([EvictionReason.CustomPredicateFailed], observedReasons);
        Assert.Equal(1, target.TotalDisposeCount);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact]
    public async Task DisposeEvictedObjectsDisabled_InvokesOnEvictOnce_AndDoesNotDisposeOrInvokeOnDispose()
    {
        var tracker = new InstrumentedResourceTracker();
        var item = tracker.Create();
        var onEvictReasons = new List<EvictionReason>();
        var onDisposeCount = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                DisposeEvictedObjects = false,
                CustomEvictionPredicate = (_, _) => true
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (_, reason) => onEvictReasons.Add(reason),
                OnDispose = _ => Interlocked.Increment(ref onDisposeCount)
            }
        };

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [item], config);
        pool.TriggerEviction();

        Assert.Equal([EvictionReason.CustomPredicate], onEvictReasons);
        Assert.Equal(0, onDisposeCount);
        Assert.Equal(0, item.TotalDisposeCount);
        Assert.Equal(0, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task ValidationFailureAndPoolShutdown_DoNotInvokeOnEvictWithTimeToLive()
    {
        var tracker = new InstrumentedResourceTracker();
        var invalidItem = tracker.Create();
        var shutdownItem = tracker.Create();
        var onEvictCalls = 0;
        var onValidationFailedCalls = 0;
        var onDisposeCalls = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            ValidateOnReturn = true,
            ValidationFunction = obj => ReferenceEquals(obj, invalidItem)
                ? ExtendedResult<Unit, Error>.Err(Error.New("Invalid"))
                : ExtendedResult<Unit, Error>.Ok(Unit.Value),
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (_, _) => Interlocked.Increment(ref onEvictCalls),
                OnValidationFailed = _ => Interlocked.Increment(ref onValidationFailedCalls),
                OnDispose = _ => Interlocked.Increment(ref onDisposeCalls)
            }
        };

        // Stack order: bottom = shutdownItem, top = invalidItem
        var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [shutdownItem, invalidItem], config);

        // 1. Validation failure on return
        var lease = pool.GetObject().Unwrap();
        Assert.Same(invalidItem, lease.Unwrap());
        var returnRes = pool.ReturnObject(lease);
        Assert.True(returnRes.IsFailure);
        Assert.Equal(PoolErrorKind.ValidationFailed, returnRes.TryGetError(out var err) ? err.GetPoolErrorKind() : null);

        // 2. Pool shutdown
        await pool.DisposeAsync();

        Assert.Equal(0, Volatile.Read(ref onEvictCalls));
        Assert.Equal(1, Volatile.Read(ref onValidationFailedCalls));
        Assert.Equal(2, Volatile.Read(ref onDisposeCalls));
        tracker.AssertAllRetiredOnceAndValid();
    }
}
