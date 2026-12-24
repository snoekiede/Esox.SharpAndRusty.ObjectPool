using System.Reflection;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Disposal;

public class ReentrantShutdownTests
{
    private sealed class CallbackDisposingResource : IDisposable, IAsyncDisposable
    {
        private readonly Action? _onDispose;
        private readonly Func<ValueTask>? _onDisposeAsync;
        private int _syncDisposals;
        private int _asyncDisposals;

        public int TotalDisposeCount => Volatile.Read(ref _syncDisposals) + Volatile.Read(ref _asyncDisposals);

        public CallbackDisposingResource(Action? onDispose = null, Func<ValueTask>? onDisposeAsync = null)
        {
            _onDispose = onDispose;
            _onDisposeAsync = onDisposeAsync;
        }

        public void Dispose()
        {
            Interlocked.Increment(ref _syncDisposals);
            _onDispose?.Invoke();
        }

        public async ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _asyncDisposals);
            if (_onDisposeAsync is not null)
            {
                await _onDisposeAsync().ConfigureAwait(false);
            }
        }
    }

    [Fact(Timeout = 10_000)]
    public async Task Dispose_CalledFromCustomEvictionPredicate_DoesNotDeadlock_AndRetiresAllResourcesOnce()
    {
        var tracker = new InstrumentedResourceTracker();
        var r1 = tracker.Create();
        var r2 = tracker.Create();
        var r3 = tracker.Create();
        DynamicObjectPool<InstrumentedPooledResource>? pool = null;
        var disposedFromPredicate = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) =>
                {
                    if (Interlocked.Exchange(ref disposedFromPredicate, 1) == 0)
                    {
                        pool!.Dispose();
                    }
                    return ReferenceEquals(obj, r1);
                }
            }
        };

        pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [r1, r2, r3], config);

        // Must complete promptly without self-deadlocking.
        await Task.Run(() => pool.TriggerEviction()).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(1, Volatile.Read(ref disposedFromPredicate));
        Assert.Equal("Disposed", GetLifecycleStateName(pool));
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(PoolErrorKind.Disposed, pool.GetObject().TryGetError(out var err) ? err.GetPoolErrorKind() : null);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task Dispose_CalledFromOnEvict_DoesNotDeadlock_AndRetiresRetainedAndRemainingOnce()
    {
        var tracker = new InstrumentedResourceTracker();
        var expired = tracker.Create();
        var healthyTop = tracker.Create();
        var healthyBottom = tracker.Create();
        DynamicObjectPool<InstrumentedPooledResource>? pool = null;
        var onEvictCalled = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) => ReferenceEquals(obj, expired)
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (_, _) =>
                {
                    Interlocked.Increment(ref onEvictCalled);
                    pool!.Dispose();
                }
            }
        };

        // Stack order: bottom = healthyBottom, middle = expired, top = healthyTop (temporarily retained in Phase 2)
        pool = new DynamicObjectPool<InstrumentedPooledResource>(
            tracker.Create, [healthyBottom, expired, healthyTop], config);

        await Task.Run(() => pool.TriggerEviction()).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(1, Volatile.Read(ref onEvictCalled));
        Assert.Equal("Disposed", GetLifecycleStateName(pool));
        Assert.Equal(0, pool.AvailableObjectCount);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task Dispose_CalledFromOnDispose_DuringEvictionAndExternalShutdown_DoesNotDeadlock()
    {
        var tracker = new InstrumentedResourceTracker();
        var expired = tracker.Create();
        var healthy = tracker.Create();
        DynamicObjectPool<InstrumentedPooledResource>? pool = null;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) => ReferenceEquals(obj, expired)
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnDispose = _ => pool!.Dispose()
            }
        };

        pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [expired, healthy], config);

        await Task.Run(() => pool.TriggerEviction()).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal("Disposed", GetLifecycleStateName(pool));
        Assert.Equal(0, pool.AvailableObjectCount);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task DisposeAsync_InitiatedFromEvictionCallback_DoesNotDeadlock_AndCompletesShutdown()
    {
        var tracker = new InstrumentedResourceTracker();
        var expired = tracker.Create();
        var healthy = tracker.Create();
        DynamicObjectPool<InstrumentedPooledResource>? pool = null;
        Task? reentrantDisposeAsyncTask = null;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) =>
                {
                    reentrantDisposeAsyncTask ??= pool!.DisposeAsync().AsTask();
                    return ReferenceEquals(obj, expired);
                }
            }
        };

        pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [expired, healthy], config);

        await Task.Run(() => pool.TriggerEviction()).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.NotNull(reentrantDisposeAsyncTask);
        await reentrantDisposeAsyncTask.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.Equal("Disposed", GetLifecycleStateName(pool));
        Assert.Equal(0, pool.AvailableObjectCount);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ResourceDisposeAndDisposeAsync_CallingBackIntoPoolDisposal_DoesNotDeadlock()
    {
        // Sync resource Dispose() calling pool.Dispose()
        ObjectPool<CallbackDisposingResource>? syncPool = null;
        var syncR1 = new CallbackDisposingResource(onDispose: () => syncPool!.Dispose());
        var syncR2 = new CallbackDisposingResource(onDispose: () => syncPool!.Dispose());
        syncPool = new ObjectPool<CallbackDisposingResource>([syncR1, syncR2]);

        await Task.Run(() => syncPool.Dispose()).WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.Equal("Disposed", GetLifecycleStateName(syncPool));
        Assert.Equal(1, syncR1.TotalDisposeCount);
        Assert.Equal(1, syncR2.TotalDisposeCount);

        // Async resource DisposeAsync() awaiting pool.DisposeAsync() across an await boundary
        ObjectPool<CallbackDisposingResource>? asyncPool = null;
        var asyncR1 = new CallbackDisposingResource(onDisposeAsync: async () =>
        {
            await Task.Yield();
            await asyncPool!.DisposeAsync();
        });
        var asyncR2 = new CallbackDisposingResource(onDisposeAsync: async () =>
        {
            await Task.Yield();
            asyncPool!.Dispose();
        });
        asyncPool = new ObjectPool<CallbackDisposingResource>([asyncR1, asyncR2]);

        await asyncPool.DisposeAsync().AsTask().WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.Equal("Disposed", GetLifecycleStateName(asyncPool));
        Assert.Equal(1, asyncR1.TotalDisposeCount);
        Assert.Equal(1, asyncR2.TotalDisposeCount);
    }

    [Fact(Timeout = 10_000)]
    public async Task TimerTriggeredEviction_ReentrantDisposeAndDisposeAsync_DoesNotDeadlockOnTimerDisposal()
    {
        var tracker = new InstrumentedResourceTracker();
        var r1 = tracker.Create();
        var r2 = tracker.Create();
        var timerCallbackFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        DynamicObjectPool<InstrumentedPooledResource>? pool = null;
        var triggered = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = true,
                EvictionInterval = TimeSpan.FromMilliseconds(20),
                CustomEvictionPredicate = (obj, _) =>
                {
                    if (Interlocked.Exchange(ref triggered, 1) == 0)
                    {
                        // Invoke DisposeAsync() synchronously from inside the Timer callback;
                        // must NOT call Timer.DisposeAsync() on itself and deadlock!
                        pool!.DisposeAsync().AsTask().GetAwaiter().GetResult();
                        timerCallbackFinished.TrySetResult();
                    }
                    return ReferenceEquals(obj, r1);
                }
            }
        };

        pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [r1, r2], config);

        await timerCallbackFinished.Task.WaitAsync(PoolTestSync.DefaultTimeout);

        // External DisposeAsync awaits deferred shutdown completion cleanly.
        await pool.DisposeAsync().AsTask().WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal("Disposed", GetLifecycleStateName(pool));
        Assert.Equal(0, pool.AvailableObjectCount);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ExternalDisposal_RacingWithReentrantDisposal_ReachesDisposedWithoutDeadlock()
    {
        var tracker = new InstrumentedResourceTracker();
        var r1 = tracker.Create();
        var r2 = tracker.Create();
        var enteredPredicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var allowPredicateContinue = new ManualResetEventSlim(false);
        DynamicObjectPool<InstrumentedPooledResource>? pool = null;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) =>
                {
                    enteredPredicate.TrySetResult();
                    allowPredicateContinue.Wait(PoolTestSync.DefaultTimeout);
                    // Reentrant Dispose() + DisposeAsync() while external DisposeAsync() already won shutdown!
                    pool!.Dispose();
                    pool!.DisposeAsync().AsTask().GetAwaiter().GetResult();
                    return ReferenceEquals(obj, r1);
                }
            }
        };

        pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [r1, r2], config);

        var evictionTask = Task.Factory.StartNew(() => pool.TriggerEviction(), TaskCreationOptions.LongRunning);
        Task externalDisposeAsyncTask;
        Task externalDisposeSyncTask;

        try
        {
            await enteredPredicate.Task.WaitAsync(PoolTestSync.DefaultTimeout);

            // External callers initiate shutdown first and wait for eviction to finish.
            externalDisposeAsyncTask = pool.DisposeAsync().AsTask();
            externalDisposeSyncTask = Task.Factory.StartNew(() => pool.Dispose(), TaskCreationOptions.LongRunning);
        }
        finally
        {
            allowPredicateContinue.Set();
        }

        await Task.WhenAll(evictionTask, externalDisposeAsyncTask, externalDisposeSyncTask)
            .WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal("Disposed", GetLifecycleStateName(pool));
        Assert.Equal(0, pool.AvailableObjectCount);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ReentrantDisposal_WithOutstandingActiveLeases_AndPendingAsyncWaiters_PreservesAllInvariants()
    {
        var tracker = new InstrumentedResourceTracker();
        var activeRes = tracker.Create();
        var idleRes1 = tracker.Create();
        var idleRes2 = tracker.Create();
        DynamicObjectPool<InstrumentedPooledResource>? pool = null;
        var armEvictionDispose = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 3,
            MaxActiveObjects = 1,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) =>
                {
                    if (Volatile.Read(ref armEvictionDispose) == 1)
                    {
                        pool!.Dispose();
                    }
                    return ReferenceEquals(obj, idleRes1);
                }
            }
        };

        // Stack order: bottom = idleRes1, middle = idleRes2, top = activeRes
        pool = new DynamicObjectPool<InstrumentedPooledResource>(
            tracker.Create, [idleRes1, idleRes2, activeRes], config);

        // Occupy sole active slot and enqueue an async waiter.
        var activeLease = pool.GetObject().Unwrap();
        Assert.Same(activeRes, activeLease.Unwrap());

        var waiterTask = pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        // Arm reentrant disposal and trigger eviction -> predicate calls pool.Dispose() reentrantly!
        Volatile.Write(ref armEvictionDispose, 1);
        using (activeRes.EnterUse())
        {
            await Task.Run(() => pool.TriggerEviction()).WaitAsync(PoolTestSync.DefaultTimeout);

            // Waiter must have woken immediately with PoolErrorKind.Disposed.
            var waiterRes = await waiterTask.WaitAsync(PoolTestSync.DefaultTimeout);
            Assert.True(waiterRes.IsFailure);
            Assert.Equal(PoolErrorKind.Disposed, waiterRes.TryGetError(out var err) ? err.GetPoolErrorKind() : null);

            // Idle resources must be retired once; active lease must NOT be disposed while in use!
            Assert.Equal("Disposed", GetLifecycleStateName(pool));
            Assert.Equal(0, pool.AvailableObjectCount);
            Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
            Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
            Assert.Equal(1, idleRes1.TotalDisposeCount);
            Assert.Equal(1, idleRes2.TotalDisposeCount);
            Assert.Equal(0, activeRes.TotalDisposeCount);
        }

        // Returning outstanding lease retires activeRes exactly once without reintroducing it.
        activeLease.Dispose();
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(0, pool.AvailableObjectCount);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task DetachedChildTask_InheritingAsyncLocalAfterEvictionCompletes_ReachesDisposedWithoutStalling()
    {
        var tracker = new InstrumentedResourceTracker();
        var r1 = tracker.Create();
        var r2 = tracker.Create();
        var evictionCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? childDisposeTask = null;
        DynamicObjectPool<InstrumentedPooledResource>? pool = null;
        var spawned = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (_, _) =>
                {
                    if (Interlocked.Exchange(ref spawned, 1) == 0)
                    {
                        // Child task inherits the eviction AsyncLocal<long> ExecutionContext,
                        // but deliberately waits until the originating eviction pass has exited.
                        childDisposeTask = Task.Run(async () =>
                        {
                            await evictionCompleted.Task.ConfigureAwait(false);
                            await pool!.DisposeAsync().ConfigureAwait(false);
                        });
                    }
                    return false;
                }
            }
        };

        pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [r1, r2], config);

        // Run and complete eviction pass #1 completely before releasing the child task.
        pool.TriggerEviction();
        Assert.NotNull(childDisposeTask);
        Assert.Equal("Running", GetLifecycleStateName(pool));

        evictionCompleted.SetResult();
        await childDisposeTask.WaitAsync(PoolTestSync.DefaultTimeout);

        // Pool must reach Disposed (never permanently stuck in Disposing).
        Assert.Equal("Disposed", GetLifecycleStateName(pool));
        Assert.Equal(0, pool.AvailableObjectCount);

        // Subsequent external DisposeAsync must complete immediately without hanging.
        await pool.DisposeAsync().AsTask().WaitAsync(PoolTestSync.DefaultTimeout);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task DetachedChildTask_FromPass1_CallingDisposeDuringPass2_TreatedAsExternalShutdown()
    {
        var tracker = new InstrumentedResourceTracker();
        var r1 = tracker.Create();
        var r2 = tracker.Create();
        var pass2Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var allowPass2Exit = new ManualResetEventSlim(false);
        Task? staleChildDisposeTask = null;
        DynamicObjectPool<InstrumentedPooledResource>? pool = null;
        var passNumber = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (_, _) =>
                {
                    var currentPass = Volatile.Read(ref passNumber);
                    if (currentPass == 1 && staleChildDisposeTask is null)
                    {
                        staleChildDisposeTask = Task.Run(async () =>
                        {
                            await pass2Entered.Task.ConfigureAwait(false);
                            await pool!.DisposeAsync().ConfigureAwait(false);
                        });
                    }
                    else if (currentPass == 2)
                    {
                        pass2Entered.TrySetResult();
                        allowPass2Exit.Wait(PoolTestSync.DefaultTimeout);
                    }
                    return false;
                }
            }
        };

        pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, [r1, r2], config);

        // Pass 1 spawns child task inheriting opId = 1, then exits.
        Volatile.Write(ref passNumber, 1);
        pool.TriggerEviction();
        Assert.NotNull(staleChildDisposeTask);

        // Pass 2 runs with opId = 2; stale child task (opId = 1) calls DisposeAsync while Pass 2 is active.
        Volatile.Write(ref passNumber, 2);
        var pass2Task = Task.Factory.StartNew(() => pool.TriggerEviction(), TaskCreationOptions.LongRunning);
        try
        {
            await pass2Entered.Task.WaitAsync(PoolTestSync.DefaultTimeout);
            // Allow child task to enter DisposeAsync and observe opId mismatch (1 != 2) -> external shutdown waits on Pass 2.
            await Task.Delay(25);
        }
        finally
        {
            allowPass2Exit.Set();
        }

        await Task.WhenAll(pass2Task, staleChildDisposeTask).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal("Disposed", GetLifecycleStateName(pool));
        Assert.Equal(0, pool.AvailableObjectCount);
        tracker.AssertAllRetiredOnceAndValid();
    }

    private static string GetLifecycleStateName<T>(ObjectPool<T> pool) where T : notnull
    {
        var prop = typeof(ObjectPool<T>).GetProperty("LifecycleState", BindingFlags.Instance | BindingFlags.NonPublic)!;
        return prop.GetValue(pool)!.ToString()!;
    }
}
