using System.Reflection;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

/// <summary>
/// Deterministic regression tests for post-notification cancellation and timeout races
/// in <see cref="ObjectPool{T}.GetObjectAsync"/> and <see cref="QueryableObjectPool{T}.GetObjectAsync"/>.
/// </summary>
public class PostNotificationCancellationTests
{
    private static void SetAfterSignalledHook<T>(ObjectPool<T> pool, Action? hook) where T : notnull
    {
        SetAfterSignalledTimeoutHook(pool, hook is null ? null : _ => hook());
    }

    private static void SetAfterSignalledTimeoutHook<T>(ObjectPool<T> pool, Action<CancellationTokenSource>? hook) where T : notnull
    {
        var prop = typeof(ObjectPool<T>).GetProperty(
            "OnAfterWaiterSignalledForTesting",
            BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(prop);
        prop!.SetValue(pool, hook);
    }

    [Fact(Timeout = 10_000)]
    public async Task FixedPool_PostNotificationCancellation_ForwardsSignalToSecondWaiter()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource], new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 1,
            MaxActiveObjects = 1
        });

        using var cts1 = new CancellationTokenSource();
        var hookFired = 0;

        // Deterministic hook: when waiter 1 receives its notification (and before it attempts acquisition),
        // cancel cts1 right at the exact post-notification race window.
        SetAfterSignalledHook(pool, () =>
        {
            if (Interlocked.Exchange(ref hookFired, 1) == 0)
            {
                cts1.Cancel();
            }
        });

        // 1. Acquire the sole resource.
        var holder = pool.GetObject().Unwrap();

        // 2. Register two asynchronous waiters in deterministic FIFO order.
        var waiter1Task = pool.GetObjectAsync(PoolTestSync.DefaultTimeout, cts1.Token);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        var waiter2Task = pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 2, PoolTestSync.DefaultTimeout);

        // 3. Return the resource -> SignalOne wakes waiter 1 -> hook cancels cts1 before acquisition -> forwards to waiter 2.
        holder.Dispose();

        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await waiter1Task.WaitAsync(PoolTestSync.DefaultTimeout));

        var waiter2Result = await waiter2Task.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(waiter2Result.IsSuccess);
        using (var lease2 = waiter2Result.Unwrap())
        {
            Assert.Same(resource, lease2.Unwrap());
            Assert.False(resource.IsDisposed);
        }

        Assert.Equal(1, hookFired);
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task PreCancelledToken_WhenResourceImmediatelyAvailable_ThrowsWithoutAcquiring()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await pool.GetObjectAsync(PoolTestSync.DefaultTimeout, cts.Token));

        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));

        // Same consistent policy on QueryableObjectPool.
        var qResource = tracker.Create();
        await using var qPool = new QueryableObjectPool<InstrumentedPooledResource>([qResource]);
        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await qPool.GetObjectAsync(_ => true, PoolTestSync.DefaultTimeout, cts.Token));

        Assert.Equal(1, qPool.AvailableObjectCount);
        Assert.Equal(0, qPool.Statistics.CurrentActiveObjects);
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(qPool));

        await pool.DisposeAsync();
        await qPool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task MultipleConsecutivePostNotificationCancelledWaiters_ForwardChainReachesHealthyWaiter()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        var tokens = Enumerable.Range(0, 3).Select(_ => new CancellationTokenSource()).ToArray();
        var cancelIndex = 0;

        SetAfterSignalledHook(pool, () =>
        {
            var idx = Interlocked.Increment(ref cancelIndex) - 1;
            if (idx < tokens.Length)
            {
                tokens[idx].Cancel();
            }
        });

        var holder = pool.GetObject().Unwrap();

        var cancelledTasks = new Task<Types.ExtendedResult<PoolModel<InstrumentedPooledResource>, Types.Error>>[tokens.Length];
        for (var i = 0; i < tokens.Length; i++)
        {
            cancelledTasks[i] = pool.GetObjectAsync(PoolTestSync.DefaultTimeout, tokens[i].Token);
            await PoolTestSync.WaitUntilWaiterCountAsync(pool, i + 1, PoolTestSync.DefaultTimeout);
        }

        var survivorTask = pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, tokens.Length + 1, PoolTestSync.DefaultTimeout);

        // Single return must forward across all 3 post-notification-cancelled waiters to the 4th survivor.
        holder.Dispose();

        foreach (var t in cancelledTasks)
        {
            await Assert.ThrowsAsync<OperationCanceledException>(async () =>
                await t.WaitAsync(PoolTestSync.DefaultTimeout));
        }

        var survivorRes = await survivorTask.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(survivorRes.IsSuccess);
        using (var lease = survivorRes.Unwrap())
        {
            Assert.Same(resource, lease.Unwrap());
        }

        foreach (var cts in tokens) cts.Dispose();
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task PostNotificationTimeout_ForwardsSignalToNextWaiter()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        var firstSignalled = 0;
        SetAfterSignalledTimeoutHook(pool, timeoutCts =>
        {
            if (Interlocked.Exchange(ref firstSignalled, 1) == 0)
            {
                timeoutCts.Cancel();
            }
        });

        var holder = pool.GetObject().Unwrap();

        var shortTimeoutWaiter = pool.GetObjectAsync(TimeSpan.FromSeconds(30));
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        var longTimeoutWaiter = pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 2, PoolTestSync.DefaultTimeout);

        holder.Dispose();

        var timedOutRes = await shortTimeoutWaiter.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.Equal(1, firstSignalled);
        Assert.True(timedOutRes.IsFailure);
        Assert.True(timedOutRes.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.Timeout, err.GetPoolErrorKind());

        var survivorRes = await longTimeoutWaiter.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(survivorRes.IsSuccess);
        using (var lease = survivorRes.Unwrap())
        {
            Assert.Same(resource, lease.Unwrap());
        }

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task PostNotificationCancellationDuringCapacityRollback_ForwardsCapacitySignalToNextWaiter()
    {
        using var enteredFactory = new ManualResetEventSlim(false);
        using var allowFactoryThrow = new ManualResetEventSlim(false);
        var tracker = new InstrumentedResourceTracker();
        var failFirst = 1;

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(() =>
        {
            if (Interlocked.Exchange(ref failFirst, 0) == 1)
            {
                enteredFactory.Set();
                allowFactoryThrow.Wait(PoolTestSync.DefaultTimeout);
                throw new InvalidOperationException("Transient factory failure");
            }
            return tracker.Create();
        }, new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 2,
            MaxActiveObjects = 1
        });

        using var cts1 = new CancellationTokenSource();
        var hookFired = 0;
        SetAfterSignalledHook(pool, () =>
        {
            if (Interlocked.Exchange(ref hookFired, 1) == 0)
            {
                cts1.Cancel();
            }
        });

        // Reserve sole active slot inside blocking factory.
        var failingTask = Task.Factory.StartNew(() => pool.GetObject(), TaskCreationOptions.LongRunning);
        Assert.True(enteredFactory.Wait(PoolTestSync.DefaultTimeout));

        var waiter1 = pool.GetObjectAsync(PoolTestSync.DefaultTimeout, cts1.Token);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        var waiter2 = pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 2, PoolTestSync.DefaultTimeout);

        // Factory throws -> rolls back active slot -> SignalCapacityAvailable -> waiter1 cancels post-notification -> forwards to waiter2.
        allowFactoryThrow.Set();

        var failRes = await failingTask.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(failRes.IsFailure);

        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await waiter1.WaitAsync(PoolTestSync.DefaultTimeout));

        var waiter2Res = await waiter2.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(waiter2Res.IsSuccess);
        using (var lease = waiter2Res.Unwrap())
        {
            Assert.False(lease.Unwrap().IsDisposed);
        }

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task QueryablePool_PostNotificationCancellation_HandlesScanRestorationAndCapacityForwarding()
    {
        var tracker = new InstrumentedResourceTracker();
        var r1 = tracker.Create();
        var r2 = tracker.Create();

        await using var pool = new QueryableObjectPool<InstrumentedPooledResource>([r1, r2], new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 2,
            MaxActiveObjects = 1
        });

        using var cts1 = new CancellationTokenSource();
        var hookFired = 0;
        SetAfterSignalledHook(pool, () =>
        {
            if (Interlocked.Exchange(ref hookFired, 1) == 0)
            {
                cts1.Cancel();
            }
        });

        // Hold sole active slot (MaxActiveObjects = 1).
        var holder = pool.GetObject().Unwrap();

        var waiter1 = pool.GetObjectAsync(x => ReferenceEquals(x, r1) || ReferenceEquals(x, r2), PoolTestSync.DefaultTimeout, cts1.Token);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        var waiter2 = pool.GetObjectAsync(x => ReferenceEquals(x, r1) || ReferenceEquals(x, r2), PoolTestSync.DefaultTimeout);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 2, PoolTestSync.DefaultTimeout);

        holder.Dispose();

        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await waiter1.WaitAsync(PoolTestSync.DefaultTimeout));

        var res2 = await waiter2.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(res2.IsSuccess);
        using (var lease2 = res2.Unwrap())
        {
            Assert.False(lease2.Unwrap().IsDisposed);
        }

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ConcurrentShutdownAndNotification_CompletesCleanlyWithZeroLeakedWaiters()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        var disposeStarted = 0;
        Task? disposeTask = null;
        SetAfterSignalledHook(pool, () =>
        {
            if (Interlocked.Exchange(ref disposeStarted, 1) == 0)
            {
                disposeTask = pool.DisposeAsync().AsTask();
            }
        });

        var holder = pool.GetObject().Unwrap();
        var waiterTask = pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        holder.Dispose();

        var waiterRes = await waiterTask.WaitAsync(PoolTestSync.DefaultTimeout);
        if (disposeTask is not null)
        {
            await disposeTask.WaitAsync(PoolTestSync.DefaultTimeout);
        }
        else
        {
            await pool.DisposeAsync();
        }

        if (waiterRes.IsSuccess)
        {
            waiterRes.Unwrap().Dispose();
        }
        else
        {
            Assert.True(waiterRes.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.Disposed, err.GetPoolErrorKind());
        }

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 20_000)]
    public async Task ConcurrentSyncConsumerStealingNotifiedResource_WaiterReenqueuesAndSucceedsOnNextReturn()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        var stolen = new TaskCompletionSource<Types.ExtendedResult<PoolModel<InstrumentedPooledResource>, Types.Error>>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var stoleOnce = 0;
        SetAfterSignalledHook(pool, () =>
        {
            if (Interlocked.Exchange(ref stoleOnce, 1) == 0)
            {
                stolen.TrySetResult(pool.GetObject());
            }
        });

        using var holder = pool.GetObject().Unwrap();
        var waiterTask = pool.GetObjectAsync(TimeSpan.FromSeconds(30));
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        holder.Dispose();

        var stealResult = await stolen.Task.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(stealResult.IsSuccess);
        using var stolenLease = stealResult.Unwrap();
        Assert.Same(resource, stolenLease.Unwrap());

        // Confirm that the notified waiter re-enqueued while the stolen resource is still held.
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);
        Assert.False(waiterTask.IsCompleted);
        stolenLease.Dispose();

        var waiterRes = await waiterTask.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(waiterRes.IsSuccess);
        using (var lease = waiterRes.Unwrap())
        {
            Assert.Same(resource, lease.Unwrap());
        }

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task RepeatedPostNotificationCancellationHandoffs_LeakZeroWaitersAndAccumulateZeroSignals()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        for (var i = 0; i < 30; i++)
        {
            using var cts = new CancellationTokenSource();
            var fired = 0;
            SetAfterSignalledHook(pool, () =>
            {
                if (Interlocked.Exchange(ref fired, 1) == 0)
                {
                    cts.Cancel();
                }
            });

            var holder = pool.GetObject().Unwrap();
            var w1 = pool.GetObjectAsync(PoolTestSync.DefaultTimeout, cts.Token);
            await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

            var w2 = pool.GetObjectAsync(PoolTestSync.DefaultTimeout);
            await PoolTestSync.WaitUntilWaiterCountAsync(pool, 2, PoolTestSync.DefaultTimeout);

            holder.Dispose();

            await Assert.ThrowsAsync<OperationCanceledException>(async () =>
                await w1.WaitAsync(PoolTestSync.DefaultTimeout));

            var res2 = await w2.WaitAsync(PoolTestSync.DefaultTimeout);
            Assert.True(res2.IsSuccess);
            res2.Unwrap().Dispose();
            Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        }

        // Verify no notifications accumulated when no waiters are present.
        SetAfterSignalledHook(pool, null);
        using var held = pool.GetObject().Unwrap();
        var emptyBefore = pool.Statistics.PoolEmptyCount;
        var timedOut = await pool.GetObjectAsync(TimeSpan.FromMilliseconds(30));
        Assert.True(timedOut.IsFailure);
        Assert.True(timedOut.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.Timeout, err.GetPoolErrorKind());
        Assert.InRange(pool.Statistics.PoolEmptyCount - emptyBefore, 1, 3);
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));

        held.Dispose();
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task MonotonicDeadline_DelayedTimerCallback_ReturnsTimeoutAndForwardsSignalToNextWaiter()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        var clock = new ManualMonotonicTimeProvider();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);
        SetTimeProvider(pool, clock);

        var firstSignalled = 0;
        SetAfterSignalledTimeoutHook(pool, timeoutCts =>
        {
            if (Interlocked.Exchange(ref firstSignalled, 1) == 0)
            {
                // Advance the monotonic clock past the 2-second deadline WITHOUT cancelling timeoutCts,
                // simulating a delayed TimerQueue callback under heavy ThreadPool load.
                Assert.False(timeoutCts.IsCancellationRequested);
                clock.Advance(TimeSpan.FromSeconds(3));
            }
        });

        var holder = pool.GetObject().Unwrap();

        // First waiter has a 2s timeout; second waiter has a 10s timeout (still valid after +3s advance).
        var expiredWaiter = pool.GetObjectAsync(TimeSpan.FromSeconds(2));
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        var survivorWaiter = pool.GetObjectAsync(TimeSpan.FromSeconds(10));
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 2, PoolTestSync.DefaultTimeout);

        holder.Dispose();

        var expiredRes = await expiredWaiter.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.Equal(1, Volatile.Read(ref firstSignalled));
        Assert.True(expiredRes.IsFailure);
        Assert.Equal(PoolErrorKind.Timeout, expiredRes.TryGetError(out var err) ? err.GetPoolErrorKind() : null);

        var survivorRes = await survivorWaiter.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(survivorRes.IsSuccess);
        using (var lease = survivorRes.Unwrap())
        {
            Assert.Same(resource, lease.Unwrap());
        }

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task QueryablePool_MonotonicDeadline_DelayedTimerCallback_ReturnsTimeoutAndAllowsNextWaiterToAcquire()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        var clock = new ManualMonotonicTimeProvider();
        await using var pool = new QueryableObjectPool<InstrumentedPooledResource>([resource]);
        SetTimeProvider(pool, clock);

        var firstSignalled = 0;
        var clockAdvanceLock = new object();
        SetAfterSignalledTimeoutHook(pool, timeoutCts =>
        {
            // Return broadcasts to both waiters; neither may check its deadline before the clock advances.
            lock (clockAdvanceLock)
            {
                if (firstSignalled == 0)
                {
                    Assert.False(timeoutCts.IsCancellationRequested);
                    clock.Advance(TimeSpan.FromSeconds(45));
                    firstSignalled = 1;
                }
            }
        });

        var holder = pool.GetObject().Unwrap();

        var expiredWaiter = pool.GetObjectAsync(r => ReferenceEquals(r, resource), TimeSpan.FromSeconds(30));
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 1, PoolTestSync.DefaultTimeout);

        var survivorWaiter = pool.GetObjectAsync(r => ReferenceEquals(r, resource), TimeSpan.FromMinutes(2));
        await PoolTestSync.WaitUntilWaiterCountAsync(pool, 2, PoolTestSync.DefaultTimeout);

        holder.Dispose();

        var expiredRes = await expiredWaiter.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.Equal(1, Volatile.Read(ref firstSignalled));
        Assert.True(expiredRes.IsFailure);
        Assert.Equal(PoolErrorKind.Timeout, expiredRes.TryGetError(out var err) ? err.GetPoolErrorKind() : null);

        var survivorRes = await survivorWaiter.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(survivorRes.IsSuccess);
        using (var lease = survivorRes.Unwrap())
        {
            Assert.Same(resource, lease.Unwrap());
        }

        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task QueryablePool_PredicateThrowsDuringPostEnqueueRetry_CancelsWaiterAndRestoresItems()
    {
        var tracker = new InstrumentedResourceTracker();
        var item = tracker.Create();
        await using var pool = new QueryableObjectPool<InstrumentedPooledResource>([item]);

        var invocation = 0;
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await pool.GetObjectAsync(
                _ =>
                {
                    var call = Interlocked.Increment(ref invocation);
                    // Call 1 (initial attempt): returns false -> enters wait loop and enqueues waiter.
                    // Call 2 (post-enqueue retry): throws -> must cancel waiter registration and restore item.
                    if (call == 2)
                    {
                        throw new InvalidOperationException("Retry predicate boom");
                    }
                    return false;
                },
                PoolTestSync.DefaultTimeout));

        Assert.Equal(2, invocation);
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        using (var lease = pool.GetObject(r => ReferenceEquals(r, item)).Unwrap())
        {
            Assert.Same(item, lease.Unwrap());
        }

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    private static void SetTimeProvider<T>(ObjectPool<T> pool, TimeProvider timeProvider) where T : notnull
    {
        var prop = typeof(ObjectPool<T>).GetProperty(
            "TimeProvider",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        prop.SetValue(pool, timeProvider);
    }

    private sealed class ManualMonotonicTimeProvider : TimeProvider
    {
        private long _ticks = TimeSpan.TicksPerSecond * 1000;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _ticks);

        public void Advance(TimeSpan delta) => Interlocked.Add(ref _ticks, delta.Ticks);
    }
}
