using System.Diagnostics;
using System.Reflection;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

/// <summary>
/// Deterministic regression tests for asynchronous waiter signalling invariants across
/// ObjectPool, DynamicObjectPool, and QueryableObjectPool.
/// </summary>
public class AsyncWaiterSignallingTests
{
    private static int GetPendingWaiterCount<T>(ObjectPool<T> pool) where T : notnull
    {
        var field = typeof(ObjectPool<T>).GetField("_availabilityWaiters", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var queue = field.GetValue(pool)!;
        var prop = queue.GetType().GetProperty("WaiterCount", BindingFlags.Instance | BindingFlags.Public)!;
        return (int)prop.GetValue(queue)!;
    }

    private static async Task WaitUntilWaiterCountAsync<T>(ObjectPool<T> pool, int expectedCount, TimeSpan timeout) where T : notnull
    {
        var sw = Stopwatch.StartNew();
        while (GetPendingWaiterCount(pool) < expectedCount)
        {
            if (sw.Elapsed > timeout)
            {
                throw new TimeoutException($"Expected at least {expectedCount} pending waiters, observed {GetPendingWaiterCount(pool)}.");
            }
            await Task.Delay(5);
        }
    }

    [Fact]
    public async Task FactoryFailure_ReleasesCapacityToExistingAsyncWaiter()
    {
        using var enteredFactory = new ManualResetEventSlim(false);
        using var allowFactoryThrow = new ManualResetEventSlim(false);
        var callCount = 0;

        var config = new PoolConfiguration<object>
        {
            MaxActiveObjects = 1,
            MaxPoolSize = 2
        };

        await using var pool = new DynamicObjectPool<object>(() =>
        {
            var n = Interlocked.Increment(ref callCount);
            if (n == 1)
            {
                enteredFactory.Set();
                allowFactoryThrow.Wait(TimeSpan.FromSeconds(5));
                throw new InvalidOperationException("Transient factory failure");
            }
            return new object();
        }, config);

        // Synchronous acquisition reserves the only active slot and blocks inside the factory.
        var syncGetTask = Task.Run(() => pool.GetObject());
        Assert.True(enteredFactory.Wait(TimeSpan.FromSeconds(5)));

        // Asynchronous acquisition sees CapacityReached and registers a waiter.
        var asyncGetTask = pool.GetObjectAsync(TimeSpan.FromSeconds(5));
        await WaitUntilWaiterCountAsync(pool, 1, TimeSpan.FromSeconds(2));

        // Factory throws -> active slot is rolled back -> waiter must wake immediately and succeed.
        var sw = Stopwatch.StartNew();
        allowFactoryThrow.Set();

        var syncResult = await syncGetTask;
        Assert.True(syncResult.IsFailure);
        Assert.True(syncResult.TryGetError(out var syncErr));
        Assert.Equal(PoolErrorKind.FactoryFailure, syncErr.GetPoolErrorKind());

        var asyncResult = await asyncGetTask.WaitAsync(TimeSpan.FromSeconds(2));
        sw.Stop();

        Assert.True(asyncResult.IsSuccess);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(1), $"Waiter took {sw.Elapsed} instead of waking immediately.");
        asyncResult.Unwrap().Dispose();

        Assert.Equal(0, GetPendingWaiterCount(pool));
    }

    [Fact]
    public async Task MultipleWaiters_CompetingForReleasedCapacity_AllEventuallySucceedWithoutThunderingHerd()
    {
        using var enteredFactory = new ManualResetEventSlim(false);
        using var allowFactoryThrow = new ManualResetEventSlim(false);
        var callCount = 0;

        var config = new PoolConfiguration<object>
        {
            MaxActiveObjects = 1,
            MaxPoolSize = 2
        };

        await using var pool = new DynamicObjectPool<object>(() =>
        {
            if (Interlocked.Increment(ref callCount) == 1)
            {
                enteredFactory.Set();
                allowFactoryThrow.Wait(TimeSpan.FromSeconds(5));
                throw new InvalidOperationException("First call fails");
            }
            return new object();
        }, config);

        var syncTask = Task.Run(() => pool.GetObject());
        Assert.True(enteredFactory.Wait(TimeSpan.FromSeconds(5)));

        // Register 3 concurrent waiters competing for the single capacity slot.
        var waiters = Enumerable.Range(0, 3)
            .Select(_ => Task.Run(async () =>
            {
                var res = await pool.GetObjectAsync(TimeSpan.FromSeconds(5));
                Assert.True(res.IsSuccess);
                using var lease = res.Unwrap();
                await Task.Delay(10);
            }))
            .ToArray();

        await WaitUntilWaiterCountAsync(pool, 3, TimeSpan.FromSeconds(2));

        // Release failing factory -> wakes one waiter, which returns and wakes the next, etc.
        allowFactoryThrow.Set();
        await syncTask;
        await Task.WhenAll(waiters).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(0, GetPendingWaiterCount(pool));
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
    }

    [Fact]
    public async Task CancelledWaiter_DoesNotConsumeNotificationNeededByNextWaiter()
    {
        await using var pool = new ObjectPool<int>([1]);
        var held = pool.GetObject().Unwrap();

        using var cts1 = new CancellationTokenSource();
        var waiter1 = pool.GetObjectAsync(TimeSpan.FromSeconds(5), cts1.Token);
        await WaitUntilWaiterCountAsync(pool, 1, TimeSpan.FromSeconds(2));

        var waiter2 = pool.GetObjectAsync(TimeSpan.FromSeconds(5));
        await WaitUntilWaiterCountAsync(pool, 2, TimeSpan.FromSeconds(2));

        // Cancel waiter1 and immediately return the resource; waiter2 must receive the notification.
        await cts1.CancelAsync();
        held.Dispose();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiter1);

        var res2 = await waiter2.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(res2.IsSuccess);
        res2.Unwrap().Dispose();

        Assert.Equal(0, GetPendingWaiterCount(pool));
    }

    [Fact]
    public async Task TimedOutWaiter_DoesNotConsumeNotificationAndCleansUpRegistration()
    {
        await using var pool = new ObjectPool<int>([1]);
        var held = pool.GetObject().Unwrap();

        var shortWaiter = pool.GetObjectAsync(TimeSpan.FromMilliseconds(35));
        await WaitUntilWaiterCountAsync(pool, 1, TimeSpan.FromSeconds(2));

        var longWaiter = pool.GetObjectAsync(TimeSpan.FromSeconds(5));
        await WaitUntilWaiterCountAsync(pool, 2, TimeSpan.FromSeconds(2));

        // Let shortWaiter time out first.
        var shortResult = await shortWaiter.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(shortResult.IsFailure);
        Assert.True(shortResult.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.Timeout, err.GetPoolErrorKind());

        // Only longWaiter should remain registered.
        Assert.Equal(1, GetPendingWaiterCount(pool));

        // Returning held wakes longWaiter immediately.
        held.Dispose();
        var longResult = await longWaiter.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(longResult.IsSuccess);
        longResult.Unwrap().Dispose();

        Assert.Equal(0, GetPendingWaiterCount(pool));
    }

    [Fact]
    public async Task QueryablePool_PredicateMismatchRestoringItems_WakesContendedWaiter()
    {
        using var enteredPredicateOnSecond = new ManualResetEventSlim(false);
        using var allowScanToFinish = new ManualResetEventSlim(false);

        await using var pool = new QueryableObjectPool<int>([1, 2]);

        // Thread 1 pops 2 (top) into tempStack, then pauses while inspecting 1.
        var scanTask = Task.Run(() => pool.GetObject(x =>
        {
            if (x == 1)
            {
                enteredPredicateOnSecond.Set();
                allowScanToFinish.Wait(TimeSpan.FromSeconds(5));
            }
            return false; // mismatch -> restores [1, 2] to AvailableObjects
        }));

        Assert.True(enteredPredicateOnSecond.Wait(TimeSpan.FromSeconds(5)));

        // Thread 2 wants 2, which is temporarily in Thread 1's tempStack -> enqueues as scan-contended waiter.
        var waiterTask = pool.GetObjectAsync(x => x == 2, TimeSpan.FromSeconds(5));
        await WaitUntilWaiterCountAsync(pool, 1, TimeSpan.FromSeconds(2));

        // Release Thread 1 -> restores [1, 2] and wakes contended waiter immediately.
        allowScanToFinish.Set();
        var scanResult = await scanTask;
        Assert.True(scanResult.IsFailure);

        var waiterResult = await waiterTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(waiterResult.IsSuccess);
        using var lease = waiterResult.Unwrap();
        Assert.Equal(2, lease.Unwrap());

        Assert.Equal(0, GetPendingWaiterCount(pool));
    }

    [Fact]
    public async Task QueryablePool_ThrowingPredicateRestoringItems_WakesContendedWaiter()
    {
        using var enteredPredicate = new ManualResetEventSlim(false);
        using var allowThrow = new ManualResetEventSlim(false);

        await using var pool = new QueryableObjectPool<int>([1, 2]);

        var throwingScan = Task.Run(() =>
        {
            Assert.Throws<InvalidOperationException>(() => pool.GetObject(x =>
            {
                if (x == 1)
                {
                    enteredPredicate.Set();
                    allowThrow.Wait(TimeSpan.FromSeconds(5));
                    throw new InvalidOperationException("Predicate failed");
                }
                return false;
            }));
        });

        Assert.True(enteredPredicate.Wait(TimeSpan.FromSeconds(5)));

        var waiterTask = pool.GetObjectAsync(x => x == 2, TimeSpan.FromSeconds(5));
        await WaitUntilWaiterCountAsync(pool, 1, TimeSpan.FromSeconds(2));

        allowThrow.Set();
        await throwingScan;

        var waiterResult = await waiterTask.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.True(waiterResult.IsSuccess);
        using var lease = waiterResult.Unwrap();
        Assert.Equal(2, lease.Unwrap());

        Assert.Equal(0, GetPendingWaiterCount(pool));
    }

    [Fact]
    public async Task RepeatedSyncOperationsFollowedByAsyncExhaustion_NoStaleNotificationsOrSpin()
    {
        await using var pool = new ObjectPool<int>([1]);

        for (var i = 0; i < 20_000; i++)
        {
            using var l = pool.GetObject().Unwrap();
        }

        using var held = pool.GetObject().Unwrap();
        var emptyBefore = pool.Statistics.PoolEmptyCount;

        var res = await pool.GetObjectAsync(TimeSpan.FromMilliseconds(50));
        Assert.True(res.IsFailure);
        Assert.True(res.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.Timeout, err.GetPoolErrorKind());
        Assert.Equal(2, pool.Statistics.PoolEmptyCount - emptyBefore);
        Assert.Equal(0, GetPendingWaiterCount(pool));
    }

    [Fact]
    public async Task UnsatisfiablePredicates_MultipleWaiters_DoNotPingPongSpin()
    {
        await using var pool = new QueryableObjectPool<int>([1, 2]);

        var evals1 = 0;
        var evals2 = 0;

        var w1 = pool.GetObjectAsync(x =>
        {
            Interlocked.Increment(ref evals1);
            return x == 999;
        }, TimeSpan.FromMilliseconds(100));

        var w2 = pool.GetObjectAsync(x =>
        {
            Interlocked.Increment(ref evals2);
            return x == 888;
        }, TimeSpan.FromMilliseconds(100));

        var results = await Task.WhenAll(w1, w2);

        Assert.All(results, r => Assert.True(r.IsFailure));
        Assert.True(evals1 < 20, $"Waiter 1 evaluated predicate {evals1} times (ping-pong spin detected).");
        Assert.True(evals2 < 20, $"Waiter 2 evaluated predicate {evals2} times (ping-pong spin detected).");
        Assert.Equal(0, GetPendingWaiterCount(pool));
    }

    [Fact]
    public async Task PoolShutdownWhileWaitersRegistered_WakesAllWithDisposedAndLeavesZeroWaiters()
    {
        var pool = new ObjectPool<int>([1]);
        using var held = pool.GetObject().Unwrap();

        var waiters = Enumerable.Range(0, 5)
            .Select(_ => pool.GetObjectAsync(TimeSpan.FromSeconds(10)))
            .ToArray();

        await WaitUntilWaiterCountAsync(pool, 5, TimeSpan.FromSeconds(2));

        await pool.DisposeAsync();

        var results = await Task.WhenAll(waiters).WaitAsync(TimeSpan.FromSeconds(2));
        Assert.All(results, r =>
        {
            Assert.True(r.IsFailure);
            Assert.True(r.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.Disposed, err.GetPoolErrorKind());
        });

        Assert.Equal(0, GetPendingWaiterCount(pool));
    }

    [Fact(Timeout = 20_000)]
    public async Task NoLeakedWaiterRegistrations_AfterMixedTimeoutsCancellationsAndCompletions()
    {
        await using var pool = new ObjectPool<int>([1]);
        var held = pool.GetObject().Unwrap();

        // 1. Timeout waiter
        var t1 = pool.GetObjectAsync(TimeSpan.FromMilliseconds(20));

        // 2. Cancelled waiter
        using var cts = new CancellationTokenSource();
        var t2 = pool.GetObjectAsync(TimeSpan.FromSeconds(15), cts.Token);

        // 3. Succeeding waiter
        var t3 = pool.GetObjectAsync(TimeSpan.FromSeconds(15));

        await WaitUntilWaiterCountAsync(pool, 2, TimeSpan.FromSeconds(10));
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => t2);

        Assert.True((await t1).IsFailure);

        held.Dispose();
        var r3 = await t3.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.True(r3.IsSuccess, r3.TryGetError(out var err) ? err.Message : "Expected success");
        r3.Unwrap().Dispose();

        Assert.Equal(0, GetPendingWaiterCount(pool));
    }
}
