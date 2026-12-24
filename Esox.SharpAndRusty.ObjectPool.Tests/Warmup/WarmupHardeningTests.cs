using System.Collections.Concurrent;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.CircuitBreaker;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Warmup;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Warmup;

/// <summary>
/// Deterministic tests covering hardened WarmUpAsync and WarmUpToPercentageAsync behavior.
/// </summary>
public class WarmupHardeningTests
{
    private sealed class DisposableItem : IDisposable, IAsyncDisposable
    {
        private int _disposeCount;
        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public void Dispose() => Interlocked.Increment(ref _disposeCount);
        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            return ValueTask.CompletedTask;
        }
    }

    [Fact]
    public async Task AllFactoriesSucceed_ReportsCompletedAndInvokesOnCreate()
    {
        var onCreateCount = 0;
        var config = new PoolConfiguration<DisposableItem>
        {
            MaxPoolSize = 10,
            LifecycleHooks = new LifecycleHooks<DisposableItem>
            {
                OnCreate = _ => Interlocked.Increment(ref onCreateCount)
            }
        };

        await using var pool = new DynamicObjectPool<DisposableItem>(() => new DisposableItem(), config);
        Assert.Equal(WarmupState.NotStarted, pool.GetWarmupStatus().State);

        var result = await pool.WarmUpAsync(6);

        Assert.True(result.IsSuccess);
        Assert.Equal(6, pool.AvailableObjectCount);
        Assert.Equal(6, onCreateCount);

        var status = pool.GetWarmupStatus();
        Assert.Equal(WarmupState.Completed, status.State);
        Assert.True(status.IsWarmedUp);
        Assert.Equal(6, status.ObjectsCreated);
        Assert.Equal(6, status.TargetSize);
        Assert.Equal(100.0, status.ProgressPercentage);
        Assert.Empty(status.Errors);
        Assert.NotNull(status.CompletedAt);

        // Snapshot isolation: mutating returned status Errors does not affect pool internal status.
        status.Errors.Add("mutated");
        Assert.Empty(pool.GetWarmupStatus().Errors);
    }

    [Fact]
    public async Task AllFactoriesFail_ReturnsFailureResultAndFailedState()
    {
        await using var pool = new DynamicObjectPool<DisposableItem>(
            () => throw new InvalidOperationException("Boom"),
            new PoolConfiguration<DisposableItem> { MaxPoolSize = 10 });

        var result = await pool.WarmUpAsync(6);

        Assert.True(result.IsFailure);
        Assert.True(result.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.FactoryFailure, err.GetPoolErrorKind());

        var status = pool.GetWarmupStatus();
        Assert.Equal(WarmupState.Failed, status.State);
        Assert.False(status.IsWarmedUp);
        Assert.Equal(0, status.ObjectsCreated);
        Assert.Equal(6, status.Errors.Count);
        Assert.Equal(0, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task PartialFactoryFailures_ReportsPartiallyCompletedAndIsWarmedUpFalse()
    {
        var calls = 0;
        await using var pool = new DynamicObjectPool<DisposableItem>(() =>
        {
            if (Interlocked.Increment(ref calls) % 2 == 0)
            {
                throw new InvalidOperationException("Even failure");
            }
            return new DisposableItem();
        }, new PoolConfiguration<DisposableItem> { MaxPoolSize = 10 });

        var result = await pool.WarmUpAsync(6);

        // Partial success returns Ok while status clearly reports PartiallyCompleted and IsWarmedUp = false.
        Assert.True(result.IsSuccess);
        var status = pool.GetWarmupStatus();
        Assert.Equal(WarmupState.PartiallyCompleted, status.State);
        Assert.False(status.IsWarmedUp);
        Assert.Equal(3, status.ObjectsCreated);
        Assert.Equal(3, status.Errors.Count);
        Assert.Equal(3, pool.AvailableObjectCount);
    }

    [Fact(Timeout = 20_000)]
    public async Task ConcurrentWarmUpCalls_RejectsOverlappingCallWithoutCorruptingStatus()
    {
        var enteredFactory = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseFactory = new ManualResetEventSlim(false);
        var pausedFirst = 0;

        await using var pool = new DynamicObjectPool<DisposableItem>(() =>
        {
            if (Interlocked.Exchange(ref pausedFirst, 1) == 0)
            {
                enteredFactory.TrySetResult();
                releaseFactory.Wait(TimeSpan.FromSeconds(15));
            }
            return new DisposableItem();
        }, new PoolConfiguration<DisposableItem> { MaxPoolSize = 10 });

        var firstWarmup = pool.WarmUpAsync(4);
        try
        {
            await enteredFactory.Task.WaitAsync(TimeSpan.FromSeconds(15));

            // While first is InProgress, status reflects InProgress and overlapping warm-up is rejected.
            Assert.Equal(WarmupState.InProgress, pool.GetWarmupStatus().State);

            var secondWarmup = await pool.WarmUpAsync(4);
            Assert.True(secondWarmup.IsFailure);
            Assert.True(secondWarmup.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.WarmupInProgress, err.GetPoolErrorKind());
        }
        finally
        {
            releaseFactory.Set();
        }

        var firstResult = await firstWarmup.WaitAsync(TimeSpan.FromSeconds(15));

        Assert.True(firstResult.IsSuccess);
        Assert.Equal(WarmupState.Completed, pool.GetWarmupStatus().State);
        Assert.Equal(4, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task CancellationBeforeWarmUp_NeverInvokesFactoryAndReportsCancelled()
    {
        var factoryCalls = 0;
        await using var pool = new DynamicObjectPool<DisposableItem>(() =>
        {
            Interlocked.Increment(ref factoryCalls);
            return new DisposableItem();
        });

        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        var result = await pool.WarmUpAsync(5, cts.Token);

        Assert.True(result.IsFailure);
        Assert.Equal(0, factoryCalls);
        Assert.Equal(WarmupState.Cancelled, pool.GetWarmupStatus().State);
        Assert.False(pool.GetWarmupStatus().IsWarmedUp);
    }

    [Fact(Timeout = 20_000)]
    public async Task CancellationDuringBatch_RetiresCreatedObjectsExactlyOnce()
    {
        var enteredBatch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseBatch = new ManualResetEventSlim(false);
        var pausedFirst = 0;
        var created = new ConcurrentBag<DisposableItem>();

        await using var pool = new DynamicObjectPool<DisposableItem>(() =>
        {
            if (Interlocked.Exchange(ref pausedFirst, 1) == 0)
            {
                enteredBatch.TrySetResult();
                releaseBatch.Wait(TimeSpan.FromSeconds(15));
            }
            var item = new DisposableItem();
            created.Add(item);
            return item;
        }, new PoolConfiguration<DisposableItem> { MaxPoolSize = 20 });

        using var cts = new CancellationTokenSource();
        var warmupTask = pool.WarmUpAsync(4, cts.Token);

        try
        {
            await enteredBatch.Task.WaitAsync(TimeSpan.FromSeconds(15));
            await cts.CancelAsync();
        }
        finally
        {
            releaseBatch.Set();
        }

        var result = await warmupTask.WaitAsync(TimeSpan.FromSeconds(15));

        Assert.True(result.IsFailure);
        Assert.Equal(WarmupState.Cancelled, pool.GetWarmupStatus().State);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.NotEmpty(created);
        Assert.All(created, item => Assert.Equal(1, item.DisposeCount));
    }

    [Fact(Timeout = 20_000)]
    public async Task ShutdownDuringWarmUp_RetiresAllCreatedObjectsOnceAndReturnsDisposed()
    {
        var enteredBatch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseBatch = new ManualResetEventSlim(false);
        var pausedFirst = 0;
        var created = new ConcurrentBag<DisposableItem>();

        var pool = new DynamicObjectPool<DisposableItem>(() =>
        {
            if (Interlocked.Exchange(ref pausedFirst, 1) == 0)
            {
                enteredBatch.TrySetResult();
                releaseBatch.Wait(TimeSpan.FromSeconds(15));
            }
            var item = new DisposableItem();
            created.Add(item);
            return item;
        }, new PoolConfiguration<DisposableItem> { MaxPoolSize = 20 });

        var warmupTask = pool.WarmUpAsync(4);
        Task disposeTask;
        try
        {
            await enteredBatch.Task.WaitAsync(TimeSpan.FromSeconds(15));
            disposeTask = pool.DisposeAsync().AsTask();
        }
        finally
        {
            releaseBatch.Set();
        }

        await disposeTask.WaitAsync(TimeSpan.FromSeconds(15));
        var result = await warmupTask.WaitAsync(TimeSpan.FromSeconds(15));

        Assert.True(result.IsFailure);
        Assert.True(result.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.Disposed, err.GetPoolErrorKind());
        Assert.Equal(WarmupState.Failed, pool.GetWarmupStatus().State);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.NotEmpty(created);
        Assert.All(created, item => Assert.Equal(1, item.DisposeCount));
    }

    [Fact]
    public async Task ConcurrentAcquisitionAndReturnDuringWarmUp_RespectsMaxPoolSizeAndRetiresOverflowOnce()
    {
        var created = new ConcurrentBag<DisposableItem>();
        var config = new PoolConfiguration<DisposableItem>
        {
            MaxPoolSize = 6,
            MaxActiveObjects = 12
        };

        var pool = new DynamicObjectPool<DisposableItem>(() =>
        {
            var item = new DisposableItem();
            created.Add(item);
            return item;
        }, config);

        // Acquire 6 active objects before warm-up starts
        var active = Enumerable.Range(0, 6).Select(_ => pool.GetObject().Unwrap()).ToList();

        var warmupTask = pool.WarmUpAsync(6);
        var returnTasks = active.Select(l => Task.Run(() => pool.ReturnObject(l))).ToArray();
        var acquireTasks = Enumerable.Range(0, 4).Select(_ => Task.Run(() =>
        {
            var r = pool.GetObject();
            if (r.IsSuccess)
            {
                r.Unwrap().Dispose();
            }
        })).ToArray();

        await warmupTask;
        await Task.WhenAll(returnTasks.Concat(acquireTasks));

        Assert.True(pool.AvailableObjectCount <= 6);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        await pool.DisposeAsync();
        Assert.All(created, item => Assert.Equal(1, item.DisposeCount));
    }

    [Fact]
    public async Task DuplicateFactoryInstancesDuringWarmUp_PartiallyCompletesWithoutDisposingOwned()
    {
        var singleton = new DisposableItem();
        var pool = new DynamicObjectPool<DisposableItem>(() => singleton, new PoolConfiguration<DisposableItem>
        {
            MaxPoolSize = 10
        });

        var result = await pool.WarmUpAsync(5);

        Assert.True(result.IsSuccess);
        var status = pool.GetWarmupStatus();
        Assert.Equal(WarmupState.PartiallyCompleted, status.State);
        Assert.False(status.IsWarmedUp);
        Assert.Equal(1, status.ObjectsCreated);
        Assert.Equal(4, status.Errors.Count);
        Assert.Equal(0, singleton.DisposeCount);

        await pool.DisposeAsync();
        Assert.Equal(1, singleton.DisposeCount);
    }

    [Fact]
    public async Task CircuitBreakerOpenDuringWarmUp_ReturnsCircuitBreakerOpenError()
    {
        var config = new PoolConfiguration<DisposableItem>
        {
            MaxPoolSize = 10,
            CircuitBreakerConfiguration = new CircuitBreakerConfiguration
            {
                FailureThreshold = 1,
                OpenDuration = TimeSpan.FromMinutes(1)
            }
        };

        await using var pool = new DynamicObjectPool<DisposableItem>(() => new DisposableItem(), config);
        pool.TripCircuitBreaker();

        var result = await pool.WarmUpAsync(5);

        Assert.True(result.IsFailure);
        Assert.True(result.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.CircuitBreakerOpen, err.GetPoolErrorKind());
        Assert.Equal(WarmupState.Failed, pool.GetWarmupStatus().State);
        Assert.False(pool.GetWarmupStatus().IsWarmedUp);
    }

    [Fact]
    public async Task TargetAlreadySatisfied_SucceedsIdempotentlyWithCompletedState()
    {
        var factoryCalls = 0;
        var initial = Enumerable.Range(0, 5).Select(_ => new DisposableItem()).ToList();

        await using var pool = new DynamicObjectPool<DisposableItem>(() =>
        {
            Interlocked.Increment(ref factoryCalls);
            return new DisposableItem();
        }, initial);

        var result = await pool.WarmUpAsync(5);

        Assert.True(result.IsSuccess);
        Assert.Equal(0, factoryCalls);

        var status = pool.GetWarmupStatus();
        Assert.Equal(WarmupState.Completed, status.State);
        Assert.True(status.IsWarmedUp);
        Assert.Equal(0, status.ObjectsCreated);
        Assert.Equal(5, status.TargetSize);
    }

    [Fact]
    public async Task EvictionImmediatelyFollowingWarmUp_EvictsAllTrackedWarmedUpItems()
    {
        var created = new ConcurrentBag<DisposableItem>();
        var config = new PoolConfiguration<DisposableItem>
        {
            MaxPoolSize = 10,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.Zero, // Immediately eligible for eviction once tracked
                DisposeEvictedObjects = true,
                EnableBackgroundEviction = false
            }
        };

        await using var pool = new DynamicObjectPool<DisposableItem>(() =>
        {
            var item = new DisposableItem();
            created.Add(item);
            return item;
        }, config);

        var res = await pool.WarmUpAsync(5);
        Assert.True(res.IsSuccess);
        Assert.Equal(5, pool.AvailableObjectCount);

        // Eviction metadata was registered BEFORE publication, so immediate eviction removes all 5.
        pool.TriggerEviction();

        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(5, created.Count);
        Assert.All(created, item => Assert.Equal(1, item.DisposeCount));
    }

    [Fact]
    public async Task WarmUpToPercentageAsync_FollowsSameLifecycleAndDisposedSemantics()
    {
        var pool = new DynamicObjectPool<DisposableItem>(
            () => new DisposableItem(),
            new PoolConfiguration<DisposableItem> { MaxPoolSize = 10 });

        var res = await pool.WarmUpToPercentageAsync(50);
        Assert.True(res.IsSuccess);
        Assert.Equal(5, pool.AvailableObjectCount);
        Assert.Equal(WarmupState.Completed, pool.GetWarmupStatus().State);

        await pool.DisposeAsync();

        var afterDispose = await pool.WarmUpToPercentageAsync(50);
        Assert.True(afterDispose.IsFailure);
        Assert.True(afterDispose.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.Disposed, err.GetPoolErrorKind());
    }
}
