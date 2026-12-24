using System.Diagnostics;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Warmup;
using Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;
using Esox.SharpAndRusty.ObjectPool.Tests.Models;
using Esox.SharpAndRusty.Extensions;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Eviction;

public class EvictionTests
{
    [Fact]
    public async Task TimeToLive_ExpiredObjects_AreEvicted()
    {
        // Arrange
        var config = new PoolConfiguration<Car>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(100),
                EvictionInterval = TimeSpan.FromMilliseconds(50),
                EnableBackgroundEviction = false // Manual control for testing
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);

        // Warm up pool
        await pool.WarmUpAsync(5);

        // Act - Wait for TTL to expire
        await Task.Delay(150);

        // Manually trigger eviction
        pool.TriggerEviction();

        // Assert - Objects should be evicted
        var stats = pool.GetEvictionStatistics();
        Assert.NotNull(stats);
        Assert.True(stats.TotalEvictions > 0);
        Assert.True(stats.TtlEvictions > 0);
    }

    [Fact]
    public async Task IdleTimeout_IdleObjects_AreEvicted()
    {
        // Arrange
        var config = new PoolConfiguration<Car>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.IdleTimeout,
                IdleTimeout = TimeSpan.FromMilliseconds(100),
                EvictionInterval = TimeSpan.FromMilliseconds(50),
                EnableBackgroundEviction = false
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        await pool.WarmUpAsync(3);

        // Get and return an object to mark it as accessed
        using (var _ = pool.GetObject().Unwrap())
        {
            // Object is now accessed
        }

        // Wait for idle timeout
        await Task.Delay(150);

        // Act
        pool.TriggerEviction();

        // Assert
        var stats = pool.GetEvictionStatistics();
        Assert.NotNull(stats);
        Assert.True(stats.IdleEvictions > 0);
    }

    [Fact]
    public async Task CombinedPolicy_EvictsOnEitherCondition()
    {
        // Arrange
        var config = new PoolConfiguration<Car>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.Combined,
                TimeToLive = TimeSpan.FromMilliseconds(200),
                IdleTimeout = TimeSpan.FromMilliseconds(100),
                EvictionInterval = TimeSpan.FromMilliseconds(50),
                EnableBackgroundEviction = false
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        await pool.WarmUpAsync(3);

        // Wait for idle timeout (but not TTL)
        await Task.Delay(120);

        // Act
        pool.TriggerEviction();

        // Assert - Should evict due to idle timeout
        var stats = pool.GetEvictionStatistics();
        Assert.NotNull(stats);
        Assert.True(stats.TotalEvictions > 0);
    }

    [Fact]
    public async Task GetObject_SkipsExpiredObjects()
    {
        // Arrange
        var config = new PoolConfiguration<Car>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(100),
                EnableBackgroundEviction = false
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        await pool.WarmUpAsync(3);

        // Wait for objects to expire
        await Task.Delay(150);

        // Act - Get object should skip expired ones and create new
        using var obj = pool.GetObject().Unwrap();

        // Assert
        Assert.NotNull(obj);
        Assert.NotNull(obj.Unwrap());
    }

    [Fact]
    public void CustomEvictionPredicate_WorksCorrectly()
    {
        // Arrange
        var callCount = 0;
        var config = new PoolConfiguration<Car>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                CustomEvictionPredicate = (_, metadata) =>
                {
                    callCount++;
                    return metadata.AccessCount > 2;
                },
                EnableBackgroundEviction = false
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);

        // Add some objects and access them
        using (var obj1 = pool.GetObject().Unwrap()) { }
        using (var obj2 = pool.GetObject().Unwrap()) { }
        using (var obj3 = pool.GetObject().Unwrap()) { }
        using (var obj4 = pool.GetObject().Unwrap()) { }

        // Act
        pool.TriggerEviction();

        // Assert
        Assert.True(callCount > 0);
        var stats = pool.GetEvictionStatistics();
        Assert.NotNull(stats);
    }

    [Fact]
    public async Task EvictionStatistics_TrackCorrectly()
    {
        // Arrange
        var config = new PoolConfiguration<Car>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(100),
                EnableBackgroundEviction = false
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        await pool.WarmUpAsync(5);

        // Wait and evict
        await Task.Delay(150);
        pool.TriggerEviction();

        // Act
        var stats = pool.GetEvictionStatistics();

        // Assert
        Assert.NotNull(stats);
        Assert.True(stats.TotalEvictions > 0);
        Assert.True(stats.EvictionRuns > 0);
        Assert.NotNull(stats.LastEvictionRun);
        Assert.True(stats.LastEvictionDuration > TimeSpan.Zero);
    }

    [Fact]
    public async Task DisposableObjects_AreDisposedWhenEvicted()
    {
        // Arrange
        var disposeCount = 0;

        var config = new PoolConfiguration<DisposableTestObject>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(100),
                DisposeEvictedObjects = true,
                EnableBackgroundEviction = false
            }
        };

        var pool = new DynamicObjectPool<DisposableTestObject>(
            () => new DisposableTestObject(() => Interlocked.Increment(ref disposeCount)),
            config);

        await pool.WarmUpAsync(3);

        // Wait for expiration
        await Task.Delay(150);

        // Act
        pool.TriggerEviction();

        // Allow some time for disposal
        await Task.Delay(50);

        // Assert
        Assert.True(disposeCount > 0);
    }

    [Fact]
    public async Task NoEviction_WhenPolicyIsNone()
    {
        // Arrange
        var config = new PoolConfiguration<Car>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.None
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        await pool.WarmUpAsync(5);

        // Wait a long time
        await Task.Delay(200);

        // Act
        pool.TriggerEviction();

        // Assert
        var stats = pool.GetEvictionStatistics();
        Assert.Null(stats); // No eviction manager when policy is None
    }

    [Fact]
    public async Task EvictionDoesNotAffectActiveObjects()
    {
        // Arrange
        var config = new PoolConfiguration<Car>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(100),
                EnableBackgroundEviction = false
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        await pool.WarmUpAsync(5);

        // Get an object and hold it
        var activeObj = pool.GetObject();

        // Wait for TTL
        await Task.Delay(150);

        // Act
        pool.TriggerEviction();

        // Assert - Active object should still be usable
        Assert.NotNull(activeObj.Unwrap());

        // Cleanup
        activeObj.Unwrap().Dispose();
    }

    [Fact(Timeout = 10_000)]
    public async Task BackgroundEviction_WorksAutomatically()
    {
        // Arrange
        const int initialCount = 3;
        var tracker = new InstrumentedResourceTracker();
        var evictedCount = 0;
        var allEvicted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(50),
                EvictionInterval = TimeSpan.FromMilliseconds(25),
                EnableBackgroundEviction = true
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnEvict = (_, reason) =>
                {
                    Assert.Equal(EvictionReason.TimeToLive, reason);
                    if (Interlocked.Increment(ref evictedCount) == initialCount)
                    {
                        allEvicted.TrySetResult();
                    }
                }
            }
        };

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(tracker.Create, config);
        var warmupResult = await pool.WarmUpAsync(initialCount);
        Assert.True(warmupResult.IsSuccess);
        var warmupStatus = pool.GetWarmupStatus();
        Assert.Equal(WarmupState.Completed, warmupStatus.State);
        Assert.Equal(initialCount, warmupStatus.ObjectsCreated);
        Assert.Equal(initialCount, tracker.CreationCount);

        // Act - Wait deterministically for background eviction to evict all expired resources
        await allEvicted.Task.WaitAsync(PoolTestSync.DefaultTimeout);

        // Wait for PerformEvictionCheck to record run summary stats right after Phase 2 completes
        var sw = Stopwatch.StartNew();
        EvictionStatistics? stats;
        while (true)
        {
            stats = pool.GetEvictionStatistics();
            if (stats is { EvictionRuns: > 0, LastEvictionRun: not null })
            {
                break;
            }

            if (sw.Elapsed > PoolTestSync.DefaultTimeout)
            {
                throw new TimeoutException("Timed out waiting for background eviction run statistics to be recorded.");
            }

            await Task.Yield();
        }

        // Assert
        Assert.NotNull(stats);
        Assert.NotNull(stats.LastEvictionRun);
        Assert.True(stats.EvictionRuns >= 1);
        Assert.Equal(initialCount, stats.TotalEvictions);
        Assert.Equal(initialCount, stats.TtlEvictions);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact]
    public async Task MaxEvictionsPerRun_LimitsEvictions()
    {
        // Arrange
        var config = new PoolConfiguration<Car>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(100),
                MaxEvictionsPerRun = 2,
                EnableBackgroundEviction = false
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        await pool.WarmUpAsync(10);

        // Wait for all to expire
        await Task.Delay(150);

        // Act - First run should evict max 2
        pool.TriggerEviction();

        // Assert
        var stats = pool.GetEvictionStatistics();
        Assert.NotNull(stats);
        Assert.True(stats.TotalEvictions <= 2);
    }

    [Fact]
    public void Eviction_MiddleOfStackExpiredObject_IsRemovedAndDisposedWithoutLeavingDisposedObjectInPool()
    {
        // Arrange: build stack [Top: healthyA, Middle: expiredB, Bottom: healthyC]
        var healthyC = new DisposableTestObject(null);
        var expiredB = new DisposableTestObject(null);
        var healthyA = new DisposableTestObject(null);

        var config = new PoolConfiguration<DisposableTestObject>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                DisposeEvictedObjects = true,
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) => ReferenceEquals(obj, expiredB)
            }
        };

        // ConcurrentStack(IEnumerable) pushes elements in iteration order, so healthyA ends up on top.
        using var pool = new DynamicObjectPool<DisposableTestObject>(
            () => new DisposableTestObject(null),
            [healthyC, expiredB, healthyA],
            config);

        // Act
        pool.TriggerEviction();

        // Assert
        Assert.True(expiredB.IsDisposed);
        Assert.False(healthyA.IsDisposed);
        Assert.False(healthyC.IsDisposed);
        Assert.Equal(2, pool.AvailableObjectCount);

        var first = pool.GetObject().Unwrap();
        var second = pool.GetObject().Unwrap();
        var acquired = new[] { first.Unwrap(), second.Unwrap() };

        Assert.DoesNotContain(expiredB, acquired);
        Assert.Contains(healthyA, acquired);
        Assert.Contains(healthyC, acquired);
        Assert.All(acquired, o => Assert.False(o.IsDisposed));

        first.Dispose();
        second.Dispose();
    }

    [Fact]
    public void EvictionManager_WhenTryRemoveFails_DoesNotDisposeOrUntrackObject()
    {
        // Arrange
        var obj = new DisposableTestObject(null);
        var config = new EvictionConfiguration
        {
            Policy = EvictionPolicy.TimeToLive,
            TimeToLive = TimeSpan.Zero,
            DisposeEvictedObjects = true,
            EnableBackgroundEviction = false
        };

        using var manager = new EvictionManager<DisposableTestObject>(config);
        manager.TrackObject(obj);

        // Act: simulate failed ownership claim (e.g., object was concurrently acquired)
        var evicted = manager.RunEviction([obj], _ => false);

        // Assert
        Assert.Equal(0, evicted);
        Assert.False(obj.IsDisposed);
        Assert.NotNull(manager.GetMetadata(obj));
        Assert.Equal(0, manager.GetStatistics().TotalEvictions);
    }

    [Fact]
    public async Task ConcurrentAcquisitionAndEviction_NeverReturnsDisposedObject()
    {
        // Arrange
        var config = new PoolConfiguration<DisposableTestObject>
        {
            MaxPoolSize = 16,
            MaxActiveObjects = 16,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(15),
                DisposeEvictedObjects = true,
                EnableBackgroundEviction = false
            }
        };

        await using var pool = new DynamicObjectPool<DisposableTestObject>(
            () => new DisposableTestObject(null),
            config);
        await pool.WarmUpAsync(8);

        var observedDisposed = 0;
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(400));

        var consumerTasks = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                var result = pool.GetObject();
                if (result.IsSuccess)
                {
                    using var model = result.Unwrap();
                    if (model.Unwrap().IsDisposed)
                    {
                        Interlocked.Increment(ref observedDisposed);
                    }
                    await Task.Yield();
                }
            }
        })).ToArray();

        var evictionTask = Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                pool.TriggerEviction();
                await Task.Delay(5);
            }
        });

        await Task.WhenAll(consumerTasks.Append(evictionTask));

        // Assert
        Assert.Equal(0, observedDisposed);
    }
}

// Helper class for testing disposal
public class DisposableTestObject(Action? onDispose) : IDisposable
{
    private volatile bool _disposed;

    public bool IsDisposed => _disposed;

    public void Dispose()
    {
        if (!_disposed)
        {
            onDispose?.Invoke();
            _disposed = true;
        }
    }
}


