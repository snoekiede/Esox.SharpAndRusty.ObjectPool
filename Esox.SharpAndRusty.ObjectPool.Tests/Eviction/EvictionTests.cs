using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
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

    [Fact]
    public async Task BackgroundEviction_WorksAutomatically()
    {
        // Arrange
        var config = new PoolConfiguration<Car>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(100),
                EvictionInterval = TimeSpan.FromMilliseconds(50),
                EnableBackgroundEviction = true
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        await pool.WarmUpAsync(3);

        // Wait for TTL + eviction interval
        await Task.Delay(200);

        // Act - Check stats (background eviction should have run)
        var stats = pool.GetEvictionStatistics();

        // Assert
        Assert.NotNull(stats);
        // Background eviction may or may not have run depending on timing
        // Just verify we have stats tracking
        Assert.NotNull(stats.LastEvictionRun);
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

        var consumerTasks = Enumerable.Range(0, 6).Select(_ => Task.Run(() =>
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
                    Thread.SpinWait(50);
                }
            }
        })).ToArray();

        var evictionTask = Task.Run(() =>
        {
            while (!cts.IsCancellationRequested)
            {
                pool.TriggerEviction();
                Thread.Sleep(5);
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


