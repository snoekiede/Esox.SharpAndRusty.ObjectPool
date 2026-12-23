using System.Collections.Concurrent;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

public class AtomicCapacityEnforcementTests
{
    [Fact]
    public async Task ObjectPool_MaxActiveObjects_EnforcedAtomicallyUnderHighContention()
    {
        const int maxActive = 10;
        const int initialCount = 50;
        const int threadCount = 32;
        const int rounds = 25;

        var config = new PoolConfiguration<int>
        {
            MaxPoolSize = initialCount,
            MaxActiveObjects = maxActive
        };
        using var pool = new ObjectPool<int>(Enumerable.Range(1, initialCount), config);

        for (var round = 0; round < rounds; round++)
        {
            using var startBarrier = new Barrier(threadCount);
            var acquired = new ConcurrentBag<PoolModel<int>>();
            var activeObserved = 0;
            var peakObserved = 0;

            var tasks = Enumerable.Range(0, threadCount).Select(_ => Task.Factory.StartNew(() =>
            {
                startBarrier.SignalAndWait();
                var result = pool.GetObject();
                if (result.IsSuccess)
                {
                    var current = Interlocked.Increment(ref activeObserved);
                    UpdateMax(ref peakObserved, current);
                    acquired.Add(result.Unwrap());
                }
            }, TaskCreationOptions.LongRunning)).ToArray();

            await Task.WhenAll(tasks);

            Assert.Equal(maxActive, acquired.Count);
            Assert.True(peakObserved <= maxActive, $"Observed {peakObserved} concurrent active objects, exceeding limit {maxActive}.");
            Assert.True(pool.Statistics.PeakActiveObjects <= maxActive, $"Pool peak active was {pool.Statistics.PeakActiveObjects}, exceeding limit {maxActive}.");

            foreach (var model in acquired)
            {
                model.Dispose();
            }

            Assert.Equal(initialCount, pool.AvailableObjectCount);
            Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        }
    }

    [Fact]
    public void ObjectPool_UnsuccessfulGetOnEmptyPool_ReleasesActiveReservation()
    {
        var config = new PoolConfiguration<int>
        {
            MaxPoolSize = 5,
            MaxActiveObjects = 3
        };
        using var pool = new ObjectPool<int>([1, 2], config);

        var obj1 = pool.GetObject();
        var obj2 = pool.GetObject();
        Assert.True(obj1.IsSuccess);
        Assert.True(obj2.IsSuccess);

        // Pool is now empty, but MaxActiveObjects (3) is not yet reached.
        // Repeated failed acquisitions must not leak active reservations.
        for (var i = 0; i < 10; i++)
        {
            Assert.True(pool.GetObject().IsFailure);
        }

        obj1.Unwrap().Dispose();
        obj2.Unwrap().Dispose();

        // Both objects should be acquirable again.
        var reacquired1 = pool.GetObject();
        var reacquired2 = pool.GetObject();
        Assert.True(reacquired1.IsSuccess);
        Assert.True(reacquired2.IsSuccess);

        reacquired1.Unwrap().Dispose();
        reacquired2.Unwrap().Dispose();
    }

    [Fact]
    public async Task DynamicObjectPool_MaxActiveObjects_EnforcedAtomicallyUnderHighContention()
    {
        const int maxActive = 10;
        const int threadCount = 32;
        const int rounds = 25;

        var config = new PoolConfiguration<object>
        {
            MaxPoolSize = 50,
            MaxActiveObjects = maxActive
        };
        using var pool = new DynamicObjectPool<object>(() => new object(), config);

        for (var round = 0; round < rounds; round++)
        {
            using var startBarrier = new Barrier(threadCount);
            var acquired = new ConcurrentBag<PoolModel<object>>();
            var activeObserved = 0;
            var peakObserved = 0;

            var tasks = Enumerable.Range(0, threadCount).Select(_ => Task.Factory.StartNew(() =>
            {
                startBarrier.SignalAndWait();
                var result = pool.GetObject();
                if (result.IsSuccess)
                {
                    var current = Interlocked.Increment(ref activeObserved);
                    UpdateMax(ref peakObserved, current);
                    acquired.Add(result.Unwrap());
                }
            }, TaskCreationOptions.LongRunning)).ToArray();

            await Task.WhenAll(tasks);

            Assert.Equal(maxActive, acquired.Count);
            Assert.True(peakObserved <= maxActive, $"Observed {peakObserved} concurrent active objects, exceeding limit {maxActive}.");
            Assert.True(pool.Statistics.PeakActiveObjects <= maxActive, $"Pool peak active was {pool.Statistics.PeakActiveObjects}, exceeding limit {maxActive}.");

            foreach (var model in acquired)
            {
                model.Dispose();
            }

            Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        }
    }

    [Fact]
    public void DynamicObjectPool_FactoryThrows_ReleasesActiveReservation()
    {
        var callCount = 0;
        var config = new PoolConfiguration<object>
        {
            MaxActiveObjects = 2,
            MaxPoolSize = 10
        };

        using var pool = new DynamicObjectPool<object>(() =>
        {
            if (Interlocked.Increment(ref callCount) <= 5)
            {
                throw new InvalidOperationException("Factory failure");
            }
            return new object();
        }, config);

        // First 5 calls fail inside the factory; none should leak an active slot.
        for (var i = 0; i < 5; i++)
        {
            Assert.True(pool.GetObject().IsFailure);
        }

        // Next 2 calls must succeed up to MaxActiveObjects = 2.
        var first = pool.GetObject();
        var second = pool.GetObject();
        var third = pool.GetObject();

        Assert.True(first.IsSuccess);
        Assert.True(second.IsSuccess);
        Assert.True(third.IsFailure);

        first.Unwrap().Dispose();
        second.Unwrap().Dispose();
    }

    [Fact]
    public async Task DynamicObjectPool_MaxPoolSize_EnforcedAtomicallyUnderConcurrentReturns()
    {
        const int maxPoolSize = 5;
        const int concurrentObjects = 24;
        const int rounds = 20;

        var config = new PoolConfiguration<object>
        {
            MaxPoolSize = maxPoolSize,
            MaxActiveObjects = concurrentObjects
        };
        using var pool = new DynamicObjectPool<object>(() => new object(), config);

        for (var round = 0; round < rounds; round++)
        {
            var models = new List<PoolModel<object>>(concurrentObjects);
            for (var i = 0; i < concurrentObjects; i++)
            {
                var res = pool.GetObject();
                Assert.True(res.IsSuccess);
                models.Add(res.Unwrap());
            }

            using var returnBarrier = new Barrier(concurrentObjects);
            var returnSuccessCount = 0;

            var tasks = models.Select(model => Task.Factory.StartNew(() =>
            {
                returnBarrier.SignalAndWait();
                var result = pool.ReturnObject(model);
                if (result.IsSuccess)
                {
                    Interlocked.Increment(ref returnSuccessCount);
                }
            }, TaskCreationOptions.LongRunning)).ToArray();

            await Task.WhenAll(tasks);

            Assert.Equal(maxPoolSize, returnSuccessCount);
            Assert.Equal(maxPoolSize, pool.AvailableObjectCount);
            Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        }
    }

    [Fact]
    public async Task DynamicObjectPool_MaxPoolSize_EnforcedAtomicallyUnderConcurrentAsyncReturns()
    {
        const int maxPoolSize = 5;
        const int concurrentObjects = 24;

        var config = new PoolConfiguration<object>
        {
            MaxPoolSize = maxPoolSize,
            MaxActiveObjects = concurrentObjects
        };
        await using var pool = new DynamicObjectPool<object>(() => new object(), config);

        var models = new List<PoolModel<object>>(concurrentObjects);
        for (var i = 0; i < concurrentObjects; i++)
        {
            var res = pool.GetObject();
            Assert.True(res.IsSuccess);
            models.Add(res.Unwrap());
        }

        using var returnBarrier = new Barrier(concurrentObjects);
        var returnSuccessCount = 0;

        var tasks = models.Select(model => Task.Factory.StartNew(async () =>
        {
            returnBarrier.SignalAndWait();
            var result = await pool.ReturnObjectAsync(model);
            if (result.IsSuccess)
            {
                Interlocked.Increment(ref returnSuccessCount);
            }
        }, TaskCreationOptions.LongRunning).Unwrap()).ToArray();

        await Task.WhenAll(tasks);

        Assert.Equal(maxPoolSize, returnSuccessCount);
        Assert.Equal(maxPoolSize, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
    }

    [Fact]
    public async Task DynamicObjectPool_WarmUpAndConcurrentReturn_NeverExceedsMaxPoolSize()
    {
        const int maxPoolSize = 10;
        const int activeBatch = 10;

        var config = new PoolConfiguration<object>
        {
            MaxPoolSize = maxPoolSize,
            MaxActiveObjects = 20
        };
        await using var pool = new DynamicObjectPool<object>(() => new object(), config);

        var models = new List<PoolModel<object>>(activeBatch);
        for (var i = 0; i < activeBatch; i++)
        {
            models.Add(pool.GetObject().Unwrap());
        }

        var warmupTask = pool.WarmUpAsync(maxPoolSize);
        var returnTasks = models.Select(m => Task.Run(() => pool.ReturnObject(m))).ToArray();

        await warmupTask;
        await Task.WhenAll(returnTasks);

        Assert.True(pool.AvailableObjectCount <= maxPoolSize, $"AvailableObjectCount was {pool.AvailableObjectCount}, exceeding MaxPoolSize {maxPoolSize}.");
    }

    [Fact]
    public async Task QueryableObjectPool_MaxActiveObjects_EnforcedAtomicallyAcrossAllAcquisitionMethods()
    {
        const int maxActive = 10;
        const int initialCount = 50;
        const int threadCount = 32;
        const int rounds = 20;

        var config = new PoolConfiguration<int>
        {
            MaxPoolSize = initialCount,
            MaxActiveObjects = maxActive
        };
        using var pool = new QueryableObjectPool<int>(Enumerable.Range(1, initialCount).ToList(), config);

        for (var round = 0; round < rounds; round++)
        {
            using var startBarrier = new Barrier(threadCount);
            var acquired = new ConcurrentBag<PoolModel<int>>();
            var activeObserved = 0;
            var peakObserved = 0;

            var tasks = Enumerable.Range(0, threadCount).Select(idx => Task.Factory.StartNew(() =>
            {
                startBarrier.SignalAndWait();
                PoolModel<int>? model = null;
                switch (idx % 4)
                {
                    case 0:
                    {
                        var r = pool.GetObject();
                        if (r.IsSuccess) model = r.Unwrap();
                        break;
                    }
                    case 1:
                    {
                        if (pool.TryGetObject(out var m).IsSuccess) model = m;
                        break;
                    }
                    case 2:
                    {
                        var r = pool.GetObject(x => x > 0);
                        if (r.IsSuccess) model = r.Unwrap();
                        break;
                    }
                    default:
                    {
                        if (pool.TryGetObject(x => x > 0, out var m).IsSuccess) model = m;
                        break;
                    }
                }

                if (model is not null)
                {
                    var current = Interlocked.Increment(ref activeObserved);
                    UpdateMax(ref peakObserved, current);
                    acquired.Add(model);
                }
            }, TaskCreationOptions.LongRunning)).ToArray();

            await Task.WhenAll(tasks);

            Assert.Equal(maxActive, acquired.Count);
            Assert.True(peakObserved <= maxActive, $"Observed {peakObserved} concurrent active objects, exceeding limit {maxActive}.");
            Assert.True(pool.Statistics.PeakActiveObjects <= maxActive, $"Pool peak active was {pool.Statistics.PeakActiveObjects}, exceeding limit {maxActive}.");

            foreach (var model in acquired)
            {
                model.Dispose();
            }

            Assert.Equal(initialCount, pool.AvailableObjectCount);
            Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        }
    }

    [Fact]
    public void QueryableObjectPool_UnmatchedOrThrowingQuery_ReleasesActiveReservationAndPreservesObjects()
    {
        var config = new PoolConfiguration<int>
        {
            MaxPoolSize = 5,
            MaxActiveObjects = 2
        };
        using var pool = new QueryableObjectPool<int>([1, 2, 3], config);

        // Unmatched queries must not leak active reservations.
        for (var i = 0; i < 5; i++)
        {
            Assert.True(pool.GetObject(x => x > 100).IsFailure);
            Assert.True(pool.TryGetObject(x => x > 100, out _).IsFailure);
        }

        // Throwing queries must not leak active reservations or lose pooled objects.
        Assert.Throws<InvalidOperationException>(() =>
            pool.GetObject(_ => throw new InvalidOperationException("Query boom")));
        Assert.Throws<InvalidOperationException>(() =>
            pool.TryGetObject(_ => throw new InvalidOperationException("Query boom"), out _));

        Assert.Equal(3, pool.AvailableObjectCount);

        // Should still be able to acquire up to MaxActiveObjects = 2.
        var first = pool.GetObject();
        var second = pool.GetObject();
        var third = pool.GetObject();

        Assert.True(first.IsSuccess);
        Assert.True(second.IsSuccess);
        Assert.True(third.IsFailure);

        first.Unwrap().Dispose();
        second.Unwrap().Dispose();
        Assert.Equal(3, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task QueryableObjectPool_MaxPoolSize_EnforcedAtomicallyUnderConcurrentReturns()
    {
        const int maxPoolSize = 5;
        const int initialCount = 20;

        var config = new PoolConfiguration<int>
        {
            MaxPoolSize = initialCount,
            MaxActiveObjects = initialCount
        };
        using var pool = new QueryableObjectPool<int>(Enumerable.Range(1, initialCount).ToList(), config);

        var models = new List<PoolModel<int>>(initialCount);
        for (var i = 0; i < initialCount; i++)
        {
            models.Add(pool.GetObject().Unwrap());
        }

        // Lower MaxPoolSize before concurrent returns to force contention on the available-slot cap.
        config.MaxPoolSize = maxPoolSize;

        using var returnBarrier = new Barrier(initialCount);
        var returnSuccessCount = 0;

        var tasks = models.Select(model => Task.Factory.StartNew(() =>
        {
            returnBarrier.SignalAndWait();
            if (pool.ReturnObject(model).IsSuccess)
            {
                Interlocked.Increment(ref returnSuccessCount);
            }
        }, TaskCreationOptions.LongRunning)).ToArray();

        await Task.WhenAll(tasks);

        Assert.Equal(maxPoolSize, returnSuccessCount);
        Assert.Equal(maxPoolSize, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
    }

    private static void UpdateMax(ref int target, int value)
    {
        int snapshot;
        do
        {
            snapshot = Volatile.Read(ref target);
            if (value <= snapshot) return;
        } while (Interlocked.CompareExchange(ref target, value, snapshot) != snapshot);
    }
}
