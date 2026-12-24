using System.Collections.Concurrent;
using System.Diagnostics;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.CircuitBreaker;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

/// <summary>
/// Adversarial concurrency, ownership, eviction, and failure-mode tests.
/// </summary>
public class AdversarialConcurrencyAndOwnershipTests
{
    private sealed class DisposableResource : IDisposable, IAsyncDisposable
    {
        private int _disposeCount;

        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public bool IsDisposed => DisposeCount > 0;

        public void Dispose() => Interlocked.Increment(ref _disposeCount);

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            return ValueTask.CompletedTask;
        }
    }

    private sealed record EqualResource(int Id) : IDisposable
    {
        private int _disposeCount;
        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public bool IsDisposed => DisposeCount > 0;
        public void Dispose() => Interlocked.Increment(ref _disposeCount);
    }

    [Fact]
    public async Task ThousandConcurrentAcquisitions_MaxActiveTen_NeverExceedsLimit()
    {
        const int totalAcquisitions = 1_000;
        const int maxActive = 10;

        // Test both ObjectPool and DynamicObjectPool under 1,000 concurrent acquisitions.
        var config = new PoolConfiguration<object>
        {
            MaxPoolSize = 50,
            MaxActiveObjects = maxActive
        };
        using var objectPool = new ObjectPool<object>(
            Enumerable.Range(0, 50).Select(_ => new object()).ToList(),
            config);
        using var dynamicPool = new DynamicObjectPool<object>(() => new object(), config);

        foreach (var pool in new ObjectPool<object>[] { objectPool, dynamicPool })
        {
            var activeNow = 0;
            var peakActive = 0;
            var succeeded = 0;
            const int workerCount = 16;
            const int acquisitionsPerWorker = (totalAcquisitions + workerCount - 1) / workerCount;
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var tasks = Enumerable.Range(0, workerCount).Select(_ => Task.Run(async () =>
            {
                await gate.Task.ConfigureAwait(false);
                for (var i = 0; i < acquisitionsPerWorker; i++)
                {
                    var result = pool.GetObject();
                    if (result.IsSuccess)
                    {
                        using var lease = result.Unwrap();
                        var current = Interlocked.Increment(ref activeNow);
                        UpdateMax(ref peakActive, current);
                        Interlocked.Increment(ref succeeded);
                        Thread.Yield();
                        Interlocked.Decrement(ref activeNow);
                    }
                }
            })).ToArray();

            gate.SetResult();
            await Task.WhenAll(tasks);

            Assert.True(succeeded > 0);
            Assert.True(peakActive <= maxActive, $"Observed {peakActive} concurrent active objects (limit {maxActive}).");
            Assert.True(pool.Statistics.PeakActiveObjects <= maxActive, $"Statistics peak was {pool.Statistics.PeakActiveObjects} (limit {maxActive}).");
            Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        }
    }

    [Fact]
    public void ReturnThroughUsing_InvokesDynamicLifecycleHooks()
    {
        var events = new List<string>();
        var hooks = new LifecycleHooks<object>
        {
            OnCreate = _ => events.Add("Create"),
            OnAcquire = _ => events.Add("Acquire"),
            OnReturn = _ => events.Add("Return")
        };

        var config = new PoolConfiguration<object> { LifecycleHooks = hooks };
        using var pool = new DynamicObjectPool<object>(() => new object(), config);

        using (var _ = pool.GetObject().Unwrap())
        {
        }

        Assert.Equal(["Create", "Acquire", "Return"], events);
        Assert.Equal(1, pool.GetLifecycleHookStatistics()?.ReturnCalls);
    }

    [Fact]
    public void ExplicitReturnFollowedByDisposalAfterReacquisition_PreservesLeaseExclusivity()
    {
        var shared = new object();
        using var pool = new ObjectPool<object>([shared]);

        var first = pool.GetObject().Unwrap();
        Assert.True(pool.ReturnObject(first).IsSuccess);

        var second = pool.GetObject().Unwrap();
        Assert.Same(shared, second.Unwrap());

        // Stale lease disposal must not release second's object.
        first.Dispose();

        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
        Assert.Throws<ObjectDisposedException>(() => first.Unwrap());

        second.Dispose();
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
    }

    [Fact]
    public void EvictionOfExpiredObjectBelowHealthyStackItem_RemovesAndDisposesOnlyExpired()
    {
        var healthyBottom = new DisposableResource();
        var expiredMiddle = new DisposableResource();
        var healthyTop = new DisposableResource();

        var config = new PoolConfiguration<DisposableResource>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                DisposeEvictedObjects = true,
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) => ReferenceEquals(obj, expiredMiddle)
            }
        };

        using var pool = new DynamicObjectPool<DisposableResource>(
            () => new DisposableResource(),
            [healthyBottom, expiredMiddle, healthyTop],
            config);

        pool.TriggerEviction();

        Assert.True(expiredMiddle.IsDisposed);
        Assert.Equal(1, expiredMiddle.DisposeCount);
        Assert.False(healthyTop.IsDisposed);
        Assert.False(healthyBottom.IsDisposed);
        Assert.Equal(2, pool.AvailableObjectCount);

        using var l1 = pool.GetObject().Unwrap();
        using var l2 = pool.GetObject().Unwrap();
        Assert.False(l1.Unwrap().IsDisposed);
        Assert.False(l2.Unwrap().IsDisposed);
        Assert.NotSame(expiredMiddle, l1.Unwrap());
        Assert.NotSame(expiredMiddle, l2.Unwrap());
    }

    [Fact]
    public async Task ConcurrentAcquisitionAndBackgroundEviction_NeverReturnsDisposedObject()
    {
        var config = new PoolConfiguration<DisposableResource>
        {
            MaxPoolSize = 16,
            MaxActiveObjects = 16,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(15),
                EvictionInterval = TimeSpan.FromMilliseconds(10),
                DisposeEvictedObjects = true,
                EnableBackgroundEviction = true
            }
        };

        await using var pool = new DynamicObjectPool<DisposableResource>(() => new DisposableResource(), config);
        await pool.WarmUpAsync(8);

        var disposedObserved = 0;
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(350));

        var consumers = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            while (!cts.IsCancellationRequested)
            {
                var result = pool.GetObject();
                if (result.IsSuccess)
                {
                    using var lease = result.Unwrap();
                    if (lease.Unwrap().IsDisposed)
                    {
                        Interlocked.Increment(ref disposedObserved);
                    }
                    await Task.Yield();
                }
            }
        })).ToArray();

        await Task.WhenAll(consumers);

        Assert.Equal(0, disposedObserved);
        Assert.True((pool.GetEvictionStatistics()?.EvictionRuns ?? 0) > 0);
    }

    [Fact]
    public async Task RepeatedSynchronousOperationsFollowedByAsyncExhaustion_DoesNotSpinOnStalePermits()
    {
        using var pool = new ObjectPool<int>([1]);

        for (var i = 0; i < 50_000; i++)
        {
            using var lease = pool.GetObject().Unwrap();
        }

        using var held = pool.GetObject().Unwrap();
        var emptyBefore = pool.Statistics.PoolEmptyCount;

        var result = await pool.GetObjectAsync(TimeSpan.FromMilliseconds(50));

        Assert.True(result.IsFailure);
        Assert.True(result.TryGetError(out var error));
        Assert.Equal(PoolErrorKind.Timeout, error.GetPoolErrorKind());
        Assert.Equal(2, pool.Statistics.PoolEmptyCount - emptyBefore);
    }

    [Fact]
    public void EqualObjectsWithDifferentReferenceIdentities_TrackedAndRetiredIndependently()
    {
        var a = new EqualResource(42);
        var b = new EqualResource(42);
        Assert.Equal(a, b);
        Assert.NotSame(a, b);

        using var pool = new ObjectPool<EqualResource>([a, b], new PoolConfiguration<EqualResource> { MaxActiveObjects = 2 });

        var lease1 = pool.GetObject().Unwrap();
        var lease2 = pool.GetObject().Unwrap();

        Assert.NotSame(lease1.Unwrap(), lease2.Unwrap());
        Assert.Equal(2, pool.Statistics.CurrentActiveObjects);
        Assert.True(pool.GetObject().IsFailure);

        lease1.Dispose();
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);

        lease2.Dispose();
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(2, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task ValidationFailure_DisposesResourcesExactlyOnce_SyncAndAsync()
    {
        var syncResource = new DisposableResource();
        var syncConfig = new PoolConfiguration<DisposableResource>
        {
            ValidateOnReturn = true,
            ValidationFunction = _ => Error.New("invalid")
        };
        using (var pool = new DynamicObjectPool<DisposableResource>(() => new DisposableResource(), [syncResource], syncConfig))
        {
            using (var _ = pool.GetObject().Unwrap()) { }
            Assert.Equal(1, syncResource.DisposeCount);
        }
        // Pool shutdown must not dispose the already-retired resource a second time.
        Assert.Equal(1, syncResource.DisposeCount);

        var asyncResource = new DisposableResource();
        var asyncConfig = new PoolConfiguration<DisposableResource>
        {
            ValidateOnReturn = true,
            AsyncValidationFunction = _ => ValueTask.FromResult(ExtendedResult<Unit, Error>.Err(Error.New("invalid")))
        };
        await using (var pool = new DynamicObjectPool<DisposableResource>(() => new DisposableResource(), [asyncResource], asyncConfig))
        {
            var lease = pool.GetObject().Unwrap();
            Assert.True((await pool.ReturnObjectAsync(lease)).IsFailure);
            Assert.Equal(1, asyncResource.DisposeCount);
        }
        Assert.Equal(1, asyncResource.DisposeCount);
    }

    [Fact]
    public async Task PoolDisposalDuringActiveAcquisition_CompletesSafelyWithoutDeadlock()
    {
        var pool = new ObjectPool<DisposableResource>(
            Enumerable.Range(0, 4).Select(_ => new DisposableResource()).ToList(),
            new PoolConfiguration<DisposableResource> { MaxActiveObjects = 4 });

        var unexpectedExceptions = new ConcurrentBag<Exception>();
        using var stopCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var syncWorkers = Enumerable.Range(0, 4).Select(_ => Task.Run(() =>
        {
            for (var i = 0; i < 200 && !stopCts.IsCancellationRequested; i++)
            {
                try
                {
                    var res = pool.GetObject();
                    if (res.IsSuccess)
                    {
                        using var lease = res.Unwrap();
                        Thread.Yield();
                    }
                }
                catch (ObjectDisposedException)
                {
                    // Acceptable when racing with Dispose.
                }
                catch (Exception ex)
                {
                    unexpectedExceptions.Add(ex);
                }
            }
        })).ToArray();

        var asyncWorkers = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            try
            {
                var res = await pool.GetObjectAsync(TimeSpan.FromSeconds(5), stopCts.Token);
                if (res.IsSuccess)
                {
                    res.Unwrap().Dispose();
                }
            }
            catch (ObjectDisposedException)
            {
                // Acceptable when racing with Dispose.
            }
            catch (Exception ex)
            {
                unexpectedExceptions.Add(ex);
            }
        })).ToArray();

        await Task.Delay(15);
        pool.Dispose();

        var allWork = Task.WhenAll(syncWorkers.Concat(asyncWorkers));
        var completed = await Task.WhenAny(allWork, Task.Delay(TimeSpan.FromSeconds(3)));

        Assert.Same(allWork, completed);
        Assert.Empty(unexpectedExceptions);
        Assert.True(pool.GetObject().IsFailure);
    }

    [Fact]
    public void FactoryFailure_ReleasesReservedCapacity()
    {
        var attempts = 0;
        var config = new PoolConfiguration<object>
        {
            MaxActiveObjects = 2,
            MaxPoolSize = 4
        };
        using var pool = new DynamicObjectPool<object>(() =>
        {
            if (Interlocked.Increment(ref attempts) <= 10)
            {
                throw new InvalidOperationException("Transient factory error");
            }
            return new object();
        }, config);

        for (var i = 0; i < 10; i++)
        {
            var fail = pool.GetObject();
            Assert.True(fail.IsFailure);
            Assert.True(fail.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.FactoryFailure, err.GetPoolErrorKind());
        }

        using var l1 = pool.GetObject().Unwrap();
        using var l2 = pool.GetObject().Unwrap();
        var l3 = pool.GetObject();

        Assert.True(l3.IsFailure);
        Assert.True(l3.TryGetError(out var capErr));
        Assert.Equal(PoolErrorKind.CapacityReached, capErr.GetPoolErrorKind());
    }

    [Fact]
    public async Task CircuitBreakerFailure_ReturnsImmediatelyDuringAsyncAcquisition()
    {
        var config = new PoolConfiguration<object>
        {
            CircuitBreakerConfiguration = new CircuitBreakerConfiguration
            {
                FailureThreshold = 1,
                OpenDuration = TimeSpan.FromMinutes(1)
            }
        };
        await using var pool = new DynamicObjectPool<object>(() => new object(), config);
        pool.TripCircuitBreaker();

        var sw = Stopwatch.StartNew();
        var result = await pool.GetObjectAsync(TimeSpan.FromSeconds(10));
        sw.Stop();

        Assert.True(result.IsFailure);
        Assert.True(result.TryGetError(out var error));
        Assert.Equal(PoolErrorKind.CircuitBreakerOpen, error.GetPoolErrorKind());
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(1), $"Expected immediate return, took {sw.Elapsed}.");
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
