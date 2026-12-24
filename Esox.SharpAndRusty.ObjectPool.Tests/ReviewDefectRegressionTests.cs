using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.CircuitBreaker;
using Esox.SharpAndRusty.ObjectPool.DependencyInjection;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.HealthChecks;
using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Scoping;
using Esox.SharpAndRusty.ObjectPool.Telemetry;
using Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;
using Esox.SharpAndRusty.ObjectPool.Tests.Models;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

public class ReviewDefectRegressionTests
{
    [Fact]
    public async Task ScopedPoolManager_ConcurrentGetPoolForScope_IsThreadSafeAndCreatesPoolOncePerScope()
    {
        var creationsPerScope = new ConcurrentDictionary<string, int>();
        using var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                creationsPerScope.AddOrUpdate(scope.Id, 1, static (_, c) => c + 1);
                return new DynamicObjectPool<Car>(() => new Car(scope.Id, "Model"));
            },
            new ScopedPoolConfiguration { EnableAutomaticCleanup = false });

        const int threadCount = 8;
        const int scopesPerThread = 25;
        const int callsPerScope = 4;

        using var startBarrier = new Barrier(threadCount);
        var tasks = Enumerable.Range(0, threadCount).Select(_ => Task.Factory.StartNew(() =>
        {
            startBarrier.SignalAndWait(TimeSpan.FromSeconds(5));
            for (var s = 0; s < scopesPerThread; s++)
            {
                var scope = PoolScope.FromTenant($"tenant-{s}");
                for (var c = 0; c < callsPerScope; c++)
                {
                    var pool = manager.GetPoolForScope(scope);
                    Assert.NotNull(pool);
                }
            }
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();

        await Task.WhenAll(tasks);

        Assert.Equal(scopesPerThread, creationsPerScope.Count);
        Assert.All(creationsPerScope.Values, count => Assert.Equal(1, count));

        var stats = manager.GetStatistics();
        Assert.Equal(scopesPerThread, stats.TotalScopesCreated);
        Assert.Equal(scopesPerThread, stats.ActiveScopes);
        for (var s = 0; s < scopesPerThread; s++)
        {
            Assert.Equal(threadCount * callsPerScope, stats.ScopeAccessCounts[$"tenant:tenant-{s}"]);
        }
    }

    [Fact]
    public void ScopedPoolManager_GetStatistics_ReportsActualActiveAndAvailableObjectCounts()
    {
        using var manager = new ScopedPoolManager<Car>(
            scope => new DynamicObjectPool<Car>(() => new Car(scope.Id, "Model")),
            new ScopedPoolConfiguration { EnableAutomaticCleanup = false });

        var scope1 = PoolScope.FromTenant("t1");
        var scope2 = PoolScope.FromTenant("t2");

        var pool1 = manager.GetPoolForScope(scope1);
        var pool2 = manager.GetPoolForScope(scope2);

        // Return 2 objects to pool1 (available = 2) and keep 1 active in pool2 (active = 1)
        var l1 = pool1.GetObject().Unwrap();
        var l2 = pool1.GetObject().Unwrap();
        l1.Dispose();
        l2.Dispose();

        using var activeInPool2 = pool2.GetObject().Unwrap();

        var stats = manager.GetStatistics();
        Assert.Equal(3, stats.TotalObjects);
        Assert.Equal(1.5, stats.AverageObjectsPerScope);
    }

    [Fact]
    public async Task DynamicObjectPool_EvictionRestoringHealthyObject_WakesPendingAsyncWaiter()
    {
        var expired = new Car("expired", "1");
        var healthy = new Car("healthy", "2");

        var poppedHealthyAndEvaluatingExpired = new ManualResetEventSlim(false);
        var allowEvictionToContinue = new ManualResetEventSlim(false);

        // Stack order: bottom = expired, top = healthy
        using var evictionPool = new DynamicObjectPool<Car>(
            factory: null!,
            initialObjects: [expired, healthy],
            configuration: new PoolConfiguration<Car>
            {
                EvictionConfiguration = new EvictionConfiguration
                {
                    Policy = EvictionPolicy.TimeToLive,
                    TimeToLive = TimeSpan.FromHours(1),
                    EnableBackgroundEviction = false,
                    CustomEvictionPredicate = (obj, _) => ReferenceEquals(obj, expired)
                },
                LifecycleHooks = new ObjectPool.Lifecycle.LifecycleHooks<Car>
                {
                    OnEvict = (_, _) =>
                    {
                        // Fires in Phase 2 after `healthy` has been popped into retainedBuffer
                        // and BEFORE retainedBuffer is pushed back to AvailableObjects.
                        poppedHealthyAndEvaluatingExpired.Set();
                        Assert.True(allowEvictionToContinue.Wait(TimeSpan.FromSeconds(5)));
                    }
                }
            });

        var evictionTask = Task.Run(() => evictionPool.TriggerEviction());
        Assert.True(poppedHealthyAndEvaluatingExpired.Wait(TimeSpan.FromSeconds(5)));

        // Pool is temporarily empty while `healthy` sits in retainedBuffer; register an async waiter.
        var waiterTask = evictionPool.GetObjectAsync(TimeSpan.FromSeconds(5));
        await PoolTestSync.WaitUntilWaiterCountAsync(evictionPool, expectedCount: 1);

        // Release eviction so `healthy` is restored to AvailableObjects; waiter MUST wake promptly.
        allowEvictionToContinue.Set();
        await evictionTask;

        var acquired = await waiterTask.WaitAsync(TimeSpan.FromSeconds(3));
        Assert.True(acquired.IsSuccess);
        using var lease = acquired.Unwrap();
        Assert.Same(healthy, lease.Unwrap());
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(evictionPool));
    }

    [Fact]
    public async Task DynamicObjectPool_CircuitBreaker_HalfOpenCapacityRejectionDoesNotCloseBreaker()
    {
        var shouldFail = 1;
        var config = new PoolConfiguration<Car>
        {
            MaxActiveObjects = 1,
            CircuitBreakerConfiguration = new CircuitBreakerConfiguration
            {
                FailureThreshold = 2,
                SuccessThreshold = 1,
                OpenDuration = TimeSpan.FromMilliseconds(50),
                EnableAutomaticRecovery = true
            }
        };

        using var pool = new DynamicObjectPool<Car>(() =>
        {
            if (Volatile.Read(ref shouldFail) == 1)
            {
                throw new InvalidOperationException("Factory down");
            }
            return new Car("Make", "Model");
        }, [new Car("Initial", "Held")], config);

        // Hold the only active slot so subsequent GetObject() hits MaxActiveObjects.
        using var heldLease = pool.GetObject().Unwrap();

        // Manually trip circuit breaker and wait for HalfOpen eligibility.
        pool.TripCircuitBreaker();
        await Task.Delay(80);

        // Attempt acquisition while at MaxActiveObjects -> returns CapacityReached (not a factory success).
        var rejected = pool.GetObject();
        Assert.True(rejected.IsFailure);
        Assert.Equal(PoolErrorKind.CapacityReached, rejected.TryGetError(out var err) ? err.GetPoolErrorKind() : null);

        // Circuit breaker must NOT have transitioned to Closed!
        var stats = pool.GetCircuitBreakerStatistics();
        Assert.NotNull(stats);
        Assert.NotEqual(CircuitState.Closed, stats.State);
    }

    [Fact]
    public void CircuitBreaker_Callbacks_RunOutsideStateLockWithoutDeadlock()
    {
        ObjectPool.CircuitBreaker.CircuitBreaker? breaker = null;
        CircuitBreakerStatistics? crossThreadStats = null;

        breaker = new ObjectPool.CircuitBreaker.CircuitBreaker(new CircuitBreakerConfiguration
        {
            FailureThreshold = 1,
            OpenDuration = TimeSpan.FromSeconds(10),
            OnCircuitOpen = _ =>
            {
                // Acquiring _stateLock from another thread while OnCircuitOpen runs
                // would deadlock if the callback were invoked while holding _stateLock.
                var task = Task.Run(() => breaker!.GetStatistics());
                Assert.True(task.Wait(TimeSpan.FromSeconds(2)), "Deadlock: OnCircuitOpen was invoked while holding _stateLock");
                crossThreadStats = task.Result;
            }
        });

        using (breaker)
        {
            Assert.Throws<InvalidOperationException>(() =>
                breaker.Execute<int>(() => throw new InvalidOperationException("boom")));
            Assert.NotNull(crossThreadStats);
            Assert.Equal(CircuitState.Open, crossThreadStats.State);
        }
    }

    [Fact]
    public void CircuitBreaker_TimeUntilRetry_ReturnsRemainingTimeNotElapsed()
    {
        using var breaker = new ObjectPool.CircuitBreaker.CircuitBreaker(new CircuitBreakerConfiguration
        {
            FailureThreshold = 1,
            OpenDuration = TimeSpan.FromSeconds(30),
            EnableAutomaticRecovery = false
        });

        breaker.Trip();
        var remaining = breaker.GetStatistics().TimeUntilRetry;

        Assert.NotNull(remaining);
        Assert.True(remaining.Value > TimeSpan.FromSeconds(25), $"Expected ~30s remaining, got {remaining.Value}");
        Assert.True(remaining.Value <= TimeSpan.FromSeconds(30));
    }

    [Fact]
    public void LifecycleHookBuilderExtensions_ChainedWithHooks_PreserveAllHooks()
    {
        var created = 0;
        var acquired = 0;
        var returned = 0;

        var services = new ServiceCollection();
        services.AddDynamicObjectPool<Car>(_ => new Car("A", "B"))
            .WithOnCreate(_ => Interlocked.Increment(ref created))
            .WithOnAcquire(_ => Interlocked.Increment(ref acquired))
            .WithOnReturn(_ => Interlocked.Increment(ref returned));

        using var provider = services.BuildServiceProvider();
        var pool = provider.GetRequiredService<IObjectPool<Car>>();

        using (var lease = pool.GetObject().Unwrap())
        {
            _ = lease.Unwrap();
        }

        Assert.Equal(1, created);
        Assert.Equal(1, acquired);
        Assert.Equal(1, returned);
    }

    [Fact]
    public async Task ObjectPoolHealthCheck_CustomHealthCheck_IsInvokedWhenConfigured()
    {
        var customInvoked = false;
        using var pool = new ObjectPool<Car>([new Car("A", "B")]);
        var healthCheck = new ObjectPoolHealthCheck<Car>(pool, new ObjectPoolHealthCheckOptions
        {
            CustomHealthCheck = _ =>
            {
                customInvoked = true;
                return HealthCheckResult.Degraded("Custom degraded status");
            }
        });

        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext());

        Assert.True(customInvoked);
        Assert.Equal(HealthStatus.Degraded, result.Status);
        Assert.Equal("Custom degraded status", result.Description);
    }

    [Fact]
    public async Task ObjectPool_ConcurrentDisposeAndDisposeAsync_DoesNotSyncBlockOnAsyncShutdown()
    {
        var asyncDisposeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowAsyncDisposeToFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var resource = new AsyncBlockingDisposableResource(asyncDisposeEntered, allowAsyncDisposeToFinish);
        var pool = new ObjectPool<AsyncBlockingDisposableResource>([resource]);

        var disposeAsyncTask = pool.DisposeAsync().AsTask();
        await asyncDisposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Concurrent synchronous Dispose() must return immediately rather than blocking on DisposeAsync().
        var syncDisposeTask = Task.Run(() => pool.Dispose());
        await syncDisposeTask.WaitAsync(TimeSpan.FromSeconds(2));

        Assert.False(disposeAsyncTask.IsCompleted);
        allowAsyncDisposeToFinish.SetResult();
        await disposeAsyncTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, resource.DisposeCount);
    }

    [Fact]
    public void ObjectPoolMeter_DefaultNameAndVersion_UseV2Branding()
    {
        using var pool = new ObjectPool<Car>([new Car("A", "B")]);
        string? observedMeterName = null;
        string? observedMeterVersion = null;

        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, _) =>
        {
            if (instrument.Meter.Name == "Esox.SharpAndRusty.ObjectPool")
            {
                observedMeterName = instrument.Meter.Name;
                observedMeterVersion = instrument.Meter.Version;
            }
        };
        listener.Start();

        using var meter = new ObjectPoolMeter<Car>(pool);

        Assert.Equal("Esox.SharpAndRusty.ObjectPool", observedMeterName);
        Assert.Equal("2.0.0", observedMeterVersion);
    }

    private sealed class AsyncBlockingDisposableResource(
        TaskCompletionSource entered,
        TaskCompletionSource release) : IAsyncDisposable
    {
        private int _disposeCount;
        public int DisposeCount => Volatile.Read(ref _disposeCount);

        public async ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            entered.TrySetResult();
            await release.Task.ConfigureAwait(false);
        }
    }
}
