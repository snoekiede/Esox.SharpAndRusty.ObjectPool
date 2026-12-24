using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.DependencyInjection;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Policies;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Microsoft.Extensions.DependencyInjection;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Policies;

public class PoolingPolicyIntegrationTests
{
    private sealed class NamedResource(string name, int priority = 0) : IDisposable
    {
        private int _disposeCount;
        public string Name { get; } = name;
        public int Priority { get; } = priority;
        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public void Dispose() => Interlocked.Increment(ref _disposeCount);
    }

    private sealed record EqualValueResource(int Value);

    [Fact]
    public void LifoPolicy_ViaFluentBuilder_RetrievesMostRecentlyReturnedFirst()
    {
        var a = new NamedResource("A");
        var b = new NamedResource("B");
        var c = new NamedResource("C");

        var services = new ServiceCollection();
        services.AddObjectPool<NamedResource>(builder => builder
            .WithInitialObjects(a, b, c)
            .WithLifoPolicy());

        using var provider = services.BuildServiceProvider();
        var pool = provider.GetRequiredService<IObjectPool<NamedResource>>();

        // Drain all 3, then return in known order: A, B, C
        var l1 = pool.GetObject().Unwrap();
        var l2 = pool.GetObject().Unwrap();
        var l3 = pool.GetObject().Unwrap();
        var byName = new[] { l1, l2, l3 }.ToDictionary(l => l.Unwrap().Name);

        byName["A"].Dispose();
        byName["B"].Dispose();
        byName["C"].Dispose();

        // LIFO must return C, B, A
        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();

        Assert.Equal(["C", "B", "A"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name]);
    }

    [Fact]
    public void FifoPolicy_ViaFluentBuilder_RetrievesInReturnOrder()
    {
        var a = new NamedResource("A");
        var b = new NamedResource("B");
        var c = new NamedResource("C");

        var services = new ServiceCollection();
        services.AddObjectPool<NamedResource>(builder => builder
            .WithInitialObjects(a, b, c)
            .WithFifoPolicy());

        using var provider = services.BuildServiceProvider();
        var pool = provider.GetRequiredService<IObjectPool<NamedResource>>();

        var l1 = pool.GetObject().Unwrap();
        var l2 = pool.GetObject().Unwrap();
        var l3 = pool.GetObject().Unwrap();
        var byName = new[] { l1, l2, l3 }.ToDictionary(l => l.Unwrap().Name);

        // Return in order: B, C, A
        byName["B"].Dispose();
        byName["C"].Dispose();
        byName["A"].Dispose();

        // FIFO must retrieve B, C, A
        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();

        Assert.Equal(["B", "C", "A"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name]);
    }

    [Fact]
    public void PriorityPolicy_ViaFluentBuilder_RetrievesHighestPriorityFirst()
    {
        var low = new NamedResource("Low", priority: 1);
        var high = new NamedResource("High", priority: 100);
        var medium = new NamedResource("Medium", priority: 50);

        var services = new ServiceCollection();
        services.AddObjectPool<NamedResource>(builder => builder
            .WithInitialObjects(low, medium, high)
            .WithPriorityPolicy(r => r.Priority));

        using var provider = services.BuildServiceProvider();
        var pool = provider.GetRequiredService<IObjectPool<NamedResource>>();

        // Drain all 3, then return in ascending priority order: Low, Medium, High
        var l1 = pool.GetObject().Unwrap();
        var l2 = pool.GetObject().Unwrap();
        var l3 = pool.GetObject().Unwrap();
        var byName = new[] { l1, l2, l3 }.ToDictionary(l => l.Unwrap().Name);

        byName["Low"].Dispose();
        byName["Medium"].Dispose();
        byName["High"].Dispose();

        // Priority policy must retrieve High (100), Medium (50), Low (1)
        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();

        Assert.Equal(["High", "Medium", "Low"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name]);
    }

    [Fact]
    public void LeastRecentlyUsedPolicy_ViaFluentBuilder_RetrievesLeastRecentlyReturnedFirst()
    {
        var a = new NamedResource("A");
        var b = new NamedResource("B");
        var c = new NamedResource("C");

        var services = new ServiceCollection();
        services.AddObjectPool<NamedResource>(builder => builder
            .WithInitialObjects(a, b, c)
            .WithLeastRecentlyUsedPolicy());

        using var provider = services.BuildServiceProvider();
        var pool = provider.GetRequiredService<IObjectPool<NamedResource>>();

        var l1 = pool.GetObject().Unwrap();
        var l2 = pool.GetObject().Unwrap();
        var l3 = pool.GetObject().Unwrap();
        var byName = new[] { l1, l2, l3 }.ToDictionary(l => l.Unwrap().Name);

        // Return C first (least recently used), then A, then B (most recently used)
        byName["C"].Dispose();
        byName["A"].Dispose();
        byName["B"].Dispose();

        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();

        Assert.Equal(["C", "A", "B"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name]);
    }

    [Fact]
    public void LeastRecentlyUsedPolicy_SupportsDistinctReferenceInstancesWithEqualValues()
    {
        var first = new EqualValueResource(42);
        var second = new EqualValueResource(42);

        using var pool = new ObjectPool<EqualValueResource>(
            [first, second],
            new PoolConfiguration<EqualValueResource> { PoolingPolicyType = PoolingPolicyType.LeastRecentlyUsed });

        using var l1 = pool.GetObject().Unwrap();
        using var l2 = pool.GetObject().Unwrap();

        Assert.Same(first, l1.Unwrap());
        Assert.Same(second, l2.Unwrap());
    }

    [Fact]
    public void RoundRobinPolicy_ViaFluentBuilder_CyclesThroughAllObjectsInOrder()
    {
        var a = new NamedResource("A");
        var b = new NamedResource("B");
        var c = new NamedResource("C");

        var services = new ServiceCollection();
        services.AddObjectPool<NamedResource>(builder => builder
            .WithInitialObjects(a, b, c)
            .WithRoundRobinPolicy());

        using var provider = services.BuildServiceProvider();
        var pool = provider.GetRequiredService<IObjectPool<NamedResource>>();

        // Acquire and immediately return 6 times: must cycle A, B, C, A, B, C
        var observed = new List<string>(6);
        for (var i = 0; i < 6; i++)
        {
            using var lease = pool.GetObject().Unwrap();
            observed.Add(lease.Unwrap().Name);
        }

        Assert.Equal(["A", "B", "C", "A", "B", "C"], observed);
    }

    [Fact]
    public void DynamicObjectPool_WithFifoPolicyAndEviction_EvictsAndRetiresProperly()
    {
        var expired = new NamedResource("Expired");
        var healthy = new NamedResource("Healthy");
        var config = new PoolConfiguration<NamedResource>
        {
            PoolingPolicyType = PoolingPolicyType.Fifo,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) => obj is NamedResource r && r.Name == "Expired"
            }
        };

        using var pool = new DynamicObjectPool<NamedResource>(() => new NamedResource("Fresh"), [expired, healthy], config);

        pool.TriggerEviction();

        Assert.Equal(1, expired.DisposeCount);
        Assert.Equal(0, healthy.DisposeCount);
        Assert.Equal(1, pool.AvailableObjectCount);

        using var lease = pool.GetObject().Unwrap();
        Assert.Same(healthy, lease.Unwrap());
    }

    [Fact]
    public void QueryableObjectPool_WithFifoPolicy_RespectsOrderAndPredicateQueries()
    {
        var a = new NamedResource("A");
        var b = new NamedResource("B");
        var c = new NamedResource("C");

        using var pool = new QueryableObjectPool<NamedResource>(
            [a, b, c],
            new PoolConfiguration<NamedResource> { PoolingPolicyType = PoolingPolicyType.Fifo });

        using (var queried = pool.GetObject(r => r.Name == "B").Unwrap())
        {
            Assert.Same(b, queried.Unwrap());
        }

        // Scan matched B while preserving A before C; B returned last -> FIFO order is A, C, B.
        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();

        Assert.Equal(["A", "C", "B"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name]);
    }

    [Fact]
    public async Task PoolDisposal_WithNonLifoPolicy_RetiresEveryAvailableResourceExactlyOnce()
    {
        var items = new[]
        {
            new NamedResource("1", 1),
            new NamedResource("2", 2),
            new NamedResource("3", 3)
        };

        var pool = new ObjectPool<NamedResource>(
            items,
            new PoolConfiguration<NamedResource>
            {
                PoolingPolicyType = PoolingPolicyType.Priority,
                PrioritySelector = new Func<NamedResource, int>(r => r.Priority)
            });

        await pool.DisposeAsync();

        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.All(items, item => Assert.Equal(1, item.DisposeCount));
    }

    [Fact(Timeout = 20_000)]
    public async Task PrioritySelectorThrowsOnSyncReturn_DoesNotEscapeDispose_RetiresResource_ReleasesCapacity_AndWakesWaiter()
    {
        var throwOnReturn = false;
        var created = new List<NamedResource>();
        var config = new PoolConfiguration<NamedResource>
        {
            MaxActiveObjects = 1,
            MaxPoolSize = 1,
            PoolingPolicyType = PoolingPolicyType.Priority,
            PrioritySelector = new Func<NamedResource, int>(r =>
            {
                if (throwOnReturn && r.Name == "R1")
                {
                    throw new InvalidOperationException("Priority selector boom");
                }
                return r.Priority;
            })
        };

        await using var pool = new DynamicObjectPool<NamedResource>(() =>
        {
            var r = new NamedResource($"R{created.Count + 1}", created.Count + 1);
            created.Add(r);
            return r;
        }, config);

        var lease1 = pool.GetObject().Unwrap();
        Assert.Equal("R1", lease1.Unwrap().Name);

        // Register an async waiter blocked on MaxActiveObjects = 1
        var waiterTask = pool.GetObjectAsync(TimeSpan.FromSeconds(10));
        await Fixtures.PoolTestSync.WaitUntilWaiterCountAsync(pool, 1);

        // Make selector throw when R1 is returned via Dispose()
        throwOnReturn = true;
        var disposeEx = Record.Exception(() => lease1.Dispose());
        Assert.Null(disposeEx);

        // R1 must be retired exactly once, and the waiter must wake and acquire R2
        Assert.Equal(1, created[0].DisposeCount);

        var waiterRes = await waiterTask.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.True(waiterRes.IsSuccess);
        using (var lease2 = waiterRes.Unwrap())
        {
            Assert.Equal("R2", lease2.Unwrap().Name);
        }

        // Available slot was NOT leaked by R1's failed publication, so R2 fits into MaxPoolSize = 1
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(0, created[1].DisposeCount);

        await pool.DisposeAsync();
        Assert.Equal(1, created[0].DisposeCount);
        Assert.Equal(1, created[1].DisposeCount);
    }

    [Fact(Timeout = 20_000)]
    public async Task PrioritySelectorThrowsOnAsyncReturn_DoesNotEscapeDisposeAsync_RetiresResourceOnce()
    {
        var throwNow = false;
        var r1 = new NamedResource("R1", 10);
        var config = new PoolConfiguration<NamedResource>
        {
            MaxActiveObjects = 1,
            MaxPoolSize = 1,
            PoolingPolicyType = PoolingPolicyType.Priority,
            PrioritySelector = new Func<NamedResource, int>(r =>
            {
                if (throwNow)
                {
                    throw new InvalidOperationException("Async return selector boom");
                }
                return r.Priority;
            })
        };

        await using var pool = new ObjectPool<NamedResource>([r1], config);

        var lease = (await pool.GetObjectAsync()).Unwrap();
        throwNow = true;

        var disposeAsyncEx = await Record.ExceptionAsync(async () => await lease.DisposeAsync());
        Assert.Null(disposeAsyncEx);

        Assert.Equal(1, r1.DisposeCount);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(0, pool.Statistics.CurrentAvailableObjects);

        await pool.DisposeAsync();
        Assert.Equal(1, r1.DisposeCount);
    }

    [Fact(Timeout = 20_000)]
    public async Task PrioritySelectorThrowsDuringWarmUp_RetiresFailedItemOnce_AndReleasesAvailableSlot()
    {
        var counter = 0;
        var created = new System.Collections.Concurrent.ConcurrentBag<NamedResource>();
        var config = new PoolConfiguration<NamedResource>
        {
            MaxPoolSize = 3,
            MaxActiveObjects = 3,
            PoolingPolicyType = PoolingPolicyType.Priority,
            PrioritySelector = new Func<NamedResource, int>(r =>
            {
                if (r.Name == "Item-2")
                {
                    throw new InvalidOperationException("Warm-up selector boom");
                }
                return r.Priority;
            })
        };

        await using var pool = new DynamicObjectPool<NamedResource>(() =>
        {
            var id = Interlocked.Increment(ref counter);
            var item = new NamedResource($"Item-{id}", id);
            created.Add(item);
            return item;
        }, config);

        var warmupResult = await pool.WarmUpAsync(3);
        Assert.True(warmupResult.IsSuccess);

        var status = pool.GetWarmupStatus();
        Assert.Equal(Esox.SharpAndRusty.ObjectPool.Warmup.WarmupState.PartiallyCompleted, status.State);
        Assert.Equal(2, status.ObjectsCreated);
        Assert.Single(status.Errors);
        Assert.Equal(2, pool.AvailableObjectCount);

        var poisoned = created.Single(x => x.Name == "Item-2");
        Assert.Equal(1, poisoned.DisposeCount);

        // Acquire all 2 available + create 1 more = 3 active; returning all 3 must fit in MaxPoolSize = 3
        // (proving Item-2's failed publication did NOT leak an available slot).
        var l1 = pool.GetObject().Unwrap();
        var l2 = pool.GetObject().Unwrap();
        var l3 = pool.GetObject().Unwrap();
        l1.Dispose();
        l2.Dispose();
        l3.Dispose();

        Assert.Equal(3, pool.AvailableObjectCount);

        await pool.DisposeAsync();
        Assert.All(created, item => Assert.Equal(1, item.DisposeCount));
    }

    [Fact]
    public void PrioritySelectorThrowsDuringBulkRestoration_RetiresPoisonedItemAndRestoresHealthyItems()
    {
        var a = new NamedResource("A", 10);
        var b = new NamedResource("B", 5);
        var c = new NamedResource("C", 1);
        var poisonB = false;

        var config = new PoolConfiguration<NamedResource>
        {
            MaxPoolSize = 3,
            MaxActiveObjects = 3,
            PoolingPolicyType = PoolingPolicyType.Priority,
            PrioritySelector = new Func<NamedResource, int>(r =>
            {
                if (poisonB && ReferenceEquals(r, b))
                {
                    throw new InvalidOperationException("Restore selector boom");
                }
                return r.Priority;
            })
        };

        using var pool = new QueryableObjectPool<NamedResource>([a, b, c], config);

        // Query for C: pops A (10), pops B (5), matches C (1), then restores [A, B].
        // B's restoration throws -> B must be retired once, A must be restored cleanly.
        poisonB = true;
        using (var leaseC = pool.GetObject(r => ReferenceEquals(r, c)).Unwrap())
        {
            Assert.Same(c, leaseC.Unwrap());
        }

        Assert.Equal(1, b.DisposeCount);
        Assert.Equal(0, a.DisposeCount);
        Assert.Equal(0, c.DisposeCount);
        Assert.Equal(2, pool.AvailableObjectCount);

        // Both A and C remain acquirable in priority order (A then C).
        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        Assert.Same(a, r1.Unwrap());
        Assert.Same(c, r2.Unwrap());
    }

    [Fact]
    public void PriorityPoolingPolicy_SelectorRunsOutsideLock_AndPreservesStateOnThrow()
    {
        var observedCountInsideSelector = -1;
        PriorityPoolingPolicy<NamedResource>? policy = null;
        policy = new PriorityPoolingPolicy<NamedResource>(r =>
        {
            // Accessing GetAll() re-acquires the internal lock; would deadlock if Add held _lock across selector.
            observedCountInsideSelector = policy!.GetAll().Count();
            if (r.Name == "Throw")
            {
                throw new InvalidOperationException("Boom");
            }
            return r.Priority;
        });

        policy.Add(new NamedResource("OK", 10));
        Assert.Equal(0, observedCountInsideSelector);
        Assert.Equal(1, policy.Count);

        Assert.Throws<InvalidOperationException>(() => policy.Add(new NamedResource("Throw", 20)));
        Assert.Equal(1, observedCountInsideSelector);
        Assert.Equal(1, policy.Count);
        Assert.True(policy.TryTake(out var taken));
        Assert.Equal("OK", taken!.Name);
        Assert.Equal(0, policy.Count);
    }

    [Fact]
    public void QueryableFifo_PredicateMatchingFinalElement_PreservesRelativeOrderOfRemainingResources()
    {
        var a = new NamedResource("A");
        var b = new NamedResource("B");
        var c = new NamedResource("C");
        var d = new NamedResource("D");

        using var pool = new QueryableObjectPool<NamedResource>(
            [a, b, c, d],
            new PoolConfiguration<NamedResource> { PoolingPolicyType = PoolingPolicyType.Fifo });

        // Temporarily pops A, B, C, then matches final element D.
        using var leaseD = pool.GetObject(r => r.Name == "D").Unwrap();
        Assert.Same(d, leaseD.Unwrap());

        // Remaining unaffected resources MUST remain in FIFO order: A, B, C (not reversed to C, B, A).
        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();

        Assert.Equal(["A", "B", "C"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name]);
    }

    [Fact]
    public void QueryableFifo_PredicateWithNoMatch_PreservesFifoOrderOfAllResources()
    {
        var a = new NamedResource("A");
        var b = new NamedResource("B");
        var c = new NamedResource("C");
        var d = new NamedResource("D");

        using var pool = new QueryableObjectPool<NamedResource>(
            [a, b, c, d],
            new PoolConfiguration<NamedResource> { PoolingPolicyType = PoolingPolicyType.Fifo });

        var miss = pool.GetObject(r => r.Name == "Missing");
        Assert.True(miss.IsFailure);

        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();
        using var r4 = pool.GetObject().Unwrap();

        Assert.Equal(["A", "B", "C", "D"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name, r4.Unwrap().Name]);
    }

    [Fact]
    public void QueryableFifo_ThrowingPredicate_PreservesFifoOrderOfAllResources()
    {
        var a = new NamedResource("A");
        var b = new NamedResource("B");
        var c = new NamedResource("C");
        var d = new NamedResource("D");

        using var pool = new QueryableObjectPool<NamedResource>(
            [a, b, c, d],
            new PoolConfiguration<NamedResource> { PoolingPolicyType = PoolingPolicyType.Fifo });

        Assert.Throws<InvalidOperationException>(() =>
            pool.GetObject(r =>
            {
                if (r.Name == "C")
                {
                    throw new InvalidOperationException("Predicate failure on C");
                }
                return false;
            }));

        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();
        using var r4 = pool.GetObject().Unwrap();

        Assert.Equal(["A", "B", "C", "D"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name, r4.Unwrap().Name]);
    }

    [Fact]
    public void DynamicFifo_EvictionInMiddleOfQueue_PreservesRelativeOrderOfUnaffectedResources()
    {
        var a = new NamedResource("A");
        var b = new NamedResource("B-Expired");
        var c = new NamedResource("C");
        var d = new NamedResource("D");

        var config = new PoolConfiguration<NamedResource>
        {
            PoolingPolicyType = PoolingPolicyType.Fifo,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromHours(1),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (obj, _) => obj is NamedResource r && r.Name.Contains("Expired")
            }
        };

        using var pool = new DynamicObjectPool<NamedResource>(() => new NamedResource("Fresh"), [a, b, c, d], config);

        pool.TriggerEviction();

        Assert.Equal(1, b.DisposeCount);
        Assert.Equal(3, pool.AvailableObjectCount);

        // Unaffected resources must preserve exact relative FIFO order: A, C, D.
        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();

        Assert.Equal(["A", "C", "D"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name]);
    }

    [Fact]
    public void QueryableLifo_PredicateMatchingBottomElement_StillPreservesLifoOrder()
    {
        var a = new NamedResource("A");
        var b = new NamedResource("B");
        var c = new NamedResource("C");
        var d = new NamedResource("D");

        // ConcurrentStack initialized with [a, b, c, d] has top -> bottom: D, C, B, A.
        using var pool = new QueryableObjectPool<NamedResource>(
            [a, b, c, d],
            new PoolConfiguration<NamedResource> { PoolingPolicyType = PoolingPolicyType.Lifo });

        using var leaseA = pool.GetObject(r => r.Name == "A").Unwrap();
        Assert.Same(a, leaseA.Unwrap());

        // Remaining LIFO order must still be D, C, B.
        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();

        Assert.Equal(["D", "C", "B"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name]);
    }
}
