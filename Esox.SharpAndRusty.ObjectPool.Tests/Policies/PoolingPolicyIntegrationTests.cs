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

        // Scan popped A (re-enqueued behind C), matched B; B was returned last -> FIFO order is C, A, B.
        using var r1 = pool.GetObject().Unwrap();
        using var r2 = pool.GetObject().Unwrap();
        using var r3 = pool.GetObject().Unwrap();

        Assert.Equal(["C", "A", "B"], [r1.Unwrap().Name, r2.Unwrap().Name, r3.Unwrap().Name]);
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
}
