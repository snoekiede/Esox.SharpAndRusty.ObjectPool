using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.DependencyInjection;
using Esox.SharpAndRusty.ObjectPool.HealthChecks;
using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Metrics;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Policies;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Scoping;
using Esox.SharpAndRusty.ObjectPool.Warmup;
using Microsoft.Extensions.DependencyInjection;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

/// <summary>
/// Verifies that the C# examples documented in README.md reference existing APIs,
/// compile cleanly across all supported target frameworks, and execute without unexpected errors.
/// </summary>
public class DocumentationExamplesTests
{
    private sealed class SampleResource : IDisposable, IAsyncDisposable
    {
        public string Category { get; init; } = "Primary";
        public bool IsHealthy() => true;
        public void Initialize() { }
        public void DoWork() { }
        public Task DoWorkAsync(CancellationToken ct = default) => Task.CompletedTask;
        public ValueTask<bool> PingAsync() => ValueTask.FromResult(true);
        public void Reset() { }
        public Task ResetAsync() => Task.CompletedTask;
        public void Close() { }
        public Task CloseAsync() => Task.CompletedTask;
        public void Dispose() { }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [Fact]
    public async Task ReadmeCoreAndAsyncExamples_CompileAndRun()
    {
        // Fixed-size pool
        using var fixedPool = new ObjectPool<SampleResource>([new SampleResource(), new SampleResource()]);
        var syncResult = fixedPool.GetObject();
        syncResult.Match(
            lease =>
            {
                using (lease)
                {
                    lease.Unwrap().DoWork();
                }
            },
            error => Assert.Fail($"Unexpected error ({error.GetPoolErrorKind()}): {error.Message}"));

        // Dynamic pool with await using
        await using var dynamicPool = new DynamicObjectPool<SampleResource>(() => new SampleResource());
        var asyncResult = await dynamicPool.GetObjectAsync(TimeSpan.FromSeconds(2));
        Assert.True(asyncResult.IsSuccess);
        await using (var lease = asyncResult.Unwrap())
        {
            await lease.Unwrap().DoWorkAsync();
        }

        // Queryable pool with predicate
        await using var queryablePool = new QueryableObjectPool<SampleResource>([new SampleResource { Category = "Primary" }]);
        var queryResult = await queryablePool.GetObjectAsync(item => item.Category == "Primary", TimeSpan.FromSeconds(2));
        Assert.True(queryResult.IsSuccess);
        await using (var lease = queryResult.Unwrap())
        {
            await lease.Unwrap().DoWorkAsync();
        }
    }

    [Fact]
    public async Task ReadmeDependencyInjectionExamples_CompileAndRun()
    {
        var services = new ServiceCollection();

        services.AddDynamicObjectPool<SampleResource>(sp => new SampleResource())
            .WithMaxSize(20)
            .WithMaxActiveObjects(10)
            .WithDefaultTimeout(TimeSpan.FromSeconds(5))
            .WithCircuitBreaker(failureThreshold: 5, openDuration: TimeSpan.FromSeconds(30))
            .WithTimeToLive(TimeSpan.FromMinutes(30))
            .WithIdleTimeout(TimeSpan.FromMinutes(5))
            .WithAutoWarmupPercentage(targetPercentage: 50)
            .WithTelemetry(meterName: "DocsTest.Pools", poolName: "sample");

        services.AddHealthChecks()
            .AddObjectPoolHealthCheck<SampleResource>("sample-pool", tags: ["ready"]);

        services.AddScopedObjectPool<SampleResource>(
            factory: (sp, scope) => new SampleResource(),
            configurePool: poolCfg => poolCfg.MaxPoolSize = 10,
            configureScoping: scopeCfg =>
            {
                scopeCfg.MaxScopes = 10;
                scopeCfg.ScopeIdleTimeout = TimeSpan.FromMinutes(15);
                scopeCfg.ResolutionStrategy = ScopeResolutionStrategy.Ambient;
            });

        await using var provider = services.BuildServiceProvider();

        var pool = provider.GetRequiredService<IObjectPool<SampleResource>>();
        var warmer = provider.GetRequiredService<IObjectPoolWarmer<SampleResource>>();
        var warmupResult = await warmer.WarmUpAsync(2);
        Assert.True(warmupResult.IsSuccess);

        var status = warmer.GetWarmupStatus();
        Assert.Equal(WarmupState.Completed, status.State);

        var health = ((IPoolHealth)pool).GetHealthStatus();
        Assert.True(health.IsHealthy);

        var prometheusText = ((IPoolMetrics)pool).ExportMetricsPrometheus();
        Assert.NotEmpty(prometheusText);

        var scopedManager = provider.GetRequiredService<ScopedPoolManager<SampleResource>>();
        using (var scopedLease = scopedManager.GetObjectForScope(PoolScope.FromTenant("tenant-42")))
        {
            scopedLease.Unwrap().DoWork();
        }
    }

    [Fact]
    public void ReadmeBuilderExtensionsExamples_Compile()
    {
        var services = new ServiceCollection();

        services.AddObjectPool<SampleResource>(builder => builder
            .WithFactory(() => new SampleResource())
            .WithMaxSize(10)
            .WithMaxActiveObjects(5)
            .WithDefaultTimeout(TimeSpan.FromSeconds(5))
            .WithValidation(obj => obj.IsHealthy())
            .WithAsyncValidation(async res => await res.PingAsync())
            .WithAsyncDisposal()
            .WithHealthChecks()
            .WithPoolingPolicy(PoolingPolicyType.Lifo)
            .WithLifecycleHooks(hooks =>
            {
                hooks.OnCreate = res => res.Initialize();
                hooks.OnReturn = res => res.Reset();
                hooks.OnDispose = res => res.Close();
                hooks.OnReturnAsync = async res => await res.ResetAsync();
                hooks.OnDisposeAsync = async res => await res.CloseAsync();
            }));

        services.AddQueryableObjectPool<SampleResource>(builder => builder
            .WithInitialObjects([new SampleResource()])
            .AsQueryable());

        services.AddObjectPools(pools =>
        {
            pools.AddPool<HttpClient>(b => b.WithFactory(() => new HttpClient()));
        });

        services.ConfigurePoolWarmup(warmup =>
        {
            warmup.WarmupPool<SampleResource>(targetSize: 2);
        });

        Assert.NotEmpty(services);
    }
}
