using BenchmarkDotNet.Attributes;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.CircuitBreaker;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks.Benchmarks;

/// <summary>
/// Intentionally separated failure and capacity-exhaustion benchmarks.
/// Every benchmark asserts that the expected failure <see cref="PoolErrorKind"/> occurred,
/// ensuring exhaustion paths are measured transparently and never mixed into success benchmarks.
/// </summary>
public class CapacityExhaustionBenchmarks
{
    private ObjectPool<PooledBuffer> _exhaustedFixedPool = null!;
    private ObjectPool<PooledBuffer> _capacityReachedFixedPool = null!;
    private DynamicObjectPool<PooledBuffer> _capacityReachedDynamicPool = null!;
    private DynamicObjectPool<PooledBuffer> _circuitOpenDynamicPool = null!;

    private PoolModel<PooledBuffer> _heldFixedLease = null!;
    private PoolModel<PooledBuffer> _heldDynamicLease = null!;

    [GlobalSetup]
    public void Setup()
    {
        // Empty fixed pool (available = 0, MaxActiveObjects = 16 -> PoolErrorKind.Exhausted)
        _exhaustedFixedPool = new ObjectPool<PooledBuffer>(Array.Empty<PooledBuffer>(), new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = 16,
            MaxActiveObjects = 16
        });

        // Fixed pool with MaxActiveObjects = 1 and its sole slot held -> PoolErrorKind.CapacityReached
        _capacityReachedFixedPool = new ObjectPool<PooledBuffer>([new PooledBuffer { Id = 1 }], new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = 1,
            MaxActiveObjects = 1
        });
        _heldFixedLease = _capacityReachedFixedPool.GetObject().Unwrap();

        // Dynamic pool with MaxActiveObjects = 1 and its sole slot held -> PoolErrorKind.CapacityReached
        _capacityReachedDynamicPool = new DynamicObjectPool<PooledBuffer>(
            () => new PooledBuffer(),
            new PoolConfiguration<PooledBuffer>
            {
                MaxPoolSize = 1,
                MaxActiveObjects = 1
            });
        _heldDynamicLease = _capacityReachedDynamicPool.GetObject().Unwrap();

        // Dynamic pool with open circuit breaker -> PoolErrorKind.CircuitBreakerOpen
        _circuitOpenDynamicPool = new DynamicObjectPool<PooledBuffer>(
            () => new PooledBuffer(),
            new PoolConfiguration<PooledBuffer>
            {
                MaxPoolSize = 4,
                MaxActiveObjects = 4,
                CircuitBreakerConfiguration = new CircuitBreakerConfiguration
                {
                    FailureThreshold = 1,
                    OpenDuration = TimeSpan.FromHours(1),
                    EnableAutomaticRecovery = false
                }
            });
        _circuitOpenDynamicPool.TripCircuitBreaker();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _heldFixedLease.Dispose();
        _heldDynamicLease.Dispose();
        _exhaustedFixedPool.Dispose();
        _capacityReachedFixedPool.Dispose();
        _capacityReachedDynamicPool.Dispose();
        _circuitOpenDynamicPool.Dispose();
    }

    [Benchmark(Baseline = true)]
    public PoolErrorKind FixedPool_Exhausted_GetObject()
    {
        var result = _exhaustedFixedPool.GetObject();
        if (!result.IsFailure || !result.TryGetError(out var err) || err.GetPoolErrorKind() != PoolErrorKind.Exhausted)
        {
            throw new InvalidOperationException("Expected PoolErrorKind.Exhausted.");
        }

        return PoolErrorKind.Exhausted;
    }

    [Benchmark]
    public PoolErrorKind FixedPool_MaxActiveReached_GetObject()
    {
        var result = _capacityReachedFixedPool.GetObject();
        if (!result.IsFailure || !result.TryGetError(out var err) || err.GetPoolErrorKind() != PoolErrorKind.CapacityReached)
        {
            throw new InvalidOperationException("Expected PoolErrorKind.CapacityReached.");
        }

        return PoolErrorKind.CapacityReached;
    }

    [Benchmark]
    public PoolErrorKind DynamicPool_MaxActiveReached_GetObject()
    {
        var result = _capacityReachedDynamicPool.GetObject();
        if (!result.IsFailure || !result.TryGetError(out var err) || err.GetPoolErrorKind() != PoolErrorKind.CapacityReached)
        {
            throw new InvalidOperationException("Expected PoolErrorKind.CapacityReached.");
        }

        return PoolErrorKind.CapacityReached;
    }

    [Benchmark]
    public async Task<PoolErrorKind> DynamicPool_CircuitBreakerOpen_GetObjectAsync()
    {
        var result = await _circuitOpenDynamicPool.GetObjectAsync(TimeSpan.FromSeconds(1)).ConfigureAwait(false);
        if (!result.IsFailure || !result.TryGetError(out var err) || err.GetPoolErrorKind() != PoolErrorKind.CircuitBreakerOpen)
        {
            throw new InvalidOperationException("Expected PoolErrorKind.CircuitBreakerOpen.");
        }

        return PoolErrorKind.CircuitBreakerOpen;
    }
}
