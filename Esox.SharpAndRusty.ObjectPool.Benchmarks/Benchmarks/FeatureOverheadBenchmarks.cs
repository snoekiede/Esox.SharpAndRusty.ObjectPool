using System.Diagnostics.Metrics;
using BenchmarkDotNet.Attributes;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Telemetry;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks.Benchmarks;

/// <summary>
/// Isolates the per-operation overhead of optional pool features on <see cref="DynamicObjectPool{T}"/>:
/// validation (sync/async), lifecycle hooks (sync/async), eviction tracking, expired resource retirement,
/// and telemetry/statistics collection.
/// </summary>
public class FeatureOverheadBenchmarks
{
    private const int PoolSize = 64;

    private DynamicObjectPool<DisposablePooledBuffer> _baselinePool = null!;
    private DynamicObjectPool<DisposablePooledBuffer> _syncValidationPool = null!;
    private DynamicObjectPool<DisposablePooledBuffer> _asyncValidationPool = null!;
    private DynamicObjectPool<DisposablePooledBuffer> _syncHooksPool = null!;
    private DynamicObjectPool<DisposablePooledBuffer> _asyncHooksPool = null!;
    private DynamicObjectPool<DisposablePooledBuffer> _evictionHealthyPool = null!;
    private DynamicObjectPool<DisposablePooledBuffer> _expiredRetirementPool = null!;
    private DynamicObjectPool<DisposablePooledBuffer> _telemetryPool = null!;
    private ObjectPoolMeter<DisposablePooledBuffer> _meter = null!;
    private MeterListener _meterListener = null!;

    private long _expiredCount;

    [GlobalSetup]
    public void Setup()
    {
        static List<DisposablePooledBuffer> CreateInitial() =>
            Enumerable.Range(0, PoolSize).Select(i => new DisposablePooledBuffer { Id = i }).ToList();

        _baselinePool = new DynamicObjectPool<DisposablePooledBuffer>(
            () => new DisposablePooledBuffer(),
            CreateInitial(),
            new PoolConfiguration<DisposablePooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize
            });

        _syncValidationPool = new DynamicObjectPool<DisposablePooledBuffer>(
            () => new DisposablePooledBuffer(),
            CreateInitial(),
            new PoolConfiguration<DisposablePooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize,
                ValidateOnReturn = true,
                ValidationFunction = static _ => Unit.Value
            });

        _asyncValidationPool = new DynamicObjectPool<DisposablePooledBuffer>(
            () => new DisposablePooledBuffer(),
            CreateInitial(),
            new PoolConfiguration<DisposablePooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize,
                ValidateOnReturn = true,
                AsyncValidationFunction = static _ => ValueTask.FromResult(ExtendedResult<Unit, Error>.Ok(Unit.Value))
            });

        _syncHooksPool = new DynamicObjectPool<DisposablePooledBuffer>(
            () => new DisposablePooledBuffer(),
            CreateInitial(),
            new PoolConfiguration<DisposablePooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize,
                LifecycleHooks = new LifecycleHooks<DisposablePooledBuffer>
                {
                    OnAcquire = static _ => { },
                    OnReturn = static _ => { }
                }
            });

        _asyncHooksPool = new DynamicObjectPool<DisposablePooledBuffer>(
            () => new DisposablePooledBuffer(),
            CreateInitial(),
            new PoolConfiguration<DisposablePooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize,
                LifecycleHooks = new LifecycleHooks<DisposablePooledBuffer>
                {
                    OnAcquire = static _ => { },
                    OnReturnAsync = static _ => Task.CompletedTask
                }
            });

        _evictionHealthyPool = new DynamicObjectPool<DisposablePooledBuffer>(
            () => new DisposablePooledBuffer(),
            CreateInitial(),
            new PoolConfiguration<DisposablePooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize,
                EvictionConfiguration = new EvictionConfiguration
                {
                    Policy = EvictionPolicy.Combined,
                    TimeToLive = TimeSpan.FromHours(1),
                    IdleTimeout = TimeSpan.FromHours(1),
                    EnableBackgroundEviction = false
                }
            });

        // Custom eviction predicate always marks pooled items expired on next acquire,
        // forcing synchronous eviction retirement + replacement factory creation.
        _expiredRetirementPool = new DynamicObjectPool<DisposablePooledBuffer>(
            () => new DisposablePooledBuffer(),
            [new DisposablePooledBuffer { Id = 0 }],
            new PoolConfiguration<DisposablePooledBuffer>
            {
                MaxPoolSize = 4,
                MaxActiveObjects = 4,
                EvictionConfiguration = new EvictionConfiguration
                {
                    Policy = EvictionPolicy.TimeToLive,
                    TimeToLive = TimeSpan.FromHours(1),
                    EnableBackgroundEviction = false,
                    CustomEvictionPredicate = static (_, _) => true
                }
            });

        _telemetryPool = new DynamicObjectPool<DisposablePooledBuffer>(
            () => new DisposablePooledBuffer(),
            CreateInitial(),
            new PoolConfiguration<DisposablePooledBuffer>
            {
                MaxPoolSize = PoolSize,
                MaxActiveObjects = PoolSize
            });

        var meterName = $"Esox.Bench.Meter.{Guid.NewGuid():N}";
        _meter = new ObjectPoolMeter<DisposablePooledBuffer>(_telemetryPool, meterName: meterName, poolName: "bench");
        _meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == meterName)
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            }
        };
        _meterListener.SetMeasurementEventCallback<int>((_, _, _, _) => { });
        _meterListener.SetMeasurementEventCallback<long>((_, _, _, _) => { });
        _meterListener.SetMeasurementEventCallback<double>((_, _, _, _) => { });
        _meterListener.Start();

        _expiredCount = 0;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        if (_expiredCount > 0 && _expiredRetirementPool.Statistics.CurrentActiveObjects != 0)
        {
            throw new InvalidOperationException("Expired retirement pool leaked active objects.");
        }

        _meterListener.Dispose();
        _meter.Dispose();
        _baselinePool.Dispose();
        _syncValidationPool.Dispose();
        _asyncValidationPool.Dispose();
        _syncHooksPool.Dispose();
        _asyncHooksPool.Dispose();
        _evictionHealthyPool.Dispose();
        _expiredRetirementPool.Dispose();
        _telemetryPool.Dispose();
    }

    [Benchmark(Baseline = true)]
    public int DynamicPool_NoFeatures()
    {
        using var lease = _baselinePool.GetObject().Unwrap();
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int DynamicPool_SyncValidation()
    {
        using var lease = _syncValidationPool.GetObject().Unwrap();
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public async ValueTask<int> DynamicPool_AsyncValidation_AwaitUsing()
    {
        await using var lease = _asyncValidationPool.GetObject().Unwrap();
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int DynamicPool_SyncLifecycleHooks()
    {
        using var lease = _syncHooksPool.GetObject().Unwrap();
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public async ValueTask<int> DynamicPool_AsyncLifecycleHooks_AwaitUsing()
    {
        await using var lease = _asyncHooksPool.GetObject().Unwrap();
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int DynamicPool_EvictionEnabled_Healthy()
    {
        using var lease = _evictionHealthyPool.GetObject().Unwrap();
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int DynamicPool_ExpiredResourceRetirement()
    {
        using var lease = _expiredRetirementPool.GetObject().Unwrap();
        _expiredCount++;
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int DynamicPool_TelemetryAndStatistics()
    {
        using var lease = _telemetryPool.GetObject().Unwrap();
        var id = lease.Unwrap().Id;
        _meter.RecordRetrieval();
        _meter.RecordReturn();
        _ = _telemetryPool.Statistics;
        _meterListener.RecordObservableInstruments();
        return id;
    }
}
