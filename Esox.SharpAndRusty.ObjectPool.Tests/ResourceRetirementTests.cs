using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

public class ResourceRetirementTests
{
    private sealed class TrackedDisposable : IDisposable, IAsyncDisposable
    {
        private int _syncDisposeCount;
        private int _asyncDisposeCount;

        public int SyncDisposeCount => Volatile.Read(ref _syncDisposeCount);
        public int AsyncDisposeCount => Volatile.Read(ref _asyncDisposeCount);
        public int TotalDisposeCount => SyncDisposeCount + AsyncDisposeCount;

        public void Dispose()
        {
            Interlocked.Increment(ref _syncDisposeCount);
        }

        public async ValueTask DisposeAsync()
        {
            await Task.Yield();
            Interlocked.Increment(ref _asyncDisposeCount);
        }
    }

    [Fact]
    public void SyncValidationFailure_DisposesObject_AcrossAllPoolTypes()
    {
        // ObjectPool
        var r1 = new TrackedDisposable();
        var config1 = new PoolConfiguration<TrackedDisposable>
        {
            ValidateOnReturn = true,
            ValidationFunction = _ => Error.New("invalid")
        };
        using (var pool = new ObjectPool<TrackedDisposable>([r1], config1))
        {
            var lease = pool.GetObject().Unwrap();
            Assert.True(pool.ReturnObject(lease).IsFailure);
            Assert.Equal(1, r1.SyncDisposeCount);
            Assert.Equal(0, pool.AvailableObjectCount);
        }

        // DynamicObjectPool with lifecycle hooks
        var events = new List<string>();
        var r2 = new TrackedDisposable();
        var config2 = new PoolConfiguration<TrackedDisposable>
        {
            ValidateOnReturn = true,
            ValidationFunction = _ => Error.New("invalid"),
            LifecycleHooks = new LifecycleHooks<TrackedDisposable>
            {
                OnValidationFailed = _ => events.Add("ValidationFailed"),
                OnDispose = _ => events.Add("Dispose")
            }
        };
        using (var pool = new DynamicObjectPool<TrackedDisposable>(() => new TrackedDisposable(), [r2], config2))
        {
            using (var _ = pool.GetObject().Unwrap()) { }
            Assert.Equal(1, r2.SyncDisposeCount);
            Assert.Equal(["ValidationFailed", "Dispose"], events);
        }

        // QueryableObjectPool
        var r3 = new TrackedDisposable();
        var config3 = new PoolConfiguration<TrackedDisposable>
        {
            ValidateOnReturn = true,
            ValidationFunction = _ => Error.New("invalid")
        };
        using (var pool = new QueryableObjectPool<TrackedDisposable>([r3], config3))
        {
            var lease = pool.GetObject().Unwrap();
            Assert.True(pool.ReturnObject(lease).IsFailure);
            Assert.Equal(1, r3.SyncDisposeCount);
            Assert.Equal(0, pool.AvailableObjectCount);
        }
    }

    [Fact]
    public async Task AsyncValidationFailure_AndSyncFallback_DisposeObject_RespectingUseAsyncDisposal()
    {
        // Async validation failure with UseAsyncDisposal = true -> DisposeAsync
        var r1 = new TrackedDisposable();
        var events = new List<string>();
        var config1 = new PoolConfiguration<TrackedDisposable>
        {
            ValidateOnReturn = true,
            UseAsyncDisposal = true,
            AsyncValidationFunction = async _ =>
            {
                await Task.Yield();
                return ExtendedResult<Unit, Error>.Err(Error.New("invalid"));
            },
            LifecycleHooks = new LifecycleHooks<TrackedDisposable>
            {
                OnValidationFailed = _ => events.Add("ValidationFailed"),
                OnDisposeAsync = async _ =>
                {
                    await Task.Yield();
                    events.Add("DisposeAsync");
                }
            }
        };
        await using (var pool = new DynamicObjectPool<TrackedDisposable>(() => new TrackedDisposable(), [r1], config1))
        {
            var lease = pool.GetObject().Unwrap();
            Assert.True((await pool.ReturnObjectAsync(lease)).IsFailure);
            Assert.Equal(1, r1.AsyncDisposeCount);
            Assert.Equal(0, r1.SyncDisposeCount);
            Assert.Equal(["ValidationFailed", "DisposeAsync"], events);
        }

        // Sync validation fallback failure with UseAsyncDisposal = false -> sync Dispose
        var r2 = new TrackedDisposable();
        var config2 = new PoolConfiguration<TrackedDisposable>
        {
            ValidateOnReturn = true,
            UseAsyncDisposal = false,
            ValidationFunction = _ => Error.New("invalid")
        };
        await using (var pool = new ObjectPool<TrackedDisposable>([r2], config2))
        {
            var lease = pool.GetObject().Unwrap();
            Assert.True((await pool.ReturnObjectAsync(lease)).IsFailure);
            Assert.Equal(1, r2.SyncDisposeCount);
            Assert.Equal(0, r2.AsyncDisposeCount);
        }

        // QueryableObjectPool async validation failure -> DisposeAsync
        var r3 = new TrackedDisposable();
        var config3 = new PoolConfiguration<TrackedDisposable>
        {
            ValidateOnReturn = true,
            UseAsyncDisposal = true,
            AsyncValidationFunction = _ => ValueTask.FromResult(ExtendedResult<Unit, Error>.Err(Error.New("invalid")))
        };
        using (var pool = new QueryableObjectPool<TrackedDisposable>([r3], config3))
        {
            var lease = pool.GetObject().Unwrap();
            Assert.True((await pool.ReturnObjectAsync(lease)).IsFailure);
            Assert.Equal(1, r3.AsyncDisposeCount);
        }
    }

    [Fact]
    public async Task MaxPoolSizeExceeded_DisposesExcessObject_AndFiresLifecycleHooks()
    {
        var syncDisposed = 0;
        var asyncDisposed = 0;
        var config = new PoolConfiguration<TrackedDisposable>
        {
            MaxPoolSize = 1,
            MaxActiveObjects = 3,
            LifecycleHooks = new LifecycleHooks<TrackedDisposable>
            {
                OnDispose = _ => Interlocked.Increment(ref syncDisposed),
                OnDisposeAsync = _ =>
                {
                    Interlocked.Increment(ref asyncDisposed);
                    return Task.CompletedTask;
                }
            }
        };

        await using var pool = new DynamicObjectPool<TrackedDisposable>(() => new TrackedDisposable(), config);

        var l1 = pool.GetObject().Unwrap();
        var l2 = pool.GetObject().Unwrap();
        var l3 = pool.GetObject().Unwrap();
        var r1 = l1.Unwrap();
        var r2 = l2.Unwrap();
        var r3 = l3.Unwrap();

        // First return fills the pool to MaxPoolSize = 1
        Assert.True(pool.ReturnObject(l1).IsSuccess);
        Assert.Equal(0, r1.TotalDisposeCount);

        // Second return (sync) overflows MaxPoolSize -> retired synchronously
        Assert.True(pool.ReturnObject(l2).IsFailure);
        Assert.Equal(1, r2.SyncDisposeCount);
        Assert.Equal(1, syncDisposed);

        // Third return (async) overflows MaxPoolSize -> retired asynchronously
        Assert.True((await pool.ReturnObjectAsync(l3)).IsFailure);
        Assert.Equal(1, r3.AsyncDisposeCount);
        Assert.Equal(1, asyncDisposed);
    }

    [Fact]
    public void Eviction_DisposesExactlyOnce_AndRespectsDisposeEvictedObjectsFlag()
    {
        // DisposeEvictedObjects = true -> disposed exactly once
        var r1 = new TrackedDisposable();
        var events1 = new List<string>();
        var config1 = new PoolConfiguration<TrackedDisposable>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.Zero,
                DisposeEvictedObjects = true,
                EnableBackgroundEviction = false
            },
            LifecycleHooks = new LifecycleHooks<TrackedDisposable>
            {
                OnEvict = (_, _) => events1.Add("Evict"),
                OnDispose = _ => events1.Add("Dispose")
            }
        };
        using (var pool = new DynamicObjectPool<TrackedDisposable>(() => new TrackedDisposable(), [r1], config1))
        {
            pool.TriggerEviction();
            Assert.Equal(1, r1.TotalDisposeCount);
            Assert.Equal(["Evict", "Dispose"], events1);
        }

        // DisposeEvictedObjects = false -> OnEvict fires, NOT disposed
        var r2 = new TrackedDisposable();
        var events2 = new List<string>();
        var config2 = new PoolConfiguration<TrackedDisposable>
        {
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.Zero,
                DisposeEvictedObjects = false,
                EnableBackgroundEviction = false
            },
            LifecycleHooks = new LifecycleHooks<TrackedDisposable>
            {
                OnEvict = (_, _) => events2.Add("Evict"),
                OnDispose = _ => events2.Add("Dispose")
            }
        };
        using (var pool = new DynamicObjectPool<TrackedDisposable>(() => new TrackedDisposable(), [r2], config2))
        {
            pool.TriggerEviction();
            Assert.Equal(0, r2.TotalDisposeCount);
            Assert.Equal(["Evict"], events2);
        }
    }

    [Fact]
    public async Task PoolShutdown_FiresLifecycleDisposeHooks_SyncAndAsync()
    {
        // Sync shutdown
        var syncHooksFired = 0;
        var r1 = new TrackedDisposable();
        var pool1 = new DynamicObjectPool<TrackedDisposable>(
            () => new TrackedDisposable(),
            [r1],
            new PoolConfiguration<TrackedDisposable>
            {
                LifecycleHooks = new LifecycleHooks<TrackedDisposable>
                {
                    OnDispose = _ => syncHooksFired++
                }
            });

        pool1.Dispose();
        Assert.Equal(1, r1.SyncDisposeCount);
        Assert.Equal(1, syncHooksFired);

        // Async shutdown
        var asyncHooksFired = 0;
        var r2 = new TrackedDisposable();
        var pool2 = new DynamicObjectPool<TrackedDisposable>(
            () => new TrackedDisposable(),
            [r2],
            new PoolConfiguration<TrackedDisposable>
            {
                LifecycleHooks = new LifecycleHooks<TrackedDisposable>
                {
                    OnDisposeAsync = _ =>
                    {
                        asyncHooksFired++;
                        return Task.CompletedTask;
                    }
                }
            });

        await pool2.DisposeAsync();
        Assert.Equal(1, r2.AsyncDisposeCount);
        Assert.Equal(1, asyncHooksFired);
    }
}
