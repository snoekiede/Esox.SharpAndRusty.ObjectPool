using System.Collections.Concurrent;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Disposal;

/// <summary>
/// Regression tests for <see cref="PoolModel{T}"/> implementing <see cref="IAsyncDisposable"/>.
/// </summary>
public class PoolModelAsyncDisposableTests
{
    private sealed class AsyncOnlyResource : IAsyncDisposable
    {
        private int _disposeAsyncCount;
        private readonly Func<ValueTask>? _onDisposeAsync;

        public AsyncOnlyResource(Func<ValueTask>? onDisposeAsync = null)
        {
            _onDisposeAsync = onDisposeAsync;
        }

        public int DisposeAsyncCount => Volatile.Read(ref _disposeAsyncCount);

        public async ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeAsyncCount);
            if (_onDisposeAsync is not null)
            {
                await _onDisposeAsync().ConfigureAwait(false);
            }
        }
    }

    [Fact(Timeout = 10_000)]
    public async Task AwaitUsing_ReturnsObjectToPool_AndUnwrapThrowsAfterScope()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        PoolModel<InstrumentedPooledResource> capturedLease;
        await using (var lease = (await pool.GetObjectAsync()).Unwrap())
        {
            capturedLease = lease;
            Assert.Same(resource, lease.Unwrap());
            Assert.Equal(0, pool.AvailableObjectCount);
            Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
        }

        Assert.Throws<ObjectDisposedException>(() => capturedLease.Unwrap());
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        // Object must be reusable on subsequent acquisition.
        await using (var secondLease = (await pool.GetObjectAsync()).Unwrap())
        {
            Assert.Same(resource, secondLease.Unwrap());
            Assert.False(resource.IsDisposed);
        }

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task RepeatedDisposeAsync_IsIdempotent_AndReturnsOnlyOnce()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        var lease = (await pool.GetObjectAsync()).Unwrap();
        await lease.DisposeAsync();

        var secondDispose = lease.DisposeAsync();
        Assert.True(secondDispose.IsCompletedSuccessfully);
        await secondDispose;

        Assert.Throws<ObjectDisposedException>(() => lease.Unwrap());
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(1, pool.Statistics.TotalObjectsReturned);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task DisposeFollowedByDisposeAsync_ReturnsOnceAndDoesNotThrow()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        var lease = (await pool.GetObjectAsync()).Unwrap();
        lease.Dispose();

        var asyncDispose = lease.DisposeAsync();
        Assert.True(asyncDispose.IsCompletedSuccessfully);
        await asyncDispose;

        Assert.Throws<ObjectDisposedException>(() => lease.Unwrap());
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.TotalObjectsReturned);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task DisposeAsyncFollowedByDispose_ReturnsOnceAndDoesNotThrow()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        var lease = (await pool.GetObjectAsync()).Unwrap();
        await lease.DisposeAsync();
        lease.Dispose();

        Assert.Throws<ObjectDisposedException>(() => lease.Unwrap());
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.TotalObjectsReturned);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ExplicitReturnObjectAsync_FollowedByDisposeAsync_DoesNotTouchPoolAgain()
    {
        var tracker = new InstrumentedResourceTracker();
        var onReturnCalls = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnReturnAsync = _ =>
                {
                    Interlocked.Increment(ref onReturnCalls);
                    return Task.CompletedTask;
                }
            }
        };

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(() => tracker.Create(), config);
        var lease = (await pool.GetObjectAsync()).Unwrap();

        var returnResult = await pool.ReturnObjectAsync(lease);
        Assert.True(returnResult.IsSuccess);
        Assert.Throws<ObjectDisposedException>(() => lease.Unwrap());

        var disposeTask = lease.DisposeAsync();
        Assert.True(disposeTask.IsCompletedSuccessfully);
        await disposeTask;

        Assert.Equal(1, onReturnCalls);
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(1, pool.Statistics.TotalObjectsReturned);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ConcurrentDisposalAndExplicitReturns_ReturnLeaseAtMostOnce()
    {
        var tracker = new InstrumentedResourceTracker();
        var returnHookCount = 0;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 4,
            MaxActiveObjects = 4,
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnReturn = _ => Interlocked.Increment(ref returnHookCount),
                OnReturnAsync = _ =>
                {
                    Interlocked.Increment(ref returnHookCount);
                    return Task.CompletedTask;
                }
            }
        };

        await using var pool = new DynamicObjectPool<InstrumentedPooledResource>(() => tracker.Create(), config);
        var lease = (await pool.GetObjectAsync()).Unwrap();

        using var barrier = new Barrier(4);
        var explicitSuccessCount = 0;

        var t1 = Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            lease.Dispose();
        }, TaskCreationOptions.LongRunning);

        var t2 = Task.Factory.StartNew(async () =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            await lease.DisposeAsync();
        }, TaskCreationOptions.LongRunning).Unwrap();

        var t3 = Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            if (pool.ReturnObject(lease).IsSuccess)
            {
                Interlocked.Increment(ref explicitSuccessCount);
            }
        }, TaskCreationOptions.LongRunning);

        var t4 = Task.Factory.StartNew(async () =>
        {
            barrier.SignalAndWait(PoolTestSync.DefaultTimeout);
            if ((await pool.ReturnObjectAsync(lease)).IsSuccess)
            {
                Interlocked.Increment(ref explicitSuccessCount);
            }
        }, TaskCreationOptions.LongRunning).Unwrap();

        await Task.WhenAll(t1, t2, t3, t4).WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.InRange(explicitSuccessCount, 0, 1);
        Assert.Equal(1, returnHookCount);
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(1, pool.Statistics.TotalObjectsReturned);
        Assert.Throws<ObjectDisposedException>(() => lease.Unwrap());

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task DisposeAsync_SupportsAsyncValidationSuccessAndFailure_AndSyncValidationFallback()
    {
        // 1. Async validation success -> returned to pool.
        var tracker1 = new InstrumentedResourceTracker();
        var asyncValidationGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var asyncValidationInvoked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var successPool = new ObjectPool<InstrumentedPooledResource>(
            [tracker1.Create()],
            new PoolConfiguration<InstrumentedPooledResource>
            {
                ValidateOnReturn = true,
                AsyncValidationFunction = async _ =>
                {
                    asyncValidationInvoked.TrySetResult();
                    await asyncValidationGate.Task;
                    return Unit.Value;
                }
            });

        var lease1 = (await successPool.GetObjectAsync()).Unwrap();
        var disposeTask1 = lease1.DisposeAsync().AsTask();
        await asyncValidationInvoked.Task.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.Throws<ObjectDisposedException>(() => lease1.Unwrap());
        Assert.False(disposeTask1.IsCompleted);

        asyncValidationGate.SetResult();
        await disposeTask1.WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(1, successPool.AvailableObjectCount);
        Assert.Equal(0, successPool.Statistics.CurrentActiveObjects);
        await successPool.DisposeAsync();
        tracker1.AssertAllRetiredOnceAndValid();

        // 2. Async validation failure -> retired asynchronously, does not throw, capacity released.
        var tracker2 = new InstrumentedResourceTracker();
        InstrumentedPooledResource? createdInvalid = null;
        var validationFailedHookCount = 0;

        var failurePool = new DynamicObjectPool<InstrumentedPooledResource>(
            () =>
            {
                createdInvalid = tracker2.Create();
                return createdInvalid;
            },
            new PoolConfiguration<InstrumentedPooledResource>
            {
                MaxActiveObjects = 1,
                ValidateOnReturn = true,
                AsyncValidationFunction = async _ =>
                {
                    await Task.Yield();
                    return ExtendedResult<Unit, Error>.Err(Error.New("unhealthy"));
                },
                LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
                {
                    OnValidationFailed = _ => Interlocked.Increment(ref validationFailedHookCount)
                }
            });

        await using (var lease2 = (await failurePool.GetObjectAsync()).Unwrap())
        {
            Assert.NotNull(lease2.Unwrap());
        }

        Assert.Equal(1, validationFailedHookCount);
        Assert.Equal(0, failurePool.AvailableObjectCount);
        Assert.Equal(0, failurePool.Statistics.CurrentActiveObjects);
        Assert.NotNull(createdInvalid);
        Assert.Equal(1, createdInvalid!.AsyncDisposeCount);
        Assert.Equal(0, createdInvalid!.SyncDisposeCount);

        await failurePool.DisposeAsync();
        tracker2.AssertAllRetiredOnceAndValid();

        // 3. Synchronous validation fallback when only ValidationFunction is configured.
        var tracker3 = new InstrumentedResourceTracker();
        var syncValidationCalls = 0;
        var fallbackPool = new ObjectPool<InstrumentedPooledResource>(
            [tracker3.Create()],
            new PoolConfiguration<InstrumentedPooledResource>
            {
                ValidateOnReturn = true,
                ValidationFunction = _ =>
                {
                    Interlocked.Increment(ref syncValidationCalls);
                    return ExtendedResult<Unit, Error>.Err(Error.New("sync invalid"));
                }
            });

        await using (var lease3 = (await fallbackPool.GetObjectAsync()).Unwrap())
        {
            Assert.NotNull(lease3.Unwrap());
        }

        Assert.Equal(1, syncValidationCalls);
        Assert.Equal(0, fallbackPool.AvailableObjectCount);
        Assert.Equal(0, fallbackPool.Statistics.CurrentActiveObjects);
        await fallbackPool.DisposeAsync();
        tracker3.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task DisposeAsync_RetiresAsyncOnlyDisposableResourcesAsynchronously()
    {
        var disposeStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowDisposeFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resource = new AsyncOnlyResource(async () =>
        {
            disposeStarted.TrySetResult();
            await allowDisposeFinish.Task;
        });

        var pool = new ObjectPool<AsyncOnlyResource>(
            [resource],
            new PoolConfiguration<AsyncOnlyResource>
            {
                ValidateOnReturn = true,
                AsyncValidationFunction = _ => ValueTask.FromResult(
                    ExtendedResult<Unit, Error>.Err(Error.New("retire me")))
            });

        var lease = (await pool.GetObjectAsync()).Unwrap();
        var disposeTask = lease.DisposeAsync().AsTask();

        await disposeStarted.Task.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.False(disposeTask.IsCompleted);

        allowDisposeFinish.SetResult();
        await disposeTask.WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(1, resource.DisposeAsyncCount);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        await pool.DisposeAsync();
        Assert.Equal(1, resource.DisposeAsyncCount);
    }

    [Fact(Timeout = 10_000)]
    public async Task DisposeAsync_InvokesDynamicLifecycleHooks_AndUpdatesEvictionMetadata()
    {
        var tracker = new InstrumentedResourceTracker();
        var events = new ConcurrentQueue<string>();
        DateTime? observedLastReturnedAt = null;

        var config = new PoolConfiguration<InstrumentedPooledResource>
        {
            MaxPoolSize = 4,
            MaxActiveObjects = 4,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.IdleTimeout,
                IdleTimeout = TimeSpan.FromMinutes(5),
                EnableBackgroundEviction = false,
                CustomEvictionPredicate = (_, metadata) =>
                {
                    observedLastReturnedAt = metadata.LastReturnedAt;
                    return false;
                }
            },
            LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
            {
                OnReturnAsync = async _ =>
                {
                    await Task.Yield();
                    events.Enqueue("OnReturnAsync");
                },
                OnDisposeAsync = async _ =>
                {
                    await Task.Yield();
                    events.Enqueue("OnDisposeAsync");
                }
            }
        };

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(() => tracker.Create(), config);

        await using (var lease = (await pool.GetObjectAsync()).Unwrap())
        {
            using var _ = lease.Unwrap().EnterUse();
        }

        Assert.Contains("OnReturnAsync", events);
        Assert.Equal(1, pool.AvailableObjectCount);
        pool.TriggerEviction();
        Assert.NotNull(observedLastReturnedAt);

        await pool.DisposeAsync();
        Assert.Contains("OnDisposeAsync", events);
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task DisposeAsync_AfterPoolShutdown_RetiresResourceAsynchronouslyWithoutReintroducing()
    {
        var disposeStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowDisposeFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resource = new AsyncOnlyResource(async () =>
        {
            disposeStarted.TrySetResult();
            await allowDisposeFinish.Task;
        });

        var pool = new ObjectPool<AsyncOnlyResource>([resource]);
        var lease = (await pool.GetObjectAsync()).Unwrap();

        // Pool shuts down while lease is active: must NOT dispose active resource yet.
        await pool.DisposeAsync();
        Assert.Equal(0, resource.DisposeAsyncCount);

        // Disposing the outstanding lease asynchronously retires the resource without throwing.
        var leaseDisposeTask = lease.DisposeAsync().AsTask();
        await disposeStarted.Task.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.False(leaseDisposeTask.IsCompleted);

        allowDisposeFinish.SetResult();
        await leaseDisposeTask.WaitAsync(PoolTestSync.DefaultTimeout);

        Assert.Equal(1, resource.DisposeAsyncCount);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Throws<ObjectDisposedException>(() => lease.Unwrap());
    }

    [Fact(Timeout = 10_000)]
    public async Task StaleDisposeAsync_AfterSubsequentReacquisition_CannotAffectActiveLease()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        await using var pool = new ObjectPool<InstrumentedPooledResource>([resource]);

        var firstLease = (await pool.GetObjectAsync()).Unwrap();
        Assert.True((await pool.ReturnObjectAsync(firstLease)).IsSuccess);

        await using var secondLease = (await pool.GetObjectAsync()).Unwrap();
        Assert.Same(resource, secondLease.Unwrap());

        using (resource.EnterUse())
        {
            // Stale async disposal of firstLease must be a no-op and must not return or dispose secondLease's resource.
            var staleDispose = firstLease.DisposeAsync();
            Assert.True(staleDispose.IsCompletedSuccessfully);
            await staleDispose;

            Assert.False(resource.IsDisposed);
            Assert.Equal(0, pool.AvailableObjectCount);
            Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
            Assert.Same(resource, secondLease.Unwrap());
        }

        await secondLease.DisposeAsync();
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }

    [Fact(Timeout = 10_000)]
    public async Task ExceptionInsideAwaitUsingScope_StillReturnsLeaseAsynchronouslyAndPropagatesException()
    {
        var tracker = new InstrumentedResourceTracker();
        var resource = tracker.Create();
        var returnHookRan = false;

        var pool = new DynamicObjectPool<InstrumentedPooledResource>(
            () => resource,
            new PoolConfiguration<InstrumentedPooledResource>
            {
                MaxActiveObjects = 1,
                LifecycleHooks = new LifecycleHooks<InstrumentedPooledResource>
                {
                    OnReturnAsync = async _ =>
                    {
                        await Task.Yield();
                        returnHookRan = true;
                    }
                }
            });

        PoolModel<InstrumentedPooledResource>? leakedLease = null;

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var lease = (await pool.GetObjectAsync()).Unwrap();
            leakedLease = lease;
            using var _ = lease.Unwrap().EnterUse();
            throw new InvalidOperationException("Simulated consumer failure");
        });

        Assert.Equal("Simulated consumer failure", ex.Message);
        Assert.True(returnHookRan);
        Assert.NotNull(leakedLease);
        Assert.Throws<ObjectDisposedException>(() => leakedLease!.Unwrap());
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);

        await pool.DisposeAsync();
        tracker.AssertAllRetiredOnceAndValid();
    }
}
