using System.Collections.Concurrent;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

/// <summary>
/// Regression tests for pool-wide exclusive reference-instance ownership guarantees.
/// </summary>
public class ReferenceOwnershipTests
{
    private sealed class DisposableItem : IDisposable, IAsyncDisposable
    {
        private int _disposeCount;
        public int DisposeCount => Volatile.Read(ref _disposeCount);

        public void Dispose() => Interlocked.Increment(ref _disposeCount);

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            return ValueTask.CompletedTask;
        }
    }

    private sealed record ValueEqualRecord(int Id) : IDisposable
    {
        private int _disposeCount;
        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public void Dispose() => Interlocked.Increment(ref _disposeCount);
    }

    [Fact]
    public void DuplicateReferencesInInitialCollection_ThrowsArgumentException_AcrossAllPoolTypes()
    {
        var shared = new DisposableItem();

        Assert.Throws<ArgumentException>(() => new ObjectPool<DisposableItem>([shared, shared]));
        Assert.Throws<ArgumentException>(() => new DynamicObjectPool<DisposableItem>(() => new DisposableItem(), [shared, shared]));
        Assert.Throws<ArgumentException>(() => new QueryableObjectPool<DisposableItem>([shared, shared]));
    }

    [Fact]
    public void DistinctRecordInstancesWithEqualValues_AreAcceptedAndTrackedIndependently()
    {
        var r1 = new ValueEqualRecord(1);
        var r2 = new ValueEqualRecord(1);
        Assert.Equal(r1, r2);
        Assert.NotSame(r1, r2);

        using var pool = new ObjectPool<ValueEqualRecord>([r1, r2], new PoolConfiguration<ValueEqualRecord> { MaxActiveObjects = 2 });

        using var l1 = pool.GetObject().Unwrap();
        using var l2 = pool.GetObject().Unwrap();

        Assert.NotSame(l1.Unwrap(), l2.Unwrap());
        Assert.Equal(2, pool.Statistics.CurrentActiveObjects);
    }

    [Fact]
    public async Task FactoryReturningSameReferenceRepeatedly_RejectedWithoutDisposingActiveResource()
    {
        var singleton = new DisposableItem();
        var pool = new DynamicObjectPool<DisposableItem>(() => singleton, new PoolConfiguration<DisposableItem>
        {
            MaxPoolSize = 5,
            MaxActiveObjects = 5
        });

        var first = pool.GetObject();
        Assert.True(first.IsSuccess);
        var lease = first.Unwrap();
        Assert.Same(singleton, lease.Unwrap());

        // Subsequent acquisitions returning the same reference must fail with DuplicateResource
        // and MUST NOT dispose the actively leased singleton.
        for (var i = 0; i < 5; i++)
        {
            var dup = pool.GetObject();
            Assert.True(dup.IsFailure);
            Assert.True(dup.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.DuplicateResource, err.GetPoolErrorKind());
        }

        // Async acquisition also fails fast with DuplicateResource without waiting for timeout.
        var asyncDup = await pool.GetObjectAsync(TimeSpan.FromSeconds(5));
        Assert.True(asyncDup.IsFailure);
        Assert.True(asyncDup.TryGetError(out var asyncErr));
        Assert.Equal(PoolErrorKind.DuplicateResource, asyncErr.GetPoolErrorKind());

        Assert.Equal(0, singleton.DisposeCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(0, pool.AvailableObjectCount);

        lease.Dispose();
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, singleton.DisposeCount);

        await pool.DisposeAsync();
        Assert.Equal(1, singleton.DisposeCount);
    }

    [Fact]
    public async Task ConcurrentFactoriesReturningSameReference_ExactlyOneWinsOwnership()
    {
        const int threadCount = 16;
        var singleton = new DisposableItem();
        var pool = new DynamicObjectPool<DisposableItem>(() => singleton, new PoolConfiguration<DisposableItem>
        {
            MaxPoolSize = 20,
            MaxActiveObjects = 20
        });

        using var barrier = new Barrier(threadCount);
        var leases = new ConcurrentBag<PoolModel<DisposableItem>>();
        var duplicateErrors = 0;

        var tasks = Enumerable.Range(0, threadCount).Select(_ => Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait();
            var res = pool.GetObject();
            if (res.IsSuccess)
            {
                leases.Add(res.Unwrap());
            }
            else if (res.TryGetError(out var err) && err.GetPoolErrorKind() == PoolErrorKind.DuplicateResource)
            {
                Interlocked.Increment(ref duplicateErrors);
            }
        }, TaskCreationOptions.LongRunning)).ToArray();

        await Task.WhenAll(tasks);

        Assert.Single(leases);
        Assert.Equal(threadCount - 1, duplicateErrors);
        Assert.Equal(0, singleton.DisposeCount);
        Assert.Equal(1, pool.Statistics.CurrentActiveObjects);

        foreach (var l in leases) l.Dispose();
        await pool.DisposeAsync();
        Assert.Equal(1, singleton.DisposeCount);
    }

    [Fact]
    public async Task WarmUpProducingDuplicateReferences_AddsOnceAndDoesNotDispose()
    {
        var singleton = new DisposableItem();
        var pool = new DynamicObjectPool<DisposableItem>(() => singleton, new PoolConfiguration<DisposableItem>
        {
            MaxPoolSize = 10,
            MaxActiveObjects = 10
        });

        await pool.WarmUpAsync(6);

        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, singleton.DisposeCount);
        Assert.Equal(1, pool.GetWarmupStatus().ObjectsCreated);
        Assert.Equal(5, pool.GetWarmupStatus().Errors.Count);

        await pool.DisposeAsync();
        Assert.Equal(1, singleton.DisposeCount);
    }

    [Fact]
    public async Task DuplicateReferenceDuringAsyncValidation_RejectedWithoutDisposingValidatingResource()
    {
        var enteredValidation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowValidationFinish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var shared = new DisposableItem();
        var config = new PoolConfiguration<DisposableItem>
        {
            MaxPoolSize = 5,
            MaxActiveObjects = 5,
            ValidateOnReturn = true,
            AsyncValidationFunction = async _ =>
            {
                enteredValidation.TrySetResult();
                await allowValidationFinish.Task;
                return Unit.Value;
            }
        };

        var pool = new DynamicObjectPool<DisposableItem>(() => shared, [shared], config);

        var lease = pool.GetObject().Unwrap();
        var returnTask = pool.ReturnObjectAsync(lease).AsTask();

        // Wait until shared is mid-flight inside AsyncValidationFunction.
        await enteredValidation.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Factory returns shared while it is being validated -> must be rejected without disposing!
        var dupResult = pool.GetObject();
        Assert.True(dupResult.IsFailure);
        Assert.True(dupResult.TryGetError(out var err));
        Assert.Equal(PoolErrorKind.DuplicateResource, err.GetPoolErrorKind());
        Assert.Equal(0, shared.DisposeCount);

        // Allow validation to complete; shared returns cleanly to AvailableObjects.
        allowValidationFinish.TrySetResult();
        var returnRes = await returnTask;
        Assert.True(returnRes.IsSuccess);
        Assert.Equal(1, pool.AvailableObjectCount);
        Assert.Equal(0, shared.DisposeCount);

        await pool.DisposeAsync();
        Assert.Equal(1, shared.DisposeCount);
    }

    [Fact]
    public void DuplicateValueTypeResources_RemainSupported()
    {
        using var pool = new ObjectPool<int>([7, 7, 7], new PoolConfiguration<int> { MaxPoolSize = 3, MaxActiveObjects = 3 });

        var l1 = pool.GetObject().Unwrap();
        var l2 = pool.GetObject().Unwrap();
        var l3 = pool.GetObject().Unwrap();

        Assert.Equal(3, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(0, pool.AvailableObjectCount);

        l1.Dispose();
        l2.Dispose();
        l3.Dispose();

        Assert.Equal(0, pool.Statistics.CurrentActiveObjects);
        Assert.Equal(3, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task CapacityAccountingAfterDuplicateRejection_RollsBackCleanly()
    {
        var firstItem = new DisposableItem();
        var secondItem = new DisposableItem();
        var calls = 0;

        var pool = new DynamicObjectPool<DisposableItem>(() =>
        {
            var n = Interlocked.Increment(ref calls);
            // Call 1 returns firstItem; calls 2..6 return duplicate firstItem; call 7 returns fresh secondItem.
            return n <= 6 ? firstItem : secondItem;
        }, new PoolConfiguration<DisposableItem>
        {
            MaxPoolSize = 2,
            MaxActiveObjects = 2
        });

        var l1 = pool.GetObject().Unwrap();
        Assert.Same(firstItem, l1.Unwrap());

        for (var i = 0; i < 5; i++)
        {
            var dup = pool.GetObject();
            Assert.True(dup.IsFailure);
            Assert.True(dup.TryGetError(out var err));
            Assert.Equal(PoolErrorKind.DuplicateResource, err.GetPoolErrorKind());
        }

        // Active capacity must still allow the 2nd distinct instance.
        var l2 = pool.GetObject().Unwrap();
        Assert.Same(secondItem, l2.Unwrap());
        Assert.Equal(2, pool.Statistics.CurrentActiveObjects);

        // 3rd acquisition must fail with CapacityReached.
        var l3 = pool.GetObject();
        Assert.True(l3.IsFailure);
        Assert.True(l3.TryGetError(out var capErr));
        Assert.Equal(PoolErrorKind.CapacityReached, capErr.GetPoolErrorKind());

        l1.Dispose();
        l2.Dispose();
        await pool.DisposeAsync();

        Assert.Equal(1, firstItem.DisposeCount);
        Assert.Equal(1, secondItem.DisposeCount);
    }
}
