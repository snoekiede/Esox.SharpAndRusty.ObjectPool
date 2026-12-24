using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests;

public class AsyncPoolTests
{
    [Fact]
    public async Task TestAsyncRetrieval()
    {
        // Arrange
        var initialObjects = new List<int> { 1, 2, 3 };
        var pool = new ObjectPool<int>(initialObjects);

        // Act
        var model = await pool.GetObjectAsync();

        // Assert
        Assert.NotNull(model);

        // Cleanup
        model.Unwrap().Dispose();
    }

    [Fact]
    public async Task TestAsyncWithTimeout()
    {
        // Arrange
        var initialObjects = new List<int> { 1 };
        var pool = new ObjectPool<int>(initialObjects);

        // Get the only object so the pool is empty
        using var obj = pool.GetObject().Unwrap();

        // Act
        var result = await pool.GetObjectAsync(TimeSpan.FromMilliseconds(50));

        // Assert - timeout surfaces as a failure result, not an exception
        Assert.True(result.IsFailure);
    }

    [Fact]
    public async Task TestAsyncCancellation()
    {
        // Arrange
        var initialObjects = new List<int> { 1 };
        var pool = new ObjectPool<int>(initialObjects);

        // Get the only object so the pool is empty
        using var obj = pool.GetObject().Unwrap();

        // Act & Assert
        var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        await Assert.ThrowsAsync<OperationCanceledException>(async () =>
            await pool.GetObjectAsync(cancellationToken: cts.Token));
    }

    [Fact]
    public async Task SyncChurn_DoesNotAccumulatePermitsOrSpinGetObjectAsync()
    {
        // Arrange: perform many synchronous acquire/return cycles before exhausting the pool.
        using var pool = new ObjectPool<int>([1]);
        for (var i = 0; i < 10_000; i++)
        {
            using var item = pool.GetObject().Unwrap();
        }

        // Exhaust the pool
        using var held = pool.GetObject().Unwrap();
        var emptyBefore = pool.Statistics.PoolEmptyCount;

        // Act: wait briefly on the exhausted pool
        var result = await pool.GetObjectAsync(TimeSpan.FromMilliseconds(50));

        // Assert: failed with timeout, and did NOT spin through 10,000 stale permits
        // (only initial check + post-enqueue double-check = 2 empty attempts)
        Assert.True(result.IsFailure);
        Assert.Equal(2, pool.Statistics.PoolEmptyCount - emptyBefore);
    }

    [Fact]
    public async Task QueryablePool_SyncChurnAndNonMatchingReturn_DoesNotSpinGetObjectAsync()
    {
        // Arrange
        using var pool = new QueryableObjectPool<int>([1, 2]);
        for (var i = 0; i < 10_000; i++)
        {
            using var item = pool.GetObject().Unwrap();
        }

        // Hold both objects
        var held1 = pool.GetObject(x => x == 1).Unwrap();
        using var held2 = pool.GetObject(x => x == 2).Unwrap();

        var predicateInvocations = 0;
        var waitTask = pool.GetObjectAsync(x =>
        {
            Interlocked.Increment(ref predicateInvocations);
            return x == 2;
        }, TimeSpan.FromMilliseconds(100));

        // Return non-matching item (1) while waiter wants (2)
        await Task.Delay(20);
        held1.Dispose();

        var result = await waitTask;

        // Assert: waiter timed out without spinning in a tight loop on the non-matching item
        Assert.True(result.IsFailure);
        Assert.True(predicateInvocations < 20, $"Expected bounded predicate checks, but observed {predicateInvocations} (spin loop).");
    }

    [Fact]
    public async Task GetObjectAsync_WakesImmediately_WhenActiveSlotFreedByValidationFailure()
    {
        // Arrange: 2 objects available, MaxActiveObjects = 1; first returned object fails validation.
        var config = new PoolConfiguration<int>
        {
            MaxPoolSize = 2,
            MaxActiveObjects = 1,
            ValidateOnReturn = true,
            ValidationFunction = x => x > 1 ? Unit.Value : Error.New("Invalid")
        };
        using var pool = new ObjectPool<int>([2, 1], config);

        using var first = pool.GetObject().Unwrap(); // pops 1 (top of stack)
        var waitTask = pool.GetObjectAsync(TimeSpan.FromSeconds(30));
        Assert.False(waitTask.IsCompleted);
        Assert.Equal(1, PoolTestSync.GetPendingWaiterCount(pool));

        var returnResult = pool.ReturnObject(first);
        Assert.True(returnResult.TryGetError(out var error));
        Assert.Equal(PoolErrorKind.ValidationFailed, error.GetPoolErrorKind());
        Assert.Equal(0, PoolTestSync.GetPendingWaiterCount(pool));

        var secondResult = await waitTask.WaitAsync(PoolTestSync.DefaultTimeout);
        Assert.True(secondResult.IsSuccess);
        using var second = secondResult.Unwrap();
        Assert.Equal(2, second.Unwrap());
    }

    [Fact]
    public async Task GetObjectAsync_WakesImmediately_WhenPoolIsDisposed()
    {
        // Arrange
        var pool = new ObjectPool<int>([1]);
        using var held = pool.GetObject().Unwrap();

        var waitTask = pool.GetObjectAsync(TimeSpan.FromSeconds(10));
        await Task.Delay(20);

        // Act: dispose the pool while waiter is sleeping
        pool.Dispose();

        // Assert: waiter completes promptly with a failure result instead of waiting 10 seconds
        var completed = await Task.WhenAny(waitTask, Task.Delay(TimeSpan.FromSeconds(2)));
        Assert.Same(waitTask, completed);
        Assert.True((await waitTask).IsFailure);
    }
}