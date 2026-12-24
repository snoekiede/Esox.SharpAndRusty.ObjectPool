using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using Esox.SharpAndRusty.ObjectPool.Pools;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Fixtures;

/// <summary>
/// Reusable pooled resource fixture that tracks identity, lifecycle counts,
/// concurrent usage violations, disposal-while-active violations, and use-after-dispose violations.
/// </summary>
public sealed class InstrumentedPooledResource : IDisposable, IAsyncDisposable
{
    private static long _nextId;

    private int _acquisitionCount;
    private int _returnCount;
    private int _syncDisposeCount;
    private int _asyncDisposeCount;
    private int _currentConcurrentUsers;
    private int _maxObservedConcurrentUsers;
    private int _disposedWhileInUseCount;
    private int _accessAfterDisposalCount;

    public long Id { get; }

    public int AcquisitionCount => Volatile.Read(ref _acquisitionCount);
    public int ReturnCount => Volatile.Read(ref _returnCount);
    public int SyncDisposeCount => Volatile.Read(ref _syncDisposeCount);
    public int AsyncDisposeCount => Volatile.Read(ref _asyncDisposeCount);
    public int TotalDisposeCount => SyncDisposeCount + AsyncDisposeCount;
    public bool IsDisposed => TotalDisposeCount > 0;
    public int CurrentConcurrentUsers => Volatile.Read(ref _currentConcurrentUsers);
    public int MaxObservedConcurrentUsers => Volatile.Read(ref _maxObservedConcurrentUsers);
    public int DisposedWhileInUseCount => Volatile.Read(ref _disposedWhileInUseCount);
    public int AccessAfterDisposalCount => Volatile.Read(ref _accessAfterDisposalCount);

    public InstrumentedPooledResource()
    {
        Id = Interlocked.Increment(ref _nextId);
    }

    public void RecordAcquire() => Interlocked.Increment(ref _acquisitionCount);
    public void RecordReturn() => Interlocked.Increment(ref _returnCount);

    /// <summary>
    /// Marks active exclusive usage of this resource and detects concurrent access or use-after-dispose.
    /// </summary>
    public UsageScope EnterUse()
    {
        if (IsDisposed)
        {
            Interlocked.Increment(ref _accessAfterDisposalCount);
        }

        var concurrent = Interlocked.Increment(ref _currentConcurrentUsers);
        UpdateMax(ref _maxObservedConcurrentUsers, concurrent);
        return new UsageScope(this);
    }

    private void ExitUse()
    {
        if (IsDisposed)
        {
            Interlocked.Increment(ref _accessAfterDisposalCount);
        }

        Interlocked.Decrement(ref _currentConcurrentUsers);
    }

    public void Dispose()
    {
        if (Volatile.Read(ref _currentConcurrentUsers) > 0)
        {
            Interlocked.Increment(ref _disposedWhileInUseCount);
        }

        Interlocked.Increment(ref _syncDisposeCount);
    }

    public async ValueTask DisposeAsync()
    {
        await Task.Yield();
        if (Volatile.Read(ref _currentConcurrentUsers) > 0)
        {
            Interlocked.Increment(ref _disposedWhileInUseCount);
        }

        Interlocked.Increment(ref _asyncDisposeCount);
    }

    public void AssertOwnershipInvariants(bool expectDisposed)
    {
        Assert.True(MaxObservedConcurrentUsers <= 1, $"Resource #{Id} had {MaxObservedConcurrentUsers} concurrent users.");
        Assert.Equal(0, DisposedWhileInUseCount);
        Assert.Equal(0, AccessAfterDisposalCount);
        Assert.Equal(0, CurrentConcurrentUsers);
        if (expectDisposed)
        {
            Assert.Equal(1, TotalDisposeCount);
        }
    }

    private static void UpdateMax(ref int target, int value)
    {
        int snapshot;
        do
        {
            snapshot = Volatile.Read(ref target);
            if (value <= snapshot) return;
        } while (Interlocked.CompareExchange(ref target, value, snapshot) != snapshot);
    }

    public readonly struct UsageScope(InstrumentedPooledResource resource) : IDisposable
    {
        public void Dispose() => resource.ExitUse();
    }
}

/// <summary>
/// Tracks every <see cref="InstrumentedPooledResource"/> created by a factory for post-test invariant checks.
/// </summary>
public sealed class InstrumentedResourceTracker
{
    private readonly ConcurrentBag<InstrumentedPooledResource> _created = [];
    private int _creationCount;

    public int CreationCount => Volatile.Read(ref _creationCount);
    public IReadOnlyCollection<InstrumentedPooledResource> Created => _created;

    public InstrumentedPooledResource Create()
    {
        Interlocked.Increment(ref _creationCount);
        var resource = new InstrumentedPooledResource();
        _created.Add(resource);
        return resource;
    }

    public void Track(InstrumentedPooledResource resource)
    {
        Interlocked.Increment(ref _creationCount);
        _created.Add(resource);
    }

    public void AssertAllRetiredOnceAndValid()
    {
        Assert.NotEmpty(_created);
        foreach (var r in _created)
        {
            r.AssertOwnershipInvariants(expectDisposed: true);
        }
    }
}

/// <summary>
/// Deterministic synchronization and waiter-inspection helpers for concurrency tests.
/// </summary>
public static class PoolTestSync
{
    public static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(10);

    public static int GetPendingWaiterCount<T>(ObjectPool<T> pool) where T : notnull
    {
        var field = typeof(ObjectPool<T>).GetField("_availabilityWaiters", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var queue = field.GetValue(pool)!;
        var prop = queue.GetType().GetProperty("WaiterCount", BindingFlags.Instance | BindingFlags.Public)!;
        return (int)prop.GetValue(queue)!;
    }

    public static async Task WaitUntilWaiterCountAsync<T>(ObjectPool<T> pool, int expectedCount, TimeSpan? timeout = null) where T : notnull
    {
        var effectiveTimeout = timeout ?? DefaultTimeout;
        var sw = Stopwatch.StartNew();
        var spins = 0;
        while (GetPendingWaiterCount(pool) < expectedCount)
        {
            if (sw.Elapsed > effectiveTimeout)
            {
                throw new TimeoutException($"Expected at least {expectedCount} pending waiters, observed {GetPendingWaiterCount(pool)}.");
            }
            if (spins++ < 8)
            {
                await Task.Yield();
            }
            else
            {
                await Task.Delay(1);
            }
        }
    }
}
