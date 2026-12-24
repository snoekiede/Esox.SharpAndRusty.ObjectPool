using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Models;

/// <summary>
/// Represents an exclusive lease for an object managed by an <see cref="IObjectPool{T}"/>.
/// <para>
/// Implements both <see cref="IDisposable"/> and <see cref="IAsyncDisposable"/> so consumers can return
/// pooled resources deterministically using <c>using</c> or <c>await using</c>, as well as explicitly via
/// <see cref="IObjectPool{T}.ReturnObject"/> or <see cref="IObjectPool{T}.ReturnObjectAsync"/>.
/// All return paths share the same atomic lease ownership state, guaranteeing that a lease is returned
/// or retired at most once.
/// </para>
/// <para>
/// <b>Ownership contract &amp; abandoned leases:</b> Consumers are responsible for deterministically
/// returning every acquired <see cref="PoolModel{T}"/> (preferably via <c>using</c> or <c>await using</c>)
/// and must not retain or use the unwrapped resource beyond the lifetime of the lease.
/// <see cref="PoolModel{T}"/> intentionally does <b>not</b> define a finalizer: garbage collection of an
/// abandoned lease wrapper never returns the underlying resource to the pool, never disposes a resource
/// that consumer code may still reference, and never runs user callbacks on the finalizer thread.
/// As a consequence, an abandoned lease retains its active capacity slot until explicitly returned,
/// which can be monitored via <see cref="PoolStatistics.CurrentActiveObjects"/>,
/// <see cref="IPoolHealth.GetHealthStatus"/>, or <c>objectpool.objects.active</c> telemetry.
/// </para>
/// <para>
/// <b>Choosing a return mechanism:</b>
/// <list type="bullet">
/// <item><description>Use <c>await using</c> (<see cref="DisposeAsync"/>) in asynchronous code, especially when the pool configures asynchronous validation, asynchronous lifecycle hooks, or pools <see cref="IAsyncDisposable"/> resources.</description></item>
/// <item><description>Use <c>using</c> (<see cref="Dispose"/>) in synchronous code when asynchronous validation and async-only disposal are not required.</description></item>
/// <item><description>Use <see cref="IObjectPool{T}.ReturnObject"/> or <see cref="IObjectPool{T}.ReturnObjectAsync"/> explicitly when you need to inspect the <see cref="ExtendedResult{T, TError}"/> (for example, to observe <see cref="PoolErrorKind.ValidationFailed"/> or <see cref="PoolErrorKind.CapacityReached"/>).</description></item>
/// </list>
/// </para>
/// </summary>
/// <typeparam name="T">The type of the object being pooled.</typeparam>
public sealed class PoolModel<T> : IDisposable, IAsyncDisposable
{
    private const int StateActive = 0;
    private const int StateReturnClaimed = 1;
    private const int StateDisposeStarted = 2;

    private readonly T _value;

    private readonly IObjectPool<T> _pool;

    private readonly long _leaseId;

    /// <summary>
    /// Atomic bitmask coordinating ownership transitions across <see cref="Dispose"/>,
    /// <see cref="DisposeAsync"/>, <see cref="IObjectPool{T}.ReturnObject"/>, and
    /// <see cref="IObjectPool{T}.ReturnObjectAsync"/>.
    /// </summary>
    private int _state;

    /// <summary>
    /// Initializes a new instance of <see cref="PoolModel{T}"/>.
    /// </summary>
    /// <param name="value">The value to be wrapped.</param>
    /// <param name="pool">The object pool to which this lease belongs.</param>
    public PoolModel(T value, IObjectPool<T> pool) : this(value, pool, 0)
    {
    }

    /// <summary>
    /// Internal constructor assigning a unique lease identity for pool-issued acquisitions.
    /// </summary>
    internal PoolModel(T value, IObjectPool<T> pool, long leaseId)
    {
        ArgumentNullException.ThrowIfNull(value);
        ArgumentNullException.ThrowIfNull(pool);

        this._value = value;
        this._pool = pool;
        this._leaseId = leaseId;
    }

    /// <summary>
    /// Atomically claims this lease for return to <paramref name="pool"/>.
    /// Succeeds at most once across explicit sync return, explicit async return,
    /// <see cref="Dispose"/>, and <see cref="DisposeAsync"/>.
    /// </summary>
    internal bool TryClaimForReturn(IObjectPool<T> pool, out T value, out long leaseId)
    {
        if (!ReferenceEquals(_pool, pool))
        {
            value = default!;
            leaseId = 0;
            return false;
        }

        if ((Interlocked.Or(ref _state, StateReturnClaimed) & StateReturnClaimed) != 0)
        {
            value = default!;
            leaseId = 0;
            return false;
        }

        value = _value;
        leaseId = _leaseId;
        return true;
    }

    /// <summary>
    /// Unwraps the underlying pooled resource.
    /// Do not retain or use the returned reference after this lease has been disposed or returned.
    /// </summary>
    /// <returns>The pooled resource owned by this lease.</returns>
    /// <exception cref="ObjectDisposedException">
    /// Thrown after ownership has been relinquished via <see cref="Dispose"/>,
    /// <see cref="DisposeAsync"/>, <see cref="IObjectPool{T}.ReturnObject"/>,
    /// or <see cref="IObjectPool{T}.ReturnObjectAsync"/>.
    /// </exception>
    public T Unwrap()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _state) != StateActive, this);
        return this._value;
    }

    /// <summary>
    /// Synchronously returns this lease to the owning pool via <see cref="IObjectPool{T}.ReturnObject"/>.
    /// <para>
    /// Thread-safe and idempotent: participates in the same atomic lease ownership state as
    /// <see cref="DisposeAsync"/>, <see cref="IObjectPool{T}.ReturnObject"/>, and
    /// <see cref="IObjectPool{T}.ReturnObjectAsync"/>.
    /// </para>
    /// <para>
    /// <b>Error handling:</b> Unsuccessful return results from the pool (such as
    /// <see cref="PoolErrorKind.ValidationFailed"/>, <see cref="PoolErrorKind.CapacityReached"/> when the pool
    /// is at maximum size, or <see cref="PoolErrorKind.Disposed"/> during shutdown) do not throw from
    /// <see cref="Dispose"/>; the pool retires the resource and releases active capacity as appropriate.
    /// Call <see cref="IObjectPool{T}.ReturnObject"/> directly if you need to inspect the returned
    /// <see cref="ExtendedResult{T, TError}"/>.
    /// </para>
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Or(ref _state, StateDisposeStarted) != StateActive)
        {
            return;
        }

        _ = this._pool.ReturnObject(this);
        Interlocked.Or(ref _state, StateReturnClaimed);
    }

    /// <summary>
    /// Asynchronously returns this lease to the owning pool via <see cref="IObjectPool{T}.ReturnObjectAsync"/>.
    /// <para>
    /// Supports asynchronous validation (with synchronous validation fallback), asynchronous lifecycle hooks,
    /// eviction metadata updates, asynchronous resource retirement (including <see cref="IAsyncDisposable"/>-only
    /// resources), and deferred retirement during pool shutdown without blocking or sync-over-async.
    /// </para>
    /// <para>
    /// Thread-safe and idempotent: participates in the same atomic lease ownership state as
    /// <see cref="Dispose"/>, <see cref="IObjectPool{T}.ReturnObject"/>, and
    /// <see cref="IObjectPool{T}.ReturnObjectAsync"/>. Completes synchronously with zero heap allocation
    /// when the lease has already been returned or when <see cref="IObjectPool{T}.ReturnObjectAsync"/>
    /// completes synchronously.
    /// </para>
    /// <para>
    /// <b>Error handling:</b> Unsuccessful return results from the pool (such as
    /// <see cref="PoolErrorKind.ValidationFailed"/>, <see cref="PoolErrorKind.CapacityReached"/> when the pool
    /// is at maximum size, or <see cref="PoolErrorKind.Disposed"/> during shutdown) do not throw from
    /// <see cref="DisposeAsync"/>; the pool retires the resource asynchronously and releases active capacity
    /// as appropriate. Call <see cref="IObjectPool{T}.ReturnObjectAsync"/> directly if you need to inspect the
    /// returned <see cref="ExtendedResult{T, TError}"/>.
    /// </para>
    /// </summary>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous return operation.</returns>
    public ValueTask DisposeAsync()
    {
        if (Interlocked.Or(ref _state, StateDisposeStarted) != StateActive)
        {
            return ValueTask.CompletedTask;
        }

        var returnTask = this._pool.ReturnObjectAsync(this);
        if (returnTask.IsCompletedSuccessfully)
        {
            _ = returnTask.GetAwaiter().GetResult();
            Interlocked.Or(ref _state, StateReturnClaimed);
            return ValueTask.CompletedTask;
        }

        return AwaitReturnAsync(returnTask);
    }

    private async ValueTask AwaitReturnAsync(ValueTask<ExtendedResult<Unit, Error>> returnTask)
    {
        try
        {
            _ = await returnTask.ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Or(ref _state, StateReturnClaimed);
        }
    }
}
