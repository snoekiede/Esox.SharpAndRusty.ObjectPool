using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Models;

/// <summary>
/// Represents an exclusive lease for an object managed by an <see cref="IObjectPool{T}"/>.
/// <para>
/// Implements both <see cref="IDisposable"/> and <see cref="IAsyncDisposable"/> so consumers can return
/// pooled resources using either <c>using</c> or <c>await using</c>, as well as explicitly via
/// <see cref="IObjectPool{T}.ReturnObject"/> or <see cref="IObjectPool{T}.ReturnObjectAsync"/>.
/// All return paths share the same atomic lease ownership guard, guaranteeing that a lease is returned
/// or retired at most once.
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
    private readonly T _value;

    private readonly IObjectPool<T> _pool;

    private readonly long _leaseId;

    private int _returnGuard;

    private int _disposeGuard;

    private int _disposed;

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

        if (Interlocked.CompareExchange(ref _returnGuard, 1, 0) != 0)
        {
            value = default!;
            leaseId = 0;
            return false;
        }

        value = _value;
        leaseId = _leaseId;
        Volatile.Write(ref _disposed, 1);
        GC.SuppressFinalize(this);
        return true;
    }

    /// <summary>
    /// Unwraps the underlying pooled resource.
    /// </summary>
    /// <returns>The pooled resource owned by this lease.</returns>
    /// <exception cref="ObjectDisposedException">
    /// Thrown after ownership has been relinquished via <see cref="Dispose"/>,
    /// <see cref="DisposeAsync"/>, <see cref="IObjectPool{T}.ReturnObject"/>,
    /// or <see cref="IObjectPool{T}.ReturnObjectAsync"/>.
    /// </exception>
    public T Unwrap()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        return this._value;
    }

    /// <summary>
    /// Synchronously returns this lease to the owning pool via <see cref="IObjectPool{T}.ReturnObject"/>.
    /// <para>
    /// Thread-safe and idempotent: participates in the same atomic lease ownership guard as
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
        DisposeInternal();
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Asynchronously returns this lease to the owning pool via <see cref="IObjectPool{T}.ReturnObjectAsync"/>.
    /// <para>
    /// Supports asynchronous validation (with synchronous validation fallback), asynchronous lifecycle hooks,
    /// eviction metadata updates, asynchronous resource retirement (including <see cref="IAsyncDisposable"/>-only
    /// resources), and deferred retirement during pool shutdown without blocking or sync-over-async.
    /// </para>
    /// <para>
    /// Thread-safe and idempotent: participates in the same atomic lease ownership guard as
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
        if (Interlocked.CompareExchange(ref _disposeGuard, 1, 0) != 0)
        {
            Volatile.Write(ref _disposed, 1);
            return ValueTask.CompletedTask;
        }

        Volatile.Write(ref _disposed, 1);
        GC.SuppressFinalize(this);

        // If already claimed by an explicit ReturnObject / ReturnObjectAsync call, do not touch the pool.
        if (Volatile.Read(ref _returnGuard) != 0)
        {
            return ValueTask.CompletedTask;
        }

        var returnTask = this._pool.ReturnObjectAsync(this);
        if (returnTask.IsCompletedSuccessfully)
        {
            _ = returnTask.GetAwaiter().GetResult();
            Interlocked.Exchange(ref _returnGuard, 1);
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
            Interlocked.Exchange(ref _returnGuard, 1);
        }
    }

    /// <summary>
    /// Finalizer safety net for abandoned leases whose holders never called <see cref="Dispose"/>,
    /// <see cref="DisposeAsync"/>, <see cref="IObjectPool{T}.ReturnObject"/>, or
    /// <see cref="IObjectPool{T}.ReturnObjectAsync"/>.
    /// Safely returns or retires the leased object without throwing on the finalizer thread.
    /// </summary>
    ~PoolModel()
    {
        try
        {
            DisposeInternal();
        }
        catch
        {
            // Never allow exceptions to escape the finalizer thread.
        }
    }

    private void DisposeInternal()
    {
        if (Interlocked.CompareExchange(ref _disposeGuard, 1, 0) != 0)
        {
            Volatile.Write(ref _disposed, 1);
            return;
        }

        Volatile.Write(ref _disposed, 1);

        // If already claimed by an explicit ReturnObject / ReturnObjectAsync call, do not touch the pool.
        if (Volatile.Read(ref _returnGuard) != 0)
        {
            return;
        }

        _ = this._pool.ReturnObject(this);
        Interlocked.Exchange(ref _returnGuard, 1);
    }
}

