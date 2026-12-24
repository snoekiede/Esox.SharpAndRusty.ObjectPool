using Esox.SharpAndRusty.ObjectPool.Interfaces;

namespace Esox.SharpAndRusty.ObjectPool.Models;
/// <summary>
/// Represents a wrapper for an object managed by an object pool. The PoolModel encapsulates the pooled object and provides a mechanism to return it to the pool when no longer needed. It implements IDisposable to ensure proper resource management and thread-safe return to the pool.
/// </summary>
/// <typeparam name="T">The type of the object being pooled</typeparam>
public sealed class PoolModel<T> : IDisposable
{
    private readonly T _value;

    private readonly IObjectPool<T> _pool;

    private readonly long _leaseId;

    private int _returnGuard;

    private int _disposeGuard;

    private int _disposed;

    /// <summary>
    /// Constructor for the pool model
    /// </summary>
    /// <param name="value">The value to be wrapped</param>
    /// <param name="pool">The object pool to which this PoolModel belongs</param>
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
    /// Succeeds at most once across explicit sync return, async return, and <see cref="Dispose"/>.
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
    /// Unwraps the value
    /// </summary>
    /// <returns>The value</returns>
    /// <exception cref="ObjectDisposedException">Thrown when trying to access a disposed object</exception>
    public T Unwrap()
    {
        ObjectDisposedException.ThrowIf(_disposed == 1, this);
        return this._value;
    }

    /// <summary>
    /// Returns the poolmodel to the pool. Thread-safe: participates in the same atomic return guard
    /// as explicit <see cref="IObjectPool{T}.ReturnObject"/> and <see cref="IObjectPool{T}.ReturnObjectAsync"/> calls.
    /// </summary>
    public void Dispose()
    {
        DisposeInternal();
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Finalizer safety net for abandoned leases whose holders never called <see cref="Dispose"/>,
    /// <see cref="IObjectPool{T}.ReturnObject"/>, or <see cref="IObjectPool{T}.ReturnObjectAsync"/>.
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
            return;
        }

        // If already claimed by an explicit ReturnObject / ReturnObjectAsync call, do not touch the pool.
        if (Volatile.Read(ref _returnGuard) != 0)
        {
            Volatile.Write(ref _disposed, 1);
            return;
        }

        _ = this._pool.ReturnObject(this);
        Interlocked.Exchange(ref _returnGuard, 1);
        Volatile.Write(ref _disposed, 1);
    }

}

