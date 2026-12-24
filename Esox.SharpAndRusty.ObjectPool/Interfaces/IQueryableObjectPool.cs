using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Interfaces;

/// <summary>
/// Queryable object pool
/// </summary>
/// <typeparam name="T">The object to be stored in the pool</typeparam>
public interface IQueryableObjectPool<T> : IObjectPool<T>
{
    /// <summary>
    /// Retrieves an object from the pool that satisfies <paramref name="query"/>.
    /// Returns a failure <see cref="ExtendedResult{T, TError}"/> tagged with <see cref="PoolErrorKind"/>
    /// if no matching object is available, capacity is reached, or the pool is disposed.
    /// </summary>
    /// <param name="query">The predicate used to select a matching object.</param>
    /// <returns>An <see cref="ExtendedResult{T, TError}"/> containing the leased <see cref="PoolModel{T}"/> or an <see cref="Error"/>.</returns>
    public ExtendedResult<PoolModel<T>, Error> GetObject(Func<T, bool> query);

    /// <summary>
    /// Attempts to retrieve an object from the pool that satisfies <paramref name="query"/>.
    /// </summary>
    /// <param name="query">The predicate used to select a matching object.</param>
    /// <param name="poolModel">The leased <see cref="PoolModel{T}"/> if successful; otherwise <c>null</c>.</param>
    /// <returns>An <see cref="ExtendedResult{T, TError}"/> indicating success or a failure tagged with <see cref="PoolErrorKind"/>.</returns>
    public ExtendedResult<Unit,Error> TryGetObject(Func<T, bool> query, out PoolModel<T>? poolModel);
}


