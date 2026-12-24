using System.Collections.Concurrent;
using Esox.SharpAndRusty.ObjectPool.Constants;
using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.Types;
using Microsoft.Extensions.Logging;

namespace Esox.SharpAndRusty.ObjectPool.Pools;

/// <summary>
/// A thread-safe, queryable object pool that allows retrieval of objects based on custom queries.
/// Inherits core lease management, capacity enforcement, validation, retirement, metrics, health checks,
/// async waiting, and disposal from <see cref="ObjectPool{T}"/>.
/// </summary>
/// <typeparam name="T">The type of the objects being pooled</typeparam>
public class QueryableObjectPool<T> : ObjectPool<T>, IQueryableObjectPool<T> where T : notnull
{
    /// <summary>
    /// Tracks the number of in-flight predicate scans that currently hold temporarily popped objects.
    /// Used to wake scan-contended waiters when temporarily removed items are restored without
    /// causing spin loops for unsatisfiable predicates.
    /// </summary>
    private int _activeTempPopScans;

    /// <summary>
    /// The constructor for the queryable object pool
    /// </summary>
    /// <param name="initialObjects">the list of initial objects</param>
    public QueryableObjectPool(List<T> initialObjects) : this(initialObjects, new PoolConfiguration<T>())
    {
    }

    /// <summary>
    /// Constructor for the queryable object pool with configuration and logging
    /// </summary>
    /// <param name="initialObjects">The list of initialized objects</param>
    /// <param name="configuration">Pool configuration options</param>
    /// <param name="logger">Logger instance</param>
    public QueryableObjectPool(
        List<T> initialObjects,
        PoolConfiguration<T>? configuration,
        ILogger<QueryableObjectPool<T>>? logger = null)
        : base(initialObjects, configuration, (ILogger?)logger)
    {
    }

    /// <summary>
    /// Wakes all waiting callers on return so any waiter whose predicate matches the returned object can claim it.
    /// </summary>
    protected override void SignalOnReturn()
    {
        SignalAllAvailability();
    }

    /// <inheritdoc />
    protected override bool HasActiveScanContention() => Volatile.Read(ref _activeTempPopScans) > 0;

    /// <summary>
    /// Try to get an object from the pool without throwing an exception
    /// </summary>
    /// <param name="poolModel">The pool model if successful</param>
    /// <returns>Success if an object was retrieved, otherwise an error</returns>
    public ExtendedResult<Unit, Error> TryGetObject(out PoolModel<T>? poolModel)
    {
        var result = GetObject();
        if (result.TryGetValue(out var acquired))
        {
            poolModel = acquired;
            return Unit.Value;
        }

        poolModel = null;
        return result.TryGetError(out var error)
            ? ExtendedResult<Unit, Error>.Err(error)
            : PoolErrorExtensions.Create(PoolErrorKind.Exhausted, PoolConstants.Messages.NoObjectsAvailable);
    }

    /// <summary>
    /// Get an object from the pool that matches the query.
    /// </summary>
    /// <param name="query">the query to be performed</param>
    /// <returns>an object from the pool</returns>
    public ExtendedResult<PoolModel<T>, Error> GetObject(Func<T, bool> query)
    {
        if (IsShuttingDownOrDisposed)
        {
            return PoolErrorExtensions.Create(PoolErrorKind.Disposed, $"ObjectDisposedException: {nameof(QueryableObjectPool<>)}");
        }

        Logger?.LogDebug(PoolConstants.Messages.AttemptingToGetObjectFromPoolUsingQueryAvailableCount, AvailableObjects.Count);

        return AcquireMatchingInternal(query, incrementPoolEmptyOnMiss: true);
    }

    /// <summary>
    /// Try to get an object from the pool that matches the query without throwing an exception
    /// </summary>
    /// <param name="query">The query to be performed</param>
    /// <param name="poolModel">The pool model if successful</param>
    /// <returns>Success if a matching object was retrieved, otherwise an error</returns>
    public ExtendedResult<Unit, Error> TryGetObject(Func<T, bool> query, out PoolModel<T>? poolModel)
    {
        poolModel = null;

        if (IsShuttingDownOrDisposed)
        {
            return ExtendedResult<Unit, Error>.Err(
                PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Pool has been disposed"));
        }

        var result = AcquireMatchingInternal(query, incrementPoolEmptyOnMiss: false);
        if (result.TryGetValue(out var acquired))
        {
            poolModel = acquired;
            return ExtendedResult<Unit, Error>.Ok(Unit.Value);
        }

        return result.TryGetError(out var error)
            ? ExtendedResult<Unit, Error>.Err(error)
            : ExtendedResult<Unit, Error>.Err(
                PoolErrorExtensions.Create(PoolErrorKind.Exhausted, PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery));
    }

    /// <summary>
    /// Asynchronously get an object from the pool that matches the query
    /// </summary>
    /// <param name="query">The query to be performed</param>
    /// <param name="timeout">Maximum time to wait for an object</param>
    /// <param name="cancellationToken">Cancellation token</param>
    /// <returns>A poolmodel</returns>
    public async Task<ExtendedResult<PoolModel<T>, Error>> GetObjectAsync(
        Func<T, bool> query,
        TimeSpan timeout = default,
        CancellationToken cancellationToken = default)
    {
        if (IsShuttingDownOrDisposed)
        {
            return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Already disposed");
        }

        var effectiveTimeout = timeout == TimeSpan.Zero ? Configuration.DefaultTimeout : timeout;

        Logger?.LogDebug(PoolConstants.Messages.StartingAsyncObjectRetrievalWithQueryAndTimeout, effectiveTimeout);

        var contendedBefore = HasActiveScanContention();
        var initialResult = TryGetObject(query, out var poolModel);
        var sawScanContention = contendedBefore || HasActiveScanContention();

        if (initialResult.IsSuccess)
        {
            Logger?.LogDebug(PoolConstants.Messages.SuccessfullyRetrievedObjectWithQueryAsynchronously);
            return poolModel!;
        }

        if (!initialResult.TryGetError(out var lastError))
        {
            return ExtendedResult<PoolModel<T>, Error>.Err(
                PoolErrorExtensions.Create(PoolErrorKind.Exhausted, PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery));
        }

        if (!lastError.IsRetryableInAsyncWait())
        {
            return ExtendedResult<PoolModel<T>, Error>.Err(lastError);
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(effectiveTimeout);

        while (true)
        {
            if (IsShuttingDownOrDisposed)
            {
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Already disposed");
            }

            // Enqueue waiter before re-checking to prevent lost wakeups.
            var registeredInterest = GetWaiterInterest(lastError, sawScanContention);
            var forwardOnCancel = lastError.GetPoolErrorKind() == PoolErrorKind.CapacityReached;
            var waiter = EnqueueAvailabilityWaiter(registeredInterest);

            contendedBefore = HasActiveScanContention();
            var retryResult = TryGetObject(query, out poolModel);
            sawScanContention = contendedBefore || HasActiveScanContention();

            if (retryResult.IsSuccess)
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: forwardOnCancel);
                Logger?.LogDebug(PoolConstants.Messages.SuccessfullyRetrievedObjectWithQueryAsynchronously);
                return poolModel!;
            }

            if (!retryResult.TryGetError(out lastError))
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: forwardOnCancel);
                return ExtendedResult<PoolModel<T>, Error>.Err(
                    PoolErrorExtensions.Create(PoolErrorKind.Exhausted, PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery));
            }

            if (!lastError.IsRetryableInAsyncWait())
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: forwardOnCancel);
                return ExtendedResult<PoolModel<T>, Error>.Err(lastError);
            }

            if (GetWaiterInterest(lastError, sawScanContention) != registeredInterest)
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: forwardOnCancel);
                continue;
            }

            bool signalled;
            try
            {
                signalled = await waiter.Task
                    .WaitAsync(timeoutCts.Token)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: forwardOnCancel);

                if (cancellationToken.IsCancellationRequested)
                {
                    Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalCancelled);
                    cancellationToken.ThrowIfCancellationRequested();
                }

                Logger?.LogWarning(PoolConstants.Messages.TimeoutWaitingForObjectMatchingQueryFromPoolAfter, effectiveTimeout);
                return PoolErrorExtensions.Create(PoolErrorKind.Timeout, string.Format(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout));
            }
            catch
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: forwardOnCancel);
                throw;
            }

            if (!signalled)
            {
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Already disposed");
            }

            cancellationToken.ThrowIfCancellationRequested();

            contendedBefore = HasActiveScanContention();
            var postWaitResult = TryGetObject(query, out poolModel);
            sawScanContention = contendedBefore || HasActiveScanContention();

            if (postWaitResult.IsSuccess)
            {
                Logger?.LogDebug(PoolConstants.Messages.SuccessfullyRetrievedObjectWithQueryAsynchronously);
                return poolModel!;
            }

            if (!postWaitResult.TryGetError(out lastError))
            {
                return ExtendedResult<PoolModel<T>, Error>.Err(
                    PoolErrorExtensions.Create(PoolErrorKind.Exhausted, PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery));
            }

            if (!lastError.IsRetryableInAsyncWait())
            {
                return ExtendedResult<PoolModel<T>, Error>.Err(lastError);
            }
            // A non-matching object was returned or another waiter won; loop under the same overall timeout.
        }
    }

    /// <summary>
    /// Export metrics with tags/labels for dimensional monitoring
    /// </summary>
    public override Dictionary<string, object> ExportMetrics(Dictionary<string, string>? tags = null)
    {
        var metrics = base.ExportMetrics(tags);
        metrics["pool_type"] = "queryable";
        return metrics;
    }

    private ExtendedResult<PoolModel<T>, Error> AcquireMatchingInternal(Func<T, bool> query, bool incrementPoolEmptyOnMiss)
    {
        if (IsShuttingDownOrDisposed)
        {
            return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Pool has been disposed");
        }

        if (!TryReserveActiveSlot())
        {
            Logger?.LogWarning(PoolConstants.Messages.MaxActiveLimitFormat, Configuration.MaxActiveObjects);
            return PoolErrorExtensions.Create(PoolErrorKind.CapacityReached,
                string.Format(PoolConstants.Messages.MaxActiveLimitFormat, Configuration.MaxActiveObjects));
        }

        var activeSlotCommitted = false;
        try
        {
            if (IsShuttingDownOrDisposed)
            {
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Pool has been disposed");
            }

            T? foundObject = default;
            var foundMatch = false;
            var tempStack = new ConcurrentStack<T>();

            Interlocked.Increment(ref _activeTempPopScans);
            try
            {
                while (!foundMatch && this.AvailableObjects.TryPop(out var item))
                {
                    bool isMatch;
                    try
                    {
                        isMatch = query(item);
                    }
                    catch
                    {
                        tempStack.Push(item);
                        throw;
                    }

                    if (isMatch)
                    {
                        foundMatch = true;
                        foundObject = item;
                        break;
                    }

                    tempStack.Push(item);
                }
            }
            finally
            {
                var restoredAny = !tempStack.IsEmpty;
                if (restoredAny)
                {
                    this.AvailableObjects.PushRange([.. tempStack]);
                }

                Interlocked.Decrement(ref _activeTempPopScans);

                if (IsShuttingDownOrDisposed)
                {
                    DrainAvailableObjects();
                }
                else if (restoredAny)
                {
                    // Notify only waiters that observed scan contention while items were temporarily popped.
                    SignalScanRestored();
                }
            }

            if (!foundMatch)
            {
                if (IsShuttingDownOrDisposed)
                {
                    return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Pool has been disposed");
                }

                if (incrementPoolEmptyOnMiss)
                {
                    statistics.IncrementPoolEmpty();
                }

                Logger?.LogWarning(PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery);
                return ExtendedResult<PoolModel<T>, Error>.Err(
                    PoolErrorExtensions.Create(PoolErrorKind.Exhausted, PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery));
            }

            ReleaseAvailableSlot();

            if (IsShuttingDownOrDisposed)
            {
                RetireObject(foundObject!, ObjectRetirementReason.PoolShutdown);
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Pool has been disposed");
            }

            if (!TryRegisterActiveLease(foundObject!, out var leaseId))
            {
                return PoolErrorExtensions.Create(
                    PoolErrorKind.DuplicateResource,
                    "Resource instance is already actively leased.");
            }

            if (IsShuttingDownOrDisposed)
            {
                if (TryRemoveActiveLease(foundObject!, leaseId))
                {
                    RetireObject(foundObject!, ObjectRetirementReason.PoolShutdown);
                }
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Pool has been disposed");
            }

            activeSlotCommitted = true;

            statistics.IncrementRetrieved();
            var activeCount = ActiveLeaseCount;
            statistics.CurrentActiveObjects = activeCount;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            statistics.UpdatePeakIfHigher(activeCount);

            Logger?.LogDebug(PoolConstants.Messages.ObjectMatchingQueryRetrievedFromPoolActiveAvailable,
                activeCount, AvailableObjects.Count);

            return new PoolModel<T>(foundObject!, this, leaseId);
        }
        finally
        {
            if (!activeSlotCommitted)
            {
                ReleaseActiveSlot();
                if (!IsShuttingDownOrDisposed)
                {
                    SignalCapacityAvailable();
                }
            }
        }
    }
}
