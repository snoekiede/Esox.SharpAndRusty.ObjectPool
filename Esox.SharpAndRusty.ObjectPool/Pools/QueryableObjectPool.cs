using System.Buffers;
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

        if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
        {
            Logger.LogDebug(PoolConstants.Messages.AttemptingToGetObjectFromPoolUsingQueryAvailableCount, AvailableObjectCount);
        }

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
    /// Asynchronously retrieves an object from the pool that satisfies <paramref name="query"/>.
    /// <para>
    /// <b>Cancellation policy:</b> If <paramref name="cancellationToken"/> is already cancelled upon entry
    /// (while the pool is running), <see cref="OperationCanceledException"/> is thrown immediately without
    /// scanning or registering a waiter. If cancellation or timeout occurs after receiving a unicast
    /// notification (such as <see cref="WaiterInterest.CapacityAvailable"/>), the notification is forwarded
    /// to the next matching waiter; broadcast notifications (<see cref="AsyncWaiterQueue.SignalAll"/>) are not re-forwarded.
    /// </para>
    /// <para>
    /// <b>Timeout boundary:</b> The monotonic acquisition deadline is initialized after the first unsuccessful
    /// acquisition attempt and governs asynchronous waiting across retries. It cannot forcibly interrupt
    /// synchronous user-provided query predicates that are already executing.
    /// </para>
    /// </summary>
    /// <param name="query">The query predicate.</param>
    /// <param name="timeout">Maximum time to wait for an object (defaults to <see cref="PoolConfiguration{T}.DefaultTimeout"/>).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>An <see cref="ExtendedResult{T, TError}"/> containing the leased <see cref="PoolModel{T}"/> or an <see cref="Error"/>.</returns>
    public async Task<ExtendedResult<PoolModel<T>, Error>> GetObjectAsync(
        Func<T, bool> query,
        TimeSpan timeout = default,
        CancellationToken cancellationToken = default)
    {
        if (IsShuttingDownOrDisposed)
        {
            return PoolErrorExtensions.QueryablePoolDisposedError;
        }

        cancellationToken.ThrowIfCancellationRequested();

        var effectiveTimeout = timeout == TimeSpan.Zero ? Configuration.DefaultTimeout : timeout;

        if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
        {
            Logger.LogDebug(PoolConstants.Messages.StartingAsyncObjectRetrievalWithQueryAndTimeout, effectiveTimeout);
        }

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
            return ExtendedResult<PoolModel<T>, Error>.Err(PoolErrorExtensions.NoMatchingObjectsError);
        }

        if (!lastError.IsRetryableInAsyncWait())
        {
            return ExtendedResult<PoolModel<T>, Error>.Err(lastError);
        }

        var deadline = new AcquisitionDeadline(effectiveTimeout, TimeProvider);
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(effectiveTimeout);

        while (true)
        {
            if (IsShuttingDownOrDisposed)
            {
                return PoolErrorExtensions.QueryablePoolDisposedError;
            }

            cancellationToken.ThrowIfCancellationRequested();

            if (timeoutCts.IsCancellationRequested || deadline.IsExpired)
            {
                Logger?.LogWarning(PoolConstants.Messages.TimeoutWaitingForObjectMatchingQueryFromPoolAfter, effectiveTimeout);
                return PoolErrorExtensions.Create(PoolErrorKind.Timeout, string.Format(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout));
            }

            // Enqueue waiter before re-checking to prevent lost wakeups.
            var registeredInterest = GetWaiterInterest(lastError, sawScanContention);
            var waiter = EnqueueAvailabilityWaiter(registeredInterest);

            ExtendedResult<Unit, Error> retryResult;
            try
            {
                contendedBefore = HasActiveScanContention();
                retryResult = TryGetObject(query, out poolModel);
                sawScanContention = contendedBefore || HasActiveScanContention();
            }
            catch
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                throw;
            }

            if (retryResult.IsSuccess)
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                Logger?.LogDebug(PoolConstants.Messages.SuccessfullyRetrievedObjectWithQueryAsynchronously);
                return poolModel!;
            }

            if (!retryResult.TryGetError(out lastError))
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                return ExtendedResult<PoolModel<T>, Error>.Err(PoolErrorExtensions.NoMatchingObjectsError);
            }

            if (!lastError.IsRetryableInAsyncWait())
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                return ExtendedResult<PoolModel<T>, Error>.Err(lastError);
            }

            if (GetWaiterInterest(lastError, sawScanContention) != registeredInterest)
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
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
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);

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
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                throw;
            }

            if (!signalled)
            {
                return PoolErrorExtensions.QueryablePoolDisposedError;
            }

            OnAfterWaiterSignalledForTesting?.Invoke(timeoutCts);

            if (cancellationToken.IsCancellationRequested)
            {
                waiter.ForwardSignalIfUnicast();
                Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalCancelled);
                cancellationToken.ThrowIfCancellationRequested();
            }

            if (timeoutCts.IsCancellationRequested || deadline.IsExpired)
            {
                waiter.ForwardSignalIfUnicast();
                Logger?.LogWarning(PoolConstants.Messages.TimeoutWaitingForObjectMatchingQueryFromPoolAfter, effectiveTimeout);
                return PoolErrorExtensions.Create(PoolErrorKind.Timeout, string.Format(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout));
            }

            ExtendedResult<Unit, Error> postWaitResult;
            try
            {
                contendedBefore = HasActiveScanContention();
                postWaitResult = TryGetObject(query, out poolModel);
                sawScanContention = contendedBefore || HasActiveScanContention();
            }
            catch
            {
                waiter.ForwardSignalIfUnicast();
                throw;
            }

            if (postWaitResult.IsSuccess)
            {
                Logger?.LogDebug(PoolConstants.Messages.SuccessfullyRetrievedObjectWithQueryAsynchronously);
                return poolModel!;
            }

            if (!postWaitResult.TryGetError(out lastError))
            {
                if (!IsShuttingDownOrDisposed)
                {
                    waiter.ForwardSignalIfUnicast();
                }
                return ExtendedResult<PoolModel<T>, Error>.Err(PoolErrorExtensions.NoMatchingObjectsError);
            }

            if (!lastError.IsRetryableInAsyncWait())
            {
                if (!IsShuttingDownOrDisposed)
                {
                    waiter.ForwardSignalIfUnicast();
                }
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
            return PoolErrorExtensions.QueryablePoolDisposedError;
        }

        if (!TryReserveActiveSlot())
        {
            Logger?.LogWarning(PoolConstants.Messages.MaxActiveLimitFormat, Configuration.MaxActiveObjects);
            return MaxActiveReachedError;
        }

        var activeSlotCommitted = false;
        try
        {
            if (IsShuttingDownOrDisposed)
            {
                return PoolErrorExtensions.QueryablePoolDisposedError;
            }

            T? foundObject = default;
            var foundMatch = false;
            T[]? poppedBuffer = null;
            var poppedCount = 0;

            Interlocked.Increment(ref _activeTempPopScans);
            try
            {
                while (!foundMatch && TryPopAvailable(out var item))
                {
                    bool isMatch;
                    try
                    {
                        isMatch = query(item);
                    }
                    catch
                    {
                        AppendToRentedBuffer(ref poppedBuffer, ref poppedCount, item);
                        throw;
                    }

                    if (isMatch)
                    {
                        foundMatch = true;
                        foundObject = item;
                        break;
                    }

                    AppendToRentedBuffer(ref poppedBuffer, ref poppedCount, item);
                }
            }
            finally
            {
                var restoredAny = poppedCount > 0;
                if (restoredAny && poppedBuffer is not null)
                {
                    if (IsQueueOrderedPolicy && !IsShuttingDownOrDisposed)
                    {
                        // Drain remaining queued items (bounded by current snapshot count) so
                        // unaffected items retain their exact relative FIFO/LRU/RoundRobin order.
                        var tailCount = AvailableObjectCount;
                        for (var i = 0; i < tailCount && !IsShuttingDownOrDisposed; i++)
                        {
                            if (!TryPopAvailable(out var tailItem))
                            {
                                break;
                            }

                            AppendToRentedBuffer(ref poppedBuffer, ref poppedCount, tailItem);
                        }
                    }

                    RestoreAvailableRange(poppedBuffer!, 0, poppedCount);
                }

                if (poppedBuffer is not null)
                {
                    if (System.Runtime.CompilerServices.RuntimeHelpers.IsReferenceOrContainsReferences<T>())
                    {
                        Array.Clear(poppedBuffer, 0, poppedCount);
                    }
                    ArrayPool<T>.Shared.Return(poppedBuffer);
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
                    return PoolErrorExtensions.QueryablePoolDisposedError;
                }

                if (incrementPoolEmptyOnMiss)
                {
                    statistics.IncrementPoolEmpty();
                }

                Logger?.LogWarning(PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery);
                return ExtendedResult<PoolModel<T>, Error>.Err(PoolErrorExtensions.NoMatchingObjectsError);
            }

            ReleaseAvailableSlot();

            if (IsShuttingDownOrDisposed)
            {
                RetireObject(foundObject!, ObjectRetirementReason.PoolShutdown);
                return PoolErrorExtensions.QueryablePoolDisposedError;
            }

            if (!TryRegisterActiveLease(foundObject!, out var leaseId))
            {
                return PoolErrorExtensions.DuplicateActiveLeaseError;
            }

            if (IsShuttingDownOrDisposed)
            {
                if (TryRemoveActiveLease(foundObject!, leaseId))
                {
                    RetireObject(foundObject!, ObjectRetirementReason.PoolShutdown);
                }
                return PoolErrorExtensions.QueryablePoolDisposedError;
            }

            activeSlotCommitted = true;

            statistics.IncrementRetrieved();
            var activeCount = ActiveLeaseCount;
            var availableCount = AvailableObjectCount;
            statistics.CurrentActiveObjects = activeCount;
            statistics.CurrentAvailableObjects = availableCount;
            statistics.UpdatePeakIfHigher(activeCount);

            if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
            {
                Logger.LogDebug(PoolConstants.Messages.ObjectMatchingQueryRetrievedFromPoolActiveAvailable,
                    activeCount, availableCount);
            }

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

    private static void AppendToRentedBuffer(ref T[]? buffer, ref int count, T item)
    {
        if (buffer is null)
        {
            buffer = ArrayPool<T>.Shared.Rent(16);
        }
        else if (count == buffer.Length)
        {
            var larger = ArrayPool<T>.Shared.Rent(buffer.Length * 2);
            Array.Copy(buffer, larger, count);
            if (System.Runtime.CompilerServices.RuntimeHelpers.IsReferenceOrContainsReferences<T>())
            {
                Array.Clear(buffer, 0, count);
            }
            ArrayPool<T>.Shared.Return(buffer);
            buffer = larger;
        }

        buffer[count++] = item;
    }
}
