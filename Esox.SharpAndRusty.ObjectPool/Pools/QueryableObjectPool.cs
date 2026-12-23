using Esox.SharpAndRusty.ObjectPool.Constants;
using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Metrics;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.Types;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;


namespace Esox.SharpAndRusty.ObjectPool.Pools;

/// <summary>
/// A thread-safe, queryable object pool that allows retrieval of objects based on custom queries. It supports synchronous and asynchronous operations, validation, and metrics collection.
/// </summary>
/// <typeparam name="T">The type of the objects being pooled</typeparam>
public class QueryableObjectPool<T>: IQueryableObjectPool<T>, IPoolHealth, IPoolMetrics, IDisposable where T : notnull
{
    /// <summary>
    /// A concurrent stack of available objects for efficient O(1) operations
    /// </summary>
    protected ConcurrentStack<T> AvailableObjects;

    /// <summary>
    /// A concurrent dictionary of active objects for efficient O(1) lookups
    /// </summary>
    protected ConcurrentDictionary<T, byte> ActiveObjects;

    /// <summary>
    /// Pool statistics
    /// </summary>
    protected PoolStatistics statistics = new();

    /// <summary>
    /// Pool configuration
    /// </summary>
    protected readonly PoolConfiguration<T> Configuration;

    /// <summary>
    /// Logger instance
    /// </summary>
    protected readonly ILogger? Logger;

    /// <summary>
    /// Asynchronous waiter queue used to notify callers waiting in <see cref="GetObjectAsync(TimeSpan, CancellationToken)"/> without accumulating permits.
    /// </summary>
    private readonly AsyncWaiterQueue _availabilityWaiters = new();

    /// <summary>
    /// Maps each unique active lease identity to its checked-out object.
    /// Keying by lease ID guarantees distinct checkouts never collide even when T uses value equality (e.g. records or structs).
    /// </summary>
    private readonly ConcurrentDictionary<long, T> _activeLeases = new();

    /// <summary>
    /// Monotonically increasing counter for generating unique lease identities.
    /// </summary>
    private long _nextLeaseId;

    /// <summary>
    /// Atomically tracked count of reserved/active object slots for enforcing <see cref="PoolConfiguration{T}.MaxActiveObjects"/>.
    /// </summary>
    private int _activeCount;

    /// <summary>
    /// Atomically tracked count of reserved/available object slots for enforcing <see cref="PoolConfiguration{T}.MaxPoolSize"/>.
    /// </summary>
    private int _availableCount;

    /// <summary>
    /// Flag to track if the pool has been disposed. Volatile ensures cross-thread visibility.
    /// </summary>
    protected volatile bool Disposed;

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
    public QueryableObjectPool(List<T> initialObjects, PoolConfiguration<T>? configuration, ILogger<QueryableObjectPool<T>>? logger = null)
    {
        this.Configuration = configuration ?? new PoolConfiguration<T>();
        this.Logger = logger;
        this.ActiveObjects = !typeof(T).IsValueType
            ? new ConcurrentDictionary<T, byte>(ReferenceEqualityComparer<T>.Instance)
            : new ConcurrentDictionary<T, byte>();
        if (initialObjects.Count > this.Configuration.MaxPoolSize)
        {
            throw new ArgumentException(string.Format(PoolConstants.Messages.InitialObjectsExceedMaxFormat,
                initialObjects.Count, this.Configuration.MaxPoolSize));
        }

        this.AvailableObjects = new ConcurrentStack<T>(initialObjects);
        this._availableCount = initialObjects.Count;
        this.Disposed = false;

        logger?.LogInformation(PoolConstants.Messages.ObjectpoolCreatedWithInitialcountObjectsMaxpoolsizeMaxactive,
            initialObjects.Count, this.Configuration.MaxPoolSize, this.Configuration.MaxActiveObjects);
    }

    private bool TryReserveActiveSlot()
    {
        var max = Configuration.MaxActiveObjects;
        int current;
        do
        {
            current = Volatile.Read(ref _activeCount);
            if (current >= max)
            {
                return false;
            }
        } while (Interlocked.CompareExchange(ref _activeCount, current + 1, current) != current);

        return true;
    }

    private void ReleaseActiveSlot()
    {
        Interlocked.Decrement(ref _activeCount);
    }

    private bool TryReserveAvailableSlot()
    {
        var max = Configuration.MaxPoolSize;
        int current;
        do
        {
            current = Volatile.Read(ref _availableCount);
            if (current >= max)
            {
                return false;
            }
        } while (Interlocked.CompareExchange(ref _availableCount, current + 1, current) != current);

        return true;
    }

    private void ReleaseAvailableSlot()
    {
        Interlocked.Decrement(ref _availableCount);
    }

    private bool TryRegisterActiveLease(T item, out long leaseId)
    {
        leaseId = Interlocked.Increment(ref _nextLeaseId);
        if (!_activeLeases.TryAdd(leaseId, item))
        {
            leaseId = 0;
            return false;
        }

        this.ActiveObjects.TryAdd(item, 0);
        return true;
    }

    private bool TryRemoveActiveLease(T item, long expectedLeaseId)
    {
        if (expectedLeaseId == 0)
        {
            return false;
        }

        if (!_activeLeases.TryRemove(expectedLeaseId, out _))
        {
            return false;
        }

        if (!typeof(T).IsValueType || !_activeLeases.Values.Contains(item))
        {
            this.ActiveObjects.TryRemove(item, out _);
        }

        return true;
    }

    /// <summary>
    /// Gets the number of available objects in the pool
    /// </summary>
    public int AvailableObjectCount => this.AvailableObjects.Count;

    /// <summary>
    /// Gets the current pool statistics
    /// </summary>
    public PoolStatistics Statistics
    {
        get
        {
            statistics.CurrentActiveObjects = _activeLeases.Count;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            return statistics;
        }
    }
    /// <summary>
    /// Returns an object from the pool. If no objects are available, an exception is thrown.
    /// </summary>
    /// <returns>A PoolModel object</returns>
    public virtual ExtendedResult<PoolModel<T>,Error> GetObject()
    {
        if (Disposed)
        {
            return Error.New("Object has been disposed");
        }

        Logger?.LogDebug(PoolConstants.Messages.AttemptingToGetObjectFromPoolAvailableCount, AvailableObjects.Count);

        if (!TryReserveActiveSlot())
        {
            Logger?.LogWarning(PoolConstants.Messages.MaxActiveLimitFormat, Configuration.MaxActiveObjects);
            return Error.New(string.Format(PoolConstants.Messages.MaxActiveLimitFormat,
                Configuration.MaxActiveObjects));
        }

        var activeSlotCommitted = false;
        try
        {
            if (!this.AvailableObjects.TryPop(out var result))
            {
                statistics.IncrementPoolEmpty();
                Logger?.LogWarning(PoolConstants.Messages.PoolEmpty);
                return Error.New(PoolConstants.Messages.NoObjectsAvailable);
            }

            ReleaseAvailableSlot();

            long leaseId = 0;
            if (TryRegisterActiveLease(result, out leaseId))
            {
                activeSlotCommitted = true;
            }

            statistics.IncrementRetrieved();
            var activeCount = _activeLeases.Count;
            statistics.CurrentActiveObjects = activeCount;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            statistics.UpdatePeakIfHigher(activeCount);

            Logger?.LogDebug(PoolConstants.Messages.ObjectRetrievedFromPoolActiveAvailable,
                activeCount, AvailableObjects.Count);

            return new PoolModel<T>(result, this, leaseId);
        }
        finally
        {
            if (!activeSlotCommitted)
            {
                ReleaseActiveSlot();
            }
        }
    }

    /// <summary>
    /// Try to get an object from the pool without throwing an exception
    /// </summary>
    /// <param name="poolModel">The pool model if successful</param>
    /// <returns>True if an object was retrieved, false otherwise</returns>
    public ExtendedResult<Unit,Error> TryGetObject(out PoolModel<T>? poolModel)
    {
        if (Disposed)
        {
            poolModel = null;
            return Error.New("Object has been disposed");
        }

        if (!TryReserveActiveSlot())
        {
            Logger?.LogDebug(PoolConstants.Messages.CannotGetObjectActiveObjectsLimitMaxactiveReached, Configuration.MaxActiveObjects);
            poolModel = null;
            return Error.New(string.Format(PoolConstants.Messages.MaxActiveLimitFormat,
                Configuration.MaxActiveObjects));
        }

        var activeSlotCommitted = false;
        try
        {
            if (!this.AvailableObjects.TryPop(out var result))
            {
                statistics.IncrementPoolEmpty();
                Logger?.LogDebug(PoolConstants.Messages.NoAvailableObjects);
                poolModel = null;
                return Error.New(PoolConstants.Messages.NoObjectsAvailable);
            }

            ReleaseAvailableSlot();

            long leaseId = 0;
            if (TryRegisterActiveLease(result, out leaseId))
            {
                activeSlotCommitted = true;
            }

            statistics.IncrementRetrieved();
            var activeCount = _activeLeases.Count;
            statistics.CurrentActiveObjects = activeCount;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            statistics.UpdatePeakIfHigher(activeCount);

            poolModel = new PoolModel<T>(result, this, leaseId);
            Logger?.LogDebug(PoolConstants.Messages.ObjectRetrievedSuccessfullyActiveAvailable,
                activeCount, AvailableObjects.Count);
            return Unit.Value;
        }
        finally
        {
            if (!activeSlotCommitted)
            {
                ReleaseActiveSlot();
            }
        }
    }
    /// <summary>
    /// Returns an object to the pool. If the object is not in the pool, an exception is thrown.
    /// </summary>
    /// <param name="obj">The object to be returned</param>
    public ExtendedResult<Unit, Error> ReturnObject(PoolModel<T> obj)
    {
        if (Disposed)
        {
            return Error.New("Object has been disposed");
        }

        if (!obj.TryClaimForReturn(this, out var unwrapped, out var leaseId) ||
            !TryRemoveActiveLease(unwrapped, leaseId))
        {
            Logger?.LogWarning(PoolConstants.Messages.ObjectNotInActiveList);
            return Error.New(PoolConstants.Messages.ObjectNotInPool);
        }

        ReleaseActiveSlot();

        // Validate object if configured
        if (Configuration is { ValidateOnReturn: true, ValidationFunction: not null })
        {
            ExtendedResult<Unit,Error> valid;
            try { valid = Configuration.ValidationFunction(unwrapped); }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                Logger?.LogError(ex, "Validation function threw; discarding object");
                valid = ExtendedResult<Unit,Error>.Err(Error.New("Validation function threw; discarding object"));
            }

            if (valid.IsFailure)
            {
                Logger?.LogWarning(PoolConstants.Messages.ValidationFailed);
                ObjectRetirement.Retire(unwrapped, ObjectRetirementReason.ValidationFailed, logger: Logger);
                _availabilityWaiters.SignalAll();
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = _activeLeases.Count;
                statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
                return Error.New(PoolConstants.Messages.ValidationFailed);
            }
        }

        // Atomically reserve an available slot to enforce MaxPoolSize
        if (!TryReserveAvailableSlot())
        {
            Logger?.LogDebug(PoolConstants.Messages.PoolAtMaxSize);
            ObjectRetirement.Retire(unwrapped, ObjectRetirementReason.MaxPoolSizeExceeded, logger: Logger);
            _availabilityWaiters.SignalAll();
            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = _activeLeases.Count;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            return Error.New(PoolConstants.Messages.PoolAtMaxSize);
        }

        this.AvailableObjects.Push(unwrapped);
        _availabilityWaiters.SignalAll();

        statistics.IncrementReturned();
        statistics.CurrentActiveObjects = _activeLeases.Count;
        statistics.CurrentAvailableObjects = this.AvailableObjects.Count;

        Logger?.LogDebug(PoolConstants.Messages.ObjectReturnedToPoolActiveAvailable,
            ActiveObjects.Count, AvailableObjects.Count);

        return Unit.Value;
    }

    /// <summary>
    /// Asynchronously returns an object to the pool with async validation support
    /// </summary>
    /// <param name="obj">The object to be returned</param>
    public async ValueTask<ExtendedResult<Unit, Error>> ReturnObjectAsync(PoolModel<T> obj)
    {
        if (Disposed)
        {
            return Error.New("Object has been disposed");
        }

        if (!obj.TryClaimForReturn(this, out var unwrapped, out var leaseId) ||
            !TryRemoveActiveLease(unwrapped, leaseId))
        {
            Logger?.LogWarning(PoolConstants.Messages.ObjectNotInActiveList);
            return Error.New(PoolConstants.Messages.ObjectNotInPool);
        }

        ReleaseActiveSlot();

        // Async validation takes precedence
        if (Configuration is { ValidateOnReturn: true, AsyncValidationFunction: not null })
        {
            ExtendedResult<Unit,Error> isValid;
            try { isValid = await Configuration.AsyncValidationFunction(unwrapped).ConfigureAwait(false); }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                Logger?.LogError(ex, "Async validation function threw; discarding object");
                isValid = ExtendedResult<Unit,Error>.Err(Error.New("Async validation function threw; discarding object"));
            }

            if (isValid.IsFailure)
            {
                Logger?.LogWarning(PoolConstants.Messages.ValidationFailed);
                await ObjectRetirement.RetireAsync(unwrapped, ObjectRetirementReason.ValidationFailed, useAsyncDisposal: Configuration.UseAsyncDisposal, logger: Logger).ConfigureAwait(false);
                _availabilityWaiters.SignalAll();
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = _activeLeases.Count;
                statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
                return Error.New(PoolConstants.Messages.ValidationFailed);
            }
        }
        // Fall back to sync validation if no async validation
        else if (Configuration is { ValidateOnReturn: true, ValidationFunction: not null })
        {
            ExtendedResult<Unit,Error> valid;
            try { valid = Configuration.ValidationFunction(unwrapped); }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                Logger?.LogError(ex, "Validation function threw; discarding object");
                valid = ExtendedResult<Unit,Error>.Err(Error.New("Validation function threw; discarding object"));
            }

            if (valid.IsFailure)
            {
                Logger?.LogWarning(PoolConstants.Messages.ValidationFailed);
                await ObjectRetirement.RetireAsync(unwrapped, ObjectRetirementReason.ValidationFailed, useAsyncDisposal: Configuration.UseAsyncDisposal, logger: Logger).ConfigureAwait(false);
                _availabilityWaiters.SignalAll();
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = _activeLeases.Count;
                statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
                return Error.New(PoolConstants.Messages.ValidationFailed);
            }
        }

        // Atomically reserve an available slot to enforce MaxPoolSize
        if (!TryReserveAvailableSlot())
        {
            Logger?.LogDebug(PoolConstants.Messages.PoolAtMaxSize);
            await ObjectRetirement.RetireAsync(unwrapped, ObjectRetirementReason.MaxPoolSizeExceeded, useAsyncDisposal: Configuration.UseAsyncDisposal, logger: Logger).ConfigureAwait(false);
            _availabilityWaiters.SignalAll();
            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = _activeLeases.Count;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            return Error.New(PoolConstants.Messages.PoolAtMaxSize);
        }

        this.AvailableObjects.Push(unwrapped);
        _availabilityWaiters.SignalAll();

        statistics.IncrementReturned();
        statistics.CurrentActiveObjects = _activeLeases.Count;
        statistics.CurrentAvailableObjects = this.AvailableObjects.Count;

        Logger?.LogDebug(PoolConstants.Messages.ObjectReturnedToPoolActiveAvailable,
            ActiveObjects.Count, AvailableObjects.Count);
        return Unit.Value;
    }

    /// <summary>
    /// Get objects from the pool which match the query. If no objects are available, an exception is thrown.
    /// </summary>
    /// <param name="query">the query to be performed</param>
    /// <returns>an object from the pool</returns>
    public ExtendedResult<PoolModel<T>, Error> GetObject(Func<T, bool> query)
    {
        if (Disposed)
        {
            return Error.New($"ObjectDisposedException: {nameof(QueryableObjectPool<>)}");
        }

        Logger?.LogDebug(PoolConstants.Messages.AttemptingToGetObjectFromPoolUsingQueryAvailableCount, AvailableObjects.Count);

        if (!TryReserveActiveSlot())
        {
            Logger?.LogWarning(PoolConstants.Messages.MaxActiveLimitFormat, Configuration.MaxActiveObjects);
            return Error.New(string.Format(PoolConstants.Messages.MaxActiveLimitFormat,
                Configuration.MaxActiveObjects));
        }

        var activeSlotCommitted = false;
        try
        {
            // Create a snapshot of available objects
            var availableObjects = this.AvailableObjects.ToArray();

            // Find a matching object in the snapshot
            var matchingObject = availableObjects.FirstOrDefault(query);
            if (matchingObject == null || EqualityComparer<T>.Default.Equals(matchingObject, default))
            {
                statistics.IncrementPoolEmpty();
                Logger?.LogWarning(PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery);
                return ExtendedResult<PoolModel<T>, Error>.Err(Error.New(PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery));
            }

            // Try to find and remove a matching object from the available objects
            bool foundMatch = false;
            T foundObject = default!;

            // Create a temporary stack to hold non-matching objects
            var tempStack = new ConcurrentStack<T>();

            try
            {
                // Pop items from available stack until we find a match or empty the stack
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
                        // Found a matching object
                        foundMatch = true;
                        foundObject = item;
                    }
                    else
                    {
                        // Not a match, push to temp stack
                        tempStack.Push(item);
                    }
                }
            }
            finally
            {
                // Push all the non-matching items back to the available stack
                foreach (var item in tempStack)
                {
                    this.AvailableObjects.Push(item);
                }
            }

            if (!foundMatch)
            {
                // No matching object was available (might have been taken by another thread)
                statistics.IncrementPoolEmpty();
                Logger?.LogWarning(PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery);
                return ExtendedResult<PoolModel<T>, Error>.Err(Error.New(PoolConstants.Messages.NoObjectsInPoolMatchingYourQuery));
            }

            ReleaseAvailableSlot();

            // Add to active objects and return
            long leaseId = 0;
            if (TryRegisterActiveLease(foundObject, out leaseId))
            {
                activeSlotCommitted = true;
            }

            statistics.IncrementRetrieved();
            var activeCount = _activeLeases.Count;
            statistics.CurrentActiveObjects = activeCount;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            statistics.UpdatePeakIfHigher(activeCount);

            Logger?.LogDebug(PoolConstants.Messages.ObjectMatchingQueryRetrievedFromPoolActiveAvailable,
                activeCount, AvailableObjects.Count);

            return new PoolModel<T>(foundObject, this, leaseId);
        }
        finally
        {
            if (!activeSlotCommitted)
            {
                ReleaseActiveSlot();
            }
        }
    }

    /// <summary>
    /// Try to get an object from the pool that matches the query without throwing an exception
    /// </summary>
    /// <param name="query">The query to be performed</param>
    /// <param name="poolModel">The pool model if successful</param>
    /// <returns>True if a matching object was retrieved, false otherwise</returns>
    public ExtendedResult<Unit, Error> TryGetObject(Func<T, bool> query, out PoolModel<T>? poolModel)
    {
        poolModel = null;

        if (Disposed)
        {
            return ExtendedResult<Unit,Error>.Err(Error.New("Pool has been disposed"));
        }

        if (!TryReserveActiveSlot())
        {
            Logger?.LogDebug(PoolConstants.Messages.CannotGetObjectActiveObjectsLimitMaxactiveReached, Configuration.MaxActiveObjects);
            return ExtendedResult<Unit,Error>.Err(Error.New(PoolConstants.Messages.CannotGetObjectActiveObjectsLimitMaxactiveReached));
        }

        var activeSlotCommitted = false;
        try
        {
            // Try to find and remove a matching object directly from the stack
            T? foundObject = default;
            bool foundMatch = false;

            // Create a temporary stack to hold non-matching objects
            var tempStack = new ConcurrentStack<T>();

            try
            {
                // Pop items from available stack until we find a match or empty the stack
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
                        // Found a matching object
                        foundMatch = true;
                        foundObject = item;
                        break; // Exit loop immediately
                    }

                    // Not a match, push to temp stack
                    tempStack.Push(item);
                }
            }
            finally
            {
                // Push all the non-matching items back to the available stack in bulk
                if (!tempStack.IsEmpty)
                {
                    // More efficient: Push range instead of individual pushes
                    this.AvailableObjects.PushRange([.. tempStack]);
                }
            }

            if (!foundMatch)
            {
                Logger?.LogDebug(PoolConstants.Messages.NoMatchingObjectAvailableRaceConditionTakenByAnotherThread);
                return ExtendedResult<Unit,Error>.Err(Error.New(PoolConstants.Messages.NoMatchingObjectAvailableRaceConditionTakenByAnotherThread));
            }

            ReleaseAvailableSlot();

            // Add to active objects and return
            long leaseId = 0;
            if (TryRegisterActiveLease(foundObject!, out leaseId))
            {
                activeSlotCommitted = true;
            }

            // Update statistics atomically
            statistics.IncrementRetrieved();
            var activeCount = _activeLeases.Count;
            statistics.CurrentActiveObjects = activeCount;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            statistics.UpdatePeakIfHigher(activeCount);

            poolModel = new PoolModel<T>(foundObject!, this, leaseId);
            Logger?.LogDebug(PoolConstants.Messages.ObjectMatchingQueryRetrievedSuccessfullyActiveAvailable,
                activeCount, AvailableObjects.Count);
            return ExtendedResult<Unit,Error>.Ok(Unit.Value);
        }
        finally
        {
            if (!activeSlotCommitted)
            {
                ReleaseActiveSlot();
            }
        }
    }

    /// <summary>
    /// Asynchronously get an object from the pool
    /// </summary>
    /// <param name="timeout">Maximum time to wait for an object</param>
    /// <param name="cancellationToken">Cancellation token</param>
    /// <returns>A poolmodel</returns>
    public async Task<ExtendedResult<PoolModel<T>,Error>> GetObjectAsync(TimeSpan timeout = default, CancellationToken cancellationToken = default)
    {
        if (Disposed)
        {
            return ExtendedResult<PoolModel<T>,Error>.Err(Error.New("Pool has been disposed"));
        }

        var effectiveTimeout = timeout == TimeSpan.Zero ? Configuration.DefaultTimeout : timeout;

        Logger?.LogDebug(PoolConstants.Messages.StartingAsyncObjectRetrievalWithTimeout, effectiveTimeout);

        if (TryGetObject(out var poolModel).IsSuccess)
        {
            Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalSuccess);
            return poolModel!;
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(effectiveTimeout);

        while (true)
        {
            if (Disposed)
            {
                return ExtendedResult<PoolModel<T>, Error>.Err(Error.New("Pool has been disposed"));
            }

            // Enqueue waiter before re-checking to prevent lost wakeups.
            var waiter = _availabilityWaiters.Enqueue();

            if (TryGetObject(out poolModel).IsSuccess)
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalSuccess);
                return poolModel!;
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
                Logger?.LogWarning(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout);
                return ExtendedResult<PoolModel<T>,Error>.Err(Error.New(string.Format(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout)));
            }

            if (!signalled)
            {
                return ExtendedResult<PoolModel<T>, Error>.Err(Error.New("Pool has been disposed"));
            }

            cancellationToken.ThrowIfCancellationRequested();

            if (TryGetObject(out poolModel).IsSuccess)
            {
                Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalSuccess);
                return poolModel!;
            }
        }
    }

    /// <summary>
    /// Asynchronously get an object from the pool that matches the query
    /// </summary>
    /// <param name="query">The query to be performed</param>
    /// <param name="timeout">Maximum time to wait for an object</param>
    /// <param name="cancellationToken">Cancellation token</param>
    /// <returns>A poolmodel</returns>
    public async Task<ExtendedResult<PoolModel<T>,Error>> GetObjectAsync(Func<T, bool> query, TimeSpan timeout = default, CancellationToken cancellationToken = default)
    {
        if (Disposed)
        {
            return Error.New("Already disposed");
        }

        var effectiveTimeout = timeout == TimeSpan.Zero ? Configuration.DefaultTimeout : timeout;

        Logger?.LogDebug(PoolConstants.Messages.StartingAsyncObjectRetrievalWithQueryAndTimeout, effectiveTimeout);

        if (TryGetObject(query, out var poolModel).IsSuccess)
        {
            Logger?.LogDebug(PoolConstants.Messages.SuccessfullyRetrievedObjectWithQueryAsynchronously);
            return poolModel!;
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(effectiveTimeout);

        while (true)
        {
            if (Disposed)
            {
                return Error.New("Already disposed");
            }

            // Enqueue waiter before re-checking to prevent lost wakeups.
            var waiter = _availabilityWaiters.Enqueue();

            if (TryGetObject(query, out poolModel).IsSuccess)
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: false);
                Logger?.LogDebug(PoolConstants.Messages.SuccessfullyRetrievedObjectWithQueryAsynchronously);
                return poolModel!;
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
                waiter.Cancel(forwardSignalIfAlreadyWoken: false);

                if (cancellationToken.IsCancellationRequested)
                {
                    Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalCancelled);
                    cancellationToken.ThrowIfCancellationRequested();
                }
                Logger?.LogWarning(PoolConstants.Messages.TimeoutWaitingForObjectMatchingQueryFromPoolAfter, effectiveTimeout);
                return Error.New(string.Format(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout));
            }

            if (!signalled)
            {
                return Error.New("Already disposed");
            }

            cancellationToken.ThrowIfCancellationRequested();

            if (TryGetObject(query, out poolModel).IsSuccess)
            {
                Logger?.LogDebug(PoolConstants.Messages.SuccessfullyRetrievedObjectWithQueryAsynchronously);
                return poolModel!;
            }
            // A non-matching object was returned; loop and re-enqueue until the next return (no spin).
        }
    }

    
    /// <summary>
    /// Checks if the pool is healthy
    /// </summary>
    public bool IsHealthy
    {
        get
        {
            var utilizationPct = UtilizationPercentage;
            var hasAvailableObjects = AvailableObjects.Count > 0;
            var notOverCapacity = _activeLeases.Count < Configuration.MaxActiveObjects;

            return hasAvailableObjects && notOverCapacity && utilizationPct < PoolConstants.Thresholds.CriticalUtilizationThreshold;
        }
    }

    /// <summary>
    /// Gets the utilization percentage of the pool
    /// </summary>
    public double UtilizationPercentage
    {
        get
        {
            var totalCapacity = Math.Min(Configuration.MaxActiveObjects, Configuration.MaxPoolSize);
            if (totalCapacity == int.MaxValue) return 0.0; // Unlimited capacity

            return (double)_activeLeases.Count / totalCapacity * 100.0;
        }
    }

    /// <summary>
    /// Gets health status with details
    /// </summary>
    public PoolHealthStatus GetHealthStatus()
    {
        var status = new PoolHealthStatus
        {
            UtilizationPercentage = UtilizationPercentage,
            LastChecked = DateTime.UtcNow,
            Diagnostics =
                {
                    [PoolConstants.Diagnostics.TotalRetrieved] = statistics.TotalObjectsRetrieved,
                    [PoolConstants.Diagnostics.TotalReturned] = statistics.TotalObjectsReturned,
                    [PoolConstants.Diagnostics.PeakActive] = statistics.PeakActiveObjects,
                    [PoolConstants.Diagnostics.PoolEmptyEvents] = statistics.PoolEmptyCount,
                    [PoolConstants.Diagnostics.CurrentActive] = _activeLeases.Count,
                    [PoolConstants.Diagnostics.CurrentAvailable] = AvailableObjects.Count
                }
        };

        // Check for warning conditions
        if (AvailableObjects.Count == 0)
        {
            status.Warnings.Add(PoolConstants.Messages.NoAvailableObjects);
            status.WarningCount++;
        }

        if (status.UtilizationPercentage > PoolConstants.Thresholds.HighUtilizationThreshold)
        {
            status.Warnings.Add(string.Format(PoolConstants.Messages.HighUtilizationFormat, status.UtilizationPercentage));
            status.WarningCount++;
        }

        if (statistics.PoolEmptyCount > 0)
        {
            status.Warnings.Add(string.Format(PoolConstants.Messages.EmptyCountWarningFormat, statistics.PoolEmptyCount));
            status.WarningCount++;
        }

        status.IsHealthy = IsHealthy;
        status.HealthMessage = status.IsHealthy ? PoolConstants.Messages.PoolHealthy :
            string.Format(PoolConstants.Messages.PoolWarningsFormat, status.WarningCount, string.Join(", ", status.Warnings));

        return status;
    }

    /// <summary>
    /// Export metrics with tags/labels for dimensional monitoring
    /// </summary>
    public Dictionary<string, object> ExportMetrics(Dictionary<string, string>? tags = null)
    {
        var metrics = new Dictionary<string, object>
        {
            [PoolConstants.Metrics.RetrievedTotal] = statistics.TotalObjectsRetrieved,
            [PoolConstants.Metrics.ReturnedTotal] = statistics.TotalObjectsReturned,
            [PoolConstants.Metrics.ActiveCurrent] = _activeLeases.Count,
            [PoolConstants.Metrics.AvailableCurrent] = AvailableObjects.Count,
            [PoolConstants.Metrics.ActivePeak] = statistics.PeakActiveObjects,
            [PoolConstants.Metrics.EmptyEventsTotal] = statistics.PoolEmptyCount,
            [PoolConstants.Metrics.UtilizationPercentage] = UtilizationPercentage,
            [PoolConstants.Metrics.HealthStatus] = IsHealthy ? 1 : 0,
            [PoolConstants.Metrics.MaxSize] = Configuration.MaxPoolSize == int.MaxValue ? -1 : Configuration.MaxPoolSize,
            [PoolConstants.Metrics.MaxActive] = Configuration.MaxActiveObjects == int.MaxValue ? -1 : Configuration.MaxActiveObjects,
            [PoolConstants.Metrics.StartTime] = statistics.StatisticsStartTime,
            [PoolConstants.Metrics.UptimeSeconds] = (DateTime.UtcNow - statistics.StatisticsStartTime).TotalSeconds,
            // Add a metric to indicate this is a queryable pool
            ["pool_type"] = "queryable"
        };

        if (tags != null)
        {
            foreach (var tag in tags)
            {
                metrics[$"{PoolConstants.Metrics.TagPrefix}{tag.Key}"] = tag.Value;
            }
        }

        return metrics;
    }

    /// <summary>
    /// Convenience method to export metrics in Prometheus exposition format directly from the pool.
    /// </summary>
    /// <param name="tags">Optional tags to include as labels.</param>
    /// <returns>Prometheus exposition formatted text.</returns>
    public string ExportMetricsPrometheus(Dictionary<string, string>? tags = null)
    {
        return PrometheusExporter.ExportMetricsPrometheus(this, tags);
    }

    /// <summary>
    /// Reset metrics counters (useful for testing or periodic resets)
    /// </summary>
    public void ResetMetrics()
    {
        Logger?.LogInformation(PoolConstants.Messages.ResettingMetrics);
        statistics.Reset(_activeLeases.Count, AvailableObjects.Count);
    }

    /// <summary>
    /// Gets the metric type for the specified key
    /// </summary>
    /// <param name="metricKey">The metric key</param>
    /// <returns>The metric type</returns>
    private static string GetMetricType(string metricKey)
    {
        return metricKey switch
        {
            PoolConstants.Metrics.RetrievedTotal => PoolConstants.MetricTypes.Counter,
            PoolConstants.Metrics.ReturnedTotal => PoolConstants.MetricTypes.Counter,
            PoolConstants.Metrics.EmptyEventsTotal => PoolConstants.MetricTypes.Counter,
            PoolConstants.Metrics.UptimeSeconds => PoolConstants.MetricTypes.Counter,
            _ => PoolConstants.MetricTypes.Gauge
        };
    }

    /// <summary>
    /// Gets the metric description for the specified key
    /// </summary>
    /// <param name="metricKey">The metric key</param>
    /// <returns>The metric description</returns>
    private static string GetMetricDescription(string metricKey)
    {
        return metricKey switch
        {
            PoolConstants.Metrics.RetrievedTotal => "Total number of objects retrieved from the pool",
            PoolConstants.Metrics.ReturnedTotal => "Total number of objects returned to the pool",
            PoolConstants.Metrics.ActiveCurrent => "Current number of active objects",
            PoolConstants.Metrics.AvailableCurrent => "Current number of available objects in the pool",
            PoolConstants.Metrics.ActivePeak => "Peak number of active objects",
            PoolConstants.Metrics.EmptyEventsTotal => "Total number of times the pool was empty when requested",
            PoolConstants.Metrics.UtilizationPercentage => "Pool utilization as a percentage",
            PoolConstants.Metrics.HealthStatus => "Pool health status (1=healthy, 0=unhealthy)",
            PoolConstants.Metrics.UptimeSeconds => "Pool uptime in seconds",
            "pool_type" => "Type of pool (queryable)",
            _ => "Pool metric"
        };
    }

    /// <summary>
    /// Dispose the pool and clean up resources
    /// </summary>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Protected dispose method
    /// </summary>
    protected virtual void Dispose(bool disposing)
    {
        if (!Disposed && disposing)
        {
            Logger?.LogInformation(PoolConstants.Messages.DisposingQueryableobjectpoolWithActiveActiveObjectsAndAvailableAvailableObjects,
                ActiveObjects.Count, AvailableObjects.Count);

            foreach (var obj in AvailableObjects)
            {
                ObjectRetirement.Retire(obj, ObjectRetirementReason.PoolShutdown, logger: Logger);
            }

            foreach (var obj in _activeLeases.Values)
            {
                ObjectRetirement.Retire(obj, ObjectRetirementReason.PoolShutdown, logger: Logger);
            }

            AvailableObjects.Clear();
            ActiveObjects.Clear();
            _activeLeases.Clear();
            Volatile.Write(ref _availableCount, 0);
            Volatile.Write(ref _activeCount, 0);

            _availabilityWaiters.Dispose();
            Disposed = true;
        }
    }



}

