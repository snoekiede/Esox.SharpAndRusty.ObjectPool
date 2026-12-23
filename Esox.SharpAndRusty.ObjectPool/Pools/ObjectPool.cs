using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Models;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using Esox.SharpAndRusty.ObjectPool.Constants;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Metrics;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Pools;

/// <summary>
/// A threadsafe generic object pool
/// </summary>
/// <typeparam name="T">The type of object to be stored in the object pool</typeparam>
public class ObjectPool<T> : IObjectPool<T>, IPoolHealth, IPoolMetrics, IDisposable, IAsyncDisposable where T : notnull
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
    /// Asynchronous waiter queue used to notify callers waiting in <see cref="GetObjectAsync"/> without accumulating permits.
    /// </summary>
    private readonly AsyncWaiterQueue _availabilityWaiters = new();

    /// <summary>
    /// Maps each unique active lease identity to its checked-out object.
    /// Keying by lease ID guarantees distinct checkouts never collide even when T uses value equality (e.g. records or structs).
    /// </summary>
    private readonly ConcurrentDictionary<long, T> _activeLeases = new();

    /// <summary>
    /// Gets the current number of active leases in the pool.
    /// </summary>
    protected int ActiveLeaseCount => _activeLeases.Count;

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
    /// Constructor for the object pool
    /// </summary>
    /// <param name="initialObjects">The list of initialized objects. The number of available objects does not change during the lifetime of the object-pool.</param>
    public ObjectPool(List<T> initialObjects) : this(initialObjects, new PoolConfiguration<T>())
    {
    }

    /// <summary>
    /// Constructor for the object pool with configuration
    /// </summary>
    /// <param name="initialObjects">The list of initialized objects</param>
    /// <param name="configuration">Pool configuration options</param>
    /// <param name="logger">Logger instance</param>
    public ObjectPool(IEnumerable<T> initialObjects, PoolConfiguration<T>? configuration, ILogger<ObjectPool<T>>? logger = null)
        : this(initialObjects, configuration, (ILogger?)logger)
    {
    }

    /// <summary>
    /// Protected constructor allowing derived pools to supply a typed <see cref="ILogger"/>.
    /// </summary>
    protected ObjectPool(IEnumerable<T> initialObjects, PoolConfiguration<T>? configuration, ILogger? logger)
    {
        this.Configuration = configuration ?? new PoolConfiguration<T>();
        this.Logger = logger;
        this.ActiveObjects = !typeof(T).IsValueType
            ? new ConcurrentDictionary<T, byte>(ReferenceEqualityComparer<T>.Instance)
            : new ConcurrentDictionary<T, byte>();
        var collection = initialObjects.ToList();
        if (collection.Count > this.Configuration.MaxPoolSize)
        {
            throw new ArgumentException(string.Format(PoolConstants.Messages.InitialObjectsExceedMaxFormat,
                collection.Count, this.Configuration.MaxPoolSize));
        }

        this.AvailableObjects = new ConcurrentStack<T>(collection);
        this._availableCount = collection.Count;

        logger?.LogInformation(PoolConstants.Messages.ObjectpoolCreatedWithInitialcountObjectsMaxpoolsizeMaxactive,
            collection.Count, this.Configuration.MaxPoolSize, this.Configuration.MaxActiveObjects);
    }

    /// <summary>
    /// Atomically reserves an active object slot if the current count is below <see cref="PoolConfiguration{T}.MaxActiveObjects"/>.
    /// </summary>
    protected bool TryReserveActiveSlot()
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

    /// <summary>
    /// Releases a previously reserved active object slot.
    /// </summary>
    protected void ReleaseActiveSlot()
    {
        Interlocked.Decrement(ref _activeCount);
    }

    /// <summary>
    /// Atomically reserves an available pool slot if the current count is below <see cref="PoolConfiguration{T}.MaxPoolSize"/>.
    /// </summary>
    protected bool TryReserveAvailableSlot()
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

    /// <summary>
    /// Releases a previously reserved available pool slot.
    /// </summary>
    protected void ReleaseAvailableSlot()
    {
        Interlocked.Decrement(ref _availableCount);
    }

    /// <summary>
    /// Registers an acquired object with a unique lease identity.
    /// </summary>
    protected bool TryRegisterActiveLease(T item, out long leaseId)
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

    /// <summary>
    /// Atomically removes an active object only if its unique <paramref name="expectedLeaseId"/> is currently active.
    /// </summary>
    protected bool TryRemoveActiveLease(T item, long expectedLeaseId)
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
    /// Signals one waiting asynchronous caller that an object or active slot has become available.
    /// </summary>
    protected void SignalAvailability()
    {
        _availabilityWaiters.SignalOne();
    }

    /// <summary>
    /// Signals all waiting asynchronous callers that objects have become available.
    /// </summary>
    protected void SignalAllAvailability()
    {
        _availabilityWaiters.SignalAll();
    }

    /// <summary>
    /// Signals waiting callers when an object or active slot is returned.
    /// Derived pools (such as <see cref="QueryableObjectPool{T}"/>) can override to wake all waiters.
    /// </summary>
    protected virtual void SignalOnReturn()
    {
        SignalAvailability();
    }

    /// <summary>
    /// Enqueues a waiter on the shared availability waiter queue.
    /// </summary>
    internal AsyncWaiterQueue.WaiterRegistration EnqueueAvailabilityWaiter()
    {
        return _availabilityWaiters.Enqueue();
    }

    /// <summary>
    /// Returns an object from the pool. If no objects are available, an exception is thrown.
    /// </summary>
    /// <returns>A PoolModel object</returns>
    public virtual ExtendedResult<PoolModel<T>,Error> GetObject()
    {
        if (Disposed)
        {
            return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "ObjectPool has been disposed.");
        }

        Logger?.LogDebug(PoolConstants.Messages.AttemptingToGetObjectFromPoolAvailableCount, AvailableObjects.Count);

        if (!TryReserveActiveSlot())
        {
            return PoolErrorExtensions.Create(PoolErrorKind.CapacityReached,
                string.Format(PoolConstants.Messages.MaxActiveLimitFormat, Configuration.MaxActiveObjects));
        }

        var activeSlotCommitted = false;
        try
        {
            if (!this.AvailableObjects.TryPop(out var result))
            {
                statistics.IncrementPoolEmpty();
                Logger?.LogWarning(PoolConstants.Messages.PoolEmpty);

                return PoolErrorExtensions.Create(PoolErrorKind.Exhausted, PoolConstants.Messages.NoObjectsAvailable);
            }

            ReleaseAvailableSlot();

            if (TryRegisterActiveLease(result, out var leaseId))
            {
                activeSlotCommitted = true;
            }

            statistics.IncrementRetrieved();
            var activeCount = ActiveLeaseCount;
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
    /// Returns an object to the pool. If the object is not in the pool, an exception is thrown.
    /// </summary>
    /// <param name="obj">The object to be returned</param>
    public virtual ExtendedResult<Unit,Error> ReturnObject(PoolModel<T> obj)
    {
        if (Disposed)
        {
            return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "ObjectPool has been disposed.");
        }

        if (!obj.TryClaimForReturn(this, out var unwrapped, out var leaseId) ||
            !TryRemoveActiveLease(unwrapped, leaseId))
        {
            Logger?.LogWarning(PoolConstants.Messages.ObjectNotInActiveList);
            return PoolErrorExtensions.Create(PoolErrorKind.InvalidLease, PoolConstants.Messages.ObjectNotInPool);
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
                valid = ExtendedResult<Unit,Error>.Err(PoolErrorExtensions.Create(PoolErrorKind.ValidationFailed, "Validation function threw; discarding object"));
            }

            if (valid.IsFailure)
            {
                Logger?.LogWarning(PoolConstants.Messages.ValidationFailed);
                RetireObject(unwrapped, ObjectRetirementReason.ValidationFailed);
                SignalOnReturn();
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = ActiveLeaseCount;
                statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
                return PoolErrorExtensions.Create(PoolErrorKind.ValidationFailed, PoolConstants.Messages.ValidationFailed);
            }
        }

        // Atomically reserve an available slot to enforce MaxPoolSize
        if (!TryReserveAvailableSlot())
        {
            Logger?.LogDebug(PoolConstants.Messages.PoolAtMaxSize);
            RetireObject(unwrapped, ObjectRetirementReason.MaxPoolSizeExceeded);
            SignalOnReturn();
            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            return PoolErrorExtensions.Create(PoolErrorKind.CapacityReached, PoolConstants.Messages.PoolAtMaxSize);
        }

        this.AvailableObjects.Push(unwrapped);
        SignalOnReturn();

        statistics.IncrementReturned();
        statistics.CurrentActiveObjects = ActiveLeaseCount;
        statistics.CurrentAvailableObjects = this.AvailableObjects.Count;

        Logger?.LogDebug(PoolConstants.Messages.ObjectReturnedToPoolActiveAvailable,
            ActiveObjects.Count, AvailableObjects.Count);
        return Unit.Value;
    }

    /// <summary>
    /// Asynchronously returns an object to the pool with async validation support
    /// </summary>
    /// <param name="obj">The object to be returned</param>
    public virtual async ValueTask<ExtendedResult<Unit, Error>> ReturnObjectAsync(PoolModel<T> obj)
    {
        if (Disposed)
        {
            return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Object is disposed");
        }

        if (!obj.TryClaimForReturn(this, out var unwrapped, out var leaseId) ||
            !TryRemoveActiveLease(unwrapped, leaseId))
        {
            Logger?.LogWarning(PoolConstants.Messages.ObjectNotInActiveList);
            return PoolErrorExtensions.Create(PoolErrorKind.InvalidLease, PoolConstants.Messages.ObjectNotInPool);
        }

        ReleaseActiveSlot();

        // Async validation takes precedence
        if (Configuration is { ValidateOnReturn: true, AsyncValidationFunction: not null })
        {
            ExtendedResult<Unit, Error> isValid;
            try
            {
                isValid = await Configuration.AsyncValidationFunction(unwrapped).ConfigureAwait(false); 
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                Logger?.LogError(ex, "Async validation function threw; discarding object");
                isValid = ExtendedResult<Unit, Error>.Err(PoolErrorExtensions.Create(PoolErrorKind.ValidationFailed, "Async validation function threw; discarding object"));
            }

            if (isValid.IsFailure)
            {
                Logger?.LogWarning(PoolConstants.Messages.ValidationFailed);
                await RetireObjectAsync(unwrapped, ObjectRetirementReason.ValidationFailed).ConfigureAwait(false);
                SignalOnReturn();
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = ActiveLeaseCount;
                statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
                return PoolErrorExtensions.Create(PoolErrorKind.ValidationFailed, PoolConstants.Messages.ValidationFailed);
            }
        }
        // Fall back to sync validation if no async validation
        else if (Configuration is { ValidateOnReturn: true, ValidationFunction: not null })
        {
            ExtendedResult<Unit, Error> valid;
            try { valid = Configuration.ValidationFunction(unwrapped); }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                Logger?.LogError(ex, "Validation function threw; discarding object");
                valid = ExtendedResult<Unit, Error>.Err(PoolErrorExtensions.Create(PoolErrorKind.ValidationFailed, "Validation function threw; discarding object"));
            }

            if (valid.IsFailure)
            {
                Logger?.LogWarning(PoolConstants.Messages.ValidationFailed);
                await RetireObjectAsync(unwrapped, ObjectRetirementReason.ValidationFailed).ConfigureAwait(false);
                SignalOnReturn();
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = ActiveLeaseCount;
                statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
                return PoolErrorExtensions.Create(PoolErrorKind.ValidationFailed, PoolConstants.Messages.ValidationFailed);
            }
        }

        // Atomically reserve an available slot to enforce MaxPoolSize
        if (!TryReserveAvailableSlot())
        {
            Logger?.LogDebug(PoolConstants.Messages.PoolAtMaxSize);
            await RetireObjectAsync(unwrapped, ObjectRetirementReason.MaxPoolSizeExceeded).ConfigureAwait(false);
            SignalOnReturn();
            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            return PoolErrorExtensions.Create(PoolErrorKind.CapacityReached, PoolConstants.Messages.PoolAtMaxSize);
        }

        this.AvailableObjects.Push(unwrapped);
        SignalOnReturn();

        statistics.IncrementReturned();
        statistics.CurrentActiveObjects = ActiveLeaseCount;
        statistics.CurrentAvailableObjects = this.AvailableObjects.Count;

        Logger?.LogDebug(PoolConstants.Messages.ObjectReturnedToPoolActiveAvailable,
            ActiveObjects.Count, AvailableObjects.Count);
        return Unit.Value;
    }

    /// <summary>
    /// Gets the number of available objects in the pool
    /// </summary>
    public int AvailableObjectCount => AvailableObjects.Count;

    /// <summary>
    /// Gets the current pool statistics
    /// </summary>
    public PoolStatistics Statistics
    {
        get
        {
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = this.AvailableObjects.Count;
            return statistics;
        }
    }

    #region IPoolHealth Implementation

    /// <summary>
    /// Checks if the pool is healthy
    /// </summary>
    public bool IsHealthy
    {
        get
        {
            var utilizationPct = UtilizationPercentage;
            var hasAvailableObjects = AvailableObjects.Count > 0;
            var notOverCapacity = ActiveLeaseCount < Configuration.MaxActiveObjects;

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

            return (double)ActiveLeaseCount / totalCapacity * 100.0;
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
                    [PoolConstants.Diagnostics.CurrentActive] = ActiveLeaseCount,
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

    #endregion

    /// <summary>
    /// Asynchronously get an object from the pool
    /// </summary>
    /// <param name="timeout">Maximum time to wait for an object</param>
    /// <param name="cancellationToken">Cancellation token</param>
    /// <returns>A poolmodel</returns>
    public async Task<ExtendedResult<PoolModel<T>, Error>> GetObjectAsync(TimeSpan timeout = default, CancellationToken cancellationToken = default)
    {
        if (Disposed)
        {
            return ExtendedResult<PoolModel<T>, Error>.Err(PoolErrorExtensions.Create(PoolErrorKind.Disposed, "ObjectPool has been disposed"));
        }

        var effectiveTimeout = timeout == TimeSpan.Zero ? Configuration.DefaultTimeout : timeout;

        Logger?.LogDebug("Starting async object retrieval with timeout: {Timeout}", effectiveTimeout);
        var poolModel = GetObject();
        // Try once without waiting before entering the waiter loop.
        if (poolModel.IsSuccess)
        {
            Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalSuccess);
            return poolModel;
        }

        // Only wait for transient availability failures (Exhausted, CapacityReached);
        // return terminal/non-retryable errors (e.g. CircuitBreakerOpen, FactoryFailure, Disposed) immediately.
        if (poolModel.TryGetError(out var initialError) && !initialError.IsRetryableInAsyncWait())
        {
            return poolModel;
        }

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(effectiveTimeout);

        while (true)
        {
            if (Disposed)
            {
                return ExtendedResult<PoolModel<T>, Error>.Err(PoolErrorExtensions.Create(PoolErrorKind.Disposed, "ObjectPool has been disposed"));
            }

            // Enqueue waiter before re-checking to prevent lost wakeups.
            var waiter = _availabilityWaiters.Enqueue();

            poolModel = GetObject();
            if (poolModel.IsSuccess)
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalSuccess);
                return poolModel;
            }

            if (poolModel.TryGetError(out var retryError) && !retryError.IsRetryableInAsyncWait())
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                return poolModel;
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
                // Inner timeout CTS fired.
                Logger?.LogWarning(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout);
                return PoolErrorExtensions.Create(PoolErrorKind.Timeout, string.Format(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout));
            }

            if (!signalled)
            {
                return ExtendedResult<PoolModel<T>, Error>.Err(PoolErrorExtensions.Create(PoolErrorKind.Disposed, "ObjectPool has been disposed"));
            }

            cancellationToken.ThrowIfCancellationRequested();
            poolModel = GetObject();
            if (poolModel.IsSuccess)
            {
                Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalSuccess);
                return poolModel;
            }

            if (poolModel.TryGetError(out var postWaitError) && !postWaitError.IsRetryableInAsyncWait())
            {
                return poolModel;
            }
            // Another thread consumed the object; loop and re-enqueue.
        }
    }

    #region IPoolMetrics Implementation

    /// <summary>
    /// Export metrics with tags/labels for dimensional monitoring
    /// </summary>
    public virtual Dictionary<string, object> ExportMetrics(Dictionary<string, string>? tags = null)
    {
        var metrics = new Dictionary<string, object>
        {
            [PoolConstants.Metrics.RetrievedTotal] = statistics.TotalObjectsRetrieved,
            [PoolConstants.Metrics.ReturnedTotal] = statistics.TotalObjectsReturned,
            [PoolConstants.Metrics.ActiveCurrent] = ActiveLeaseCount,
            [PoolConstants.Metrics.AvailableCurrent] = AvailableObjects.Count,
            [PoolConstants.Metrics.ActivePeak] = statistics.PeakActiveObjects,
            [PoolConstants.Metrics.EmptyEventsTotal] = statistics.PoolEmptyCount,
            [PoolConstants.Metrics.UtilizationPercentage] = UtilizationPercentage,
            [PoolConstants.Metrics.HealthStatus] = IsHealthy ? 1 : 0,
            [PoolConstants.Metrics.MaxSize] = Configuration.MaxPoolSize == int.MaxValue ? -1 : Configuration.MaxPoolSize,
            [PoolConstants.Metrics.MaxActive] = Configuration.MaxActiveObjects == int.MaxValue ? -1 : Configuration.MaxActiveObjects,
            [PoolConstants.Metrics.StartTime] = statistics.StatisticsStartTime,
            [PoolConstants.Metrics.UptimeSeconds] = (DateTime.UtcNow - statistics.StatisticsStartTime).TotalSeconds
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
        statistics.Reset(ActiveLeaseCount, AvailableObjects.Count);
    }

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
            _ => "Pool metric"
        };
    }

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

    #endregion

    #region IDisposable and IAsyncDisposable Implementation

    /// <summary>
    /// Asynchronously disposes the object pool and all pooled objects.
    /// Prefers IAsyncDisposable over IDisposable when available.
    /// </summary>
    public virtual async ValueTask DisposeAsync()
    {
        if (Disposed)
            return;

        Logger?.LogInformation("Asynchronously disposing ObjectPool with {Active} active objects and {Available} available objects",
            ActiveObjects.Count, AvailableObjects.Count);

        // Dispose available objects
        foreach (var obj in AvailableObjects)
        {
            await RetireObjectAsync(obj, ObjectRetirementReason.PoolShutdown).ConfigureAwait(false);
        }

        // Dispose active objects
        foreach (var obj in _activeLeases.Values)
        {
            await RetireObjectAsync(obj, ObjectRetirementReason.PoolShutdown).ConfigureAwait(false);
        }

        AvailableObjects.Clear();
        ActiveObjects.Clear();
        _activeLeases.Clear();
        Volatile.Write(ref _availableCount, 0);
        Volatile.Write(ref _activeCount, 0);

        _availabilityWaiters.Dispose();
        Disposed = true;
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Synchronously retires an object via the centralized retirement pipeline.
    /// </summary>
    internal virtual void RetireObject(T obj, ObjectRetirementReason reason)
    {
        ObjectRetirement.Retire(obj, reason, logger: Logger);
    }

    /// <summary>
    /// Asynchronously retires an object via the centralized retirement pipeline.
    /// </summary>
    internal virtual ValueTask RetireObjectAsync(T obj, ObjectRetirementReason reason)
    {
        return ObjectRetirement.RetireAsync(
            obj,
            reason,
            useAsyncDisposal: Configuration.UseAsyncDisposal,
            logger: Logger);
    }

    /// <summary>
    /// Helper method to dispose an object, preferring async disposal if available
    /// </summary>
    protected virtual ValueTask DisposeObjectAsync(T obj)
    {
        return ObjectRetirement.RetireAsync(
            obj,
            ObjectRetirementReason.PoolShutdown,
            useAsyncDisposal: Configuration.UseAsyncDisposal,
            logger: Logger);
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
            Logger?.LogInformation("Disposing ObjectPool with {Active} active objects and {Available} available objects",
                ActiveObjects.Count, AvailableObjects.Count);

            foreach (var obj in AvailableObjects)
            {
                RetireObject(obj, ObjectRetirementReason.PoolShutdown);
            }

            foreach (var obj in _activeLeases.Values)
            {
                RetireObject(obj, ObjectRetirementReason.PoolShutdown);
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

    #endregion
}


