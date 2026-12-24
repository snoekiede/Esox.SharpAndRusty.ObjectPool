using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Models;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using Esox.SharpAndRusty.ObjectPool.Constants;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Metrics;
using Esox.SharpAndRusty.ObjectPool.Policies;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Pools;

/// <summary>
/// A threadsafe generic object pool
/// </summary>
/// <typeparam name="T">The type of object to be stored in the object pool</typeparam>
public class ObjectPool<T> : IObjectPool<T>, IPoolHealth, IPoolMetrics, IDisposable, IAsyncDisposable where T : notnull
{
    /// <summary>
    /// A concurrent stack of available objects for efficient O(1) operations (used directly for default LIFO policy)
    /// </summary>
    protected ConcurrentStack<T> AvailableObjects;

    /// <summary>
    /// Optional non-LIFO pooling policy backing available object storage when configured via
    /// <see cref="PoolConfiguration{T}.PoolingPolicyType"/>. <c>null</c> for default LIFO to preserve
    /// the zero-overhead <see cref="ConcurrentStack{T}"/> fast path.
    /// </summary>
    private readonly IPoolingPolicy<T>? _poolingPolicy;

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
    /// Optional internal test seam invoked immediately after a waiter receives a successful notification
    /// and before post-notification cancellation/timeout checks and acquisition. Receives the linked timeout
    /// source so tests can trigger the timeout path deterministically. Always <c>null</c> in production.
    /// </summary>
    internal Action<CancellationTokenSource>? OnAfterWaiterSignalledForTesting { get; set; }

    /// <summary>
    /// Monotonic clock provider used by <see cref="AcquisitionDeadline"/> in <see cref="GetObjectAsync"/>
    /// and derived pools. Defaults to <see cref="TimeProvider.System"/> (zero-allocation Stopwatch).
    /// </summary>
    internal TimeProvider TimeProvider { get; set; } = TimeProvider.System;

    /// <summary>
    /// Reference-type ownership states tracked in <see cref="_ownedReferences"/>:
    /// <list type="bullet">
    /// <item><description><see cref="ReferenceStateAvailable"/> (0): Idle in <see cref="AvailableObjects"/>.</description></item>
    /// <item><description><see cref="ReferenceStateActive"/> (1): Exclusively leased to a single <see cref="PoolModel{T}"/>.</description></item>
    /// <item><description><see cref="ReferenceStateInFlight"/> (2): Undergoing factory initialization, warm-up, validation, return, or retirement.</description></item>
    /// </list>
    /// </summary>
    private const byte ReferenceStateAvailable = 0;
    private const byte ReferenceStateActive = 1;
    private const byte ReferenceStateInFlight = 2;

    /// <summary>
    /// Tracks all reference-type instances currently owned by the pool across their entire lifecycle
    /// (available, actively leased, validating, returning, or retiring). Null for value types.
    /// Consolidates reference ownership and exclusive active lease enforcement into a single dictionary
    /// with zero steady-state allocations on acquire/return via atomic <c>TryUpdate</c> transitions.
    /// </summary>
    private readonly ConcurrentDictionary<T, byte>? _ownedReferences;

    /// <summary>
    /// Cached capacity-reached error for <see cref="PoolConfiguration{T}.MaxActiveObjects"/> to avoid
    /// per-failure string formatting and metadata allocations.
    /// </summary>
    protected readonly Error MaxActiveReachedError;

    /// <summary>
    /// Gets the current number of committed active leases in the pool in O(1) without locking.
    /// Distinct from <see cref="_activeCount"/> (which includes in-flight active capacity reservations).
    /// </summary>
    protected int ActiveLeaseCount => Volatile.Read(ref _committedActiveLeaseCount);

    /// <summary>
    /// Monotonically increasing counter for generating unique lease identities.
    /// </summary>
    private long _nextLeaseId;

    /// <summary>
    /// Atomically tracked count of reserved active capacity slots for enforcing <see cref="PoolConfiguration{T}.MaxActiveObjects"/>.
    /// Includes both committed active leases and in-flight acquisitions that have not yet committed or rolled back.
    /// </summary>
    private int _activeCount;

    /// <summary>
    /// Atomically tracked count of committed active leases currently held by consumers.
    /// Incremented only upon successful lease registration and decremented only upon lease return claim.
    /// </summary>
    private int _committedActiveLeaseCount;

    /// <summary>
    /// Atomically tracked count of reserved available capacity slots for enforcing <see cref="PoolConfiguration{T}.MaxPoolSize"/>.
    /// </summary>
    private int _availableCount;

    /// <summary>
    /// Atomically tracked count of published available objects currently stored in <see cref="AvailableObjects"/>.
    /// Provides O(1) availability counts without traversing <see cref="ConcurrentStack{T}"/>.
    /// </summary>
    private int _publishedAvailableCount;

    private const int LifecycleRunning = 0;
    private const int LifecycleDisposingSync = 1;
    private const int LifecycleDisposingAsync = 2;
    private const int LifecycleDisposed = 3;

    /// <summary>
    /// Explicit atomic lifecycle state encoding both the lifecycle phase and whether shutdown
    /// was initiated synchronously or asynchronously in a single atomic word.
    /// Transitions monotonically: Running (0) -> DisposingSync (1) | DisposingAsync (2) -> Disposed (3).
    /// </summary>
    private int _lifecycleState = LifecycleRunning;

    /// <summary>
    /// Signals completion of the primary shutdown sequence so concurrent <see cref="DisposeAsync"/> callers
    /// can asynchronously await shutdown completion without busy waiting.
    /// </summary>
    private readonly TaskCompletionSource _shutdownCompletedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// Signals completion of synchronous shutdown for concurrent <see cref="Dispose()"/> callers
    /// without introducing sync-over-async deadlocks.
    /// </summary>
    private readonly ManualResetEventSlim _shutdownSyncCompletedEvent = new(false);

    /// <summary>
    /// Managed thread ID of the synchronous shutdown initiator, used alongside <see cref="_currentShutdownOperationId"/>
    /// to avoid re-entrant self-deadlock.
    /// </summary>
    private int _shutdownThreadId = -1;

    /// <summary>
    /// Per-pool-instance logical operation identity set while this pool's shutdown sequence is executing.
    /// Matched against <see cref="_activeShutdownOperationId"/> so stale inherited <see cref="AsyncLocal{T}"/>
    /// values in detached child tasks cannot be misclassified as active reentrancy after shutdown completes.
    /// </summary>
    private readonly AsyncLocal<long> _currentShutdownOperationId = new();
    private long _nextShutdownOperationId;
    private long _activeShutdownOperationId;

    /// <summary>
    /// Gets the current internal lifecycle state of the pool.
    /// </summary>
    internal PoolLifecycleState LifecycleState => Volatile.Read(ref _lifecycleState) switch
    {
        LifecycleRunning => PoolLifecycleState.Running,
        LifecycleDisposed => PoolLifecycleState.Disposed,
        _ => PoolLifecycleState.Disposing
    };

    /// <summary>
    /// Returns <c>true</c> once shutdown has started (<see cref="PoolLifecycleState.Disposing"/> or <see cref="PoolLifecycleState.Disposed"/>).
    /// </summary>
    protected bool IsShuttingDownOrDisposed => Volatile.Read(ref _lifecycleState) != LifecycleRunning;

    /// <summary>
    /// Flag to track if the pool has started shutting down or been disposed. Volatile ensures cross-thread visibility.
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
        this.MaxActiveReachedError = PoolErrorExtensions.Create(
            PoolErrorKind.CapacityReached,
            string.Format(PoolConstants.Messages.MaxActiveLimitFormat, this.Configuration.MaxActiveObjects));
        this.ActiveObjects = !typeof(T).IsValueType
            ? new ConcurrentDictionary<T, byte>(ReferenceEqualityComparer<T>.Instance)
            : new ConcurrentDictionary<T, byte>();
        this._ownedReferences = !typeof(T).IsValueType
            ? new ConcurrentDictionary<T, byte>(ReferenceEqualityComparer<T>.Instance)
            : null;
        var collection = initialObjects.ToList();
        if (collection.Count > this.Configuration.MaxPoolSize)
        {
            throw new ArgumentException(string.Format(PoolConstants.Messages.InitialObjectsExceedMaxFormat,
                collection.Count, this.Configuration.MaxPoolSize));
        }

        if (this._ownedReferences is not null)
        {
            foreach (var item in collection)
            {
                if (!this._ownedReferences.TryAdd(item, ReferenceStateAvailable))
                {
                    throw new ArgumentException(
                        "Initial objects collection contains duplicate reference instances. Each pooled reference instance must be unique.",
                        nameof(initialObjects));
                }
            }
        }

        if (this.Configuration.PoolingPolicyType != PoolingPolicyType.Lifo)
        {
            Func<T, int>? prioritySelector = this.Configuration.PrioritySelector switch
            {
                null => null,
                Func<T, int> typed => typed,
                Func<object, int> untyped => item => untyped(item),
                var invalid => throw new ArgumentException(
                    $"PrioritySelector must be of type Func<{typeof(T).Name}, int> or Func<object, int>, but was {invalid.GetType().Name}.",
                    nameof(configuration))
            };

            this._poolingPolicy = PoolingPolicyFactory.Create<T>(
                this.Configuration.PoolingPolicyType,
                prioritySelector);
            foreach (var item in collection)
            {
                this._poolingPolicy.Add(item);
            }
            this.AvailableObjects = new ConcurrentStack<T>();
        }
        else
        {
            this.AvailableObjects = new ConcurrentStack<T>(collection);
        }

        this._availableCount = collection.Count;
        this._publishedAvailableCount = collection.Count;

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
    /// Atomically pops an available object from the backing store (<see cref="AvailableObjects"/> or the
    /// configured <see cref="IPoolingPolicy{T}"/>) and updates the O(1) published counter.
    /// </summary>
    protected bool TryPopAvailable(out T item)
    {
        if (_poolingPolicy is not null)
        {
            if (_poolingPolicy.TryTake(out var taken) && taken is not null)
            {
                item = taken;
                Interlocked.Decrement(ref _publishedAvailableCount);
                return true;
            }

            item = default!;
            return false;
        }

        if (this.AvailableObjects.TryPop(out item!))
        {
            Interlocked.Decrement(ref _publishedAvailableCount);
            return true;
        }

        return false;
    }

    /// <summary>
    /// Transitions a pool-owned reference-type resource to <see cref="ReferenceStateAvailable"/>,
    /// adds it to the backing store (<see cref="AvailableObjects"/> or the configured <see cref="IPoolingPolicy{T}"/>),
    /// and updates the O(1) published counter.
    /// </summary>
    protected void PushAvailable(T item)
    {
        if (!TryPushAvailable(item, out var publishException))
        {
            throw publishException!;
        }
    }

    /// <summary>
    /// Attempts to publish <paramref name="item"/> into the backing store without leaking ownership
    /// or capacity counters if a user-provided policy callback (such as a priority selector) throws.
    /// On failure, the caller retains ownership of <paramref name="item"/> in <see cref="ReferenceStateInFlight"/>
    /// and must release its available capacity reservation and retire the item.
    /// </summary>
    protected bool TryPushAvailable(T item, out Exception? publishException)
    {
        if (_poolingPolicy is not null)
        {
            try
            {
                _poolingPolicy.Add(item);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                publishException = ex;
                return false;
            }
        }
        else
        {
            this.AvailableObjects.Push(item);
        }

        // Transition reference ownership after publication succeeds. If a concurrent consumer already
        // popped and registered this item while it was in ReferenceStateInFlight, TryUpdate is a no-op.
        _ownedReferences?.TryUpdate(item, ReferenceStateAvailable, ReferenceStateInFlight);
        Interlocked.Increment(ref _publishedAvailableCount);
        publishException = null;
        return true;
    }

    /// <summary>
    /// Restores a contiguous range of already-available items temporarily popped during a scan
    /// back into the backing store and updates the O(1) published counter.
    /// If a policy callback throws for an individual item, that item's available reservation is
    /// released, the item is conservatively retired once, and restoration continues for all remaining items.
    /// </summary>
    protected void PushAvailableRange(T[] items, int startIndex, int count)
    {
        if (count <= 0)
        {
            return;
        }

        if (_poolingPolicy is not null)
        {
            var published = 0;
            for (var i = 0; i < count; i++)
            {
                var item = items[startIndex + i];
                try
                {
                    _poolingPolicy.Add(item);
                    published++;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    Logger?.LogError(ex, "Pooling policy failed while restoring available object; conservatively retiring resource.");
                    ReleaseAvailableSlot();
                    RetireObject(item, ObjectRetirementReason.PoolShutdown);
                }
            }

            if (published > 0)
            {
                Interlocked.Add(ref _publishedAvailableCount, published);
            }
        }
        else
        {
            this.AvailableObjects.PushRange(items, startIndex, count);
            Interlocked.Add(ref _publishedAvailableCount, count);
        }
    }

    /// <summary>
    /// Returns <c>true</c> when the configured pooling policy is queue-ordered (FIFO, RoundRobin, or LRU)
    /// and temporarily popped items should be restored in pop order rather than reversed.
    /// </summary>
    protected bool IsQueueOrderedPolicy =>
        Configuration.PoolingPolicyType is PoolingPolicyType.Fifo
            or PoolingPolicyType.RoundRobin
            or PoolingPolicyType.LeastRecentlyUsed;

    /// <summary>
    /// Restores a contiguous range of items that were temporarily popped (in pop order) during a
    /// predicate scan or eviction pass, preserving policy-appropriate relative ordering:
    /// reverses for LIFO stacks, and restores in pop order without reversing for FIFO, RoundRobin,
    /// LRU, and Priority policies.
    /// </summary>
    protected void RestoreAvailableRange(T[] items, int startIndex, int count)
    {
        if (count <= 0)
        {
            return;
        }

        if (_poolingPolicy is null)
        {
            // LIFO stack: reverse pop order so items[startIndex] returns to the top of the stack.
            Array.Reverse(items, startIndex, count);
            this.AvailableObjects.PushRange(items, startIndex, count);
            Interlocked.Add(ref _publishedAvailableCount, count);
            return;
        }

        PushAvailableRange(items, startIndex, count);
    }

    /// <summary>
    /// Enumerates a point-in-time snapshot of currently available objects from either the configured
    /// <see cref="IPoolingPolicy{T}"/> or <see cref="AvailableObjects"/>.
    /// </summary>
    protected IEnumerable<T> EnumerateAvailableObjects()
    {
        return _poolingPolicy is not null ? _poolingPolicy.GetAll() : this.AvailableObjects;
    }

    /// <summary>
    /// Atomically claims pool-wide ownership of a newly created reference-type instance in
    /// <see cref="ReferenceStateInFlight"/>. Always returns <c>true</c> for value types.
    /// </summary>
    protected bool TryClaimReferenceOwnership(T item)
    {
        return _ownedReferences is null || _ownedReferences.TryAdd(item, ReferenceStateInFlight);
    }

    /// <summary>
    /// Releases pool-wide ownership of a retired reference-type instance so it is not retained in memory.
    /// </summary>
    protected void ReleaseReferenceOwnership(T item)
    {
        _ownedReferences?.TryRemove(item, out _);
    }

    /// <summary>
    /// Registers an acquired object with a unique lease identity and enforces exclusive active
    /// ownership for reference-type instances via atomic state transition in <see cref="_ownedReferences"/>.
    /// </summary>
    protected bool TryRegisterActiveLease(T item, out long leaseId)
    {
        if (_ownedReferences is not null)
        {
            if (!_ownedReferences.TryUpdate(item, ReferenceStateActive, ReferenceStateAvailable) &&
                !_ownedReferences.TryUpdate(item, ReferenceStateActive, ReferenceStateInFlight))
            {
                leaseId = 0;
                return false;
            }
        }

        leaseId = Interlocked.Increment(ref _nextLeaseId);
        Interlocked.Increment(ref _committedActiveLeaseCount);
        return true;
    }

    /// <summary>
    /// Atomically transitions an active lease to <see cref="ReferenceStateInFlight"/> for return/validation/retirement.
    /// Uniqueness and single-claim semantics for <paramref name="expectedLeaseId"/> are enforced by
    /// <see cref="PoolModel{T}.TryClaimForReturn"/> prior to calling this method.
    /// </summary>
    protected bool TryRemoveActiveLease(T item, long expectedLeaseId)
    {
        if (expectedLeaseId == 0)
        {
            return false;
        }

        if (_ownedReferences is not null &&
            !_ownedReferences.TryUpdate(item, ReferenceStateInFlight, ReferenceStateActive))
        {
            return false;
        }

        Interlocked.Decrement(ref _committedActiveLeaseCount);
        return true;
    }

    /// <summary>
    /// Signals one waiting asynchronous caller that a pooled resource has become available.
    /// </summary>
    protected void SignalAvailability()
    {
        _availabilityWaiters.SignalOne(WaiterInterest.ResourceAvailable | WaiterInterest.CapacityAvailable);
    }

    /// <summary>
    /// Signals all waiting asynchronous callers that pooled resources have become available.
    /// </summary>
    protected void SignalAllAvailability()
    {
        _availabilityWaiters.SignalAll(WaiterInterest.ResourceAvailable | WaiterInterest.CapacityAvailable);
    }

    /// <summary>
    /// Signals one waiter blocked on <see cref="PoolErrorKind.CapacityReached"/> that an active slot
    /// has been released (without waking waiters blocked solely on an empty pool).
    /// </summary>
    protected void SignalCapacityAvailable()
    {
        _availabilityWaiters.SignalOne(WaiterInterest.CapacityAvailable);
    }

    /// <summary>
    /// Signals waiters that raced with a concurrent query scan that temporarily removed items have been restored.
    /// </summary>
    protected void SignalScanRestored()
    {
        _availabilityWaiters.SignalAll(WaiterInterest.ScanRestored);
    }

    /// <summary>
    /// Signals waiting callers when an object is returned to <see cref="AvailableObjects"/>.
    /// Derived pools (such as <see cref="QueryableObjectPool{T}"/>) can override to wake all waiters.
    /// </summary>
    protected virtual void SignalOnReturn()
    {
        SignalAvailability();
    }

    /// <summary>
    /// Returns <c>true</c> if a concurrent predicate scan currently holds temporarily popped objects.
    /// </summary>
    protected virtual bool HasActiveScanContention() => false;

    /// <summary>
    /// Enqueues a waiter on the shared availability waiter queue with the specified interest mask.
    /// </summary>
    internal AsyncWaiterQueue.WaiterRegistration EnqueueAvailabilityWaiter(WaiterInterest interest)
    {
        return _availabilityWaiters.Enqueue(interest);
    }

    /// <summary>
    /// Computes the <see cref="WaiterInterest"/> mask corresponding to a retryable acquisition failure.
    /// </summary>
    internal static WaiterInterest GetWaiterInterest(Error error, bool sawScanContention = false)
    {
        var interest = error.TryGetPoolErrorKind(out var kind) && kind == PoolErrorKind.CapacityReached
            ? WaiterInterest.CapacityAvailable | WaiterInterest.ResourceAvailable
            : WaiterInterest.ResourceAvailable;

        if (sawScanContention)
        {
            interest |= WaiterInterest.ScanRestored;
        }

        return interest;
    }

    /// <summary>
    /// Retrieves an object from the pool, returning a failure <see cref="ExtendedResult{T, TError}"/>
    /// tagged with <see cref="PoolErrorKind"/> if the pool is empty, at active capacity, or disposed.
    /// </summary>
    /// <returns>An <see cref="ExtendedResult{T, TError}"/> containing the leased <see cref="PoolModel{T}"/> or an <see cref="Error"/>.</returns>
    public virtual ExtendedResult<PoolModel<T>,Error> GetObject()
    {
        if (IsShuttingDownOrDisposed)
        {
            return PoolErrorExtensions.PoolDisposedError;
        }

        if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
        {
            Logger.LogDebug(PoolConstants.Messages.AttemptingToGetObjectFromPoolAvailableCount, AvailableObjectCount);
        }

        if (!TryReserveActiveSlot())
        {
            return MaxActiveReachedError;
        }

        var activeSlotCommitted = false;
        try
        {
            if (IsShuttingDownOrDisposed)
            {
                return PoolErrorExtensions.PoolDisposedError;
            }

            if (!TryPopAvailable(out var result))
            {
                statistics.IncrementPoolEmpty();
                Logger?.LogWarning(PoolConstants.Messages.PoolEmpty);

                return PoolErrorExtensions.NoObjectsAvailableError;
            }

            ReleaseAvailableSlot();

            if (IsShuttingDownOrDisposed)
            {
                RetireObject(result, ObjectRetirementReason.PoolShutdown);
                return PoolErrorExtensions.PoolDisposedError;
            }

            if (!TryRegisterActiveLease(result, out var leaseId))
            {
                return PoolErrorExtensions.DuplicateActiveLeaseError;
            }

            // Re-check after registering the lease so no acquisition can succeed once shutdown begins.
            if (IsShuttingDownOrDisposed)
            {
                if (TryRemoveActiveLease(result, leaseId))
                {
                    RetireObject(result, ObjectRetirementReason.PoolShutdown);
                }
                return PoolErrorExtensions.PoolDisposedError;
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
                Logger.LogDebug(PoolConstants.Messages.ObjectRetrievedFromPoolActiveAvailable,
                    activeCount, availableCount);
            }

            return new PoolModel<T>(result, this, leaseId);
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

    

    /// <summary>
    /// Synchronously returns a leased object to the pool, returning a failure <see cref="ExtendedResult{T, TError}"/>
    /// tagged with <see cref="PoolErrorKind"/> if the lease is invalid, fails validation, or exceeds <see cref="PoolConfiguration{T}.MaxPoolSize"/>.
    /// </summary>
    /// <param name="obj">The leased <see cref="PoolModel{T}"/> to return.</param>
    public virtual ExtendedResult<Unit,Error> ReturnObject(PoolModel<T> obj)
    {
        if (!obj.TryClaimForReturn(this, out var unwrapped, out var leaseId) ||
            !TryRemoveActiveLease(unwrapped, leaseId))
        {
            if (IsShuttingDownOrDisposed)
            {
                return PoolErrorExtensions.PoolDisposedError;
            }

            Logger?.LogWarning(PoolConstants.Messages.ObjectNotInActiveList);
            return PoolErrorExtensions.InvalidLeaseError;
        }

        ReleaseActiveSlot();

        // Outstanding lease returned during or after shutdown: retire it instead of reintroducing it to the pool.
        if (IsShuttingDownOrDisposed)
        {
            RetireObject(unwrapped, ObjectRetirementReason.PoolShutdown);
            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = AvailableObjectCount;
            return Unit.Value;
        }

        // Validate object if configured
        if (Configuration is { ValidateOnReturn: true, ValidationFunction: not null })
        {
            ExtendedResult<Unit,Error> valid;
            try { valid = Configuration.ValidationFunction(unwrapped); }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                Logger?.LogError(ex, "Validation function threw; discarding object");
                valid = ExtendedResult<Unit,Error>.Err(PoolErrorExtensions.ValidationFailedError);
            }

            if (valid.IsFailure)
            {
                Logger?.LogWarning(PoolConstants.Messages.ValidationFailed);
                RetireObject(unwrapped, ObjectRetirementReason.ValidationFailed);
                SignalCapacityAvailable();
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = ActiveLeaseCount;
                statistics.CurrentAvailableObjects = AvailableObjectCount;
                return PoolErrorExtensions.ValidationFailedError;
            }
        }

        // Re-check after validation in case shutdown began while validation was executing.
        if (IsShuttingDownOrDisposed)
        {
            RetireObject(unwrapped, ObjectRetirementReason.PoolShutdown);
            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = AvailableObjectCount;
            return Unit.Value;
        }

        // Atomically reserve an available slot to enforce MaxPoolSize
        if (!TryReserveAvailableSlot())
        {
            Logger?.LogDebug(PoolConstants.Messages.PoolAtMaxSize);
            RetireObject(unwrapped, ObjectRetirementReason.MaxPoolSizeExceeded);
            SignalCapacityAvailable();
            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = AvailableObjectCount;
            return PoolErrorExtensions.PoolAtMaxSizeError;
        }

        if (!TryPushAvailable(unwrapped, out var publishException))
        {
            Logger?.LogError(publishException, "Pooling policy failed during return; conservatively retiring resource.");
            ReleaseAvailableSlot();
            RetireObject(unwrapped, ObjectRetirementReason.PoolShutdown);
            if (!IsShuttingDownOrDisposed)
            {
                SignalCapacityAvailable();
            }

            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = AvailableObjectCount;
            return Error.New($"Pooling policy failed during return: {publishException!.Message}", ErrorKind.InvalidOperation);
        }

        if (IsShuttingDownOrDisposed)
        {
            DrainAvailableObjects();
        }
        else
        {
            SignalOnReturn();
        }

        statistics.IncrementReturned();
        var activeAfterReturn = ActiveLeaseCount;
        var availableAfterReturn = AvailableObjectCount;
        statistics.CurrentActiveObjects = activeAfterReturn;
        statistics.CurrentAvailableObjects = availableAfterReturn;

        if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
        {
            Logger.LogDebug(PoolConstants.Messages.ObjectReturnedToPoolActiveAvailable,
                activeAfterReturn, availableAfterReturn);
        }
        return Unit.Value;
    }

    /// <summary>
    /// Asynchronously returns an object to the pool with async validation support
    /// </summary>
    /// <param name="obj">The object to be returned</param>
    public virtual async ValueTask<ExtendedResult<Unit, Error>> ReturnObjectAsync(PoolModel<T> obj)
    {
        if (!obj.TryClaimForReturn(this, out var unwrapped, out var leaseId) ||
            !TryRemoveActiveLease(unwrapped, leaseId))
        {
            if (IsShuttingDownOrDisposed)
            {
                return PoolErrorExtensions.PoolDisposedError;
            }

            Logger?.LogWarning(PoolConstants.Messages.ObjectNotInActiveList);
            return PoolErrorExtensions.InvalidLeaseError;
        }

        ReleaseActiveSlot();

        // Outstanding lease returned during or after shutdown: retire it asynchronously instead of reintroducing it to the pool.
        if (IsShuttingDownOrDisposed)
        {
            await RetireObjectAsync(unwrapped, ObjectRetirementReason.PoolShutdown).ConfigureAwait(false);
            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = AvailableObjectCount;
            return Unit.Value;
        }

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
                isValid = ExtendedResult<Unit, Error>.Err(PoolErrorExtensions.ValidationFailedError);
            }

            if (isValid.IsFailure)
            {
                Logger?.LogWarning(PoolConstants.Messages.ValidationFailed);
                await RetireObjectAsync(unwrapped, ObjectRetirementReason.ValidationFailed).ConfigureAwait(false);
                SignalCapacityAvailable();
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = ActiveLeaseCount;
                statistics.CurrentAvailableObjects = AvailableObjectCount;
                return PoolErrorExtensions.ValidationFailedError;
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
                valid = ExtendedResult<Unit, Error>.Err(PoolErrorExtensions.ValidationFailedError);
            }

            if (valid.IsFailure)
            {
                Logger?.LogWarning(PoolConstants.Messages.ValidationFailed);
                await RetireObjectAsync(unwrapped, ObjectRetirementReason.ValidationFailed).ConfigureAwait(false);
                SignalCapacityAvailable();
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = ActiveLeaseCount;
                statistics.CurrentAvailableObjects = AvailableObjectCount;
                return PoolErrorExtensions.ValidationFailedError;
            }
        }

        // Re-check after validation in case shutdown began while async validation was awaiting.
        if (IsShuttingDownOrDisposed)
        {
            await RetireObjectAsync(unwrapped, ObjectRetirementReason.PoolShutdown).ConfigureAwait(false);
            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = AvailableObjectCount;
            return Unit.Value;
        }

        // Atomically reserve an available slot to enforce MaxPoolSize
        if (!TryReserveAvailableSlot())
        {
            Logger?.LogDebug(PoolConstants.Messages.PoolAtMaxSize);
            await RetireObjectAsync(unwrapped, ObjectRetirementReason.MaxPoolSizeExceeded).ConfigureAwait(false);
            SignalCapacityAvailable();
            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = AvailableObjectCount;
            return PoolErrorExtensions.PoolAtMaxSizeError;
        }

        if (!TryPushAvailable(unwrapped, out var publishException))
        {
            Logger?.LogError(publishException, "Pooling policy failed during async return; conservatively retiring resource.");
            ReleaseAvailableSlot();
            await RetireObjectAsync(unwrapped, ObjectRetirementReason.PoolShutdown).ConfigureAwait(false);
            if (!IsShuttingDownOrDisposed)
            {
                SignalCapacityAvailable();
            }

            statistics.IncrementReturned();
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = AvailableObjectCount;
            return Error.New($"Pooling policy failed during return: {publishException!.Message}", ErrorKind.InvalidOperation);
        }

        if (IsShuttingDownOrDisposed)
        {
            await DrainAvailableObjectsAsync().ConfigureAwait(false);
        }
        else
        {
            SignalOnReturn();
        }

        statistics.IncrementReturned();
        var activeAfterReturn = ActiveLeaseCount;
        var availableAfterReturn = AvailableObjectCount;
        statistics.CurrentActiveObjects = activeAfterReturn;
        statistics.CurrentAvailableObjects = availableAfterReturn;

        if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
        {
            Logger.LogDebug(PoolConstants.Messages.ObjectReturnedToPoolActiveAvailable,
                activeAfterReturn, availableAfterReturn);
        }
        return Unit.Value;
    }

    /// <summary>
    /// Gets the number of published available objects in the pool in O(1) without locking or stack traversal.
    /// </summary>
    public int AvailableObjectCount => Math.Max(0, Volatile.Read(ref _publishedAvailableCount));

    /// <summary>
    /// Gets the current pool statistics
    /// </summary>
    public PoolStatistics Statistics
    {
        get
        {
            statistics.CurrentActiveObjects = ActiveLeaseCount;
            statistics.CurrentAvailableObjects = AvailableObjectCount;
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
            var hasAvailableObjects = AvailableObjectCount > 0;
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
                    [PoolConstants.Diagnostics.CurrentAvailable] = AvailableObjectCount
                }
        };

        // Check for warning conditions
        if (AvailableObjectCount == 0)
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
    /// Asynchronously retrieves an object from the pool, waiting up to <paramref name="timeout"/>
    /// for transient availability failures (<see cref="PoolErrorKind.Exhausted"/> or
    /// <see cref="PoolErrorKind.CapacityReached"/>).
    /// <para>
    /// <b>Cancellation policy:</b> If <paramref name="cancellationToken"/> is already cancelled upon entry
    /// (while the pool is running), <see cref="OperationCanceledException"/> is thrown immediately without
    /// acquiring a resource or registering a waiter. If cancellation or timeout occurs after receiving a
    /// unicast notification and before acquisition, the notification is forwarded to the next matching waiter.
    /// </para>
    /// <para>
    /// <b>Timeout boundary:</b> The monotonic acquisition deadline is initialized after the first unsuccessful
    /// acquisition attempt and governs asynchronous waiting across retries. It cannot forcibly interrupt
    /// synchronous user-provided factories, eviction predicates, or lifecycle hooks that are already executing.
    /// </para>
    /// </summary>
    /// <param name="timeout">Maximum time to wait for an object (defaults to <see cref="PoolConfiguration{T}.DefaultTimeout"/>).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>An <see cref="ExtendedResult{T, TError}"/> containing the leased <see cref="PoolModel{T}"/> or an <see cref="Error"/>.</returns>
    public async Task<ExtendedResult<PoolModel<T>, Error>> GetObjectAsync(TimeSpan timeout = default, CancellationToken cancellationToken = default)
    {
        if (IsShuttingDownOrDisposed)
        {
            return ExtendedResult<PoolModel<T>, Error>.Err(PoolErrorExtensions.PoolDisposedError);
        }

        cancellationToken.ThrowIfCancellationRequested();

        var effectiveTimeout = timeout == TimeSpan.Zero ? Configuration.DefaultTimeout : timeout;

        if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
        {
            Logger.LogDebug("Starting async object retrieval with timeout: {Timeout}", effectiveTimeout);
        }

        var contendedBefore = HasActiveScanContention();
        var poolModel = GetObject();
        var sawScanContention = contendedBefore || HasActiveScanContention();

        // Try once without waiting before entering the waiter loop.
        if (poolModel.IsSuccess)
        {
            Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalSuccess);
            return poolModel;
        }

        // Only wait for transient availability failures (Exhausted, CapacityReached);
        // return terminal/non-retryable errors (e.g. CircuitBreakerOpen, FactoryFailure, DuplicateResource, Disposed) immediately.
        if (!poolModel.TryGetError(out var lastError) || !lastError.IsRetryableInAsyncWait())
        {
            return poolModel;
        }

        var deadline = new AcquisitionDeadline(effectiveTimeout, TimeProvider);
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(effectiveTimeout);

        while (true)
        {
            if (IsShuttingDownOrDisposed)
            {
                return ExtendedResult<PoolModel<T>, Error>.Err(PoolErrorExtensions.PoolDisposedError);
            }

            cancellationToken.ThrowIfCancellationRequested();

            if (timeoutCts.IsCancellationRequested || deadline.IsExpired)
            {
                Logger?.LogWarning(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout);
                return PoolErrorExtensions.Create(PoolErrorKind.Timeout, string.Format(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout));
            }

            // Enqueue waiter before re-checking to prevent lost wakeups.
            var registeredInterest = GetWaiterInterest(lastError, sawScanContention);
            var waiter = _availabilityWaiters.Enqueue(registeredInterest);

            try
            {
                contendedBefore = HasActiveScanContention();
                poolModel = GetObject();
                sawScanContention = contendedBefore || HasActiveScanContention();
            }
            catch
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                throw;
            }

            if (poolModel.IsSuccess)
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalSuccess);
                return poolModel;
            }

            if (!poolModel.TryGetError(out lastError) || !lastError.IsRetryableInAsyncWait())
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                return poolModel;
            }

            // If the failure reason changed (e.g. Exhausted <-> CapacityReached or scan contention appeared),
            // re-register with the updated interest mask before awaiting.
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
                // Inner timeout CTS fired.
                Logger?.LogWarning(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout);
                return PoolErrorExtensions.Create(PoolErrorKind.Timeout, string.Format(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout));
            }
            catch
            {
                waiter.Cancel(forwardSignalIfAlreadyWoken: true);
                throw;
            }

            if (!signalled)
            {
                return ExtendedResult<PoolModel<T>, Error>.Err(PoolErrorExtensions.PoolDisposedError);
            }

            OnAfterWaiterSignalledForTesting?.Invoke(timeoutCts);

            // Post-notification cancellation or timeout: forward unicast signal before exiting so
            // other waiting consumers are not starved.
            if (cancellationToken.IsCancellationRequested)
            {
                waiter.ForwardSignalIfUnicast();
                Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalCancelled);
                cancellationToken.ThrowIfCancellationRequested();
            }

            if (timeoutCts.IsCancellationRequested || deadline.IsExpired)
            {
                waiter.ForwardSignalIfUnicast();
                Logger?.LogWarning(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout);
                return PoolErrorExtensions.Create(PoolErrorKind.Timeout, string.Format(PoolConstants.Messages.TimeoutWaitingFormat, effectiveTimeout));
            }

            try
            {
                contendedBefore = HasActiveScanContention();
                poolModel = GetObject();
                sawScanContention = contendedBefore || HasActiveScanContention();
            }
            catch
            {
                waiter.ForwardSignalIfUnicast();
                throw;
            }

            if (poolModel.IsSuccess)
            {
                Logger?.LogDebug(PoolConstants.Messages.AsyncRetrievalSuccess);
                return poolModel;
            }

            if (!poolModel.TryGetError(out lastError) || !lastError.IsRetryableInAsyncWait())
            {
                if (!IsShuttingDownOrDisposed)
                {
                    waiter.ForwardSignalIfUnicast();
                }
                return poolModel;
            }
            // Another thread consumed the object/slot; loop and re-enqueue under the same overall timeout.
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
            [PoolConstants.Metrics.AvailableCurrent] = AvailableObjectCount,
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
        statistics.Reset(ActiveLeaseCount, AvailableObjectCount);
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
    /// Atomically transitions the pool from <see cref="PoolLifecycleState.Running"/> to <see cref="PoolLifecycleState.Disposing"/>.
    /// Returns <c>true</c> for the single caller that initiates shutdown; <c>false</c> for all subsequent or concurrent callers.
    /// </summary>
    private bool TryBeginShutdown(bool isAsync)
    {
        var targetState = isAsync ? LifecycleDisposingAsync : LifecycleDisposingSync;
        if (Interlocked.CompareExchange(
                ref _lifecycleState,
                targetState,
                LifecycleRunning) != LifecycleRunning)
        {
            return false;
        }

        if (!isAsync)
        {
            Volatile.Write(ref _shutdownThreadId, Environment.CurrentManagedThreadId);
        }

        Disposed = true;
        return true;
    }

    /// <summary>
    /// Marks shutdown as complete (<see cref="PoolLifecycleState.Disposed"/>) and unblocks any concurrent shutdown waiters.
    /// </summary>
    private void CompleteShutdown()
    {
        Volatile.Write(ref _lifecycleState, LifecycleDisposed);
        _shutdownSyncCompletedEvent.Set();
        _shutdownCompletedTcs.TrySetResult();
    }

    /// <summary>
    /// Atomically drains and synchronously retires all currently available objects in the pool.
    /// Safe to invoke concurrently: each popped object is claimed atomically and retired exactly once.
    /// </summary>
    protected void DrainAvailableObjects()
    {
        while (TryPopAvailable(out var obj))
        {
            ReleaseAvailableSlot();
            RetireObject(obj, ObjectRetirementReason.PoolShutdown);
        }
    }

    /// <summary>
    /// Atomically drains and asynchronously retires all currently available objects in the pool.
    /// Safe to invoke concurrently: each popped object is claimed atomically and retired exactly once.
    /// </summary>
    protected async ValueTask DrainAvailableObjectsAsync()
    {
        while (TryPopAvailable(out var obj))
        {
            ReleaseAvailableSlot();
            await RetireObjectAsync(obj, ObjectRetirementReason.PoolShutdown).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Invoked once when shutdown begins (after transitioning to <see cref="PoolLifecycleState.Disposing"/>
    /// and waking pending waiters, before draining available objects).
    /// </summary>
    protected virtual void OnBeginShutdown()
    {
    }

    /// <summary>
    /// Asynchronous counterpart to <see cref="OnBeginShutdown"/>.
    /// </summary>
    protected virtual ValueTask OnBeginShutdownAsync()
    {
        OnBeginShutdown();
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Invoked once after available objects have been drained and retired, immediately before
    /// transitioning to <see cref="PoolLifecycleState.Disposed"/>.
    /// </summary>
    protected virtual void OnCompleteShutdown()
    {
    }

    /// <summary>
    /// Asynchronous counterpart to <see cref="OnCompleteShutdown"/>.
    /// </summary>
    protected virtual ValueTask OnCompleteShutdownAsync()
    {
        OnCompleteShutdown();
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Returns <c>true</c> when the current logical execution context belongs to an active
    /// shutdown or derived-pool callback (such as an active eviction pass) that must not block
    /// waiting for shutdown completion. Stale inherited contexts from completed operations return <c>false</c>.
    /// </summary>
    protected virtual bool IsInShutdownReentryContext()
    {
        var callerOpId = _currentShutdownOperationId.Value;
        return callerOpId != 0 && Volatile.Read(ref _activeShutdownOperationId) == callerOpId;
    }

    /// <summary>
    /// Atomically determines whether shutdown was initiated from an active enclosing operation
    /// (such as an active eviction pass) and, if so, registers deferred shutdown completion
    /// before that operation can exit. Returns <c>false</c> for external callers and for stale
    /// inherited contexts whose originating operation has already completed.
    /// </summary>
    protected virtual bool TryDeferShutdown() => false;

    /// <summary>
    /// Completes a previously deferred shutdown after the enclosing operation has safely exited.
    /// Drains any remaining available objects, runs <see cref="OnCompleteShutdown"/>, and transitions
    /// the pool to <see cref="PoolLifecycleState.Disposed"/>.
    /// </summary>
    protected void CompleteDeferredShutdown()
    {
        var previousOpId = _currentShutdownOperationId.Value;
        var opId = Interlocked.Increment(ref _nextShutdownOperationId);
        Volatile.Write(ref _activeShutdownOperationId, opId);
        _currentShutdownOperationId.Value = opId;
        try
        {
            DrainAvailableObjects();
            OnCompleteShutdown();
        }
        finally
        {
            Volatile.Write(ref _activeShutdownOperationId, 0);
            CompleteShutdown();
            _currentShutdownOperationId.Value = previousOpId;
            GC.SuppressFinalize(this);
        }
    }

    /// <summary>
    /// Asynchronously disposes the object pool and all currently available pooled objects.
    /// <para>
    /// <b>Outstanding lease semantics:</b> Objects that are actively leased when shutdown begins are
    /// <b>not</b> disposed while in use. Instead, their leases remain valid for return and each
    /// outstanding object is retired asynchronously (via <see cref="ReturnObjectAsync"/> or
    /// <see cref="PoolModel{T}.DisposeAsync"/>) or synchronously (via <see cref="ReturnObject"/> or
    /// <see cref="PoolModel{T}.Dispose"/>) when the lease is returned, without being reintroduced into the pool.
    /// Leases are <b>not</b> automatically returned or retired by garbage collection; consumers are responsible
    /// for deterministically disposing every acquired <see cref="PoolModel{T}"/>.
    /// </para>
    /// <para>
    /// <b>Concurrent and reentrant shutdown semantics:</b> Concurrent calls to <see cref="Dispose()"/> and
    /// <see cref="DisposeAsync()"/> are idempotent: only the first caller initiates shutdown and retires
    /// available resources, while concurrent external <see cref="DisposeAsync()"/> callers asynchronously
    /// await shutdown completion. Reentrant calls invoked from within a pool lifecycle callback, resource
    /// disposal callback, or active eviction operation never self-deadlock: they immediately transition the
    /// pool out of the running state (rejecting new acquisitions and waking pending waiters) and defer final
    /// cleanup until the enclosing operation exits.
    /// </para>
    /// </summary>
    public virtual async ValueTask DisposeAsync()
    {
        if (!TryBeginShutdown(isAsync: true))
        {
            if (IsInShutdownReentryContext())
            {
                return;
            }

            await _shutdownCompletedTcs.Task.ConfigureAwait(false);
            return;
        }

        if (TryDeferShutdown())
        {
            Logger?.LogInformation("Deferring asynchronous ObjectPool shutdown initiated from active reentrant callback (Active: {Active}, Available: {Available})",
                ActiveLeaseCount, AvailableObjectCount);

            // Immediately wake all pending async waiters with PoolErrorKind.Disposed.
            _availabilityWaiters.Dispose();
            return;
        }

        var previousOpId = _currentShutdownOperationId.Value;
        var opId = Interlocked.Increment(ref _nextShutdownOperationId);
        Volatile.Write(ref _activeShutdownOperationId, opId);
        _currentShutdownOperationId.Value = opId;
        try
        {
            Logger?.LogInformation("Asynchronously disposing ObjectPool with {Active} outstanding active leases and {Available} available objects",
                ActiveLeaseCount, AvailableObjectCount);

            // Immediately wake all pending async waiters with PoolErrorKind.Disposed.
            _availabilityWaiters.Dispose();

            await OnBeginShutdownAsync().ConfigureAwait(false);
            await DrainAvailableObjectsAsync().ConfigureAwait(false);
            await OnCompleteShutdownAsync().ConfigureAwait(false);
        }
        finally
        {
            Volatile.Write(ref _activeShutdownOperationId, 0);
            CompleteShutdown();
            _currentShutdownOperationId.Value = previousOpId;
            GC.SuppressFinalize(this);
        }
    }

    /// <summary>
    /// Synchronously retires an object via the centralized retirement pipeline and releases its reference ownership.
    /// </summary>
    internal virtual void RetireObject(T obj, ObjectRetirementReason reason, EvictionReason? evictionReason = null)
    {
        try
        {
            ObjectRetirement.Retire(obj, reason, evictionReason: evictionReason, logger: Logger);
        }
        finally
        {
            ReleaseReferenceOwnership(obj);
        }
    }

    /// <summary>
    /// Asynchronously retires an object via the centralized retirement pipeline and releases its reference ownership.
    /// </summary>
    internal virtual async ValueTask RetireObjectAsync(T obj, ObjectRetirementReason reason, EvictionReason? evictionReason = null)
    {
        try
        {
            await ObjectRetirement.RetireAsync(
                obj,
                reason,
                useAsyncDisposal: Configuration.UseAsyncDisposal,
                evictionReason: evictionReason,
                logger: Logger).ConfigureAwait(false);
        }
        finally
        {
            ReleaseReferenceOwnership(obj);
        }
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
    /// Synchronously disposes the object pool and all currently available pooled objects.
    /// <para>
    /// <b>Outstanding lease semantics:</b> Objects that are actively leased when shutdown begins are
    /// <b>not</b> disposed while in use. Instead, their leases remain valid for return and each
    /// outstanding object is retired when returned via <see cref="ReturnObject"/>,
    /// <see cref="ReturnObjectAsync"/>, <see cref="PoolModel{T}.Dispose"/>, or
    /// <see cref="PoolModel{T}.DisposeAsync"/>, without being reintroduced into the pool.
    /// </para>
    /// <para>
    /// <b>Concurrent and reentrant shutdown semantics:</b> Concurrent calls to <see cref="Dispose()"/> and
    /// <see cref="DisposeAsync()"/> are idempotent: only the first caller initiates shutdown and retires
    /// available resources. Reentrant calls invoked from within a pool lifecycle callback, resource disposal
    /// callback, or active eviction operation never self-deadlock: they immediately transition the pool out of
    /// the running state and defer final cleanup until the enclosing operation exits.
    /// </para>
    /// </summary>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>
    /// Protected dispose method.
    /// </summary>
    protected virtual void Dispose(bool disposing)
    {
        if (!disposing)
        {
            return;
        }

        if (!TryBeginShutdown(isAsync: false))
        {
            if (IsInShutdownReentryContext())
            {
                return;
            }

            // If another thread initiated synchronous shutdown, wait for it to finish
            // (avoiding re-entrant self-deadlock and never blocking synchronously on an async DisposeAsync).
            if (Volatile.Read(ref _lifecycleState) == LifecycleDisposingSync &&
                Environment.CurrentManagedThreadId != Volatile.Read(ref _shutdownThreadId))
            {
                _shutdownSyncCompletedEvent.Wait();
            }

            return;
        }

        if (TryDeferShutdown())
        {
            Logger?.LogInformation("Deferring synchronous ObjectPool shutdown initiated from active reentrant callback (Active: {Active}, Available: {Available})",
                ActiveLeaseCount, AvailableObjectCount);

            // Immediately wake all pending async waiters with PoolErrorKind.Disposed.
            _availabilityWaiters.Dispose();
            return;
        }

        var previousOpId = _currentShutdownOperationId.Value;
        var opId = Interlocked.Increment(ref _nextShutdownOperationId);
        Volatile.Write(ref _activeShutdownOperationId, opId);
        _currentShutdownOperationId.Value = opId;
        try
        {
            Logger?.LogInformation("Disposing ObjectPool with {Active} outstanding active leases and {Available} available objects",
                ActiveLeaseCount, AvailableObjectCount);

            // Immediately wake all pending async waiters with PoolErrorKind.Disposed.
            _availabilityWaiters.Dispose();

            OnBeginShutdown();
            DrainAvailableObjects();
            OnCompleteShutdown();
        }
        finally
        {
            Volatile.Write(ref _activeShutdownOperationId, 0);
            CompleteShutdown();
            _currentShutdownOperationId.Value = previousOpId;
        }
    }

    #endregion
}


