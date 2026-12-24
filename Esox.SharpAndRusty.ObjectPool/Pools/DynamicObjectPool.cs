using System.Buffers;
using Esox.SharpAndRusty.ObjectPool.CircuitBreaker;
using Esox.SharpAndRusty.ObjectPool.Constants;
using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Warmup;
using Esox.SharpAndRusty.Types;
using Microsoft.Extensions.Logging;
using System.Diagnostics;

namespace Esox.SharpAndRusty.ObjectPool.Pools;
/// <summary>
/// A dynamic object pool that supports on-demand object creation, eviction policies, circuit breaker protection, and lifecycle hooks. This pool allows for flexible management of pooled objects, including warming up the pool to a desired size or percentage of capacity.
/// </summary>
/// <typeparam name="T">The type of the objects being pooled</typeparam>
public class DynamicObjectPool<T> : ObjectPool<T>, IObjectPoolWarmer<T> where T : class
{
    /// <summary>
    /// The factory method to be used to create new objects
    /// </summary>
    private readonly Func<T>? _factory;

    /// <summary>
    /// Warm-up status tracking
    /// </summary>
    private WarmupStatus _warmupStatus = new();

    /// <summary>
    /// Eviction manager for TTL and idle timeout support
    /// </summary>
    private EvictionManager<T>? _evictionManager;

    /// <summary>
    /// Timer for periodic eviction checks
    /// </summary>
    private Timer? _evictionCheckTimer;

    /// <summary>
    /// Circuit breaker for protecting against cascading failures
    /// </summary>
    private CircuitBreaker.CircuitBreaker? _circuitBreaker;

    /// <summary>
    /// Lifecycle hook manager for object lifecycle events
    /// </summary>
    private LifecycleHookManager<T>? _lifecycleHookManager;

    /// <summary>
    /// Cancelled immediately when shutdown begins to abort in-flight warm-up operations,
    /// and disposed once no warm-up operation is referencing it.
    /// </summary>
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly object _warmupStateLock = new();
    private int _warmupInFlight;
    private bool _shutdownCtsDisposed;

    /// <summary>
    /// Coordinates in-flight background eviction checks with synchronous and asynchronous shutdown.
    /// Never held while executing user callbacks or awaiting.
    /// </summary>
    private readonly object _evictionStateLock = new();
    private int _evictionInFlight;
    private ManualResetEventSlim? _evictionIdleEvent;
    private TaskCompletionSource<bool>? _evictionIdleTcs;

    /// <summary>
    /// Per-pool-instance logical operation identity set while <see cref="PerformEvictionCheck"/> is running.
    /// Matched against <see cref="_activeEvictionOperationId"/> under <see cref="_evictionStateLock"/> so
    /// child tasks inheriting the <see cref="AsyncLocal{T}"/> after the originating eviction pass has exited
    /// are treated as ordinary external shutdown requests rather than deferring indefinitely.
    /// </summary>
    private readonly AsyncLocal<long> _currentEvictionOperationId = new();
    private long _nextEvictionOperationId;
    private long _activeEvictionOperationId;

    /// <summary>
    /// Guarded by <see cref="_evictionStateLock"/>; set to <c>1</c> only while the matching
    /// active eviction pass is guaranteed to execute <see cref="ObjectPool{T}.CompleteDeferredShutdown"/> on exit.
    /// </summary>
    private int _deferredShutdownPending;

    /// <summary>
    /// The constructor for the queryable object pool
    /// </summary>
    /// <param name="initialObjects">the initial objects</param>
    public DynamicObjectPool(List<T> initialObjects) : base(initialObjects)
    {
        InitializeEviction();
        InitializeCircuitBreaker();
        InitializeLifecycleHooks();
    }

    /// <summary>
    /// The constructor for the dynamic object pool.
    /// </summary>
    /// <remarks>
    /// <b>Factory contract:</b> <paramref name="factory"/> must return a newly created, independently owned
    /// reference instance on each invocation. Returning an instance already owned by the pool (whether
    /// available, actively leased, validating, returning, or retiring) is rejected with
    /// <see cref="PoolErrorKind.DuplicateResource"/> without disposing the existing owned instance.
    /// </remarks>
    /// <param name="factory">Creation function for new, independently owned objects.</param>
    public DynamicObjectPool(Func<T> factory) : base([])
    {
        this._factory = factory;
        InitializeEviction();
        InitializeCircuitBreaker();
        InitializeLifecycleHooks();
    }

    /// <summary>
    /// The constructor for the dynamic object pool.
    /// </summary>
    /// <remarks>
    /// <b>Factory contract:</b> <paramref name="factory"/> must return a newly created, independently owned
    /// reference instance on each invocation. Initial objects must also be distinct reference instances.
    /// </remarks>
    /// <param name="factory">Creation function for new, independently owned objects.</param>
    /// <param name="initialObjects">List of distinct initial objects.</param>
    public DynamicObjectPool(Func<T> factory, List<T> initialObjects) : base(initialObjects)
    {
        this._factory = factory;
        InitializeEviction();
        InitializeCircuitBreaker();
        InitializeLifecycleHooks();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="DynamicObjectPool{T}"/> class with a specified factory method,
    /// an initial collection of objects, optional pool configuration, and an optional logger.
    /// </summary>
    /// <remarks>The <paramref name="factory"/> parameter is required and must not be null.
    /// <b>Factory contract:</b> <paramref name="factory"/> must return a newly created, independently owned
    /// reference instance on each invocation; returning an instance already owned by the pool is rejected with
    /// <see cref="PoolErrorKind.DuplicateResource"/> without disposing the existing owned instance.
    /// The <paramref name="initialObjects"/> list can be empty and must contain distinct reference instances.</remarks>
    /// <param name="factory">A function that creates new instances of the pooled object. This function is invoked when the pool needs to
    /// create additional objects.</param>
    /// <param name="initialObjects">A list of pre-created objects to populate the pool initially. These objects will be available for reuse
    /// immediately.</param>
    /// <param name="configuration">Optional configuration settings for the object pool, such as maximum pool size and eviction policies. If
    /// null, default settings are used.</param>
    /// <param name="logger">An optional logger instance for logging pool-related events. If null, no logging will be performed.</param>
    public DynamicObjectPool(Func<T> factory, List<T> initialObjects, PoolConfiguration<T>? configuration, ILogger<ObjectPool<T>>? logger = null) : base(initialObjects, configuration, logger)
    {
        this._factory = factory;
        InitializeEviction();
        InitializeCircuitBreaker();
        InitializeLifecycleHooks();
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="DynamicObjectPool{T}"/> class with the specified factory
    /// method, configuration, and optional logger.
    /// </summary>
    /// <remarks>
    /// <b>Factory contract:</b> <paramref name="factory"/> must return a newly created, independently owned
    /// reference instance on each invocation; returning an instance already owned by the pool is rejected with
    /// <see cref="PoolErrorKind.DuplicateResource"/> without disposing the existing owned instance.
    /// </remarks>
    /// <param name="factory">A function that creates new, independently owned instances of the pooled object.</param>
    /// <param name="configuration">An optional <see cref="PoolConfiguration{T}"/> object that specifies the settings for the object pool, such as
    /// maximum size and eviction policies. If null, default settings are used.</param>
    /// <param name="logger">An optional <see cref="ILogger{TCategoryName}"/> instance used to log diagnostic information about the
    /// pool's behavior. If null, no logging is performed.</param>
    public DynamicObjectPool(Func<T> factory, PoolConfiguration<T>? configuration, ILogger<ObjectPool<T>>? logger = null) : base([], configuration, logger)
    {
        this._factory = factory;
        InitializeEviction();
        InitializeCircuitBreaker();
        InitializeLifecycleHooks();
    }

    private void InitializeCircuitBreaker()
    {
        if (Configuration.CircuitBreakerConfiguration != null)
        {
            _circuitBreaker = new CircuitBreaker.CircuitBreaker(
                Configuration.CircuitBreakerConfiguration,
                Logger);

            Logger?.LogInformation(
                "Circuit breaker enabled: FailureThreshold={Threshold}, OpenDuration={Duration}",
                Configuration.CircuitBreakerConfiguration.FailureThreshold,
                Configuration.CircuitBreakerConfiguration.OpenDuration);
        }
    }

    private void InitializeLifecycleHooks()
    {
        if (Configuration.LifecycleHooks is LifecycleHooks<T> hooks)
        {
            _lifecycleHookManager = new LifecycleHookManager<T>(
                hooks,
                Configuration.ContinueOnLifecycleHookError,
                (ex, hookName) => Logger?.LogError(ex, "Error executing lifecycle hook: {HookName}", hookName));

            Logger?.LogInformation("Lifecycle hooks enabled");
        }
    }

    private void InitializeEviction()
    {
        if (Configuration.EvictionConfiguration != null &&
            Configuration.EvictionConfiguration.Policy != EvictionPolicy.None)
        {
            _evictionManager = new EvictionManager<T>(Configuration.EvictionConfiguration, Logger);

            // Track initial objects
            foreach (var obj in EnumerateAvailableObjects())
            {
                _evictionManager.TrackObject(obj);
            }

            // Set up periodic eviction checks
            if (Configuration.EvictionConfiguration.EnableBackgroundEviction)
            {
                _evictionCheckTimer = new Timer(
                    PerformEvictionCheck,
                    null,
                    Configuration.EvictionConfiguration.EvictionInterval,
                    Configuration.EvictionConfiguration.EvictionInterval);

                Logger?.LogInformation(
                    "Eviction enabled with policy: {Policy}, TTL: {TTL}, Idle: {Idle}",
                    Configuration.EvictionConfiguration.Policy,
                    Configuration.EvictionConfiguration.TimeToLive,
                    Configuration.EvictionConfiguration.IdleTimeout);
            }
        }


    }

    internal override void RetireObject(T obj, ObjectRetirementReason reason, EvictionReason? evictionReason = null)
    {
        var shouldDispose = reason != ObjectRetirementReason.Eviction ||
                            (Configuration.EvictionConfiguration?.DisposeEvictedObjects ?? true);

        try
        {
            ObjectRetirement.Retire(
                obj,
                reason,
                shouldDispose: shouldDispose,
                lifecycleHooks: _lifecycleHookManager,
                evictionManager: _evictionManager,
                evictionReason: evictionReason,
                logger: Logger);
        }
        finally
        {
            ReleaseReferenceOwnership(obj);
        }
    }

    internal override async ValueTask RetireObjectAsync(T obj, ObjectRetirementReason reason, EvictionReason? evictionReason = null)
    {
        var shouldDispose = reason != ObjectRetirementReason.Eviction ||
                            (Configuration.EvictionConfiguration?.DisposeEvictedObjects ?? true);

        try
        {
            await ObjectRetirement.RetireAsync(
                obj,
                reason,
                shouldDispose: shouldDispose,
                useAsyncDisposal: Configuration.UseAsyncDisposal,
                lifecycleHooks: _lifecycleHookManager,
                evictionManager: _evictionManager,
                evictionReason: evictionReason,
                logger: Logger).ConfigureAwait(false);
        }
        finally
        {
            ReleaseReferenceOwnership(obj);
        }
    }

    private void PerformEvictionCheck(object? state)
    {
        if (IsShuttingDownOrDisposed || _evictionManager is null)
        {
            return;
        }

        long evictionOpId;
        lock (_evictionStateLock)
        {
            if (IsShuttingDownOrDisposed || _evictionInFlight != 0)
            {
                return;
            }

            _evictionInFlight = 1;
            evictionOpId = ++_nextEvictionOperationId;
            _activeEvictionOperationId = evictionOpId;
        }

        var previousEvictionOpId = _currentEvictionOperationId.Value;
        _currentEvictionOperationId.Value = evictionOpId;
        try
        {
            var evictionManager = _evictionManager;
            if (evictionManager is null || !evictionManager.IsEnabled || IsShuttingDownOrDisposed)
            {
                return;
            }

            var stopwatch = Stopwatch.StartNew();
            var maxEvictions = evictionManager.MaxEvictionsPerRun;
            var evictedCount = 0;

            // Phase 1: Identify expired (or predicate-failed) candidates without popping items from AvailableObjects so
            // slow predicates or healthy checks never hide available objects from concurrent consumers.
            Dictionary<T, EvictionManager<T>.EvictionEvaluation>? expiredCandidates = null;
            foreach (var candidate in EnumerateAvailableObjects())
            {
                if (IsShuttingDownOrDisposed)
                {
                    break;
                }

                if (evictionManager.TryEvaluateEviction(candidate, out var evaluation) &&
                    evaluation.Decision != EvictionManager<T>.EvictionDecision.Keep)
                {
                    expiredCandidates ??= !typeof(T).IsValueType
                        ? new Dictionary<T, EvictionManager<T>.EvictionEvaluation>(ReferenceEqualityComparer<T>.Instance)
                        : new Dictionary<T, EvictionManager<T>.EvictionEvaluation>();
                    expiredCandidates.TryAdd(candidate, evaluation);
                    if (expiredCandidates.Count >= maxEvictions)
                    {
                        break;
                    }
                }
            }

            // Phase 2: If any candidates expired or threw in their predicate, claim them in a single O(N) pass
            // using ArrayPool<T> without redundantly re-invoking predicates unless the item was concurrently reused.
            if (expiredCandidates is { Count: > 0 } && !IsShuttingDownOrDisposed)
            {
                var maxToScan = AvailableObjectCount;
                T[]? retainedBuffer = null;
                var retainedCount = 0;
                T? currentItem = default;
                var hasCurrentItem = false;

                try
                {
                    for (var scanned = 0; scanned < maxToScan && expiredCandidates.Count > 0; scanned++)
                    {
                        if (IsShuttingDownOrDisposed || !TryPopAvailable(out var popped))
                        {
                            break;
                        }

                        currentItem = popped;
                        hasCurrentItem = true;

                        if (expiredCandidates.Remove(popped, out var initialEval))
                        {
                            var finalEval = evictionManager.TryConfirmOrReevaluateEviction(popped, initialEval);
                            if (finalEval.Decision != EvictionManager<T>.EvictionDecision.Keep)
                            {
                                evictionManager.CommitEviction(popped, finalEval);
                                ReleaseAvailableSlot();
                                hasCurrentItem = false;
                                RetireObject(popped, ObjectRetirementReason.Eviction, finalEval.ResolveEvictionReason());
                                evictedCount++;
                                if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
                                {
                                    Logger.LogDebug("Evicted object from pool");
                                }
                                continue;
                            }
                        }

                        AppendToRetainedBuffer(ref retainedBuffer, ref retainedCount, popped);
                        hasCurrentItem = false;
                    }
                }
                finally
                {
                    if (hasCurrentItem && currentItem is not null)
                    {
                        ReleaseAvailableSlot();
                        RetireObject(currentItem, ObjectRetirementReason.Eviction, EvictionReason.CustomPredicateFailed);
                    }

                    if (retainedCount > 0 && retainedBuffer is not null)
                    {
                        if (IsShuttingDownOrDisposed)
                        {
                            // Shutdown takes strict precedence over restoration: retire directly without republishing.
                            for (var i = 0; i < retainedCount; i++)
                            {
                                ReleaseAvailableSlot();
                                RetireObject(retainedBuffer[i], ObjectRetirementReason.PoolShutdown);
                            }
                        }
                        else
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

                                    AppendToRetainedBuffer(ref retainedBuffer, ref retainedCount, tailItem);
                                }
                            }

                            RestoreAvailableRange(retainedBuffer!, 0, retainedCount);
                            if (IsShuttingDownOrDisposed)
                            {
                                DrainAvailableObjects();
                            }
                            else
                            {
                                SignalAllAvailability();
                            }
                        }
                    }

                    if (retainedBuffer is not null)
                    {
                        if (System.Runtime.CompilerServices.RuntimeHelpers.IsReferenceOrContainsReferences<T>())
                        {
                            Array.Clear(retainedBuffer, 0, retainedCount);
                        }
                        ArrayPool<T>.Shared.Return(retainedBuffer);
                    }

                    if (IsShuttingDownOrDisposed)
                    {
                        DrainAvailableObjects();
                    }
                }
            }

            stopwatch.Stop();
            evictionManager.RecordEvictionRun(evictedCount, stopwatch.Elapsed);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            Logger?.LogError(ex, "Error during eviction check");
        }
        finally
        {
            ManualResetEventSlim? idleEvent;
            TaskCompletionSource<bool>? idleTcs;
            bool shouldCompleteDeferredShutdown;
            lock (_evictionStateLock)
            {
                _evictionInFlight = 0;
                _activeEvictionOperationId = 0;
                idleEvent = _evictionIdleEvent;
                _evictionIdleEvent = null;
                idleTcs = _evictionIdleTcs;
                _evictionIdleTcs = null;
                shouldCompleteDeferredShutdown = _deferredShutdownPending != 0;
                _deferredShutdownPending = 0;
            }

            _currentEvictionOperationId.Value = previousEvictionOpId;

            idleEvent?.Set();
            idleTcs?.TrySetResult(true);

            // If shutdown was atomically deferred by this active eviction pass,
            // finalize draining, dispose eviction/circuit-breaker infrastructure, and
            // signal completion to any waiting external Dispose()/DisposeAsync() callers.
            if (shouldCompleteDeferredShutdown)
            {
                CompleteDeferredShutdown();
            }
        }
    }

    private static void AppendToRetainedBuffer(ref T[]? buffer, ref int count, T item)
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

    /// <summary>
    /// Retrieves an available object from the pool or creates one via the configured factory.
    /// Returns a failure <see cref="ExtendedResult{T, TError}"/> tagged with <see cref="PoolErrorKind"/>
    /// if capacity is reached, the circuit breaker is open, factory creation fails, a duplicate reference is returned, or the pool is disposed.
    /// </summary>
    /// <returns>An <see cref="ExtendedResult{T, TError}"/> containing the leased <see cref="PoolModel{T}"/> or an <see cref="Error"/>.</returns>
    public override ExtendedResult<PoolModel<T>, Error> GetObject()
    {
        if (IsShuttingDownOrDisposed)
        {
            return PoolErrorExtensions.DynamicPoolDisposedError;
        }

        if (_circuitBreaker is not null)
        {
            if (_circuitBreaker.TryExecuteInternal(
                GetObjectInternal,
                out var cbResult,
                out var cbEx,
                shouldRecordSuccess: static r => r.IsSuccess))
            {
                return cbResult;
            }

            if (cbEx is null)
            {
                return PoolErrorExtensions.CircuitBreakerOpenError;
            }

            Logger?.LogError(cbEx, "Error creating new object");
            return PoolErrorExtensions.Create(PoolErrorKind.FactoryFailure, PoolConstants.Messages.CannotCreateObject);
        }

        try
        {
            return GetObjectInternal();
        }
        catch (Exception ex)
        {
            Logger?.LogError(ex, "Error creating new object");
            return PoolErrorExtensions.Create(PoolErrorKind.FactoryFailure, PoolConstants.Messages.CannotCreateObject);
        }
    }

    private ExtendedResult<PoolModel<T>, Error> GetObjectInternal()
    {
        if (IsShuttingDownOrDisposed)
        {
            return PoolErrorExtensions.DynamicPoolDisposedError;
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
                return PoolErrorExtensions.DynamicPoolDisposedError;
            }

            T? result;
            bool found = false;

            while (TryPopAvailable(out result))
            {
                ReleaseAvailableSlot();

                if (IsShuttingDownOrDisposed)
                {
                    RetireObject(result, ObjectRetirementReason.PoolShutdown);
                    return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Object has been disposed");
                }

                if (_evictionManager is not null &&
                    _evictionManager.TryEvaluateEviction(result, out var evictionEvaluation) &&
                    evictionEvaluation.Decision != EvictionManager<T>.EvictionDecision.Keep)
                {
                    _evictionManager.CommitEviction(result, evictionEvaluation);
                    RetireObject(result, ObjectRetirementReason.Eviction, evictionEvaluation.ResolveEvictionReason());

                    if (evictionEvaluation.Decision == EvictionManager<T>.EvictionDecision.PredicateFailed)
                    {
                        Logger?.LogError(
                            evictionEvaluation.Exception,
                            "Custom eviction predicate threw during acquisition; conservatively retired resource.");
                        return PoolErrorExtensions.EvictionPredicateFailedError;
                    }

                    if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
                    {
                        Logger.LogDebug("Object expired, trying to evict");
                    }
                    continue;
                }

                found = true;
                break;
            }

            if (found && result is not null)
            {
                try
                {
                    _evictionManager?.RecordAccess(result);
                    _lifecycleHookManager?.ExecuteOnAcquire(result);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    RetireObject(result, ObjectRetirementReason.PoolShutdown);
                    Logger?.LogError(ex, "OnAcquire lifecycle hook failed for pooled resource; conservatively retired resource.");
                    return Error.New($"Lifecycle hook failed during acquisition: {ex.Message}", ErrorKind.InvalidOperation);
                }

                if (IsShuttingDownOrDisposed)
                {
                    RetireObject(result, ObjectRetirementReason.PoolShutdown);
                    return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Object has been disposed");
                }

                if (!TryRegisterActiveLease(result, out var leaseId))
                {
                    return PoolErrorExtensions.Create(
                        PoolErrorKind.DuplicateResource,
                        "Resource instance is already actively leased.");
                }

                if (IsShuttingDownOrDisposed)
                {
                    if (TryRemoveActiveLease(result, leaseId))
                    {
                        RetireObject(result, ObjectRetirementReason.PoolShutdown);
                    }
                    return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Object has been disposed");
                }

                activeSlotCommitted = true;

                statistics.IncrementRetrieved();
                var activeCount = ActiveLeaseCount;
                statistics.CurrentActiveObjects = activeCount;
                statistics.CurrentAvailableObjects = AvailableObjectCount;
                statistics.UpdatePeakIfHigher(activeCount);
                return new PoolModel<T>(result, this, leaseId);
            }

            if (IsShuttingDownOrDisposed)
            {
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Object has been disposed");
            }

            if (this._factory is null)
            {
                statistics.IncrementPoolEmpty();
                Logger?.LogWarning(PoolConstants.Messages.CannotCreateObject);
                return PoolErrorExtensions.Create(PoolErrorKind.Exhausted, PoolConstants.Messages.CannotCreateObject);
            }

            T newObject = this._factory.Invoke();

            // Atomically claim pool-wide ownership of the factory-created instance.
            // If it is already owned by the pool (available, active, validating, returning, retiring, or warming up),
            // reject it immediately WITHOUT disposing it so the existing owner is unaffected.
            if (!TryClaimReferenceOwnership(newObject))
            {
                Logger?.LogError("Factory returned a duplicate reference instance that is already owned by the pool.");
                return PoolErrorExtensions.Create(
                    PoolErrorKind.DuplicateResource,
                    "Factory returned a duplicate reference instance that is already owned by the pool.");
            }

            // If shutdown began while the factory was executing, retire the newly owned resource
            // exactly once and never lease it or add it to AvailableObjects.
            if (IsShuttingDownOrDisposed)
            {
                RetireObject(newObject, ObjectRetirementReason.PoolShutdown);
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Object has been disposed");
            }

            try
            {
                _lifecycleHookManager?.ExecuteOnCreate(newObject);

                // Track the new object for eviction
                _evictionManager?.TrackObject(newObject);
                _evictionManager?.RecordAccess(newObject);

                // Execute acquire hook
                _lifecycleHookManager?.ExecuteOnAcquire(newObject);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                RetireObject(newObject, ObjectRetirementReason.PoolShutdown);
                Logger?.LogError(ex, "Lifecycle hook failed after object creation; conservatively retired resource.");
                return Error.New($"Lifecycle hook failed during acquisition: {ex.Message}", ErrorKind.InvalidOperation);
            }

            if (IsShuttingDownOrDisposed)
            {
                RetireObject(newObject, ObjectRetirementReason.PoolShutdown);
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Object has been disposed");
            }

            // Add directly to active objects without pushing to available first
            if (!TryRegisterActiveLease(newObject, out var newLeaseId))
            {
                RetireObject(newObject, ObjectRetirementReason.PoolShutdown);
                return PoolErrorExtensions.Create(
                    PoolErrorKind.DuplicateResource,
                    "Resource instance is already actively leased.");
            }

            if (IsShuttingDownOrDisposed)
            {
                if (TryRemoveActiveLease(newObject, newLeaseId))
                {
                    RetireObject(newObject, ObjectRetirementReason.PoolShutdown);
                }
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Object has been disposed");
            }

            activeSlotCommitted = true;

            statistics.IncrementRetrieved();
            var newActiveCount = ActiveLeaseCount;
            var newAvailableCount = AvailableObjectCount;
            statistics.CurrentActiveObjects = newActiveCount;
            statistics.CurrentAvailableObjects = newAvailableCount;
            statistics.UpdatePeakIfHigher(newActiveCount);

            if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
            {
                Logger.LogDebug("Created new object dynamically. Active: {Active}, Available: {Available}",
                    newActiveCount, newAvailableCount);
            }

            return new PoolModel<T>(newObject, this, newLeaseId);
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
    /// Gets lifecycle hook statistics
    /// </summary>
    public LifecycleHookStatistics? GetLifecycleHookStatistics()
    {
        return _lifecycleHookManager?.GetStatistics();
    }
    /// <summary>
    /// Returns an object to the pool
    /// </summary>
    public override ExtendedResult<Unit, Error> ReturnObject(PoolModel<T> obj)
    {
        if (!obj.TryClaimForReturn(this, out var unwrapped, out var leaseId) ||
            !TryRemoveActiveLease(unwrapped, leaseId))
        {
            if (IsShuttingDownOrDisposed)
            {
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "Object has been disposed");
            }

            Logger?.LogWarning(PoolConstants.Messages.ObjectNotInActiveList);
            return PoolErrorExtensions.Create(PoolErrorKind.InvalidLease, PoolConstants.Messages.ObjectNotInPool);
        }

        ReleaseActiveSlot();

        if (_lifecycleHookManager is not null)
        {
            try
            {
                _lifecycleHookManager.ExecuteOnReturn(unwrapped);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                Logger?.LogError(ex, "OnReturn lifecycle hook failed; conservatively retiring resource.");
                RetireObject(unwrapped, ObjectRetirementReason.PoolShutdown);
                if (!IsShuttingDownOrDisposed)
                {
                    SignalCapacityAvailable();
                }
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = ActiveLeaseCount;
                statistics.CurrentAvailableObjects = AvailableObjectCount;
                return Error.New($"Lifecycle hook failed during return: {ex.Message}", ErrorKind.InvalidOperation);
            }
        }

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
            ExtendedResult<Unit, Error> valid;
            try
            {
                valid = Configuration.ValidationFunction(unwrapped);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                Logger?.LogError(ex, "Validation function threw; discarding object");
                valid = ExtendedResult<Unit, Error>.Err(PoolErrorExtensions.ValidationFailedError);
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

        // Record return for eviction tracking
        _evictionManager?.RecordReturn(unwrapped);

        if (!TryPushAvailable(unwrapped, out var publishException))
        {
            Logger?.LogError(publishException, "Pooling policy failed during dynamic pool return; conservatively retiring resource.");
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
    /// Asynchronously returns an object to the pool with async lifecycle hook, async validation, and eviction tracking support.
    /// </summary>
    public override async ValueTask<ExtendedResult<Unit, Error>> ReturnObjectAsync(PoolModel<T> obj)
    {
        if (!obj.TryClaimForReturn(this, out var unwrapped, out var leaseId) ||
            !TryRemoveActiveLease(unwrapped, leaseId))
        {
            if (IsShuttingDownOrDisposed)
            {
                return PoolErrorExtensions.DynamicPoolDisposedError;
            }

            Logger?.LogWarning(PoolConstants.Messages.ObjectNotInActiveList);
            return PoolErrorExtensions.InvalidLeaseError;
        }

        ReleaseActiveSlot();

        if (_lifecycleHookManager is not null)
        {
            try
            {
                await _lifecycleHookManager.ExecuteOnReturnAsync(unwrapped).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                Logger?.LogError(ex, "OnReturnAsync lifecycle hook failed; conservatively retiring resource.");
                await RetireObjectAsync(unwrapped, ObjectRetirementReason.PoolShutdown).ConfigureAwait(false);
                if (!IsShuttingDownOrDisposed)
                {
                    SignalCapacityAvailable();
                }
                statistics.IncrementReturned();
                statistics.CurrentActiveObjects = ActiveLeaseCount;
                statistics.CurrentAvailableObjects = AvailableObjectCount;
                return Error.New($"Lifecycle hook failed during return: {ex.Message}", ErrorKind.InvalidOperation);
            }
        }

        // Outstanding lease returned during or after shutdown: retire asynchronously instead of reintroducing it.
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
            try
            {
                valid = Configuration.ValidationFunction(unwrapped);
            }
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

        // Re-check after async validation in case shutdown began while awaiting.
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

        // Record return for eviction tracking
        _evictionManager?.RecordReturn(unwrapped);

        if (!TryPushAvailable(unwrapped, out var publishException))
        {
            Logger?.LogError(publishException, "Pooling policy failed during dynamic pool async return; conservatively retiring resource.");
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
        var activeAfterAsyncReturn = ActiveLeaseCount;
        var availableAfterAsyncReturn = AvailableObjectCount;
        statistics.CurrentActiveObjects = activeAfterAsyncReturn;
        statistics.CurrentAvailableObjects = availableAfterAsyncReturn;

        if (Logger is not null && Logger.IsEnabled(LogLevel.Debug))
        {
            Logger.LogDebug(PoolConstants.Messages.ObjectReturnedToPoolActiveAvailable,
                activeAfterAsyncReturn, availableAfterAsyncReturn);
        }

        return Unit.Value;
    }

    /// <summary>
    /// Gets eviction statistics
    /// </summary>
    public EvictionStatistics? GetEvictionStatistics()
    {
        return _evictionManager?.GetStatistics();
    }

    /// <summary>
    /// Gets circuit breaker statistics
    /// </summary>
    public CircuitBreakerStatistics? GetCircuitBreakerStatistics()
    {
        return _circuitBreaker?.GetStatistics();
    }

    /// <summary>
    /// Manually triggers an eviction check
    /// </summary>
    public void TriggerEviction()
    {
        PerformEvictionCheck(null);
    }


    /// <summary>
    /// Manually resets the circuit breaker
    /// </summary>
    public void ResetCircuitBreaker()
    {
        _circuitBreaker?.Reset();
        Logger?.LogInformation("Circuit breaker manually reset");
    }

    /// <summary>
    /// Manually trips (opens) the circuit breaker
    /// </summary>
    public void TripCircuitBreaker()
    {
        _circuitBreaker?.Trip();
        Logger?.LogWarning("Circuit breaker manually tripped");
    }

    /// <summary>
    /// Warms up the pool by creating objects up to the target size with bounded parallelism,
    /// thread-safe status tracking, ownership registration, lifecycle hooks, eviction tracking,
    /// and shutdown/cancellation coordination.
    /// <para>
    /// Overlapping concurrent calls to <see cref="WarmUpAsync"/> are rejected with
    /// <see cref="PoolErrorKind.WarmupInProgress"/>. When the pool already satisfies
    /// <paramref name="targetSize"/>, the operation succeeds idempotently with
    /// <see cref="WarmupState.Completed"/>. When some (but not all) factory invocations fail,
    /// warm-up records all errors, sets <see cref="WarmupStatus.State"/> to
    /// <see cref="WarmupState.PartiallyCompleted"/> (<see cref="WarmupStatus.IsWarmedUp"/> = <c>false</c>),
    /// and returns success so callers can inspect the status snapshot; when every factory invocation
    /// fails, warm-up fails with <see cref="PoolErrorKind.FactoryFailure"/>.
    /// </para>
    /// </summary>
    /// <param name="targetSize">The desired number of available objects in the pool after warm-up.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests.</param>
    /// <returns>An <see cref="ExtendedResult{Unit, Error}"/> indicating success or failure.</returns>
    public async Task<ExtendedResult<Unit, Error>> WarmUpAsync(int targetSize, CancellationToken cancellationToken = default)
    {
        if (targetSize < 0)
        {
            return Error.New("Target size must be non-negative.", ErrorKind.InvalidInput);
        }

        if (IsShuttingDownOrDisposed)
        {
            return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "ObjectPool has been disposed");
        }

        CancellationTokenSource linkedCts;
        lock (_warmupStateLock)
        {
            if (IsShuttingDownOrDisposed || _shutdownCtsDisposed)
            {
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "ObjectPool has been disposed");
            }

            if (_warmupInFlight > 0)
            {
                return PoolErrorExtensions.Create(
                    PoolErrorKind.WarmupInProgress,
                    "A warm-up operation is already in progress.");
            }

            if (cancellationToken.IsCancellationRequested)
            {
                _warmupStatus = new WarmupStatus
                {
                    State = WarmupState.Cancelled,
                    IsWarmedUp = false,
                    TargetSize = targetSize,
                    ObjectsCreated = 0,
                    CompletedAt = DateTime.UtcNow
                };
                return Error.New("Pool warm-up cancelled", ErrorKind.Interrupted);
            }

            if (_factory is null)
            {
                Logger?.LogWarning("Cannot warm up pool: no factory method provided");
                _warmupStatus = new WarmupStatus
                {
                    State = WarmupState.Failed,
                    IsWarmedUp = false,
                    TargetSize = targetSize,
                    ObjectsCreated = 0,
                    CompletedAt = DateTime.UtcNow,
                    Errors = ["No factory method available"]
                };
                return PoolErrorExtensions.Create(PoolErrorKind.FactoryFailure, "No factory method available");
            }

            _warmupInFlight = 1;
            linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdownCts.Token);
        }

        var stopwatch = Stopwatch.StartNew();
        var effectiveTarget = Math.Min(targetSize, Configuration.MaxPoolSize);
        var currentSize = AvailableObjectCount;
        var objectsToCreate = effectiveTarget - currentSize;

        var createdCount = 0;
        var errorCount = 0;
        var circuitBreakerOpened = false;
        string? circuitBreakerMessage = null;
        var errors = new List<string>();

        try
        {
            if (objectsToCreate <= 0)
            {
                stopwatch.Stop();
                Logger?.LogInformation("Pool already at target size: {CurrentSize}/{TargetSize}", currentSize, effectiveTarget);
                lock (_warmupStateLock)
                {
                    _warmupStatus = new WarmupStatus
                    {
                        State = WarmupState.Completed,
                        IsWarmedUp = true,
                        ObjectsCreated = 0,
                        TargetSize = effectiveTarget,
                        WarmupDuration = stopwatch.Elapsed,
                        CompletedAt = DateTime.UtcNow
                    };
                }

                return Unit.Value;
            }

            lock (_warmupStateLock)
            {
                _warmupStatus = new WarmupStatus
                {
                    State = WarmupState.InProgress,
                    IsWarmedUp = false,
                    TargetSize = effectiveTarget,
                    ObjectsCreated = 0
                };
            }

            Logger?.LogInformation("Starting pool warm-up: creating {Count} objects (target {Target})", objectsToCreate, effectiveTarget);

            var maxParallelism = Math.Max(1, Math.Min(Environment.ProcessorCount * 2, objectsToCreate));
            var remainingToAttempt = objectsToCreate;

            while (remainingToAttempt > 0 &&
                   !linkedCts.IsCancellationRequested &&
                   !IsShuttingDownOrDisposed &&
                   !circuitBreakerOpened)
            {
                // Avoid creating unnecessary tasks if concurrent returns already satisfied the target.
                var availableNow = AvailableObjectCount;
                var stillNeeded = Math.Min(remainingToAttempt, Math.Max(0, effectiveTarget - availableNow));
                if (stillNeeded <= 0)
                {
                    break;
                }

                var batchCount = Math.Min(maxParallelism, stillNeeded);
                remainingToAttempt -= batchCount;

                var batchTasks = new Task<WarmupItemResult>[batchCount];
                for (var i = 0; i < batchCount; i++)
                {
                    batchTasks[i] = Task.Run(() => CreateWarmupItem(linkedCts.Token));
                }

                var batchResults = await Task.WhenAll(batchTasks).ConfigureAwait(false);

                foreach (var item in batchResults)
                {
                    if (item.CircuitBreakerOpened)
                    {
                        circuitBreakerOpened = true;
                        circuitBreakerMessage ??= item.ErrorMessage;
                    }

                    if (item.ErrorMessage is not null)
                    {
                        errorCount++;
                        errors.Add(item.ErrorMessage);
                    }

                    if (item.Instance is null)
                    {
                        continue;
                    }

                    var instance = item.Instance;

                    // 1. Atomically claim reference ownership BEFORE any hook/tracking/publication.
                    //    If duplicate, DO NOT dispose (already owned by the pool).
                    if (!TryClaimReferenceOwnership(instance))
                    {
                        Logger?.LogError("Factory returned a duplicate reference instance during warm-up.");
                        errorCount++;
                        errors.Add("Factory returned a duplicate reference instance already owned by the pool.");
                        continue;
                    }

                    // 2. If shutdown or caller cancellation occurred while creating this batch,
                    //    retire the newly owned resource exactly once instead of publishing it.
                    if (IsShuttingDownOrDisposed || cancellationToken.IsCancellationRequested)
                    {
                        await RetireObjectAsync(instance, ObjectRetirementReason.PoolShutdown).ConfigureAwait(false);
                        continue;
                    }

                    // 3. Execute OnCreate hook and register eviction metadata BEFORE publishing to consumers.
                    try
                    {
                        _lifecycleHookManager?.ExecuteOnCreate(instance);
                    }
                    catch (Exception ex) when (ex is not OutOfMemoryException)
                    {
                        Logger?.LogError(ex, "OnCreate lifecycle hook failed during warm-up; retiring object.");
                        errorCount++;
                        errors.Add($"Lifecycle hook error: {ex.Message}");
                        await RetireObjectAsync(instance, ObjectRetirementReason.PoolShutdown).ConfigureAwait(false);
                        continue;
                    }

                    _evictionManager?.TrackObject(instance);

                    // 4. Atomically reserve an available pool slot (enforcing MaxPoolSize).
                    if (!TryReserveAvailableSlot())
                    {
                        await RetireObjectAsync(instance, ObjectRetirementReason.MaxPoolSizeExceeded).ConfigureAwait(false);
                        continue;
                    }

                    // 5. Publish to available store and guard against concurrent shutdown.
                    if (!TryPushAvailable(instance, out var publishException))
                    {
                        Logger?.LogError(publishException, "Pooling policy failed during warm-up; retiring object.");
                        ReleaseAvailableSlot();
                        errorCount++;
                        errors.Add($"Pooling policy error: {publishException!.Message}");
                        await RetireObjectAsync(instance, ObjectRetirementReason.PoolShutdown).ConfigureAwait(false);
                        continue;
                    }

                    if (IsShuttingDownOrDisposed)
                    {
                        await DrainAvailableObjectsAsync().ConfigureAwait(false);
                        continue;
                    }

                    SignalOnReturn();
                    createdCount++;

                    lock (_warmupStateLock)
                    {
                        _warmupStatus.ObjectsCreated = createdCount;
                        _warmupStatus.Errors = [.. errors];
                    }
                }
            }

            stopwatch.Stop();

            if (IsShuttingDownOrDisposed)
            {
                SetFinalWarmupStatus(WarmupState.Failed, isWarmedUp: false, createdCount, effectiveTarget, stopwatch.Elapsed, errors);
                return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "ObjectPool has been disposed");
            }

            if (cancellationToken.IsCancellationRequested)
            {
                Logger?.LogInformation("Pool warm-up cancelled after creating {Created} objects", createdCount);
                SetFinalWarmupStatus(WarmupState.Cancelled, isWarmedUp: false, createdCount, effectiveTarget, stopwatch.Elapsed, errors);
                return Error.New("Pool warm-up cancelled", ErrorKind.Interrupted);
            }

            if (circuitBreakerOpened)
            {
                var cbState = createdCount > 0 ? WarmupState.PartiallyCompleted : WarmupState.Failed;
                var msg = circuitBreakerMessage ?? "Circuit breaker is open";
                Logger?.LogWarning("Pool warm-up interrupted by circuit breaker: {Message}", msg);
                SetFinalWarmupStatus(cbState, isWarmedUp: false, createdCount, effectiveTarget, stopwatch.Elapsed, errors);
                return PoolErrorExtensions.Create(PoolErrorKind.CircuitBreakerOpen, msg);
            }

            if (createdCount == 0 && errorCount > 0)
            {
                Logger?.LogWarning("Pool warm-up failed: all factory invocations failed ({Errors} errors)", errorCount);
                SetFinalWarmupStatus(WarmupState.Failed, isWarmedUp: false, createdCount, effectiveTarget, stopwatch.Elapsed, errors);
                return PoolErrorExtensions.Create(PoolErrorKind.FactoryFailure, "Pool warm-up failed: all factory invocations failed.");
            }

            var targetAchieved = createdCount >= objectsToCreate || AvailableObjectCount >= effectiveTarget;
            if (!targetAchieved || errorCount > 0)
            {
                Logger?.LogWarning(
                    "Pool warm-up partially completed: created {Created}/{Requested} objects ({Errors} errors) in {Duration}ms",
                    createdCount,
                    objectsToCreate,
                    errorCount,
                    stopwatch.ElapsedMilliseconds);
                SetFinalWarmupStatus(WarmupState.PartiallyCompleted, isWarmedUp: false, createdCount, effectiveTarget, stopwatch.Elapsed, errors);
                return Unit.Value;
            }

            SetFinalWarmupStatus(WarmupState.Completed, isWarmedUp: true, createdCount, effectiveTarget, stopwatch.Elapsed, errors);
            Logger?.LogInformation(
                "Pool warm-up completed: created {Created}/{Target} objects in {Duration}ms",
                createdCount,
                effectiveTarget,
                stopwatch.ElapsedMilliseconds);
            return Unit.Value;
        }
        finally
        {
            linkedCts.Dispose();
            CancellationTokenSource? ctsToDispose = null;
            lock (_warmupStateLock)
            {
                _warmupInFlight = 0;
                if (IsShuttingDownOrDisposed && !_shutdownCtsDisposed)
                {
                    _shutdownCtsDisposed = true;
                    ctsToDispose = _shutdownCts;
                }
            }

            ctsToDispose?.Dispose();
        }
    }

    private WarmupItemResult CreateWarmupItem(CancellationToken linkedToken)
    {
        if (IsShuttingDownOrDisposed || linkedToken.IsCancellationRequested)
        {
            return default;
        }

        try
        {
            var created = _circuitBreaker is not null
                ? _circuitBreaker.Execute(() => _factory!.Invoke())
                : _factory!.Invoke();

            return new WarmupItemResult(created, ErrorMessage: null, CircuitBreakerOpened: false);
        }
        catch (CircuitBreakerOpenException ex)
        {
            return new WarmupItemResult(null, $"Circuit breaker open: {ex.Message}", CircuitBreakerOpened: true);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            Logger?.LogError(ex, "Error creating object during warm-up");
            return new WarmupItemResult(null, $"Factory error: {ex.Message}", CircuitBreakerOpened: false);
        }
    }

    private void SetFinalWarmupStatus(
        WarmupState state,
        bool isWarmedUp,
        int createdCount,
        int targetSize,
        TimeSpan duration,
        List<string> errors)
    {
        lock (_warmupStateLock)
        {
            _warmupStatus = new WarmupStatus
            {
                State = state,
                IsWarmedUp = isWarmedUp,
                ObjectsCreated = createdCount,
                TargetSize = targetSize,
                WarmupDuration = duration,
                CompletedAt = DateTime.UtcNow,
                Errors = [.. errors]
            };
        }
    }

    private readonly record struct WarmupItemResult(T? Instance, string? ErrorMessage, bool CircuitBreakerOpened);

    /// <summary>
    /// Warms up the pool to a percentage of maximum capacity, following the same lifecycle and
    /// error handling rules as <see cref="WarmUpAsync"/>.
    /// </summary>
    public async Task<ExtendedResult<Unit, Error>> WarmUpToPercentageAsync(double targetPercentage, CancellationToken cancellationToken = default)
    {
        if (IsShuttingDownOrDisposed)
        {
            return PoolErrorExtensions.Create(PoolErrorKind.Disposed, "ObjectPool has been disposed");
        }

        if (targetPercentage < 0 || targetPercentage > 100)
        {
            return Error.New("Target percentage must be between 0 and 100", ErrorKind.InvalidInput);
        }

        var maxSize = Configuration.MaxPoolSize == int.MaxValue
            ? 100  // Default to 100 if unlimited
            : Configuration.MaxPoolSize;

        var targetSize = (int)Math.Ceiling(maxSize * (targetPercentage / 100.0));
        return await WarmUpAsync(targetSize, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Gets a consistent, thread-safe snapshot of the current warm-up status.
    /// </summary>
    public WarmupStatus GetWarmupStatus()
    {
        lock (_warmupStateLock)
        {
            return new WarmupStatus
            {
                State = _warmupStatus.State,
                IsWarmedUp = _warmupStatus.IsWarmedUp,
                ObjectsCreated = _warmupStatus.ObjectsCreated,
                TargetSize = _warmupStatus.TargetSize,
                WarmupDuration = _warmupStatus.WarmupDuration,
                CompletedAt = _warmupStatus.CompletedAt,
                Errors = [.. _warmupStatus.Errors]
            };
        }
    }

    private void CancelAndTryDisposeShutdownCts()
    {
        CancellationTokenSource? ctsToDispose = null;
        lock (_warmupStateLock)
        {
            if (!_shutdownCtsDisposed)
            {
                _shutdownCts.Cancel();
                if (_warmupInFlight == 0)
                {
                    _shutdownCtsDisposed = true;
                    ctsToDispose = _shutdownCts;
                }
            }
        }

        ctsToDispose?.Dispose();
    }

    /// <inheritdoc />
    protected override bool IsInShutdownReentryContext()
    {
        if (base.IsInShutdownReentryContext())
        {
            return true;
        }

        var callerOpId = _currentEvictionOperationId.Value;
        if (callerOpId == 0)
        {
            return false;
        }

        lock (_evictionStateLock)
        {
            return _evictionInFlight != 0 && _activeEvictionOperationId == callerOpId;
        }
    }

    /// <inheritdoc />
    protected override bool TryDeferShutdown()
    {
        var callerOpId = _currentEvictionOperationId.Value;
        if (callerOpId == 0)
        {
            return false;
        }

        lock (_evictionStateLock)
        {
            // Only defer if the EXACT originating eviction pass is still active.
            // A detached child task inheriting a stale AsyncLocal ID from a completed pass
            // is treated as an ordinary external shutdown request.
            if (_evictionInFlight == 0 || _activeEvictionOperationId != callerOpId)
            {
                return false;
            }

            _deferredShutdownPending = 1;
        }

        CancelAndTryDisposeShutdownCts();
        // Disable and synchronously dispose the timer without awaiting callback completion
        // (we are currently executing inside a callback of this active eviction pass).
        _evictionCheckTimer?.Change(Timeout.Infinite, Timeout.Infinite);
        _evictionCheckTimer?.Dispose();
        return true;
    }

    /// <inheritdoc />
    protected override void OnBeginShutdown()
    {
        CancelAndTryDisposeShutdownCts();
        _evictionCheckTimer?.Change(Timeout.Infinite, Timeout.Infinite);
        _evictionCheckTimer?.Dispose();

        ManualResetEventSlim? waitEvent = null;
        lock (_evictionStateLock)
        {
            if (_evictionInFlight != 0)
            {
                waitEvent = _evictionIdleEvent ??= new ManualResetEventSlim(false);
            }
        }

        waitEvent?.Wait();
        waitEvent?.Dispose();
    }

    /// <inheritdoc />
    protected override async ValueTask OnBeginShutdownAsync()
    {
        CancelAndTryDisposeShutdownCts();
        if (_evictionCheckTimer is not null)
        {
            _evictionCheckTimer.Change(Timeout.Infinite, Timeout.Infinite);
            await _evictionCheckTimer.DisposeAsync().ConfigureAwait(false);
        }

        Task? waitTask = null;
        lock (_evictionStateLock)
        {
            if (_evictionInFlight != 0)
            {
                _evictionIdleTcs ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                waitTask = _evictionIdleTcs.Task;
            }
        }

        if (waitTask is not null)
        {
            await waitTask.ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    protected override void OnCompleteShutdown()
    {
        _evictionManager?.Dispose();
        _circuitBreaker?.Dispose();
    }
}


