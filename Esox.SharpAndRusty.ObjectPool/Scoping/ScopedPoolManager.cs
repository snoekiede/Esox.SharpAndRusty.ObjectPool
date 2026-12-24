using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Constants;
using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Models;
using Microsoft.Extensions.Logging;

namespace Esox.SharpAndRusty.ObjectPool.Scoping;

/// <summary>
/// Manages multiple object pools scoped by tenant, user, or context with deterministic
/// ownership tracking across concurrent creation, removal, automatic cleanup, and shutdown.
/// <para>
/// <b>Ownership invariants:</b>
/// <list type="bullet">
/// <item><description>Every <see cref="IObjectPool{T}"/> successfully produced by the scope factory has exactly one responsible owner.</description></item>
/// <item><description>Concurrent callers targeting the same active scope share a single factory invocation without holding a global lock.</description></item>
/// <item><description>Pools completing construction after manager shutdown are disposed exactly once and never published.</description></item>
/// <item><description>Pools completing construction after explicit scope removal are never returned as the current pool for that scope and are disposed when <see cref="ScopedPoolConfiguration.DisposePoolsOnCleanup"/> is <c>true</c>.</description></item>
/// <item><description>Automatic cleanup skips in-progress creations and revalidates per-entry idle timestamps before committing removal.</description></item>
/// <item><description>Manager <see cref="Dispose"/> always disposes manager-owned pools regardless of <see cref="ScopedPoolConfiguration.DisposePoolsOnCleanup"/> and never blocks on an in-flight factory.</description></item>
/// </list>
/// </para>
/// </summary>
/// <typeparam name="T">The type of object in the pools</typeparam>
public class ScopedPoolManager<T> : IDisposable where T : class
{
    private readonly ConcurrentDictionary<PoolScope, ScopeEntry> _scopedPools = new();
    private readonly Func<PoolScope, IObjectPool<T>> _poolFactory;
    private readonly ScopedPoolConfiguration _configuration;
    private readonly ILogger? _logger;
    private readonly Timer? _cleanupTimer;
    private readonly ScopedPoolStatistics _statistics = new();
    private long _totalScopesCreated;
    private long _scopesCleanedUp;
    private int _peakScopes;
    private int _disposed;

    /// <summary>
    /// Creates a new scoped pool manager
    /// </summary>
    /// <param name="poolFactory">Factory function to create pools for each scope</param>
    /// <param name="configuration">Configuration for scoped pools</param>
    /// <param name="logger">Optional logger</param>
    public ScopedPoolManager(
        Func<PoolScope, IObjectPool<T>> poolFactory,
        ScopedPoolConfiguration? configuration = null,
        ILogger? logger = null)
    {
        _poolFactory = poolFactory ?? throw new ArgumentNullException(nameof(poolFactory));
        _configuration = configuration ?? new ScopedPoolConfiguration();
        _logger = logger;

        ValidateResolutionStrategy(_configuration.ResolutionStrategy);

        if (_configuration.EnableAutomaticCleanup)
        {
            _cleanupTimer = new Timer(
                PerformCleanup,
                null,
                _configuration.CleanupInterval,
                _configuration.CleanupInterval);
        }

        _logger?.LogInformation("Scoped pool manager initialized with strategy: {Strategy}",
            _configuration.ResolutionStrategy);
    }

    /// <summary>
    /// Gets the pool for the current scope
    /// </summary>
    public IObjectPool<T> GetPool()
    {
        var scope = ResolveCurrentScope();
        return GetPoolForScope(scope);
    }

    /// <summary>
    /// Gets the pool for a specific scope
    /// </summary>
    public IObjectPool<T> GetPoolForScope(PoolScope scope)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        // Lock-free, allocation-free fast path for already-active scopes.
        if (_scopedPools.TryGetValue(scope, out var fastEntry) &&
            fastEntry.TryGetActivePoolAndTouch(DateTime.UtcNow, out var fastPool))
        {
            RecordScopeAccess(scope);
            return fastPool;
        }

        while (true)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            var now = DateTime.UtcNow;
            var candidate = new ScopeEntry(now);
            var entry = _scopedPools.GetOrAdd(scope, candidate);

            if (ReferenceEquals(entry, candidate))
            {
                // Re-check shutdown immediately after publishing into _scopedPools to close the
                // GetOrAdd vs. Dispose() scan window (full fence via GetOrAdd + Volatile.Read).
                if (Volatile.Read(ref _disposed) != 0)
                {
                    _scopedPools.TryRemove(new KeyValuePair<PoolScope, ScopeEntry>(scope, entry));
                    entry.TryTransitionForRemoval(disposeOnRetire: true, isManagerShutdown: true, out _);
                    throw new ObjectDisposedException(nameof(ScopedPoolManager<>));
                }

                return ExecuteFactoryAndPublish(scope, entry);
            }

            if (entry.TryGetActivePoolAndTouch(now, out var activePool))
            {
                RecordScopeAccess(scope);
                return activePool;
            }

            // Wait for the in-progress creator of this ScopeEntry without holding any global lock.
            var outcome = entry.WaitForCreation(out var createdPool, out var creationException, out var wasManagerShutdown);
            switch (outcome)
            {
                case CreationWaitOutcome.Active:
                    if (Volatile.Read(ref _disposed) != 0)
                    {
                        throw new ObjectDisposedException(nameof(ScopedPoolManager<>));
                    }

                    entry.Touch(DateTime.UtcNow);
                    RecordScopeAccess(scope);
                    return createdPool!;

                case CreationWaitOutcome.Failed:
                    ExceptionDispatchInfo.Capture(creationException!).Throw();
                    throw creationException!; // unreachable

                case CreationWaitOutcome.Removed:
                    if (wasManagerShutdown || Volatile.Read(ref _disposed) != 0)
                    {
                        throw new ObjectDisposedException(nameof(ScopedPoolManager<>));
                    }

                    // Entry was removed while creating; re-check so a replacement scope (if created)
                    // can be returned or a fresh scope can be created.
                    continue;
            }
        }
    }

    private IObjectPool<T> ExecuteFactoryAndPublish(PoolScope scope, ScopeEntry entry)
    {
        _logger?.LogInformation("Creating new pool for scope: {Scope}", scope);

        IObjectPool<T> newPool;
        try
        {
            newPool = _poolFactory(scope)
                      ?? throw new InvalidOperationException($"Pool factory returned null for scope '{scope}'.");
        }
        catch (Exception ex)
        {
            // Remove only this exact ScopeEntry so any replacement entry is unaffected.
            _scopedPools.TryRemove(new KeyValuePair<PoolScope, ScopeEntry>(scope, entry));
            entry.CompleteWithFailure(ex);
            throw;
        }

        // If shutdown or explicit removal already cancelled this entry while the factory ran,
        // retire the newly created pool immediately without invoking OnScopeCreated.
        if (Volatile.Read(ref _disposed) != 0 || entry.IsRemovalRequested)
        {
            RetireUncommittedPool(scope, entry, newPool, out var wasManagerShutdown);
            if (wasManagerShutdown || Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(ScopedPoolManager<>));
            }

            throw new InvalidOperationException($"Scope '{scope}' was removed while its pool was being created.");
        }

        // Invoke OnScopeCreated outside any lock. If it throws, roll back ownership and dispose newPool once.
        try
        {
            _configuration.OnScopeCreated?.Invoke(scope);
        }
        catch (Exception ex)
        {
            _scopedPools.TryRemove(new KeyValuePair<PoolScope, ScopeEntry>(scope, entry));
            entry.CompleteWithFailure(ex);
            entry.DisposePoolOnce(newPool, _logger);
            throw;
        }

        // Atomically commit Creating -> Active unless Dispose() or RemoveScope() won ownership.
        if (!entry.TryCommitCreatedPool(
                newPool,
                managerDisposed: Volatile.Read(ref _disposed) != 0,
                out var shouldDisposePool,
                out var committedShutdown))
        {
            _scopedPools.TryRemove(new KeyValuePair<PoolScope, ScopeEntry>(scope, entry));
            if (shouldDisposePool)
            {
                entry.DisposePoolOnce(newPool, _logger);
            }

            if (committedShutdown || Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(ScopedPoolManager<>));
            }

            throw new InvalidOperationException($"Scope '{scope}' was removed while its pool was being created.");
        }

        // Committed Active! Update creation and access statistics.
        entry.Touch(DateTime.UtcNow);
        var created = Interlocked.Increment(ref _totalScopesCreated);
        _statistics.TotalScopesCreated = created;

        var activeCount = _scopedPools.Count;
        _statistics.ActiveScopes = activeCount;
        UpdatePeakScopes(activeCount);
        _statistics.ScopeAccessCounts.AddOrUpdate(scope.Id, 1, static (_, count) => count + 1);

        // Check if we're exceeding max scopes
        if (activeCount > _configuration.MaxScopes)
        {
            _logger?.LogWarning("Exceeded max scopes ({Max}), triggering cleanup",
                _configuration.MaxScopes);
            Task.Run(() => PerformCleanup(null));
        }

        return newPool;
    }

    private void RetireUncommittedPool(PoolScope scope, ScopeEntry entry, IObjectPool<T> newPool, out bool wasManagerShutdown)
    {
        entry.TryCommitCreatedPool(
            newPool,
            managerDisposed: Volatile.Read(ref _disposed) != 0,
            out var shouldDisposePool,
            out wasManagerShutdown);

        _scopedPools.TryRemove(new KeyValuePair<PoolScope, ScopeEntry>(scope, entry));
        if (shouldDisposePool)
        {
            entry.DisposePoolOnce(newPool, _logger);
        }
    }

    private void RecordScopeAccess(PoolScope scope)
    {
        var activeCount = _scopedPools.Count;
        _statistics.ActiveScopes = activeCount;
        UpdatePeakScopes(activeCount);
        _statistics.ScopeAccessCounts.AddOrUpdate(scope.Id, 1, static (_, count) => count + 1);
    }

    private void UpdatePeakScopes(int current)
    {
        int snapshot;
        do
        {
            snapshot = Volatile.Read(ref _peakScopes);
            if (current <= snapshot) return;
        } while (Interlocked.CompareExchange(ref _peakScopes, current, snapshot) != snapshot);

        _statistics.PeakScopes = current;
    }

    /// <summary>
    /// Gets an object from the current scope's pool
    /// </summary>
    public PoolModel<T> GetObject()
    {
        var pool = GetPool();
        return pool.GetObject().Unwrap();
    }

    /// <summary>
    /// Gets an object from a specific scope's pool
    /// </summary>
    public PoolModel<T> GetObjectForScope(PoolScope scope)
    {
        var pool = GetPoolForScope(scope);
        return pool.GetObject().Unwrap();
    }

    /// <summary>
    /// Resolves the current scope based on configuration
    /// </summary>
    private PoolScope ResolveCurrentScope()
    {
        ValidateResolutionStrategy(_configuration.ResolutionStrategy);

        return _configuration.ResolutionStrategy switch
        {
            ScopeResolutionStrategy.Ambient => ResolveAmbientScope(),
            ScopeResolutionStrategy.Custom => ResolveCustomScope(),
            _ => throw new NotSupportedException($"Resolution strategy {_configuration.ResolutionStrategy} is not supported.")
        };
    }

    private static void ValidateResolutionStrategy(ScopeResolutionStrategy strategy)
    {
        if (strategy is ScopeResolutionStrategy.HttpContext or ScopeResolutionStrategy.DependencyInjection)
        {
            throw new NotSupportedException(
                $"ScopeResolutionStrategy.{strategy} is not supported by the core Esox.SharpAndRusty.ObjectPool package " +
                "(which has no ASP.NET Core dependency). To preserve strict tenant isolation, use ScopeResolutionStrategy.Custom " +
                "with a CustomScopeResolver (for example reading from IHttpContextAccessor in ASP.NET Core), " +
                "use ScopeResolutionStrategy.Ambient with AmbientPoolScope.BeginScope(...), " +
                "or pass an explicit PoolScope to GetPoolForScope/GetObjectForScope.");
        }
    }

    private PoolScope ResolveAmbientScope()
    {
        var scope = AmbientPoolScope.Current;
        if (scope == null)
        {
            _logger?.LogWarning("No ambient scope found, creating default scope");
            scope = new PoolScope("default");
        }
        return scope;
    }

    private PoolScope ResolveCustomScope()
    {
        if (_configuration.CustomScopeResolver == null)
        {
            throw new InvalidOperationException("Custom scope resolver not configured");
        }

        var scope = _configuration.CustomScopeResolver();
        if (scope is null)
        {
            throw new InvalidOperationException("Custom scope resolver returned null.");
        }

        return scope;
    }

    /// <summary>
    /// Performs cleanup of inactive scopes. Skips entries whose factories are still executing
    /// and revalidates per-entry idle timestamps before committing removal.
    /// </summary>
    private void PerformCleanup(object? state)
    {
        if (Volatile.Read(ref _disposed) != 0) return;

        try
        {
            var now = DateTime.UtcNow;
            var cutoffUtc = now - _configuration.ScopeIdleTimeout;
            var cleanedUpCount = 0;

            foreach (var kvp in _scopedPools)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    break;
                }

                var scope = kvp.Key;
                var entry = kvp.Value;

                // Skip in-progress creations and entries accessed more recently than cutoffUtc.
                if (!entry.IsActiveAndIdleAt(cutoffUtc))
                {
                    continue;
                }

                // Revalidate idle timestamp atomically under entry lock before committing removal.
                if (!entry.TryTransitionForIdleCleanup(
                        cutoffUtc,
                        disposeOnRetire: _configuration.DisposePoolsOnCleanup,
                        out var poolToDispose))
                {
                    continue;
                }

                // Remove only this exact ScopeEntry so a replacement scope is never affected.
                _scopedPools.TryRemove(new KeyValuePair<PoolScope, ScopeEntry>(scope, entry));

                _logger?.LogInformation("Cleaning up inactive scope: {Scope}", scope);

                if (_configuration.DisposePoolsOnCleanup && poolToDispose is not null)
                {
                    entry.DisposePoolOnce(poolToDispose, _logger);
                }

                cleanedUpCount++;
                _statistics.ScopesCleanedUp = Interlocked.Increment(ref _scopesCleanedUp);
                _statistics.ActiveScopes = _scopedPools.Count;

                InvokeOnScopeDisposedSafely(scope);
            }

            _statistics.LastCleanup = now;

            if (cleanedUpCount > 0)
            {
                _logger?.LogInformation("Cleaned up {Count} inactive scopes", cleanedUpCount);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            _logger?.LogError(ex, "Error during scope cleanup");
        }
    }

    /// <summary>
    /// Manually removes a specific scope. Safe to invoke while the scope's factory is still executing;
    /// any in-progress factory will retire its pool upon completion rather than publishing it.
    /// </summary>
    public bool RemoveScope(PoolScope scope)
    {
        ArgumentNullException.ThrowIfNull(scope);

        if (!_scopedPools.TryRemove(scope, out var entry))
        {
            return false;
        }

        _logger?.LogInformation("Manually removing scope: {Scope}", scope);

        if (entry.TryTransitionForRemoval(
                disposeOnRetire: _configuration.DisposePoolsOnCleanup,
                isManagerShutdown: false,
                out var poolToDispose))
        {
            if (_configuration.DisposePoolsOnCleanup && poolToDispose is not null)
            {
                entry.DisposePoolOnce(poolToDispose, _logger);
            }
        }

        _statistics.ScopesCleanedUp = Interlocked.Increment(ref _scopesCleanedUp);
        _statistics.ActiveScopes = _scopedPools.Count;

        InvokeOnScopeDisposedSafely(scope);
        return true;
    }

    private void InvokeOnScopeDisposedSafely(PoolScope scope)
    {
        if (_configuration.OnScopeDisposed is null)
        {
            return;
        }

        try
        {
            _configuration.OnScopeDisposed(scope);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            _logger?.LogError(ex, "Error executing OnScopeDisposed callback for scope: {Scope}", scope);
        }
    }

    /// <summary>
    /// Gets all active scopes
    /// </summary>
    public IEnumerable<PoolScope> GetActiveScopes()
    {
        return [.. _scopedPools.Keys];
    }

    /// <summary>
    /// Gets statistics for all scopes
    /// </summary>
    public ScopedPoolStatistics GetStatistics()
    {
        var activeScopeCount = _scopedPools.Count;
        _statistics.ActiveScopes = activeScopeCount;

        // Calculate average objects per scope across currently active pools without triggering factories.
        long totalObjects = 0;
        foreach (var entry in _scopedPools.Values)
        {
            if (entry.TryGetActivePool(out var pool) && pool is IPoolMetrics metricsPool)
            {
                var metrics = metricsPool.ExportMetrics();
                if (metrics.TryGetValue(PoolConstants.Metrics.ActiveCurrent, out var active))
                {
                    totalObjects += Convert.ToInt64(active);
                }
                if (metrics.TryGetValue(PoolConstants.Metrics.AvailableCurrent, out var available))
                {
                    totalObjects += Convert.ToInt64(available);
                }
            }
        }

        _statistics.TotalObjects = totalObjects;
        _statistics.AverageObjectsPerScope = activeScopeCount > 0
            ? (double)totalObjects / activeScopeCount
            : 0;

        return _statistics;
    }

    /// <summary>
    /// Gets statistics for a specific scope
    /// </summary>
    public Dictionary<string, object>? GetScopeStatistics(PoolScope scope)
    {
        ArgumentNullException.ThrowIfNull(scope);

        if (_scopedPools.TryGetValue(scope, out var entry) &&
            entry.TryGetActivePool(out var pool) &&
            pool is IPoolMetrics metricsPool)
        {
            var stats = metricsPool.ExportMetrics();
            stats["scope_id"] = scope.Id;
            if (scope.TenantId != null) stats["tenant_id"] = scope.TenantId;
            if (scope.UserId != null) stats["user_id"] = scope.UserId;

            var lastAccess = entry.LastAccessUtc;
            stats["last_access"] = lastAccess;
            stats["idle_seconds"] = Math.Max(0.0, (DateTime.UtcNow - lastAccess).TotalSeconds);
            return stats;
        }

        return null;
    }

    /// <summary>
    /// Manually triggers cleanup
    /// </summary>
    public void TriggerCleanup()
    {
        PerformCleanup(null);
    }

    /// <summary>
    /// Disposes all manager-owned pools and releases timer resources.
    /// Does not block on in-flight scope factories; any factory completing after shutdown
    /// begins will dispose its newly created pool exactly once.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _cleanupTimer?.Dispose();

        foreach (var kvp in _scopedPools)
        {
            if (_scopedPools.TryRemove(new KeyValuePair<PoolScope, ScopeEntry>(kvp.Key, kvp.Value)))
            {
                var entry = kvp.Value;
                if (entry.TryTransitionForRemoval(
                        disposeOnRetire: true,
                        isManagerShutdown: true,
                        out var poolToDispose))
                {
                    if (poolToDispose is not null)
                    {
                        entry.DisposePoolOnce(poolToDispose, _logger);
                    }
                }
            }
        }

        _statistics.ActiveScopes = _scopedPools.Count;
        _logger?.LogInformation("Scoped pool manager disposed");
    }

    private enum ScopeEntryState
    {
        Creating = 0,
        Active = 1,
        Removing = 2,
        Removed = 3,
        Disposed = 4
    }

    private enum CreationWaitOutcome
    {
        Active,
        Failed,
        Removed
    }

    /// <summary>
    /// Per-scope ownership coordinator implementing deterministic state transitions:
    /// <c>Creating -> Active -> Removed/Disposed</c> or <c>Creating -> Removing -> Removed/Disposed</c>.
    /// Steady-state active reads are lock-free and allocation-free.
    /// </summary>
    private sealed class ScopeEntry(DateTime createdAtUtc)
    {
        private readonly object _lock = new();
        private int _state = (int)ScopeEntryState.Creating;
        private IObjectPool<T>? _pool;
        private Exception? _creationException;
        private bool _disposeOnRetire;
        private bool _isManagerShutdown;
        private int _disposedOnce;
        private long _lastAccessUtcTicks = createdAtUtc.Ticks;

        public DateTime LastAccessUtc => new(Interlocked.Read(ref _lastAccessUtcTicks), DateTimeKind.Utc);

        public bool IsRemovalRequested => Volatile.Read(ref _state) >= (int)ScopeEntryState.Removing;

        public void Touch(DateTime utcNow)
        {
            Interlocked.Exchange(ref _lastAccessUtcTicks, utcNow.Ticks);
        }

        public bool TryGetActivePool([NotNullWhen(true)] out IObjectPool<T>? pool)
        {
            if (Volatile.Read(ref _state) == (int)ScopeEntryState.Active)
            {
                pool = Volatile.Read(ref _pool);
                return pool is not null;
            }

            pool = null;
            return false;
        }

        public bool TryGetActivePoolAndTouch(DateTime utcNow, [NotNullWhen(true)] out IObjectPool<T>? pool)
        {
            if (Volatile.Read(ref _state) == (int)ScopeEntryState.Active)
            {
                var candidate = Volatile.Read(ref _pool);
                if (candidate is not null)
                {
                    // Update timestamp before returning so concurrent idle cleanup revalidation sees fresh activity.
                    Interlocked.Exchange(ref _lastAccessUtcTicks, utcNow.Ticks);
                    if (Volatile.Read(ref _state) == (int)ScopeEntryState.Active)
                    {
                        pool = candidate;
                        return true;
                    }
                }
            }

            pool = null;
            return false;
        }

        public bool IsActiveAndIdleAt(DateTime cutoffUtc)
        {
            return Volatile.Read(ref _state) == (int)ScopeEntryState.Active &&
                   Interlocked.Read(ref _lastAccessUtcTicks) <= cutoffUtc.Ticks;
        }

        public CreationWaitOutcome WaitForCreation(
            out IObjectPool<T>? pool,
            out Exception? exception,
            out bool wasManagerShutdown)
        {
            lock (_lock)
            {
                while (_state == (int)ScopeEntryState.Creating)
                {
                    Monitor.Wait(_lock);
                }

                if (_state == (int)ScopeEntryState.Active)
                {
                    pool = _pool;
                    exception = null;
                    wasManagerShutdown = false;
                    return CreationWaitOutcome.Active;
                }

                if (_creationException is not null)
                {
                    pool = null;
                    exception = _creationException;
                    wasManagerShutdown = false;
                    return CreationWaitOutcome.Failed;
                }

                pool = null;
                exception = null;
                wasManagerShutdown = _isManagerShutdown;
                return CreationWaitOutcome.Removed;
            }
        }

        public void CompleteWithFailure(Exception ex)
        {
            lock (_lock)
            {
                _creationException = ex;
                if (_state is (int)ScopeEntryState.Creating or (int)ScopeEntryState.Removing)
                {
                    Volatile.Write(ref _state, (int)ScopeEntryState.Removed);
                }

                Monitor.PulseAll(_lock);
            }
        }

        /// <summary>
        /// Attempts to publish <paramref name="pool"/> by transitioning <c>Creating -> Active</c>.
        /// If shutdown or removal occurred while the factory was running, transitions to
        /// <c>Disposed</c>/<c>Removed</c> and reports whether the caller must dispose <paramref name="pool"/>.
        /// </summary>
        public bool TryCommitCreatedPool(
            IObjectPool<T> pool,
            bool managerDisposed,
            out bool shouldDisposePool,
            out bool wasManagerShutdown)
        {
            lock (_lock)
            {
                Volatile.Write(ref _pool, pool);

                if (_state == (int)ScopeEntryState.Creating && !managerDisposed)
                {
                    Volatile.Write(ref _state, (int)ScopeEntryState.Active);
                    shouldDisposePool = false;
                    wasManagerShutdown = false;
                    Monitor.PulseAll(_lock);
                    return true;
                }

                if (_state == (int)ScopeEntryState.Creating && managerDisposed)
                {
                    _disposeOnRetire = true;
                    _isManagerShutdown = true;
                    shouldDisposePool = true;
                    wasManagerShutdown = true;
                    Volatile.Write(ref _state, (int)ScopeEntryState.Disposed);
                    Monitor.PulseAll(_lock);
                    return false;
                }

                // State is Removing (or already Removed/Disposed)
                shouldDisposePool = _disposeOnRetire || managerDisposed;
                wasManagerShutdown = _isManagerShutdown || managerDisposed;
                Volatile.Write(ref _state, shouldDisposePool ? (int)ScopeEntryState.Disposed : (int)ScopeEntryState.Removed);
                Monitor.PulseAll(_lock);
                return false;
            }
        }

        /// <summary>
        /// Transitions an entry for explicit removal or manager shutdown.
        /// Returns <c>true</c> if the entry was <c>Active</c> (caller now owns <paramref name="poolToDispose"/>);
        /// returns <c>false</c> if the entry was <c>Creating</c> (transitions to <c>Removing</c> so the creator
        /// thread will retire the pool upon completion) or already retired.
        /// </summary>
        public bool TryTransitionForRemoval(bool disposeOnRetire, bool isManagerShutdown, out IObjectPool<T>? poolToDispose)
        {
            lock (_lock)
            {
                if (_state == (int)ScopeEntryState.Active)
                {
                    poolToDispose = _pool;
                    _disposeOnRetire = disposeOnRetire;
                    _isManagerShutdown = isManagerShutdown;
                    Volatile.Write(ref _state, disposeOnRetire ? (int)ScopeEntryState.Disposed : (int)ScopeEntryState.Removed);
                    return true;
                }

                if (_state == (int)ScopeEntryState.Creating)
                {
                    _disposeOnRetire = disposeOnRetire;
                    _isManagerShutdown = isManagerShutdown;
                    Volatile.Write(ref _state, (int)ScopeEntryState.Removing);
                    Monitor.PulseAll(_lock);
                    poolToDispose = null;
                    return false;
                }

                poolToDispose = null;
                return false;
            }
        }

        /// <summary>
        /// Atomically revalidates that this entry is still <c>Active</c> and idle as of <paramref name="cutoffUtc"/>,
        /// transitioning it out of <c>Active</c> if eligible for automatic cleanup.
        /// </summary>
        public bool TryTransitionForIdleCleanup(DateTime cutoffUtc, bool disposeOnRetire, out IObjectPool<T>? poolToDispose)
        {
            lock (_lock)
            {
                if (_state != (int)ScopeEntryState.Active ||
                    Interlocked.Read(ref _lastAccessUtcTicks) > cutoffUtc.Ticks)
                {
                    poolToDispose = null;
                    return false;
                }

                poolToDispose = _pool;
                _disposeOnRetire = disposeOnRetire;
                Volatile.Write(ref _state, disposeOnRetire ? (int)ScopeEntryState.Disposed : (int)ScopeEntryState.Removed);
                return true;
            }
        }

        /// <summary>
        /// Disposes <paramref name="pool"/> at most once across all threads and retirement paths.
        /// </summary>
        public void DisposePoolOnce(IObjectPool<T> pool, ILogger? logger)
        {
            if (Interlocked.Exchange(ref _disposedOnce, 1) != 0)
            {
                return;
            }

            if (pool is IDisposable disposable)
            {
                try
                {
                    disposable.Dispose();
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    logger?.LogError(ex, "Error disposing scoped pool");
                }
            }
        }
    }
}
