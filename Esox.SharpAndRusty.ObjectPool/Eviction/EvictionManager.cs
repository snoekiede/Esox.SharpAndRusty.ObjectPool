using Esox.SharpAndRusty.ObjectPool.Pools;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using System.Diagnostics;

namespace Esox.SharpAndRusty.ObjectPool.Eviction;

/// <summary>
/// Manages eviction of objects from a pool based on TTL and idle timeout
/// </summary>
/// <typeparam name="T">The type of object in the pool</typeparam>
public class EvictionManager<T> : IDisposable where T : notnull
{
    private readonly EvictionConfiguration _configuration;
    private readonly ConcurrentDictionary<T, ObjectMetadata> _metadata;
    private readonly ILogger? _logger;
    private readonly EvictionStatistics _statistics = new();
    private volatile bool _disposed;

    /// <summary>
    /// Creates a new eviction manager
    /// </summary>
    /// <param name="configuration">Eviction configuration</param>
    /// <param name="logger">Optional logger</param>
    public EvictionManager(EvictionConfiguration configuration, ILogger? logger = null)
    {
        _configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
        _logger = logger;
        _metadata = !typeof(T).IsValueType
            ? new ConcurrentDictionary<T, ObjectMetadata>(ReferenceEqualityComparer<T>.Instance)
            : new ConcurrentDictionary<T, ObjectMetadata>();
    }

    /// <summary>
    /// Tracks a new object in the pool
    /// </summary>
    public void TrackObject(T obj)
    {
        if (_configuration.Policy == EvictionPolicy.None) return;

        _metadata.TryAdd(obj, new ObjectMetadata());
    }

    /// <summary>
    /// Records when an object is accessed
    /// </summary>
    public void RecordAccess(T obj)
    {
        if (_configuration.Policy == EvictionPolicy.None) return;

        if (_metadata.TryGetValue(obj, out var metadata))
        {
            metadata.LastAccessedAt = DateTime.UtcNow;
            metadata.IncrementAccessCount();
        }
    }

    /// <summary>
    /// Records when an object is returned to the pool
    /// </summary>
    public void RecordReturn(T obj)
    {
        if (_configuration.Policy == EvictionPolicy.None) return;

        if (_metadata.TryGetValue(obj, out var metadata))
        {
            metadata.LastReturnedAt = DateTime.UtcNow;
        }
    }

    /// <summary>
    /// Stops tracking an object
    /// </summary>
    public void UntrackObject(T obj)
    {
        _metadata.TryRemove(obj, out _);
    }

    /// <summary>
    /// Checks if an object should be evicted.
    /// If a user-provided <see cref="EvictionConfiguration.CustomEvictionPredicate"/> throws a non-fatal
    /// exception, logs the error and conservatively returns <c>true</c> so the resource can be retired.
    /// </summary>
    public bool ShouldEvict(T obj)
    {
        return TryEvaluateEviction(obj, out var evaluation) && evaluation.Decision != EvictionDecision.Keep;
    }

    internal enum EvictionDecision
    {
        Keep,
        Evict,
        PredicateFailed
    }

    internal readonly struct EvictionEvaluation
    {
        public EvictionDecision Decision { get; init; }
        public bool TtlExpired { get; init; }
        public bool IdleExpired { get; init; }
        public bool CustomEviction { get; init; }
        public int ObservedAccessCount { get; init; }
        public DateTime? ObservedLastReturnedAt { get; init; }
        public Exception? Exception { get; init; }

        /// <summary>
        /// Resolves the deterministic <see cref="Lifecycle.EvictionReason"/> for this evaluation
        /// without re-evaluating any user predicate.
        /// <para>
        /// Precedence when multiple conditions hold simultaneously:
        /// <see cref="Lifecycle.EvictionReason.CustomPredicateFailed"/> &gt;
        /// <see cref="Lifecycle.EvictionReason.TimeToLive"/> &gt;
        /// <see cref="Lifecycle.EvictionReason.IdleTimeout"/> &gt;
        /// <see cref="Lifecycle.EvictionReason.CustomPredicate"/>.
        /// </para>
        /// </summary>
        public Lifecycle.EvictionReason ResolveEvictionReason()
        {
            if (Decision == EvictionDecision.PredicateFailed)
            {
                return Lifecycle.EvictionReason.CustomPredicateFailed;
            }

            if (TtlExpired)
            {
                return Lifecycle.EvictionReason.TimeToLive;
            }

            if (IdleExpired)
            {
                return Lifecycle.EvictionReason.IdleTimeout;
            }

            if (CustomEviction)
            {
                return Lifecycle.EvictionReason.CustomPredicate;
            }

            return Lifecycle.EvictionReason.Manual;
        }
    }

    /// <summary>
    /// Evaluates eviction eligibility once for <paramref name="obj"/>, capturing reason flags and
    /// metadata snapshot for concurrency validation. Non-fatal exceptions from
    /// <see cref="EvictionConfiguration.CustomEvictionPredicate"/> are caught, logged, and classified
    /// as <see cref="EvictionDecision.PredicateFailed"/> for conservative retirement.
    /// </summary>
    internal bool TryEvaluateEviction(T obj, out EvictionEvaluation evaluation)
    {
        if (_configuration.Policy == EvictionPolicy.None || !_metadata.TryGetValue(obj, out var metadata))
        {
            evaluation = default;
            return false;
        }

        var observedAccessCount = metadata.AccessCount;
        var observedLastReturnedAt = metadata.LastReturnedAt;

        bool ttlExpired = _configuration.Policy is EvictionPolicy.TimeToLive or EvictionPolicy.Combined
                          && metadata.Age >= _configuration.TimeToLive;
        bool idleExpired = _configuration.Policy is EvictionPolicy.IdleTimeout or EvictionPolicy.Combined
                           && metadata.IdleTime >= _configuration.IdleTimeout;
        bool customEviction = false;

        if (_configuration.CustomEvictionPredicate is not null)
        {
            try
            {
                customEviction = _configuration.CustomEvictionPredicate(obj, metadata);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                _logger?.LogError(ex, "Custom eviction predicate threw while evaluating resource; conservatively retiring resource.");
                evaluation = new EvictionEvaluation
                {
                    Decision = EvictionDecision.PredicateFailed,
                    TtlExpired = ttlExpired,
                    IdleExpired = idleExpired,
                    CustomEviction = true,
                    ObservedAccessCount = observedAccessCount,
                    ObservedLastReturnedAt = observedLastReturnedAt,
                    Exception = ex
                };
                return true;
            }
        }

        var shouldEvict = ttlExpired || idleExpired || customEviction;
        evaluation = new EvictionEvaluation
        {
            Decision = shouldEvict ? EvictionDecision.Evict : EvictionDecision.Keep,
            TtlExpired = ttlExpired,
            IdleExpired = idleExpired,
            CustomEviction = customEviction,
            ObservedAccessCount = observedAccessCount,
            ObservedLastReturnedAt = observedLastReturnedAt
        };
        return true;
    }

    /// <summary>
    /// Confirms a Phase 1 <see cref="EvictionEvaluation"/> without re-invoking the user predicate
    /// when the object's metadata has not changed since candidate discovery; re-evaluates only if
    /// the object was concurrently acquired and returned in the interim.
    /// </summary>
    internal EvictionEvaluation TryConfirmOrReevaluateEviction(T obj, EvictionEvaluation initialEvaluation)
    {
        if (!_metadata.TryGetValue(obj, out var metadata))
        {
            return new EvictionEvaluation { Decision = EvictionDecision.Keep };
        }

        // Fast path: object was not concurrently acquired/returned since Phase 1 -> avoid redundant predicate call.
        if (metadata.AccessCount == initialEvaluation.ObservedAccessCount &&
            metadata.LastReturnedAt == initialEvaluation.ObservedLastReturnedAt)
        {
            return initialEvaluation;
        }

        // Object was concurrently used and returned since Phase 1 -> re-evaluate against fresh metadata.
        return TryEvaluateEviction(obj, out var freshEvaluation)
            ? freshEvaluation
            : new EvictionEvaluation { Decision = EvictionDecision.Keep };
    }

    /// <summary>
    /// Commits eviction statistics and untracks <paramref name="obj"/> using an already-computed
    /// <see cref="EvictionEvaluation"/> without re-invoking user predicates.
    /// </summary>
    internal void CommitEviction(T obj, EvictionEvaluation evaluation)
    {
        if (evaluation.TtlExpired) _statistics.IncrementTtlEvictions();
        if (evaluation.IdleExpired) _statistics.IncrementIdleEvictions();
        if (evaluation.CustomEviction) _statistics.IncrementCustomEvictions();

        _metadata.TryRemove(obj, out _);
        _statistics.IncrementTotalEvictions();
    }

    /// <summary>
    /// Runs eviction on a collection of objects
    /// </summary>
    /// <param name="objects">Objects to check for eviction</param>
    /// <param name="removeAction">Action to call when an object should be removed</param>
    /// <returns>Number of objects evicted</returns>
    public int RunEviction(IEnumerable<T> objects, Action<T> removeAction)
    {
        ArgumentNullException.ThrowIfNull(removeAction);
        return RunEviction(objects, obj =>
        {
            removeAction(obj);
            return true;
        });
    }

    /// <summary>
    /// Runs eviction on a collection of objects, only disposing and untracking objects
    /// for which <paramref name="tryRemoveFunc"/> succeeds in claiming ownership.
    /// </summary>
    /// <param name="objects">Objects to check for eviction</param>
    /// <param name="tryRemoveFunc">Callback that attempts to atomically remove the object from the pool; returns <c>true</c> only if ownership was transferred.</param>
    /// <returns>Number of objects evicted</returns>
    public int RunEviction(IEnumerable<T> objects, Func<T, bool> tryRemoveFunc)
    {
        return RunEviction(objects, tryRemoveFunc, disposeInManager: true);
    }

    internal int RunEviction(IEnumerable<T> objects, Func<T, bool> tryRemoveFunc, bool disposeInManager)
    {
        ArgumentNullException.ThrowIfNull(tryRemoveFunc);
        if (_configuration.Policy == EvictionPolicy.None) return 0;

        var stopwatch = Stopwatch.StartNew();
        var evictedCount = 0;

        try
        {
            foreach (var obj in objects)
            {
                if (evictedCount >= _configuration.MaxEvictionsPerRun)
                {
                    break;
                }

                if (!TryEvaluateEviction(obj, out var evaluation) || evaluation.Decision == EvictionDecision.Keep)
                {
                    continue;
                }

                // Atomically transfer ownership from the pool before disposing or untracking.
                if (!tryRemoveFunc(obj))
                {
                    continue;
                }

                if (_logger is not null && _logger.IsEnabled(LogLevel.Debug))
                {
                    _logger.LogDebug(
                        "Evicting object: TTL={TTL}, Idle={IdleExpired}, Custom={Custom}, PredicateFailed={PredicateFailed}",
                        evaluation.TtlExpired,
                        evaluation.IdleExpired,
                        evaluation.CustomEviction,
                        evaluation.Decision == EvictionDecision.PredicateFailed);
                }

                // Dispose only after ownership has been successfully claimed (unless caller already retired it)
                if (disposeInManager && _configuration.DisposeEvictedObjects && obj is IDisposable disposable)
                {
                    try
                    {
                        disposable.Dispose();
                    }
                    catch (Exception ex) when (ex is not OutOfMemoryException)
                    {
                        _logger?.LogError(ex, "Error disposing evicted object");
                    }
                }

                CommitEviction(obj, evaluation);
                evictedCount++;
            }
        }
        finally
        {
            stopwatch.Stop();
            RecordEvictionRun(evictedCount, stopwatch.Elapsed);
        }

        return evictedCount;
    }

    /// <summary>
    /// Gets the maximum number of objects that may be evicted in a single eviction run.
    /// </summary>
    internal int MaxEvictionsPerRun => _configuration.MaxEvictionsPerRun;

    /// <summary>
    /// Returns <c>true</c> if eviction is enabled (<see cref="EvictionPolicy"/> is not <see cref="EvictionPolicy.None"/>).
    /// </summary>
    internal bool IsEnabled => _configuration.Policy != EvictionPolicy.None;

    /// <summary>
    /// Evaluates whether an already-popped object should be evicted, and if so updates per-reason
    /// eviction counters and removes its tracking metadata.
    /// </summary>
    internal bool TryConsumeEviction(T obj)
    {
        if (!TryEvaluateEviction(obj, out var evaluation) || evaluation.Decision == EvictionDecision.Keep)
        {
            return false;
        }

        CommitEviction(obj, evaluation);
        return true;
    }

    /// <summary>
    /// Records summary statistics for a single-pass eviction run.
    /// </summary>
    internal void RecordEvictionRun(int evictedCount, TimeSpan elapsed)
    {
        _statistics.LastEvictionRun = DateTime.UtcNow;
        _statistics.LastEvictionDuration = elapsed;
        _statistics.IncrementEvictionRuns();

        if (evictedCount > 0 && _logger is not null && _logger.IsEnabled(LogLevel.Information))
        {
            _logger.LogInformation(
                "Eviction run completed: {Count} objects evicted in {Duration}ms",
                evictedCount,
                elapsed.TotalMilliseconds);
        }
    }

    /// <summary>
    /// Gets the metadata for an object
    /// </summary>
    public ObjectMetadata? GetMetadata(T obj)
    {
        _metadata.TryGetValue(obj, out var metadata);
        return metadata;
    }

    /// <summary>
    /// Gets eviction statistics
    /// </summary>
    public EvictionStatistics GetStatistics() => _statistics;

    /// <summary>
    /// Gets all tracked objects with their metadata
    /// </summary>
    public IReadOnlyDictionary<T, ObjectMetadata> GetAllMetadata()
    {
        return _metadata;
    }

    /// <summary>
    /// Manually triggers an eviction check
    /// </summary>
    public void TriggerEviction()
    {
        _logger?.LogInformation("Manual eviction triggered");
    }

    /// <summary>
    /// Disposes the eviction manager
    /// </summary>
    public void Dispose()
    {
        if (_disposed) return;

        _metadata.Clear();
        _disposed = true;

        _logger?.LogInformation("Eviction manager disposed");
    }
}

