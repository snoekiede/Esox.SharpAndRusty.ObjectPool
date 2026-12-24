using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace Esox.SharpAndRusty.ObjectPool.CircuitBreaker;

/// <summary>
/// Circuit breaker implementation for protecting against cascading failures
/// </summary>
public class CircuitBreaker : IDisposable
{
    private readonly CircuitBreakerConfiguration _configuration;
    private readonly ILogger? _logger;
    private readonly CircuitBreakerStatistics _statistics = new();
    private readonly ConcurrentQueue<(DateTime Timestamp, bool Success)> _recentOperations = new();
    private readonly object _stateLock = new();
    private Timer? _recoveryTimer;
    private volatile bool _disposed;

    /// <summary>
    /// Creates a new circuit breaker
    /// </summary>
    /// <param name="configuration">Circuit breaker configuration</param>
    /// <param name="logger">Optional logger</param>
    public CircuitBreaker(CircuitBreakerConfiguration configuration, ILogger? logger = null)
    {
        _configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
        _logger = logger;
        _statistics.ConfiguredOpenDuration = _configuration.OpenDuration;

        _logger?.LogInformation(
            "Circuit breaker initialized: FailureThreshold={Threshold}, OpenDuration={Duration}, SuccessThreshold={Success}",
            _configuration.FailureThreshold,
            _configuration.OpenDuration,
            _configuration.SuccessThreshold);
    }

    /// <summary>
    /// Gets the current circuit breaker statistics
    /// </summary>
    public CircuitBreakerStatistics GetStatistics()
    {
        lock (_stateLock)
        {
            CleanupOldOperations();
            return _statistics;
        }
    }

    /// <summary>
    /// Executes an operation with circuit breaker protection
    /// </summary>
    /// <typeparam name="T">Return type</typeparam>
    /// <param name="operation">The operation to execute</param>
    /// <returns>The result of the operation</returns>
    /// <exception cref="CircuitBreakerOpenException">Thrown when circuit is open</exception>
    public T Execute<T>(Func<T> operation)
    {
        // Check if circuit allows operation
        if (!TryAcquirePermission())
        {
            lock (_stateLock)
            {
                _statistics.RejectedOperations++;
                throw new CircuitBreakerOpenException(_statistics);
            }
        }

        try
        {
            var result = operation();
            RecordSuccess();
            return result;
        }
        catch (Exception ex)
        {
            RecordFailure(ex);
            throw;
        }
    }

    /// <summary>
    /// Executes an async operation with circuit breaker protection
    /// </summary>
    public async Task<T> ExecuteAsync<T>(Func<Task<T>> operation)
    {
        if (!TryAcquirePermission())
        {
            lock (_stateLock)
            {
                _statistics.RejectedOperations++;
                throw new CircuitBreakerOpenException(_statistics);
            }
        }

        try
        {
            var result = await operation().ConfigureAwait(false);
            RecordSuccess();
            return result;
        }
        catch (Exception ex)
        {
            RecordFailure(ex);
            throw;
        }
    }

    /// <summary>
    /// Tries to execute an operation, returning success status
    /// </summary>
    public bool TryExecute<T>(Func<T> operation, out T? result)
    {
        result = default;

        if (!TryAcquirePermission())
        {
            lock (_stateLock)
            {
                _statistics.RejectedOperations++;
            }
            return false;
        }

        try
        {
            result = operation();
            RecordSuccess();
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            RecordFailure(ex);
            return false;
        }
    }

    /// <summary>
    /// Internal non-throwing execution path used by <see cref="Pools.DynamicObjectPool{T}"/>
    /// to avoid exception allocation when the circuit breaker is open.
    /// </summary>
    internal bool TryExecuteInternal<T>(
        Func<T> operation,
        out T result,
        out Exception? exception,
        Func<T, bool>? shouldRecordSuccess = null)
    {
        if (!TryAcquirePermission())
        {
            lock (_stateLock)
            {
                _statistics.RejectedOperations++;
            }

            result = default!;
            exception = null;
            return false;
        }

        try
        {
            result = operation();
            if (shouldRecordSuccess is null || shouldRecordSuccess(result))
            {
                RecordSuccess();
            }
            exception = null;
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            RecordFailure(ex);
            result = default!;
            exception = ex;
            return false;
        }
    }

    /// <summary>
    /// Checks if the circuit allows operations
    /// </summary>
    private bool TryAcquirePermission()
    {
        Action<CircuitBreakerStatistics>? callback = null;
        bool allowed;

        lock (_stateLock)
        {
            CleanupOldOperations();

            switch (_statistics.State)
            {
                case CircuitState.Closed:
                    allowed = true;
                    break;

                case CircuitState.Open:
                    // Check if we should transition to half-open
                    if (_configuration.EnableAutomaticRecovery &&
                        _statistics.CircuitOpenedAt.HasValue &&
                        DateTime.UtcNow - _statistics.CircuitOpenedAt.Value >= _configuration.OpenDuration)
                    {
                        callback = TransitionToHalfOpenLocked();
                        allowed = true;
                    }
                    else
                    {
                        allowed = false;
                    }
                    break;

                case CircuitState.HalfOpen:
                    // Allow limited operations in half-open state
                    allowed = true;
                    break;

                default:
                    allowed = false;
                    break;
            }
        }

        callback?.Invoke(_statistics);
        return allowed;
    }

    /// <summary>
    /// Records a successful operation
    /// </summary>
    private void RecordSuccess()
    {
        Action<CircuitBreakerStatistics>? callback = null;

        lock (_stateLock)
        {
            _statistics.TotalOperations++;
            _statistics.SuccessfulOperations++;
            _statistics.ConsecutiveFailures = 0;

            _recentOperations.Enqueue((DateTime.UtcNow, true));

            if (_statistics.State == CircuitState.HalfOpen)
            {
                _statistics.ConsecutiveSuccesses++;

                if (_statistics.ConsecutiveSuccesses >= _configuration.SuccessThreshold)
                {
                    callback = TransitionToClosedLocked();
                }
            }

            _logger?.LogDebug(
                "Circuit breaker success recorded. State: {State}, Success rate: {Rate:F2}%",
                _statistics.State,
                _statistics.SuccessRate);
        }

        callback?.Invoke(_statistics);
    }

    /// <summary>
    /// Records a failed operation
    /// </summary>
    private void RecordFailure(Exception exception)
    {
        // Evaluate user-provided predicate outside _stateLock to prevent re-entrancy/deadlocks.
        if (_configuration.IsFailureException != null &&
            !_configuration.IsFailureException(exception))
        {
            _logger?.LogDebug("Exception ignored by circuit breaker: {Exception}", exception.GetType().Name);
            return;
        }

        Action<CircuitBreakerStatistics>? callback = null;

        lock (_stateLock)
        {
            _statistics.TotalOperations++;
            _statistics.FailedOperations++;
            _statistics.ConsecutiveFailures++;
            _statistics.ConsecutiveSuccesses = 0;
            _statistics.LastException = exception;

            _recentOperations.Enqueue((DateTime.UtcNow, false));

            _logger?.LogWarning(
                exception,
                "Circuit breaker failure recorded. Consecutive failures: {Count}, State: {State}",
                _statistics.ConsecutiveFailures,
                _statistics.State);

            // Check if we should open the circuit
            if (_statistics.State == CircuitState.Closed)
            {
                if (ShouldOpenCircuit())
                {
                    callback = TransitionToOpenLocked();
                }
            }
            else if (_statistics.State == CircuitState.HalfOpen)
            {
                // Any failure in half-open state reopens the circuit
                callback = TransitionToOpenLocked();
            }
        }

        callback?.Invoke(_statistics);
    }

    /// <summary>
    /// Determines if the circuit should be opened
    /// </summary>
    private bool ShouldOpenCircuit()
    {
        // Check consecutive failures threshold
        if (_statistics.ConsecutiveFailures >= _configuration.FailureThreshold)
        {
            _logger?.LogWarning(
                "Circuit breaker threshold reached: {Count} consecutive failures",
                _statistics.ConsecutiveFailures);
            return true;
        }

        // Check failure percentage threshold
        if (_statistics.TotalOperations >= _configuration.MinimumThroughput)
        {
            if (_statistics.FailurePercentage >= _configuration.FailurePercentageThreshold)
            {
                _logger?.LogWarning(
                    "Circuit breaker failure percentage threshold reached: {Percentage:F2}%",
                    _statistics.FailurePercentage);
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Transitions circuit to open state (caller must hold <see cref="_stateLock"/>).
    /// Returns the callback to invoke after releasing the lock.
    /// </summary>
    private Action<CircuitBreakerStatistics>? TransitionToOpenLocked()
    {
        _statistics.State = CircuitState.Open;
        _statistics.CircuitOpenedAt = DateTime.UtcNow;
        _statistics.LastStateChange = DateTime.UtcNow;
        _statistics.ConfiguredOpenDuration = _configuration.OpenDuration;
        _statistics.CircuitOpenCount++;

        _logger?.LogError(
            "Circuit breaker opened. Consecutive failures: {Failures}, Failure rate: {Rate:F2}%",
            _statistics.ConsecutiveFailures,
            _statistics.FailurePercentage);

        // Set up recovery timer if automatic recovery is enabled and not disposed
        if (!_disposed && _configuration.EnableAutomaticRecovery)
        {
            _recoveryTimer?.Dispose();
            _recoveryTimer = new Timer(
                _ => TryTransitionToHalfOpen(),
                null,
                _configuration.OpenDuration,
                Timeout.InfiniteTimeSpan);
        }

        return _configuration.OnCircuitOpen;
    }

    /// <summary>
    /// Transitions circuit to half-open state (caller must hold <see cref="_stateLock"/>).
    /// Returns the callback to invoke after releasing the lock.
    /// </summary>
    private Action<CircuitBreakerStatistics>? TransitionToHalfOpenLocked()
    {
        _statistics.State = CircuitState.HalfOpen;
        _statistics.LastStateChange = DateTime.UtcNow;
        _statistics.ConsecutiveSuccesses = 0;

        _logger?.LogInformation("Circuit breaker entering half-open state for recovery testing");

        return _configuration.OnCircuitHalfOpen;
    }

    /// <summary>
    /// Transitions circuit to closed state (caller must hold <see cref="_stateLock"/>).
    /// Returns the callback to invoke after releasing the lock.
    /// </summary>
    private Action<CircuitBreakerStatistics>? TransitionToClosedLocked()
    {
        _statistics.State = CircuitState.Closed;
        _statistics.LastStateChange = DateTime.UtcNow;
        _statistics.ConsecutiveFailures = 0;
        _statistics.ConsecutiveSuccesses = 0;
        _statistics.CircuitOpenedAt = null;

        _logger?.LogInformation("Circuit breaker closed. Service recovered successfully");

        return _configuration.OnCircuitClose;
    }

    /// <summary>
    /// Attempts to transition to half-open state (called by timer)
    /// </summary>
    private void TryTransitionToHalfOpen()
    {
        Action<CircuitBreakerStatistics>? callback = null;

        lock (_stateLock)
        {
            if (!_disposed && _statistics.State == CircuitState.Open)
            {
                callback = TransitionToHalfOpenLocked();
            }
        }

        callback?.Invoke(_statistics);
    }

    /// <summary>
    /// Cleans up operations outside the failure window
    /// </summary>
    private void CleanupOldOperations()
    {
        var cutoff = DateTime.UtcNow - _configuration.FailureWindow;

        while (_recentOperations.TryPeek(out var operation))
        {
            if (operation.Timestamp < cutoff)
            {
                _recentOperations.TryDequeue(out _);
            }
            else
            {
                break;
            }
        }
    }

    /// <summary>
    /// Manually resets the circuit breaker to closed state
    /// </summary>
    public void Reset()
    {
        Action<CircuitBreakerStatistics>? callback;

        lock (_stateLock)
        {
            _logger?.LogInformation("Circuit breaker manually reset");
            callback = TransitionToClosedLocked();
            _recentOperations.Clear();
        }

        callback?.Invoke(_statistics);
    }

    /// <summary>
    /// Manually opens the circuit breaker
    /// </summary>
    public void Trip()
    {
        Action<CircuitBreakerStatistics>? callback;

        lock (_stateLock)
        {
            _logger?.LogWarning("Circuit breaker manually tripped");
            callback = TransitionToOpenLocked();
        }

        callback?.Invoke(_statistics);
    }

    /// <summary>
    /// Disposes the circuit breaker
    /// </summary>
    public void Dispose()
    {
        Timer? timerToDispose;
        lock (_stateLock)
        {
            if (_disposed) return;

            _disposed = true;
            timerToDispose = _recoveryTimer;
            _recoveryTimer = null;
        }

        timerToDispose?.Dispose();
        _logger?.LogInformation("Circuit breaker disposed");
    }
}
