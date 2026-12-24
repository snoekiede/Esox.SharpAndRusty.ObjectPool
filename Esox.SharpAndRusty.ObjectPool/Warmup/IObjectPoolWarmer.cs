using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Warmup;

/// <summary>
/// Explicit lifecycle state of a pool warm-up operation.
/// </summary>
public enum WarmupState
{
    /// <summary>
    /// Warm-up has not been started.
    /// </summary>
    NotStarted,

    /// <summary>
    /// Warm-up is currently in progress.
    /// </summary>
    InProgress,

    /// <summary>
    /// Warm-up completed and achieved the requested target size.
    /// </summary>
    Completed,

    /// <summary>
    /// Warm-up created at least one resource, but did not reach the full requested target due to
    /// factory errors, duplicate instances, or capacity constraints.
    /// </summary>
    PartiallyCompleted,

    /// <summary>
    /// Warm-up failed without creating any resources (for example, all factory invocations failed,
    /// no factory was configured, the circuit breaker opened, or the pool was disposed).
    /// </summary>
    Failed,

    /// <summary>
    /// Warm-up was cancelled via the caller's <see cref="CancellationToken"/> before reaching the target.
    /// </summary>
    Cancelled
}

/// <summary>
/// Interface for pool warm-up functionality
/// </summary>
/// <typeparam name="T">The type of object in the pool</typeparam>
public interface IObjectPoolWarmer<T> where T : notnull
{
    /// <summary>
    /// Warms up the pool by pre-creating objects to the target size.
    /// <para>
    /// <b>Outcome semantics:</b>
    /// <list type="bullet">
    /// <item><description><b>Already satisfied:</b> Returns success (<see cref="Unit.Value"/>) idempotently with <see cref="WarmupState.Completed"/>.</description></item>
    /// <item><description><b>Full success:</b> Returns success with <see cref="WarmupState.Completed"/> and <see cref="WarmupStatus.IsWarmedUp"/> = <c>true</c>.</description></item>
    /// <item><description><b>Partial success:</b> When at least one object is created but some factory invocations fail, returns success with <see cref="WarmupState.PartiallyCompleted"/>, <see cref="WarmupStatus.IsWarmedUp"/> = <c>false</c>, and all recorded errors in <see cref="WarmupStatus.Errors"/>.</description></item>
    /// <item><description><b>Failure:</b> When all factory invocations fail, the circuit breaker opens, a warm-up is already in progress, or the pool is shutting down/disposed, returns a failure <see cref="ExtendedResult{Unit, Error}"/>.</description></item>
    /// <item><description><b>Cancellation:</b> Returns a failure result with <see cref="WarmupState.Cancelled"/> and retires any resources created after cancellation.</description></item>
    /// </list>
    /// </para>
    /// </summary>
    /// <param name="targetSize">The target number of objects to pre-create.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task representing the warm-up operation.</returns>
    Task<ExtendedResult<Unit, Error>> WarmUpAsync(int targetSize, CancellationToken cancellationToken = default);

    /// <summary>
    /// Warms up the pool to a percentage of maximum capacity, following the same lifecycle and
    /// error handling semantics as <see cref="WarmUpAsync"/>.
    /// </summary>
    /// <param name="targetPercentage">Target percentage (0-100) of maximum capacity.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task representing the warm-up operation.</returns>
    Task<ExtendedResult<Unit, Error>> WarmUpToPercentageAsync(double targetPercentage, CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets a consistent, thread-safe snapshot of the current warm-up status.
    /// </summary>
    WarmupStatus GetWarmupStatus();
}

/// <summary>
/// Status snapshot for pool warm-up operations.
/// </summary>
public class WarmupStatus
{
    /// <summary>
    /// Explicit state of the warm-up operation.
    /// </summary>
    public WarmupState State { get; set; } = WarmupState.NotStarted;

    /// <summary>
    /// Whether the requested warm-up target has been achieved (<see cref="State"/> == <see cref="WarmupState.Completed"/>).
    /// </summary>
    public bool IsWarmedUp { get; set; }

    /// <summary>
    /// Number of objects created and registered during warm-up.
    /// </summary>
    public int ObjectsCreated { get; set; }

    /// <summary>
    /// Target number of objects for warm-up.
    /// </summary>
    public int TargetSize { get; set; }

    /// <summary>
    /// Time taken for warm-up.
    /// </summary>
    public TimeSpan WarmupDuration { get; set; }

    /// <summary>
    /// When the warm-up finished, or <c>null</c> if not started or still in progress.
    /// </summary>
    public DateTime? CompletedAt { get; set; }

    /// <summary>
    /// Snapshot of any errors that occurred during warm-up.
    /// </summary>
    public List<string> Errors { get; set; } = [];

    /// <summary>
    /// Warm-up progress percentage (0-100).
    /// </summary>
    public double ProgressPercentage => TargetSize > 0
        ? Math.Min(100.0, (double)ObjectsCreated / TargetSize * 100.0)
        : (State == WarmupState.Completed ? 100.0 : 0.0);
}
