namespace Esox.SharpAndRusty.ObjectPool.Pools;

/// <summary>
/// Zero-allocation monotonic deadline tracker backed by <see cref="TimeProvider"/>
/// (defaulting to <see cref="TimeProvider.System"/>, which uses <see cref="System.Diagnostics.Stopwatch"/>).
/// Complements <see cref="CancellationTokenSource.CancelAfter(TimeSpan)"/> so delayed timer callbacks
/// cannot allow an acquisition to proceed after its intended elapsed deadline.
/// </summary>
internal readonly struct AcquisitionDeadline
{
    private readonly TimeProvider _timeProvider;
    private readonly long _startTimestamp;
    private readonly TimeSpan _timeout;

    public AcquisitionDeadline(TimeSpan timeout, TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _startTimestamp = _timeProvider.GetTimestamp();
        _timeout = timeout;
    }

    /// <summary>
    /// Gets the configured total timeout duration.
    /// </summary>
    public TimeSpan Timeout => _timeout;

    /// <summary>
    /// Returns <c>true</c> if the monotonic elapsed duration since construction has reached
    /// or exceeded <see cref="Timeout"/>.
    /// </summary>
    public bool IsExpired =>
        _timeout != System.Threading.Timeout.InfiniteTimeSpan &&
        _timeProvider.GetElapsedTime(_startTimestamp) >= _timeout;
}
