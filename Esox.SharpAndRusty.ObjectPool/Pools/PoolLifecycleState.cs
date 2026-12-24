namespace Esox.SharpAndRusty.ObjectPool.Pools;

/// <summary>
/// Explicit internal lifecycle state for an object pool.
/// Transitions are strictly monotonic: <see cref="Running"/> → <see cref="Disposing"/> → <see cref="Disposed"/>.
/// </summary>
internal enum PoolLifecycleState
{
    /// <summary>The pool is active and accepting acquisitions, returns, warm-up, and eviction.</summary>
    Running = 0,

    /// <summary>Shutdown has begun; new acquisitions/warm-up/eviction are rejected while available resources are being drained.</summary>
    Disposing = 1,

    /// <summary>Shutdown has completed; any remaining outstanding leases will be retired when returned.</summary>
    Disposed = 2
}
