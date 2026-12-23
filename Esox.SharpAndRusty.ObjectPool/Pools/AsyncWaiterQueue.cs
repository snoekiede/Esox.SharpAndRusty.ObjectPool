namespace Esox.SharpAndRusty.ObjectPool.Pools;

/// <summary>
/// Asynchronous waiter queue that wakes waiting callers without accumulating permits.
/// Synchronous returns incur zero allocations and zero permit buildup when no waiters are queued.
/// </summary>
internal sealed class AsyncWaiterQueue : IDisposable
{
#if NET9_0_OR_GREATER
    private readonly Lock _syncLock = new();
#else
    private readonly object _syncLock = new();
#endif
    private readonly LinkedList<TaskCompletionSource<bool>> _waiters = new();
    private int _waiterCount;
    private volatile bool _disposed;

    /// <summary>
    /// Gets the number of currently queued async waiters.
    /// </summary>
    public int WaiterCount => Volatile.Read(ref _waiterCount);

    /// <summary>
    /// Enqueues a new waiter. Callers MUST re-check the guarded condition after calling
    /// <see cref="Enqueue"/> to prevent lost wakeups.
    /// </summary>
    public WaiterRegistration Enqueue()
    {
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        LinkedListNode<TaskCompletionSource<bool>>? node = null;

        lock (_syncLock)
        {
            if (_disposed)
            {
                tcs.TrySetResult(false);
            }
            else
            {
                node = _waiters.AddLast(tcs);
                Interlocked.Increment(ref _waiterCount);
            }
        }

        return new WaiterRegistration(this, tcs, node);
    }

    /// <summary>
    /// Wakes a single queued waiter, if any. Zero-allocation no-op when no waiters are present.
    /// </summary>
    public void SignalOne()
    {
        if (Volatile.Read(ref _waiterCount) == 0)
        {
            return;
        }

        while (true)
        {
            TaskCompletionSource<bool>? toWake = null;

            lock (_syncLock)
            {
                if (_waiters.First is { } first)
                {
                    toWake = first.Value;
                    _waiters.RemoveFirst();
                    Interlocked.Decrement(ref _waiterCount);
                }
            }

            if (toWake is null)
            {
                return;
            }

            // If this waiter was cancelled concurrently, loop and wake the next one.
            if (toWake.TrySetResult(true))
            {
                return;
            }
        }
    }

    /// <summary>
    /// Wakes all currently queued waiters once (without waking waiters enqueued afterwards).
    /// </summary>
    public void SignalAll()
    {
        if (Volatile.Read(ref _waiterCount) == 0)
        {
            return;
        }

        List<TaskCompletionSource<bool>>? toWake = null;

        lock (_syncLock)
        {
            if (_waiters.Count > 0)
            {
                toWake = new List<TaskCompletionSource<bool>>(_waiters.Count);
                while (_waiters.First is { } first)
                {
                    toWake.Add(first.Value);
                    _waiters.RemoveFirst();
                    Interlocked.Decrement(ref _waiterCount);
                }
            }
        }

        if (toWake is not null)
        {
            foreach (var tcs in toWake)
            {
                tcs.TrySetResult(true);
            }
        }
    }

    private void TryRemove(LinkedListNode<TaskCompletionSource<bool>>? node)
    {
        if (node is null)
        {
            return;
        }

        lock (_syncLock)
        {
            if (node.List == _waiters)
            {
                _waiters.Remove(node);
                Interlocked.Decrement(ref _waiterCount);
            }
        }
    }

    public void Dispose()
    {
        List<TaskCompletionSource<bool>>? toCancel = null;

        lock (_syncLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            if (_waiters.Count > 0)
            {
                toCancel = new List<TaskCompletionSource<bool>>(_waiters.Count);
                while (_waiters.First is { } first)
                {
                    toCancel.Add(first.Value);
                    _waiters.RemoveFirst();
                    Interlocked.Decrement(ref _waiterCount);
                }
            }
        }

        if (toCancel is not null)
        {
            foreach (var tcs in toCancel)
            {
                tcs.TrySetResult(false);
            }
        }
    }

    internal readonly struct WaiterRegistration(
        AsyncWaiterQueue queue,
        TaskCompletionSource<bool> tcs,
        LinkedListNode<TaskCompletionSource<bool>>? node)
    {
        public Task<bool> Task => tcs.Task;

        /// <summary>
        /// Cancels this waiter registration. If a signal already claimed and woke this waiter,
        /// forwards the signal to the next waiter when <paramref name="forwardSignalIfAlreadyWoken"/> is true.
        /// </summary>
        public void Cancel(bool forwardSignalIfAlreadyWoken)
        {
            queue.TryRemove(node);

            if (!tcs.TrySetCanceled() && forwardSignalIfAlreadyWoken && tcs.Task.IsCompletedSuccessfully && tcs.Task.Result)
            {
                queue.SignalOne();
            }
        }
    }
}
