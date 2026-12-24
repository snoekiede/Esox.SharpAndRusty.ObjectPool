namespace Esox.SharpAndRusty.ObjectPool.Pools;

/// <summary>
/// Categories of pool state transitions that an asynchronous waiter is waiting for.
/// Used to deliver targeted notifications without spinning or thundering herds.
/// </summary>
[Flags]
internal enum WaiterInterest
{
    /// <summary>A pooled object has been returned or added to <c>AvailableObjects</c>.</summary>
    ResourceAvailable = 1,

    /// <summary>An active capacity slot has been released (return or failed acquisition rollback).</summary>
    CapacityAvailable = 2,

    /// <summary>Temporarily popped objects from a concurrent query scan have been restored.</summary>
    ScanRestored = 4
}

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
    private readonly LinkedList<WaiterNode> _waiters = new();
    private int _waiterCount;
    private volatile bool _disposed;

    /// <summary>
    /// Gets the number of currently queued async waiters.
    /// </summary>
    public int WaiterCount => Volatile.Read(ref _waiterCount);

    /// <summary>
    /// Enqueues a new waiter with the specified <paramref name="interest"/>.
    /// Callers MUST re-check the guarded condition after calling <see cref="Enqueue"/>
    /// to prevent lost wakeups.
    /// </summary>
    public WaiterRegistration Enqueue(WaiterInterest interest = WaiterInterest.ResourceAvailable | WaiterInterest.CapacityAvailable)
    {
        var waiterNode = new WaiterNode(interest);
        LinkedListNode<WaiterNode>? listNode = null;

        lock (_syncLock)
        {
            if (_disposed)
            {
                waiterNode.Tcs.TrySetResult(false);
            }
            else
            {
                listNode = _waiters.AddLast(waiterNode);
                Interlocked.Increment(ref _waiterCount);
            }
        }

        return new WaiterRegistration(this, waiterNode, listNode);
    }

    /// <summary>
    /// Wakes a single queued waiter matching <paramref name="signal"/>, if any.
    /// Zero-allocation no-op when no waiters are present.
    /// </summary>
    public void SignalOne(WaiterInterest signal = WaiterInterest.ResourceAvailable | WaiterInterest.CapacityAvailable)
    {
        if (Volatile.Read(ref _waiterCount) == 0)
        {
            return;
        }

        while (true)
        {
            WaiterNode? toWake = null;

            lock (_syncLock)
            {
                for (var current = _waiters.First; current is not null; current = current.Next)
                {
                    if ((current.Value.Interest & signal) != 0)
                    {
                        toWake = current.Value;
                        toWake.WokenBy = signal;
                        toWake.IsBroadcast = false;
                        _waiters.Remove(current);
                        Interlocked.Decrement(ref _waiterCount);
                        break;
                    }
                }
            }

            if (toWake is null)
            {
                return;
            }

            // If this waiter was cancelled concurrently, loop and wake the next matching waiter.
            if (toWake.Tcs.TrySetResult(true))
            {
                return;
            }
        }
    }

    /// <summary>
    /// Wakes all currently queued waiters matching <paramref name="signal"/> once
    /// (without waking waiters enqueued afterwards).
    /// </summary>
    public void SignalAll(WaiterInterest signal = WaiterInterest.ResourceAvailable | WaiterInterest.CapacityAvailable)
    {
        if (Volatile.Read(ref _waiterCount) == 0)
        {
            return;
        }

        List<WaiterNode>? toWake = null;

        lock (_syncLock)
        {
            if (_waiters.Count > 0)
            {
                var current = _waiters.First;
                while (current is not null)
                {
                    var next = current.Next;
                    if ((current.Value.Interest & signal) != 0)
                    {
                        toWake ??= new List<WaiterNode>(_waiters.Count);
                        current.Value.WokenBy = signal;
                        current.Value.IsBroadcast = true;
                        toWake.Add(current.Value);
                        _waiters.Remove(current);
                        Interlocked.Decrement(ref _waiterCount);
                    }

                    current = next;
                }
            }
        }

        if (toWake is not null)
        {
            foreach (var waiter in toWake)
            {
                waiter.Tcs.TrySetResult(true);
            }
        }
    }

    private void TryRemove(LinkedListNode<WaiterNode>? listNode)
    {
        if (listNode is null)
        {
            return;
        }

        lock (_syncLock)
        {
            if (listNode.List == _waiters)
            {
                _waiters.Remove(listNode);
                Interlocked.Decrement(ref _waiterCount);
            }
        }
    }

    public void Dispose()
    {
        List<WaiterNode>? toCancel = null;

        lock (_syncLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            if (_waiters.Count > 0)
            {
                toCancel = new List<WaiterNode>(_waiters.Count);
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
            foreach (var waiter in toCancel)
            {
                waiter.Tcs.TrySetResult(false);
            }
        }
    }

    internal sealed class WaiterNode(WaiterInterest interest)
    {
        public readonly TaskCompletionSource<bool> Tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly WaiterInterest Interest = interest;
        public WaiterInterest WokenBy;
        public bool IsBroadcast;
        private int _forwarded;

        public bool TryMarkForwarded() => Interlocked.CompareExchange(ref _forwarded, 1, 0) == 0;
    }

    internal readonly struct WaiterRegistration(
        AsyncWaiterQueue queue,
        WaiterNode waiterNode,
        LinkedListNode<WaiterNode>? listNode)
    {
        public Task<bool> Task => waiterNode.Tcs.Task;

        /// <summary>
        /// Cancels this waiter registration and removes it from the queue.
        /// If a unicast <see cref="AsyncWaiterQueue.SignalOne"/> notification already woke this waiter,
        /// forwards that signal at most once to the next matching waiter when
        /// <paramref name="forwardSignalIfAlreadyWoken"/> is <c>true</c>.
        /// Broadcast (<see cref="AsyncWaiterQueue.SignalAll"/>) notifications are never re-forwarded.
        /// </summary>
        public void Cancel(bool forwardSignalIfAlreadyWoken)
        {
            queue.TryRemove(listNode);

            if (!waiterNode.Tcs.TrySetCanceled() && forwardSignalIfAlreadyWoken)
            {
                ForwardSignalIfUnicast();
            }
        }

        /// <summary>
        /// Forwards a consumed unicast <see cref="AsyncWaiterQueue.SignalOne"/> notification
        /// at most once to the next matching waiter, preserving its original <see cref="WaiterInterest"/> mask.
        /// Safe to call after <see cref="Task"/> has completed with <c>true</c> if the waiter cancels,
        /// times out, or exits without acquiring a resource. No-op for broadcast or disposal notifications.
        /// </summary>
        public void ForwardSignalIfUnicast()
        {
            if (!waiterNode.IsBroadcast &&
                waiterNode.Tcs.Task.IsCompletedSuccessfully &&
                waiterNode.Tcs.Task.Result &&
                waiterNode.TryMarkForwarded())
            {
                var signalToForward = waiterNode.WokenBy != 0
                    ? waiterNode.WokenBy
                    : WaiterInterest.ResourceAvailable | WaiterInterest.CapacityAvailable;
                queue.SignalOne(signalToForward);
            }
        }
    }
}
