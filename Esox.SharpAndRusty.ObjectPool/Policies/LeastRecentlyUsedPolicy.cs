using System.Runtime.CompilerServices;

namespace Esox.SharpAndRusty.ObjectPool.Policies;

/// <summary>
/// Least Recently Used (LRU) pooling policy.
/// Objects that haven't been used for the longest time are retrieved first in O(1) time
/// using deterministic insertion ordering (independent of system clock resolution).
/// Best for: Preventing object staleness, ensuring all objects get exercised, connection keep-alive scenarios.
/// </summary>
/// <typeparam name="T">The type of object managed by the pool</typeparam>
public class LeastRecentlyUsedPolicy<T> : IPoolingPolicy<T> where T : notnull
{
    private readonly LinkedList<T> _lruOrder = new();
    private readonly Dictionary<T, LinkedListNode<T>>? _referenceNodes =
        !typeof(T).IsValueType
            ? new Dictionary<T, LinkedListNode<T>>(ReferenceIdentityComparer.Instance)
            : null;
    private readonly object _lock = new();
    private int _count;

    /// <inheritdoc/>
    public string PolicyName => "LRU";

    /// <inheritdoc/>
    public int Count => Volatile.Read(ref _count);

    /// <inheritdoc/>
    public void Add(T item)
    {
        ArgumentNullException.ThrowIfNull(item);

        lock (_lock)
        {
            if (_referenceNodes is not null)
            {
                if (_referenceNodes.TryGetValue(item, out var existing))
                {
                    _lruOrder.Remove(existing);
                    _lruOrder.AddLast(existing);
                    return;
                }

                var node = _lruOrder.AddLast(item);
                _referenceNodes[item] = node;
            }
            else
            {
                _lruOrder.AddLast(item);
            }

            Volatile.Write(ref _count, _lruOrder.Count);
        }
    }

    /// <inheritdoc/>
    public bool TryTake(out T? item)
    {
        lock (_lock)
        {
            var first = _lruOrder.First;
            if (first is null)
            {
                item = default;
                return false;
            }

            item = first.Value;
            _lruOrder.RemoveFirst();
            _referenceNodes?.Remove(item);
            Volatile.Write(ref _count, _lruOrder.Count);
            return true;
        }
    }

    /// <inheritdoc/>
    public void Clear()
    {
        lock (_lock)
        {
            _lruOrder.Clear();
            _referenceNodes?.Clear();
            Volatile.Write(ref _count, 0);
        }
    }

    /// <inheritdoc/>
    public IEnumerable<T> GetAll()
    {
        lock (_lock)
        {
            return [.. _lruOrder];
        }
    }

    private sealed class ReferenceIdentityComparer : IEqualityComparer<T>
    {
        public static readonly ReferenceIdentityComparer Instance = new();
        public bool Equals(T? x, T? y) => ReferenceEquals(x, y);
        public int GetHashCode(T obj) => RuntimeHelpers.GetHashCode(obj);
    }
}


