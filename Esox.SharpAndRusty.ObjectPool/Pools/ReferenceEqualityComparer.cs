using System.Runtime.CompilerServices;

namespace Esox.SharpAndRusty.ObjectPool.Pools;

/// <summary>
/// Generic reference-identity equality comparer for reference types,
/// preventing value-equal instances (such as C# records) from colliding in pool dictionaries.
/// </summary>
internal sealed class ReferenceEqualityComparer<T> : IEqualityComparer<T> where T : notnull
{
    public static readonly ReferenceEqualityComparer<T> Instance = new();

    private ReferenceEqualityComparer()
    {
    }

    public bool Equals(T? x, T? y) => ReferenceEquals(x, y);

    public int GetHashCode(T obj) => RuntimeHelpers.GetHashCode(obj);
}
