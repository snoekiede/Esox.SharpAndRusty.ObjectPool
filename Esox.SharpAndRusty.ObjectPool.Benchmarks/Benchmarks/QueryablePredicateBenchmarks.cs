using BenchmarkDotNet.Attributes;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;

namespace Esox.SharpAndRusty.ObjectPool.Benchmarks.Benchmarks;

/// <summary>
/// Measures <see cref="QueryableObjectPool{T}"/> predicate retrieval cost across parameterized pool sizes,
/// contrasting LIFO fast-path retrieval with top, middle, and bottom predicate matches.
/// </summary>
public class QueryablePredicateBenchmarks
{
    public static IEnumerable<int> PoolSizes => BenchmarkRuntimeMode.PoolSizes;

    [ParamsSource(nameof(PoolSizes))]
    public int PoolSize { get; set; }

    private QueryableObjectPool<PooledBuffer> _pool = null!;
    private int _topId;
    private int _middleCursor;
    private int _middleStart;
    private int _middleSpan;
    private int _bottomCursor;
    private long _completed;

    [GlobalSetup]
    public void Setup()
    {
        // ConcurrentStack pushes in iteration order, so PoolSize - 1 is at the top and 0 is at the bottom.
        var items = Enumerable.Range(0, PoolSize).Select(i => new PooledBuffer { Id = i }).ToList();
        _pool = new QueryableObjectPool<PooledBuffer>(items, new PoolConfiguration<PooledBuffer>
        {
            MaxPoolSize = PoolSize,
            MaxActiveObjects = PoolSize
        });

        _topId = PoolSize - 1;
        _middleStart = PoolSize / 2;
        _middleSpan = Math.Max(1, PoolSize - _middleStart);
        _middleCursor = 0;
        _bottomCursor = 0;
        _completed = 0;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        if (_completed > 0)
        {
            var stats = _pool.Statistics;
            if (stats.TotalObjectsRetrieved != _completed || stats.TotalObjectsReturned != _completed || stats.CurrentActiveObjects != 0)
            {
                throw new InvalidOperationException(
                    $"Queryable count mismatch: completed={_completed}, retrieved={stats.TotalObjectsRetrieved}, returned={stats.TotalObjectsReturned}, active={stats.CurrentActiveObjects}");
            }
        }

        _pool.Dispose();
    }

    [Benchmark(Baseline = true)]
    public int Queryable_NoPredicate_LifoPop()
    {
        var result = _pool.GetObject();
        if (result.IsFailure)
        {
            throw new InvalidOperationException("Unexpected failure in Queryable_NoPredicate_LifoPop.");
        }

        using var lease = result.Unwrap();
        _completed++;
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int Queryable_Predicate_MatchTop()
    {
        var target = _topId;
        var result = _pool.GetObject(b => b.Id == target);
        if (result.IsFailure)
        {
            throw new InvalidOperationException("Unexpected failure in Queryable_Predicate_MatchTop.");
        }

        using var lease = result.Unwrap();
        _completed++;
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int Queryable_Predicate_MatchMiddle()
    {
        // Rotating through [_middleStart .. PoolSize-1] ensures every invocation scans ~PoolSize/2 elements
        // because LIFO return pushes the matched element back to the top.
        var target = _middleStart + _middleCursor;
        _middleCursor = (_middleCursor + 1) % _middleSpan;

        var result = _pool.GetObject(b => b.Id == target);
        if (result.IsFailure)
        {
            throw new InvalidOperationException("Unexpected failure in Queryable_Predicate_MatchMiddle.");
        }

        using var lease = result.Unwrap();
        _completed++;
        return lease.Unwrap().Id;
    }

    [Benchmark]
    public int Queryable_Predicate_MatchBottom()
    {
        // Rotating through [0 .. PoolSize-1] ensures every invocation scans the full stack depth
        // because LIFO return pushes the matched element back to the top.
        var target = _bottomCursor;
        _bottomCursor = (_bottomCursor + 1) % PoolSize;

        var result = _pool.GetObject(b => b.Id == target);
        if (result.IsFailure)
        {
            throw new InvalidOperationException("Unexpected failure in Queryable_Predicate_MatchBottom.");
        }

        using var lease = result.Unwrap();
        _completed++;
        return lease.Unwrap().Id;
    }
}
