namespace Esox.SharpAndRusty.ObjectPool.Benchmarks;

public sealed class PooledBuffer
{
    public int Id { get; set; }
    public byte[] Data { get; } = new byte[256];
}

public sealed class DisposablePooledBuffer : IDisposable, IAsyncDisposable
{
    private int _disposed;

    public int Id { get; set; }
    public byte[] Data { get; } = new byte[256];
    public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    public void Dispose()
    {
        Interlocked.Exchange(ref _disposed, 1);
    }

    public ValueTask DisposeAsync()
    {
        Interlocked.Exchange(ref _disposed, 1);
        return ValueTask.CompletedTask;
    }
}

/// <summary>
/// Pre-spawned dedicated worker thread harness using <see cref="Barrier"/> so concurrent benchmarks
/// measure pool synchronization rather than thread creation or ThreadPool scheduling overhead.
/// </summary>
public sealed class ConcurrentWorkerHarness : IDisposable
{
    private readonly int _workerCount;
    private readonly Thread[] _threads;
    private readonly Barrier _startBarrier;
    private readonly Barrier _endBarrier;
    private volatile Action? _currentWork;
    private volatile bool _stopping;
    private Exception? _workerException;

    public ConcurrentWorkerHarness(int workerCount)
    {
        _workerCount = workerCount;
        if (workerCount <= 1)
        {
            _threads = [];
            _startBarrier = null!;
            _endBarrier = null!;
            return;
        }

        _startBarrier = new Barrier(workerCount + 1);
        _endBarrier = new Barrier(workerCount + 1);
        _threads = new Thread[workerCount];

        for (var i = 0; i < workerCount; i++)
        {
            var thread = new Thread(WorkerLoop)
            {
                IsBackground = true,
                Name = $"BenchWorker-{i}"
            };
            _threads[i] = thread;
            thread.Start();
        }
    }

    public void Run(Action workerAction)
    {
        if (_workerCount <= 1)
        {
            workerAction();
            return;
        }

        _workerException = null;
        _currentWork = workerAction;
        _startBarrier.SignalAndWait();
        _endBarrier.SignalAndWait();

        var ex = Interlocked.Exchange(ref _workerException, null);
        if (ex is not null)
        {
            throw new InvalidOperationException("Benchmark worker failed.", ex);
        }
    }

    private void WorkerLoop()
    {
        while (true)
        {
            _startBarrier.SignalAndWait();
            if (_stopping)
            {
                return;
            }

            try
            {
                _currentWork?.Invoke();
            }
            catch (Exception ex)
            {
                Interlocked.CompareExchange(ref _workerException, ex, null);
            }
            finally
            {
                _endBarrier.SignalAndWait();
            }
        }
    }

    public void Dispose()
    {
        if (_workerCount <= 1)
        {
            return;
        }

        _stopping = true;
        _startBarrier.SignalAndWait();
        foreach (var thread in _threads)
        {
            thread.Join();
        }
        _startBarrier.Dispose();
        _endBarrier.Dispose();
    }
}
