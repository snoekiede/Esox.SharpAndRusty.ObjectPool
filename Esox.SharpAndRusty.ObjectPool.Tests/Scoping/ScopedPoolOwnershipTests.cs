using System.Collections.Concurrent;
using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Scoping;
using Esox.SharpAndRusty.ObjectPool.Tests.Models;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Scoping;

public class ScopedPoolOwnershipTests
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(5);

    private sealed class InstrumentedScopedPool : IObjectPool<Car>, IDisposable
    {
        private static int _nextId;
        private int _disposeCount;

        public int Id { get; } = Interlocked.Increment(ref _nextId);
        public string ScopeId { get; }
        public int DisposeCount => Volatile.Read(ref _disposeCount);

        public InstrumentedScopedPool(string scopeId) => ScopeId = scopeId;

        public int AvailableObjectCount => 0;

        public ExtendedResult<PoolModel<Car>, Error> GetObject() =>
            PoolErrorExtensions.Create(PoolErrorKind.Exhausted, "Empty");

        public ExtendedResult<Unit, Error> ReturnObject(PoolModel<Car> obj) =>
            Unit.Value;

        public ValueTask<ExtendedResult<Unit, Error>> ReturnObjectAsync(PoolModel<Car> obj) =>
            ValueTask.FromResult<ExtendedResult<Unit, Error>>(Unit.Value);

        public Task<ExtendedResult<PoolModel<Car>, Error>> GetObjectAsync(
            TimeSpan timeout = default,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<ExtendedResult<PoolModel<Car>, Error>>(PoolErrorExtensions.Create(PoolErrorKind.Exhausted, "Empty"));

        public void Dispose() => Interlocked.Increment(ref _disposeCount);
    }

    [Fact(Timeout = 10_000)]
    public async Task ManagerDispose_WhileFactoryIsBlocked_DoesNotDeadlock_AndDisposesLatePoolOnce()
    {
        var enteredFactory = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseFactory = new ManualResetEventSlim(false);
        InstrumentedScopedPool? createdPool = null;

        var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                enteredFactory.TrySetResult();
                releaseFactory.Wait(TestTimeout);
                createdPool = new InstrumentedScopedPool(scope.Id);
                return createdPool;
            },
            new ScopedPoolConfiguration { EnableAutomaticCleanup = false });

        var scope = PoolScope.FromTenant("t-shutdown");
        var getTask = Task.Factory.StartNew(() => manager.GetPoolForScope(scope), TaskCreationOptions.LongRunning);

        try
        {
            await enteredFactory.Task.WaitAsync(TestTimeout);

            // Manager.Dispose() must complete promptly without deadlocking on the blocked factory.
            var disposeTask = Task.Run(() => manager.Dispose());
            await disposeTask.WaitAsync(TestTimeout);

            Assert.Empty(manager.GetActiveScopes());
        }
        finally
        {
            releaseFactory.Set();
        }

        await Assert.ThrowsAsync<ObjectDisposedException>(() => getTask.WaitAsync(TestTimeout));

        Assert.NotNull(createdPool);
        Assert.Equal(1, createdPool.DisposeCount);
        Assert.Empty(manager.GetActiveScopes());
    }

    [Fact(Timeout = 10_000)]
    public async Task ManagerDispose_WithDisposePoolsOnCleanupFalse_StillDisposesOwnedAndInFlightPoolsOnce()
    {
        var enteredSecondFactory = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseSecondFactory = new ManualResetEventSlim(false);
        var created = new ConcurrentBag<InstrumentedScopedPool>();

        var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                if (scope.TenantId == "t-inflight")
                {
                    enteredSecondFactory.TrySetResult();
                    releaseSecondFactory.Wait(TestTimeout);
                }

                var p = new InstrumentedScopedPool(scope.Id);
                created.Add(p);
                return p;
            },
            new ScopedPoolConfiguration
            {
                EnableAutomaticCleanup = false,
                DisposePoolsOnCleanup = false
            });

        var activeScope = PoolScope.FromTenant("t-active");
        var inflightScope = PoolScope.FromTenant("t-inflight");

        var activePool = (InstrumentedScopedPool)manager.GetPoolForScope(activeScope);
        var inflightTask = Task.Factory.StartNew(() => manager.GetPoolForScope(inflightScope), TaskCreationOptions.LongRunning);

        try
        {
            await enteredSecondFactory.Task.WaitAsync(TestTimeout);
            manager.Dispose();
            Assert.Equal(1, activePool.DisposeCount);
        }
        finally
        {
            releaseSecondFactory.Set();
        }

        await Assert.ThrowsAsync<ObjectDisposedException>(() => inflightTask.WaitAsync(TestTimeout));
        Assert.Equal(2, created.Count);
        Assert.All(created, p => Assert.Equal(1, p.DisposeCount));
    }

    [Fact(Timeout = 10_000)]
    public async Task RemoveScope_WhileFactoryIsBlocked_RetiresLatePoolOnce_AndDoesNotPublishIt()
    {
        var enteredFactory = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseFactory = new ManualResetEventSlim(false);
        InstrumentedScopedPool? latePool = null;
        var onDisposedCalled = 0;

        using var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                enteredFactory.TrySetResult();
                releaseFactory.Wait(TestTimeout);
                latePool = new InstrumentedScopedPool(scope.Id);
                return latePool;
            },
            new ScopedPoolConfiguration
            {
                EnableAutomaticCleanup = false,
                DisposePoolsOnCleanup = true,
                OnScopeDisposed = _ => Interlocked.Increment(ref onDisposedCalled)
            });

        var scope = PoolScope.FromTenant("t-remove");
        var getTask = Task.Factory.StartNew(() => manager.GetPoolForScope(scope), TaskCreationOptions.LongRunning);

        try
        {
            await enteredFactory.Task.WaitAsync(TestTimeout);

            Assert.True(manager.RemoveScope(scope));
            Assert.Empty(manager.GetActiveScopes());
            Assert.Equal(1, Volatile.Read(ref onDisposedCalled));
        }
        finally
        {
            releaseFactory.Set();
        }

        await Assert.ThrowsAsync<InvalidOperationException>(() => getTask.WaitAsync(TestTimeout));

        Assert.NotNull(latePool);
        Assert.Equal(1, latePool.DisposeCount);
        Assert.Empty(manager.GetActiveScopes());
    }

    [Fact(Timeout = 10_000)]
    public async Task RemoveScope_WithDisposePoolsOnCleanupFalse_DoesNotDisposeActiveOrInFlightPool()
    {
        var enteredFactory = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseFactory = new ManualResetEventSlim(false);
        InstrumentedScopedPool? inflightPool = null;

        using var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                if (scope.TenantId == "t-inflight")
                {
                    enteredFactory.TrySetResult();
                    releaseFactory.Wait(TestTimeout);
                    inflightPool = new InstrumentedScopedPool(scope.Id);
                    return inflightPool;
                }

                return new InstrumentedScopedPool(scope.Id);
            },
            new ScopedPoolConfiguration
            {
                EnableAutomaticCleanup = false,
                DisposePoolsOnCleanup = false
            });

        var activeScope = PoolScope.FromTenant("t-active");
        var activePool = (InstrumentedScopedPool)manager.GetPoolForScope(activeScope);
        Assert.True(manager.RemoveScope(activeScope));
        Assert.Equal(0, activePool.DisposeCount);

        var inflightScope = PoolScope.FromTenant("t-inflight");
        var inflightTask = Task.Factory.StartNew(() => manager.GetPoolForScope(inflightScope), TaskCreationOptions.LongRunning);

        try
        {
            await enteredFactory.Task.WaitAsync(TestTimeout);
            Assert.True(manager.RemoveScope(inflightScope));
        }
        finally
        {
            releaseFactory.Set();
        }

        await Assert.ThrowsAsync<InvalidOperationException>(() => inflightTask.WaitAsync(TestTimeout));
        Assert.NotNull(inflightPool);
        Assert.Equal(0, inflightPool.DisposeCount);
    }

    [Fact(Timeout = 10_000)]
    public async Task AutomaticCleanup_WhileFactoryIsBlocked_DoesNotOrphanInProgressPool()
    {
        var enteredFactory = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseFactory = new ManualResetEventSlim(false);
        InstrumentedScopedPool? createdPool = null;

        using var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                enteredFactory.TrySetResult();
                releaseFactory.Wait(TestTimeout);
                createdPool = new InstrumentedScopedPool(scope.Id);
                return createdPool;
            },
            new ScopedPoolConfiguration
            {
                EnableAutomaticCleanup = false,
                ScopeIdleTimeout = TimeSpan.Zero, // Aggressive idle timeout
                DisposePoolsOnCleanup = true
            });

        var scope = PoolScope.FromTenant("t-cleanup-inflight");
        var getTask = Task.Factory.StartNew(() => manager.GetPoolForScope(scope), TaskCreationOptions.LongRunning);

        try
        {
            await enteredFactory.Task.WaitAsync(TestTimeout);

            // Trigger cleanup while factory is still executing: must skip Creating entry.
            manager.TriggerCleanup();
        }
        finally
        {
            releaseFactory.Set();
        }

        var returned = (InstrumentedScopedPool)await getTask.WaitAsync(TestTimeout);
        Assert.Same(createdPool, returned);
        Assert.Equal(0, returned.DisposeCount);
        Assert.Contains(scope, manager.GetActiveScopes());

        manager.Dispose();
        Assert.Equal(1, returned.DisposeCount);
    }

    [Fact(Timeout = 10_000)]
    public async Task ConcurrentConsumers_WaitingForSameScope_ShareSingleFactoryInvocation()
    {
        const int consumers = 8;
        var factoryCalls = 0;
        var enteredFactory = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseFactory = new ManualResetEventSlim(false);

        using var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                Interlocked.Increment(ref factoryCalls);
                enteredFactory.TrySetResult();
                releaseFactory.Wait(TestTimeout);
                return new InstrumentedScopedPool(scope.Id);
            },
            new ScopedPoolConfiguration { EnableAutomaticCleanup = false });

        var scope = PoolScope.FromTenant("t-shared");
        using var barrier = new Barrier(consumers);

        var tasks = Enumerable.Range(0, consumers).Select(_ => Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(TestTimeout);
            return manager.GetPoolForScope(scope);
        }, TaskCreationOptions.LongRunning)).ToArray();

        try
        {
            await enteredFactory.Task.WaitAsync(TestTimeout);
        }
        finally
        {
            releaseFactory.Set();
        }

        var pools = await Task.WhenAll(tasks).WaitAsync(TestTimeout);
        var distinctPools = pools.Distinct().ToList();

        Assert.Single(distinctPools);
        Assert.Equal(1, Volatile.Read(ref factoryCalls));
        Assert.Equal(1, manager.GetStatistics().TotalScopesCreated);
        Assert.Equal(consumers, manager.GetStatistics().ScopeAccessCounts[scope.Id]);

        var pool = (InstrumentedScopedPool)distinctPools[0];
        manager.Dispose();
        Assert.Equal(1, pool.DisposeCount);
    }

    [Fact(Timeout = 10_000)]
    public async Task ConcurrentManagerDisposeCalls_AreIdempotent_AndDisposeEachPoolOnce()
    {
        const int disposers = 8;
        var created = new ConcurrentBag<InstrumentedScopedPool>();

        var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                var p = new InstrumentedScopedPool(scope.Id);
                created.Add(p);
                return p;
            },
            new ScopedPoolConfiguration { EnableAutomaticCleanup = false });

        for (var i = 0; i < 10; i++)
        {
            manager.GetPoolForScope(PoolScope.FromTenant($"t-{i}"));
        }

        using var barrier = new Barrier(disposers);
        var tasks = Enumerable.Range(0, disposers).Select(_ => Task.Factory.StartNew(() =>
        {
            barrier.SignalAndWait(TestTimeout);
            manager.Dispose();
        }, TaskCreationOptions.LongRunning)).ToArray();

        await Task.WhenAll(tasks).WaitAsync(TestTimeout);

        Assert.Equal(10, created.Count);
        Assert.All(created, p => Assert.Equal(1, p.DisposeCount));
        Assert.Empty(manager.GetActiveScopes());
    }

    [Fact]
    public void RemoveScope_FollowedByImmediateRecreation_CreatesDistinctPoolAndDisposesOld()
    {
        using var manager = new ScopedPoolManager<Car>(
            scope => new InstrumentedScopedPool(scope.Id),
            new ScopedPoolConfiguration { EnableAutomaticCleanup = false, DisposePoolsOnCleanup = true });

        var scope = PoolScope.FromTenant("t-recreate");
        var first = (InstrumentedScopedPool)manager.GetPoolForScope(scope);

        Assert.True(manager.RemoveScope(scope));
        Assert.Equal(1, first.DisposeCount);

        var second = (InstrumentedScopedPool)manager.GetPoolForScope(scope);
        Assert.NotSame(first, second);
        Assert.Equal(0, second.DisposeCount);
        Assert.Equal(2, manager.GetStatistics().TotalScopesCreated);
        Assert.Equal(1, manager.GetStatistics().ActiveScopes);

        manager.Dispose();
        Assert.Equal(1, first.DisposeCount);
        Assert.Equal(1, second.DisposeCount);
    }

    [Fact(Timeout = 10_000)]
    public async Task OldFactoryCompletingAfterReplacementExists_DisposesOldWithoutAffectingReplacement()
    {
        var invocation = 0;
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var releaseFirst = new ManualResetEventSlim(false);
        InstrumentedScopedPool? firstPool = null;
        InstrumentedScopedPool? replacementPool = null;

        using var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                var call = Interlocked.Increment(ref invocation);
                if (call == 1)
                {
                    firstEntered.TrySetResult();
                    releaseFirst.Wait(TestTimeout);
                    firstPool = new InstrumentedScopedPool(scope.Id);
                    return firstPool;
                }

                replacementPool = new InstrumentedScopedPool(scope.Id);
                return replacementPool;
            },
            new ScopedPoolConfiguration
            {
                EnableAutomaticCleanup = false,
                DisposePoolsOnCleanup = true
            });

        var scope = PoolScope.FromTenant("t-replace");
        var firstTask = Task.Factory.StartNew(() => manager.GetPoolForScope(scope), TaskCreationOptions.LongRunning);

        try
        {
            await firstEntered.Task.WaitAsync(TestTimeout);

            // Remove while first factory is blocked, then immediately create a replacement pool.
            Assert.True(manager.RemoveScope(scope));

            var activeReplacement = (InstrumentedScopedPool)manager.GetPoolForScope(scope);
            Assert.Same(replacementPool, activeReplacement);
            Assert.Equal(0, activeReplacement.DisposeCount);
        }
        finally
        {
            releaseFirst.Set();
        }

        await Assert.ThrowsAsync<InvalidOperationException>(() => firstTask.WaitAsync(TestTimeout));

        // Old pool was disposed once; replacement pool remains active, undisposed, and returned by GetPoolForScope.
        Assert.NotNull(firstPool);
        Assert.Equal(1, firstPool.DisposeCount);
        Assert.NotNull(replacementPool);
        Assert.Equal(0, replacementPool.DisposeCount);
        Assert.Same(replacementPool, manager.GetPoolForScope(scope));

        manager.Dispose();
        Assert.Equal(1, firstPool.DisposeCount);
        Assert.Equal(1, replacementPool.DisposeCount);
    }

    [Fact]
    public void FactoryFailure_RemovesFaultedEntry_AndAllowsSubsequentCreation()
    {
        var shouldFail = true;

        using var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                if (shouldFail)
                {
                    throw new InvalidOperationException("Factory failure");
                }

                return new InstrumentedScopedPool(scope.Id);
            },
            new ScopedPoolConfiguration { EnableAutomaticCleanup = false });

        var scope = PoolScope.FromTenant("t-fail");

        Assert.Throws<InvalidOperationException>(() => manager.GetPoolForScope(scope));
        Assert.Empty(manager.GetActiveScopes());
        Assert.Equal(0, manager.GetStatistics().TotalScopesCreated);

        shouldFail = false;
        var recovered = (InstrumentedScopedPool)manager.GetPoolForScope(scope);
        Assert.Equal(0, recovered.DisposeCount);
        Assert.Single(manager.GetActiveScopes());
        Assert.Equal(1, manager.GetStatistics().TotalScopesCreated);

        manager.Dispose();
        Assert.Equal(1, recovered.DisposeCount);
    }

    [Fact]
    public void OnScopeCreatedThrowing_DisposesCreatedPoolOnce_AndLeavesNoOrphanEntry()
    {
        var throwInCallback = true;
        InstrumentedScopedPool? orphanedCandidate = null;

        using var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                var p = new InstrumentedScopedPool(scope.Id);
                orphanedCandidate ??= p;
                return p;
            },
            new ScopedPoolConfiguration
            {
                EnableAutomaticCleanup = false,
                OnScopeCreated = _ =>
                {
                    if (throwInCallback)
                    {
                        throw new InvalidOperationException("OnScopeCreated boom");
                    }
                }
            });

        var scope = PoolScope.FromTenant("t-callback-fail");

        Assert.Throws<InvalidOperationException>(() => manager.GetPoolForScope(scope));

        Assert.NotNull(orphanedCandidate);
        Assert.Equal(1, orphanedCandidate.DisposeCount);
        Assert.Empty(manager.GetActiveScopes());

        // Subsequent attempt succeeds cleanly once callback stops throwing.
        throwInCallback = false;
        var second = (InstrumentedScopedPool)manager.GetPoolForScope(scope);
        Assert.NotSame(orphanedCandidate, second);
        Assert.Equal(0, second.DisposeCount);

        manager.Dispose();
        Assert.Equal(1, orphanedCandidate.DisposeCount);
        Assert.Equal(1, second.DisposeCount);
    }

    [Fact(Timeout = 10_000)]
    public async Task OnScopeDisposedThrowing_DuringCleanup_DoesNotAbortRemainingScopeCleanup()
    {
        var created = new ConcurrentBag<InstrumentedScopedPool>();
        var callbackCount = 0;

        using var manager = new ScopedPoolManager<Car>(
            scope =>
            {
                var p = new InstrumentedScopedPool(scope.Id);
                created.Add(p);
                return p;
            },
            new ScopedPoolConfiguration
            {
                EnableAutomaticCleanup = false,
                ScopeIdleTimeout = TimeSpan.FromMilliseconds(30),
                DisposePoolsOnCleanup = true,
                OnScopeDisposed = _ =>
                {
                    Interlocked.Increment(ref callbackCount);
                    throw new InvalidOperationException("OnScopeDisposed boom");
                }
            });

        manager.GetPoolForScope(PoolScope.FromTenant("t1"));
        manager.GetPoolForScope(PoolScope.FromTenant("t2"));
        manager.GetPoolForScope(PoolScope.FromTenant("t3"));

        await Task.Delay(60);

        // Cleanup must not throw and must dispose all 3 idle scopes despite callback failures.
        manager.TriggerCleanup();

        Assert.Empty(manager.GetActiveScopes());
        Assert.Equal(3, Volatile.Read(ref callbackCount));
        Assert.Equal(3, manager.GetStatistics().ScopesCleanedUp);
        Assert.All(created, p => Assert.Equal(1, p.DisposeCount));
    }

    [Fact(Timeout = 10_000)]
    public async Task RecentlyAccessedScope_SurvivesStaleCleanupEvaluation()
    {
        using var manager = new ScopedPoolManager<Car>(
            scope => new InstrumentedScopedPool(scope.Id),
            new ScopedPoolConfiguration
            {
                EnableAutomaticCleanup = false,
                ScopeIdleTimeout = TimeSpan.FromMilliseconds(120),
                DisposePoolsOnCleanup = true
            });

        var idleScope = PoolScope.FromTenant("t-idle");
        var freshScope = PoolScope.FromTenant("t-fresh");

        var idlePool = (InstrumentedScopedPool)manager.GetPoolForScope(idleScope);
        var freshPool = (InstrumentedScopedPool)manager.GetPoolForScope(freshScope);

        await Task.Delay(80);
        // Touch freshScope so its last-access timestamp is well within ScopeIdleTimeout.
        Assert.Same(freshPool, manager.GetPoolForScope(freshScope));

        await Task.Delay(70);
        // Now idleScope has been idle ~150ms (> 120ms), while freshScope has been idle ~70ms (< 120ms).
        manager.TriggerCleanup();

        Assert.Equal(1, idlePool.DisposeCount);
        Assert.Equal(0, freshPool.DisposeCount);
        Assert.DoesNotContain(idleScope, manager.GetActiveScopes());
        Assert.Contains(freshScope, manager.GetActiveScopes());
        Assert.Same(freshPool, manager.GetPoolForScope(freshScope));

        manager.Dispose();
        Assert.Equal(1, idlePool.DisposeCount);
        Assert.Equal(1, freshPool.DisposeCount);
    }
}
