using Esox.SharpAndRusty.ObjectPool.Eviction;
using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Lifecycle;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;
using Esox.SharpAndRusty.ObjectPool.Tests.Models;
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.Types;

namespace Esox.SharpAndRusty.ObjectPool.Tests.Lifecycle;

public class LifecycleHooksTests
{
    [Fact]
    public void OnCreate_IsCalled_WhenObjectCreated()
    {
        // Arrange
        var createCalled = false;
        Car? createdObject = null;

        var hooks = new LifecycleHooks<Car>
        {
            OnCreate = obj =>
            {
                createCalled = true;
                createdObject = obj;
            }
        };

        var config = new PoolConfiguration<Car> { LifecycleHooks = hooks };
        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);

        // Act
        using var obj = pool.GetObject().Unwrap();

        // Assert
        Assert.True(createCalled);
        Assert.NotNull(createdObject);
        Assert.Equal(obj.Unwrap(), createdObject);
    }

    [Fact]
    public void OnAcquire_IsCalled_WhenObjectRetrieved()
    {
        // Arrange
        var acquireCalled = false;
        var acquireCount = 0;

        var hooks = new LifecycleHooks<Car>
        {
            OnAcquire = _ => { acquireCalled = true; acquireCount++; }
        };

        var config = new PoolConfiguration<Car> { LifecycleHooks = hooks };
        var initialCars = new List<Car> { new("Test", "Model") };
        var pool = new DynamicObjectPool<Car>(() => new Car("New", "Model"), initialCars, config);

        // Act
        using (var obj1 = pool.GetObject().Unwrap()) { }
        using (var obj2 = pool.GetObject().Unwrap()) { }

        // Assert
        Assert.True(acquireCalled);
        Assert.Equal(2, acquireCount);
    }

    [Fact]
    public void OnReturn_IsCalled_WhenObjectReturned()
    {
        // Arrange
        var returnCalled = false;
        Car? returnedObject = null;

        var hooks = new LifecycleHooks<Car>
        {
            OnReturn = obj =>
            {
                returnCalled = true;
                returnedObject = obj;
            }
        };

        var config = new PoolConfiguration<Car> { LifecycleHooks = hooks };
        // Start with empty pool to force factory usage
        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), [], config);

        // Act
        var obj = pool.GetObject().Unwrap();
        pool.ReturnObject(obj); // Explicitly call ReturnObject

        // Assert
        Assert.True(returnCalled);
        Assert.NotNull(returnedObject);
    }

    [Fact]
    public void OnDispose_IsCalled_WhenObjectDisposed()
    {
        // Arrange
        var disposeCalled = false;

        var hooks = new LifecycleHooks<DisposableTestObject>
        {
            OnDispose = obj => disposeCalled = true
        };

        var config = new PoolConfiguration<DisposableTestObject>
        {
            LifecycleHooks = hooks,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(10),
                DisposeEvictedObjects = true,
                EnableBackgroundEviction = false
            }
        };

        var pool = new DynamicObjectPool<DisposableTestObject>(
            () => new DisposableTestObject(),
            config);

        // Create and return object
        using (var obj = pool.GetObject().Unwrap()) { }

        // Wait for TTL
        Thread.Sleep(50);

        // Act - trigger eviction which will dispose
        pool.TriggerEviction();

        // Assert
        Assert.True(disposeCalled);
    }

    [Fact]
    public void OnEvict_IsCalled_WhenObjectEvicted()
    {
        // Arrange
        var evictCalled = false;
        EvictionReason? evictionReason = null;

        var hooks = new LifecycleHooks<Car>
        {
            OnEvict = (obj, reason) =>
            {
                evictCalled = true;
                evictionReason = reason;
            }
        };

        var config = new PoolConfiguration<Car>
        {
            LifecycleHooks = hooks,
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.TimeToLive,
                TimeToLive = TimeSpan.FromMilliseconds(10),
                EnableBackgroundEviction = false
            }
        };

        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);

        // Create object
        using (var obj = pool.GetObject().Unwrap()) { }

        // Wait for TTL
        Thread.Sleep(50);

        // Act
        pool.TriggerEviction();

        // Assert
        Assert.True(evictCalled);
        Assert.NotNull(evictionReason);
    }

    [Fact]
    public void LifecycleHookManager_TracksStatistics()
    {
        // Arrange
        var hooks = new LifecycleHooks<Car>
        {
            OnCreate = obj => { },
            OnAcquire = obj => { },
            OnReturn = obj => { }
        };

        var manager = new LifecycleHookManager<Car>(hooks);

        // Act
        var car = new Car("Test", "Model");
        manager.ExecuteOnCreate(car);
        manager.ExecuteOnAcquire(car);
        manager.ExecuteOnReturn(car);

        // Assert
        var stats = manager.GetStatistics();
        Assert.Equal(1, stats.CreateCalls);
        Assert.Equal(1, stats.AcquireCalls);
        Assert.Equal(1, stats.ReturnCalls);
    }

    [Fact]
    public void LifecycleHookManager_ContinuesOnError_WhenConfigured()
    {
        // Arrange
        var hooks = new LifecycleHooks<Car>
        {
            OnCreate = obj => throw new InvalidOperationException("Test error"),
            OnAcquire = obj => { } // Should still execute
        };

        var manager = new LifecycleHookManager<Car>(hooks, continueOnError: true);

        // Act - Should not throw
        var car = new Car("Test", "Model");
        manager.ExecuteOnCreate(car);
        manager.ExecuteOnAcquire(car);

        // Assert
        var stats = manager.GetStatistics();
        Assert.Equal(1, stats.ErrorCount);
        Assert.Equal(1, stats.AcquireCalls); // This should still have executed
    }

    [Fact]
    public void LifecycleHookManager_ThrowsOnError_WhenConfigured()
    {
        // Arrange
        var hooks = new LifecycleHooks<Car>
        {
            OnCreate = obj => throw new InvalidOperationException("Test error")
        };

        var manager = new LifecycleHookManager<Car>(hooks, continueOnError: false);

        // Act & Assert
        var car = new Car("Test", "Model");
        Assert.Throws<InvalidOperationException>(() => manager.ExecuteOnCreate(car));
    }

    [Fact]
    public async Task AsyncHooks_ExecuteCorrectly()
    {
        // Arrange
        var createCalled = false;
        var hooks = new LifecycleHooks<Car>
        {
            OnCreateAsync = async obj =>
            {
                await Task.Delay(10);
                createCalled = true;
            }
        };

        var manager = new LifecycleHookManager<Car>(hooks);

        // Act
        var car = new Car("Test", "Model");
        await manager.ExecuteOnCreateAsync(car);

        // Assert
        Assert.True(createCalled);
    }

    [Fact]
    public void GetLifecycleHookStatistics_ReturnsStats()
    {
        // Arrange
        var hooks = new LifecycleHooks<Car>
        {
            OnCreate = obj => { },
            OnAcquire = obj => { }
        };

        var config = new PoolConfiguration<Car> { LifecycleHooks = hooks };
        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);

        // Act
        using (var obj = pool.GetObject().Unwrap()) { }

        // Assert
        var stats = pool.GetLifecycleHookStatistics();
        Assert.NotNull(stats);
        Assert.True(stats.CreateCalls > 0);
        Assert.True(stats.AcquireCalls > 0);
    }

    [Fact]
    public void MultipleHooks_ExecuteInOrder()
    {
        // Arrange
        var executionOrder = new List<string>();

        var hooks = new LifecycleHooks<Car>
        {
            OnCreate = obj => executionOrder.Add("Create"),
            OnAcquire = obj => executionOrder.Add("Acquire")
        };

        var config = new PoolConfiguration<Car> { LifecycleHooks = hooks };
        var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);

        // Act
        using (var obj = pool.GetObject().Unwrap()) { }

        // Assert
        Assert.Equal(2, executionOrder.Count);
        Assert.Equal("Create", executionOrder[0]);
        Assert.Equal("Acquire", executionOrder[1]);
    }

    [Fact]
    public void LifecycleHooks_WorkWithExistingObjects()
    {
        // Arrange
        var acquireCalled = false;
        var hooks = new LifecycleHooks<Car>
        {
            OnAcquire = obj => acquireCalled = true
        };

        var config = new PoolConfiguration<Car> { LifecycleHooks = hooks };
        var initialCars = new List<Car> { new("Existing", "Car") };
        var pool = new DynamicObjectPool<Car>(() => new Car("New", "Car"), initialCars, config);

        // Act
        using (var obj = pool.GetObject().Unwrap()) { }

        // Assert
        Assert.True(acquireCalled);
    }

    [Fact]
    public void OnReturn_IsCalled_WhenReturnedViaUsingDisposal()
    {
        // Arrange
        var executionOrder = new List<string>();
        var hooks = new LifecycleHooks<Car>
        {
            OnCreate = _ => executionOrder.Add("Create"),
            OnAcquire = _ => executionOrder.Add("Acquire"),
            OnReturn = _ => executionOrder.Add("Return")
        };

        var config = new PoolConfiguration<Car> { LifecycleHooks = hooks };
        using var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);

        // Act - PoolModel.Dispose() dispatches through IObjectPool<T>.ReturnObject
        using (var obj = pool.GetObject().Unwrap()) { }

        // Assert
        Assert.Equal(["Create", "Acquire", "Return"], executionOrder);
        Assert.Equal(1, pool.GetLifecycleHookStatistics()?.ReturnCalls);
    }

    [Fact]
    public void OnValidationFailed_IsCalled_WhenReturnedViaUsingDisposal()
    {
        // Arrange
        var returnCalled = false;
        var validationFailedCalled = false;
        var hooks = new LifecycleHooks<Car>
        {
            OnReturn = _ => returnCalled = true,
            OnValidationFailed = _ => validationFailedCalled = true
        };

        var config = new PoolConfiguration<Car>
        {
            LifecycleHooks = hooks,
            ValidateOnReturn = true,
            ValidationFunction = _ => Error.New("Invalid")
        };
        using var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);

        // Act - PoolModel.Dispose() dispatches through IObjectPool<T>.ReturnObject
        using (var obj = pool.GetObject().Unwrap()) { }

        // Assert
        Assert.True(returnCalled);
        Assert.True(validationFailedCalled);
        Assert.Equal(0, pool.AvailableObjectCount);
        Assert.Equal(1, pool.GetLifecycleHookStatistics()?.ValidationFailedCalls);
    }

    [Fact]
    public void ReturnObject_ViaBaseAndInterfaceReferences_DispatchesToDynamicOverride()
    {
        // Arrange
        var returnCount = 0;
        var hooks = new LifecycleHooks<Car>
        {
            OnReturn = _ => returnCount++
        };

        var config = new PoolConfiguration<Car> { LifecycleHooks = hooks };
        using var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        ObjectPool<Car> baseRef = pool;
        IObjectPool<Car> interfaceRef = pool;

        // Act
        var obj1 = baseRef.GetObject().Unwrap();
        Assert.True(baseRef.ReturnObject(obj1).IsSuccess);

        var obj2 = interfaceRef.GetObject().Unwrap();
        Assert.True(interfaceRef.ReturnObject(obj2).IsSuccess);

        // Assert
        Assert.Equal(2, returnCount);
        Assert.Equal(2, pool.GetLifecycleHookStatistics()?.ReturnCalls);
    }

    [Fact]
    public async Task ReturnObjectAsync_ViaInterface_ExecutesAsyncReturnHookAndValidationFailed()
    {
        // Arrange
        var events = new List<string>();
        var failValidation = false;

        var hooks = new LifecycleHooks<Car>
        {
            OnReturnAsync = async _ =>
            {
                await Task.Yield();
                events.Add("OnReturnAsync");
            },
            OnValidationFailed = _ => events.Add("OnValidationFailed")
        };

        var config = new PoolConfiguration<Car>
        {
            LifecycleHooks = hooks,
            ValidateOnReturn = true,
            AsyncValidationFunction = async _ =>
            {
                await Task.Yield();
                return failValidation
                    ? ExtendedResult<Unit, Error>.Err(Error.New("Invalid"))
                    : ExtendedResult<Unit, Error>.Ok(Unit.Value);
            },
            EvictionConfiguration = new EvictionConfiguration
            {
                Policy = EvictionPolicy.IdleTimeout,
                IdleTimeout = TimeSpan.FromMinutes(5),
                EnableBackgroundEviction = false
            }
        };

        await using var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        IObjectPool<Car> interfaceRef = pool;

        // Act 1: Successful async return
        var obj1 = interfaceRef.GetObject().Unwrap();
        var res1 = await interfaceRef.ReturnObjectAsync(obj1);

        // Act 2: Failed async validation on async return
        failValidation = true;
        var obj2 = interfaceRef.GetObject().Unwrap();
        var res2 = await interfaceRef.ReturnObjectAsync(obj2);

        // Assert
        Assert.True(res1.IsSuccess);
        Assert.True(res2.IsFailure);
        Assert.Equal(["OnReturnAsync", "OnReturnAsync", "OnValidationFailed"], events);
        Assert.Equal(2, pool.GetLifecycleHookStatistics()?.ReturnCalls);
        Assert.Equal(1, pool.GetLifecycleHookStatistics()?.ValidationFailedCalls);
        Assert.Equal(0, pool.AvailableObjectCount);
    }

    [Fact]
    public async Task ReturnObjectAsync_FallsBackToSyncOnReturn_WhenOnReturnAsyncIsNotConfigured()
    {
        // Arrange
        var syncReturnCalled = false;
        var hooks = new LifecycleHooks<Car>
        {
            OnReturn = _ => syncReturnCalled = true
        };

        var config = new PoolConfiguration<Car> { LifecycleHooks = hooks };
        await using var pool = new DynamicObjectPool<Car>(() => new Car("Test", "Model"), config);
        IObjectPool<Car> interfaceRef = pool;

        // Act
        var obj = interfaceRef.GetObject().Unwrap();
        var result = await interfaceRef.ReturnObjectAsync(obj);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.True(syncReturnCalled);
        Assert.Equal(1, pool.GetLifecycleHookStatistics()?.ReturnCalls);
    }
}

public class DisposableTestObject : IDisposable
{
    private bool _disposed;

    public void Dispose()
    {
        if (!_disposed)
        {
            _disposed = true;
        }
    }
}


