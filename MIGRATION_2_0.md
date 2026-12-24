# Migration Guide: 1.x to 2.0

This guide summarizes the behavioural changes, new APIs, and breaking changes introduced in **Esox.SharpAndRusty.ObjectPool 2.0**.

---

## 1. Breaking & Notable Behavioural Changes

### 1.1 Duplicate Reference Instances Are Now Rejected

- **Initial collections:** Passing duplicate references to the same object instance in an `ObjectPool<T>`, `DynamicObjectPool<T>`, or `QueryableObjectPool<T>` constructor now throws `ArgumentException`.
- **Dynamic factories:** Factories passed to `DynamicObjectPool<T>` must return independently owned instances. If a factory returns a reference instance already owned by the pool, acquisition fails with `PoolErrorKind.DuplicateResource` (instead of silently aliasing two leases onto the same object).
- **Value equality preserved:** Distinct reference instances with equal values (for example, two `record` instances with the same field values) continue to work normally, because ownership uses reference identity (`ReferenceEqualityComparer<T>`). Value types (`struct`) are unaffected.

### 1.2 `DynamicObjectPool<T>.ReturnObject` Now Overrides `ObjectPool<T>.ReturnObject`

In 1.x, `DynamicObjectPool<T>.ReturnObject` hid the base method with `new`, so disposing a `PoolModel<T>` through `IObjectPool<T>` bypassed dynamic lifecycle hooks (`OnReturn`, `OnValidationFailed`) and eviction metadata updates.

In 2.0, both `ReturnObject` and `ReturnObjectAsync` are `virtual` on `ObjectPool<T>` and overridden on `DynamicObjectPool<T>`. Returning via `using`, `await using`, `IObjectPool<T>.ReturnObject`, or `IObjectPool<T>.ReturnObjectAsync` now consistently executes dynamic return behaviour.

### 1.3 `QueryableObjectPool<T>` Derives From `ObjectPool<T>`

`QueryableObjectPool<T>` now inherits directly from `ObjectPool<T>` rather than reimplementing pool internals independently. If your code previously relied on `QueryableObjectPool<T>` not deriving from `ObjectPool<T>`, review type checks accordingly. Note that `QueryableObjectPool<T>` does **not** inherit from `DynamicObjectPool<T>`.

### 1.4 Atomic Capacity Enforcement (`MaxActiveObjects` and `MaxPoolSize`)

Capacity limits are now enforced atomically using lock-free compare-and-exchange loops. Code that previously over-subscribed `MaxActiveObjects` or `MaxPoolSize` under race conditions will now deterministically receive `PoolErrorKind.CapacityReached` (or retire excess returned objects on `MaxPoolSize` overflow).

### 1.5 Asynchronous Acquisition No Longer Retries Terminal Errors

In 1.x, `GetObjectAsync()` retried any failure until timeout. In 2.0, `GetObjectAsync()` waits **only** for transient availability failures (`PoolErrorKind.Exhausted` and `PoolErrorKind.CapacityReached`). Terminal errors are returned immediately without waiting:
- `PoolErrorKind.CircuitBreakerOpen`
- `PoolErrorKind.FactoryFailure`
- `PoolErrorKind.Disposed`
- `PoolErrorKind.DuplicateResource`

Update callers that inspect error messages to switch on `error.GetPoolErrorKind()` or `error.TryGetPoolErrorKind(out var kind)`.

### 1.6 Resource Retirement on Validation Failure & Overflow

Objects that fail validation on return, exceed `MaxPoolSize`, or are evicted are now routed through a centralized retirement pipeline that untracks eviction metadata, invokes lifecycle hooks (`OnValidationFailed`, `OnEvict`, `OnDispose` / `OnDisposeAsync`), and disposes `IDisposable` / `IAsyncDisposable` resources exactly once. Previously, validation failures could discard disposable resources without disposing them.

### 1.7 Graceful Pool Shutdown & Outstanding Leases

Pool disposal (`Dispose()` and `DisposeAsync()`) now uses an explicit atomic lifecycle (`Running → Disposing → Disposed`):
- New acquisitions, warm-ups, and factory creations fail immediately with `PoolErrorKind.Disposed` once shutdown begins.
- Pending `GetObjectAsync()` waiters are woken immediately with `PoolErrorKind.Disposed`.
- Actively leased objects are **not** disposed while in use; instead, they are retired when their leases are returned (without being reintroduced into the pool).
- **Deterministic disposal required (no finalizer):** `PoolModel<T>` does not define a finalizer. Garbage collection of an abandoned lease will never return or dispose its underlying resource or release its `MaxActiveObjects` slot. Always dispose leases deterministically with `using` or `await using`, and never retain an unwrapped resource past the lease lifetime.

### 1.8 Warm-Up Failure, Overlap, and Status Semantics

- `WarmUpAsync()` / `WarmUpToPercentageAsync()` no longer report success when all factory invocations fail — they return a failure `ExtendedResult` with `WarmupState.Failed` (`PoolErrorKind.FactoryFailure` or `PoolErrorKind.CircuitBreakerOpen`).
- Overlapping concurrent warm-up calls are rejected with `PoolErrorKind.WarmupInProgress`.
- `WarmupStatus` now includes `State` (`WarmupState`: `NotStarted`, `InProgress`, `Completed`, `PartiallyCompleted`, `Failed`, `Cancelled`) and returns a thread-safe snapshot.
- Partial success returns `Ok` with `WarmupState.PartiallyCompleted` and `IsWarmedUp == false`.

---

## 2. New Features & Recommended Adoption Steps

1. **Adopt `await using` for async leases:** `PoolModel<T>` now implements `IAsyncDisposable`. Replace `using var lease = ...` in async methods with `await using var lease = ...` to invoke `ReturnObjectAsync()`, async validation, async lifecycle hooks, and async disposal without sync-over-async.
2. **Switch on `PoolErrorKind`:** Replace string matching on `error.Message` with `error.GetPoolErrorKind()`.
3. **Check `WarmupStatus.State`:** Inspect `status.State` when distinguishing `Completed` from `PartiallyCompleted`.
4. **Target frameworks:** `net11.0` is now supported alongside `net8.0`, `net9.0`, and `net10.0`.
