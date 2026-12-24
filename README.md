# Esox.SharpAndRusty.ObjectPool

A thread-safe generic object pool for **.NET 8, .NET 9, .NET 10, and .NET 11** built on a Result-based API (`Esox.SharpAndRusty`) with explicit lease ownership, atomic capacity enforcement, graceful shutdown, and optional dependency injection, circuit breaking, eviction, lifecycle hooks, warm-up, health checks, scoped pools, pooling policies, and OpenTelemetry metrics.

> ⚠️ **Disclaimer** — see [Disclaimer](#disclaimer) at the bottom of this file.

---

## Table of Contents

- [Installation](#installation)
- [Quick Start](#quick-start)
- [Pool Types & Class Hierarchy](#pool-types--class-hierarchy)
- [Resource Ownership & Lease Semantics](#resource-ownership--lease-semantics)
- [Capacity Limits: `MaxPoolSize` vs `MaxActiveObjects`](#capacity-limits-maxpoolsize-vs-maxactiveobjects)
- [Pool Shutdown & Outstanding Leases](#pool-shutdown--outstanding-leases)
- [Error Handling & `PoolErrorKind`](#error-handling--poolerrorkind)
- [Async Operations](#async-operations)
- [Dependency Injection](#dependency-injection)
- [Configuration](#configuration)
- [Circuit Breaker](#circuit-breaker)
- [Eviction](#eviction)
- [Lifecycle Hooks](#lifecycle-hooks)
- [Warm-Up](#warm-up)
- [Health Checks](#health-checks)
- [OpenTelemetry Metrics & Prometheus Export](#opentelemetry-metrics--prometheus-export)
- [Scoped Pools](#scoped-pools)
- [Pooling Policies](#pooling-policies)
- [Benchmarks](#benchmarks)
- [Upgrading to 2.0](#upgrading-to-20)
- [Disclaimer](#disclaimer)
- [Changelog](CHANGELOG.md)

---

## Installation

```bash
dotnet add package Esox.SharpAndRusty.ObjectPool
```

Supported target frameworks: `net8.0` · `net9.0` · `net10.0` · `net11.0`

---

## Quick Start

### Fixed-size pool (standalone)

```csharp
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Pools;

using var pool = new ObjectPool<MyResource>(
[
    new MyResource(),
    new MyResource(),
    new MyResource()
]);

var result = pool.GetObject();

result.Match(
    lease =>
    {
        using (lease) // Dispose() returns the resource to the pool
        {
            lease.Unwrap().DoWork();
        }
    },
    error => Console.WriteLine($"Pool unavailable ({error.GetPoolErrorKind()}): {error.Message}")
);
```

### Dynamic pool with `await using`

```csharp
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Pools;

await using var pool = new DynamicObjectPool<HttpClient>(() => new HttpClient());

var result = await pool.GetObjectAsync(TimeSpan.FromSeconds(5));
if (result.IsSuccess)
{
    await using var lease = result.Unwrap(); // DisposeAsync() delegates to ReturnObjectAsync()
    var client = lease.Unwrap();
    await client.GetAsync("https://example.com");
}
```

---

## Pool Types & Class Hierarchy

```text
ObjectPool<T>  (implements IObjectPool<T>, IPoolHealth, IPoolMetrics, IDisposable, IAsyncDisposable)
 ├── DynamicObjectPool<T>    (implements IObjectPoolWarmer<T>)
 └── QueryableObjectPool<T>  (implements IQueryableObjectPool<T>)
```

> **Note:** `QueryableObjectPool<T>` derives directly from `ObjectPool<T>`, **not** from `DynamicObjectPool<T>`. It shares core lease management, atomic capacity enforcement, validation, retirement, metrics, health checks, async waiting, and shutdown with `ObjectPool<T>`, and does not include dynamic factory creation, circuit breaking, eviction, or warm-up.

| Type | Responsibility | Intended Use Cases |
|---|---|---|
| `ObjectPool<T>` | Fixed-size pool initialized with a caller-supplied collection of resources. Enforces `MaxPoolSize` and `MaxActiveObjects`, unique lease ownership, validation on return, async waiting, metrics, health checks, and coordinated shutdown. | Fixed-capacity resource sets (pre-allocated buffers, fixed worker handles, hardware/license slots) where new instances must not be created dynamically. |
| `DynamicObjectPool<T>` | Extends `ObjectPool<T>` with on-demand factory creation, circuit breaker protection, TTL/idle/custom eviction, sync/async lifecycle hooks, and bounded-parallelism warm-up (`IObjectPoolWarmer<T>`). | Database connections, HTTP/gRPC clients, serializers, or expensive objects whose count should scale on demand up to configured limits. |
| `QueryableObjectPool<T>` | Extends `ObjectPool<T>` with predicate-based synchronous and asynchronous retrieval (`GetObject(Func<T, bool>)`, `TryGetObject`, `GetObjectAsync(Func<T, bool>, ...)`). | Heterogeneous fixed pools where callers need a specific matching instance (e.g., a connection for a specific shard or a resource in a specific state). |
| `PoolModel<T>` | Exclusive lease handle wrapping a checked-out resource. Implements both `IDisposable` and `IAsyncDisposable`, enforces single-return ownership, and throws `ObjectDisposedException` from `Unwrap()` after return. Intentionally has no finalizer. | Scoped consumer access (`using` or `await using`) guaranteeing deterministic return and preventing double-return or stale-lease interference. |

---

## Resource Ownership & Lease Semantics

`Esox.SharpAndRusty.ObjectPool` enforces exclusive ownership throughout a resource's lifecycle:

- **Unique lease identifiers:** Every successful acquisition assigns a monotonically increasing internal lease ID to the returned `PoolModel<T>`. Active leases are tracked by lease ID, preventing a stale handle from affecting a subsequent consumer that re-acquires the same underlying object.
- **Reference identity:** Reference-type resources are tracked by reference identity (`ReferenceEqualityComparer<T>`), not value equality. Two distinct `record` or class instances with equal values can coexist in the pool without colliding, while duplicate references to the exact same object instance are detected and rejected.
- **Duplicate resource handling:**
  - Supplying duplicate reference instances to an initial pool collection throws `ArgumentException`.
  - Factories passed to `DynamicObjectPool<T>` **must** return independently owned instances. If a factory returns a reference instance already owned by the pool (available, actively leased, validating, returning, retiring, or warming up), the acquisition fails with `PoolErrorKind.DuplicateResource`, rolls back its capacity reservation, and **does not** dispose the already-owned instance.
  - Value-type resources (`struct`) remain allowed to have equal values across leases.
- **Automatic vs. explicit return:**
  - **Automatic (`using` / `await using`):** Disposing a `PoolModel<T>` calls `ReturnObject` (`Dispose`) or `ReturnObjectAsync` (`DisposeAsync`). Unsuccessful return results (validation failure, `MaxPoolSize` overflow, or pool shutdown) do **not** throw from disposal; the pool retires the resource and releases active capacity.
  - **Explicit (`pool.ReturnObject(lease)` / `pool.ReturnObjectAsync(lease)`):** Returns `ExtendedResult<Unit, Error>` so callers can inspect failures such as `PoolErrorKind.ValidationFailed`, `PoolErrorKind.CapacityReached`, or `PoolErrorKind.InvalidLease`.
- **Single-return guarantee:** `Dispose()`, `DisposeAsync()`, `ReturnObject()`, and `ReturnObjectAsync()` share the same atomic ownership guard. Calling any combination sequentially or concurrently returns or retires the lease at most once.
- **Use-after-return protection & ownership contract:** Once ownership is relinquished through any return or disposal path, `lease.Unwrap()` throws `ObjectDisposedException`. Consumers **must not** retain or use the unwrapped `T` reference beyond the lifetime of its `PoolModel<T>` lease; doing so violates the exclusive ownership contract.
- **Abandoned leases (no finalizer):** Consumers are responsible for deterministically disposing every acquired `PoolModel<T>` via `using`, `await using`, `ReturnObject()`, or `ReturnObjectAsync()`. `PoolModel<T>` intentionally does **not** define a finalizer:
  - Garbage collection of an unreachable `PoolModel<T>` wrapper **never** returns the underlying resource to the pool (preventing concurrent aliasing if consumer code still holds the unwrapped `T`), **never** disposes a resource that may still be in use, and **never** runs user validation, lifecycle hooks, or logging on the finalizer thread.
  - An abandoned lease continues to occupy its `MaxActiveObjects` capacity slot and reference ownership entry until explicitly returned (even across pool shutdown). Monitor `Statistics.CurrentActiveObjects`, `IPoolHealth.GetHealthStatus()`, or the `objectpool.objects.active` metric to detect lease leaks in production.

---

## Capacity Limits: `MaxPoolSize` vs `MaxActiveObjects`

Both limits are enforced atomically via lock-free `Interlocked.CompareExchange` loops:

| Setting | Default | What It Controls | When Exceeded |
|---|---|---|---|
| `MaxPoolSize` | `int.MaxValue` | Maximum number of **available (idle)** objects retained inside the pool at one time. | On return, excess objects are retired (disposed) rather than stored, and explicit `ReturnObject`/`ReturnObjectAsync` returns `PoolErrorKind.CapacityReached`. During warm-up, creation stops at `MaxPoolSize`. |
| `MaxActiveObjects` | `int.MaxValue` | Maximum number of **concurrently checked-out (leased)** objects at one time. | On `GetObject()`, acquisition fails immediately with `PoolErrorKind.CapacityReached`. On `GetObjectAsync()`, the caller waits until an active slot is released or the timeout expires. |

A common configuration sets `MaxActiveObjects` to bound peak concurrency (e.g., `50`) and `MaxPoolSize` to bound idle memory/connections retained during quiet periods (e.g., `20`).

---

## Pool Shutdown & Outstanding Leases

Pools transition atomically through an explicit lifecycle: `Running → Disposing → Disposed`.

- **Idempotent concurrent shutdown:** Concurrent calls to `Dispose()` and `DisposeAsync()` are safe; only the first caller executes shutdown while concurrent `DisposeAsync()` callers await completion.
- **Immediate rejection of new work:** Once shutdown begins, all new acquisitions (`GetObject`, `GetObjectAsync`), warm-up calls, and dynamic creations fail with `PoolErrorKind.Disposed`.
- **Pending async waiters:** All waiters registered in `GetObjectAsync()` are woken immediately with `PoolErrorKind.Disposed`.
- **Available objects:** All currently idle objects are drained and retired once (synchronously in `Dispose()`, asynchronously in `DisposeAsync()`).
- **Outstanding active leases:** Objects that are actively leased when shutdown begins are **not** disposed while in use. Consumers can finish using them and return them safely via `Dispose()`, `DisposeAsync()`, `ReturnObject()`, or `ReturnObjectAsync()`. On return, the pool retires each outstanding resource (instead of reintroducing it into the pool) and decrements active count.
- **In-flight operations:** Resources created by a factory or finishing async validation while shutdown starts are retired once and never leased or made available.
- **Reentrant shutdown (deferred completion):** Calling `Dispose()` or `DisposeAsync()` from inside a `CustomEvictionPredicate`, `OnEvict`, `OnDispose`/`OnDisposeAsync`, or a resource's `Dispose()`/`DisposeAsync()` never self-deadlocks. When initiated from within an active eviction pass (manual or timer-triggered), shutdown immediately transitions the pool to `Disposing`, rejects new acquisitions, wakes pending waiters with `PoolErrorKind.Disposed`, stops the eviction timer, and defers final draining/cleanup until the enclosing eviction pass exits — at which point the pool transitions to `Disposed` and unblocks any waiting external `Dispose()`/`DisposeAsync()` callers.

---

## Error Handling & `PoolErrorKind`

All pool operations return `ExtendedResult<T, Error>` from `Esox.SharpAndRusty`. Strongly typed error categories are attached via `PoolErrorKind` and extracted with `error.GetPoolErrorKind()` or `error.TryGetPoolErrorKind(out var kind)`:

| `PoolErrorKind` | Meaning | Retryable in `GetObjectAsync`? |
|---|---|---|
| `Exhausted` | No available objects exist (or none matched the query predicate). | **Yes** (waits for an available resource) |
| `CapacityReached` | `MaxActiveObjects` reached on acquire, or `MaxPoolSize` reached on return. | **Yes** on acquire (waits for released capacity) |
| `Timeout` | `GetObjectAsync` waited until the configured timeout elapsed. | No (returned to caller) |
| `FactoryFailure` | Dynamic factory threw an exception. | **No** (returned immediately) |
| `CircuitBreakerOpen` | Circuit breaker protecting factory calls is open. | **No** (returned immediately) |
| `Disposed` | Pool is shutting down or already disposed. | **No** (returned immediately) |
| `DuplicateResource` | Factory returned a reference instance already owned by the pool. | **No** (returned immediately) |
| `ValidationFailed` | Returned resource failed sync or async validation and was retired. | N/A (return path) |
| `InvalidLease` | Lease is invalid, already returned, or belongs to a different pool. | N/A (return path) |
| `WarmupInProgress` | Another `WarmUpAsync` / `WarmUpToPercentageAsync` call is already running. | N/A (warm-up path) |
| `EvictionFailure` | Custom eviction predicate threw an exception; the affected resource was conservatively retired without tripping the factory circuit breaker. | **No** (returned immediately) |

Expected pool operation failures are represented through `ExtendedResult<T, Error>`. Explicit cancellation follows standard .NET cancellation semantics (`OperationCanceledException`). Exceptions originating from caller-provided query predicates may propagate to the caller.

### Example: Matching on `PoolErrorKind`

```csharp
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Models;
using Esox.SharpAndRusty.ObjectPool.Pools;

var result = await pool.GetObjectAsync(TimeSpan.FromSeconds(2), cancellationToken);

if (result.IsSuccess)
{
    await using var lease = result.Unwrap();
    await lease.Unwrap().ProcessAsync(cancellationToken);
}
else if (result.TryGetError(out var error))
{
    switch (error.GetPoolErrorKind())
    {
        case PoolErrorKind.Timeout:
        case PoolErrorKind.Exhausted:
        case PoolErrorKind.CapacityReached:
            logger.LogWarning("Pool busy: {Message}", error.Message);
            break;
        case PoolErrorKind.CircuitBreakerOpen:
            logger.LogError("Downstream circuit open: {Message}", error.Message);
            break;
        case PoolErrorKind.Disposed:
            logger.LogInformation("Pool is shutting down.");
            break;
        default:
            logger.LogError("Pool error ({Kind}): {Message}", error.GetPoolErrorKind(), error.Message);
            break;
    }
}
```

---

## Async Operations

`PoolModel<T>` implements both `IDisposable` and `IAsyncDisposable`, enabling idiomatic `await using` lease scoping in asynchronous code:

```csharp
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.DependencyInjection;

// Async get with idiomatic `await using` lease disposal
var result = await pool.GetObjectAsync(timeout: TimeSpan.FromSeconds(2), cancellationToken);
if (result.IsSuccess)
{
    await using var lease = result.Unwrap();
    var resource = lease.Unwrap();
    await resource.DoWorkAsync(cancellationToken);
} // DisposeAsync() delegates to pool.ReturnObjectAsync(lease)

// Queryable async get
var queryResult = await queryablePool.GetObjectAsync(
    item => item.Category == "Primary",
    timeout: TimeSpan.FromSeconds(5),
    cancellationToken);
if (queryResult.IsSuccess)
{
    await using var lease = queryResult.Unwrap();
    await lease.Unwrap().DoWorkAsync(cancellationToken);
}

// Async validation and async disposal on return
services.AddObjectPool<MyAsyncResource>(builder => builder
    .WithFactory(() => new MyAsyncResource())
    .WithAsyncValidation(async res => await res.PingAsync())
    .WithAsyncDisposal());

// Explicit async return when you want to inspect the Result
var leaseResult = await pool.GetObjectAsync(TimeSpan.FromSeconds(2), cancellationToken);
if (leaseResult.IsSuccess)
{
    var lease = leaseResult.Unwrap();
    await lease.Unwrap().DoWorkAsync(cancellationToken);

    var returnResult = await pool.ReturnObjectAsync(lease);
    if (returnResult.IsFailure && returnResult.TryGetError(out var error))
    {
        logger.LogWarning("Return failed ({Kind}): {Msg}", error.GetPoolErrorKind(), error.Message);
    }
}
```

### Timeout Semantics

In `GetObjectAsync(...)`, the monotonic acquisition deadline is initialized **after the first unsuccessful acquisition attempt** and applies as a single overall budget across all subsequent asynchronous waits and retries. The timeout governs asynchronous waiting and cannot forcibly interrupt synchronous user-provided factories, eviction predicates, or query predicates that are already executing.

### Choosing `using`, `await using`, `ReturnObject()`, or `ReturnObjectAsync()`

| Pattern | When to Use |
|---|---|
| `await using var lease = ...` | **Preferred in async code.** Invokes `ReturnObjectAsync()`, supporting async validation (with sync fallback), async lifecycle hooks, eviction metadata updates, and true async retirement of `IAsyncDisposable` resources without sync-over-async. |
| `using var lease = ...` | **Preferred in synchronous code** where async validation and async-only disposal are not needed. Invokes `ReturnObject()`. |
| `pool.ReturnObjectAsync(lease)` | Use in async code when you need to inspect the `ExtendedResult<Unit, Error>` (e.g., to observe `PoolErrorKind.ValidationFailed`, `PoolErrorKind.CapacityReached`, or `PoolErrorKind.Disposed`). |
| `pool.ReturnObject(lease)` | Use in synchronous code when you need to inspect the `ExtendedResult<Unit, Error>`. |

> **Disposal error semantics:** Unsuccessful return results during `Dispose()` or `DisposeAsync()` do **not** throw from disposal. Instead, the pool retires the resource (asynchronously in `DisposeAsync()`), releases active capacity, and discards the `ExtendedResult<Unit, Error>`.

---

## Dependency Injection

Register pools in `IServiceCollection`:

```csharp
using Esox.SharpAndRusty.ObjectPool;
using Esox.SharpAndRusty.ObjectPool.DependencyInjection;

// Standard pool with fluent builder
services.AddObjectPool<MyResource>(builder => builder
    .WithFactory(() => new MyResource())
    .WithMaxSize(50)
    .WithMaxActiveObjects(20)
    .WithDefaultTimeout(TimeSpan.FromSeconds(5)));

// Dynamic pool — fluent chain (returns ObjectPoolBuilder<T>)
services.AddDynamicObjectPool<HttpClient>(sp => new HttpClient())
    .WithMaxSize(100)
    .WithMaxActiveObjects(50)
    .WithDefaultTimeout(TimeSpan.FromSeconds(5))
    .WithCircuitBreaker(failureThreshold: 5, openDuration: TimeSpan.FromSeconds(30))
    .WithTimeToLive(TimeSpan.FromMinutes(30))
    .WithIdleTimeout(TimeSpan.FromMinutes(5))
    .WithAutoWarmupPercentage(targetPercentage: 50)
    .WithTelemetry(meterName: "MyApp.Pools");

// Dynamic pool — legacy overload with configuration action (returns IServiceCollection)
services.AddDynamicObjectPool<MyResource>(
    sp => new MyResource(),
    config => config.MaxPoolSize = 100);

// Queryable pool
services.AddQueryableObjectPool<MyResource>(builder => builder
    .WithInitialObjects(initialResources)
    .AsQueryable());

// Multiple pools at once
services.AddObjectPools(pools =>
{
    pools.AddPool<HttpClient>(b => b.WithFactory(() => new HttpClient()));
    pools.AddDynamicPool<MyResource>(sp => new MyResource());
});
```

Resolve from DI:

```csharp
using Esox.SharpAndRusty.Extensions;
using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Microsoft.Extensions.Logging;

public class MyService(IObjectPool<MyResource> pool, ILogger<MyService> logger)
{
    public async Task DoWorkAsync(CancellationToken cancellationToken)
    {
        var result = await pool.GetObjectAsync(TimeSpan.FromSeconds(5), cancellationToken);
        if (result.IsSuccess)
        {
            await using var lease = result.Unwrap();
            await lease.Unwrap().DoWorkAsync(cancellationToken);
        }
        else if (result.TryGetError(out var err))
        {
            logger.LogError("Failed to acquire resource: {Message}", err.Message);
        }
    }
}
```

---

## Configuration

```csharp
services.AddObjectPool<MyResource>(builder => builder
    .WithFactory(() => new MyResource())
    .WithMaxSize(100)                               // max retained idle objects
    .WithMaxActiveObjects(50)                       // max concurrently leased objects
    .WithDefaultTimeout(TimeSpan.FromSeconds(10))   // default async wait timeout
    .WithValidation(obj => obj.IsHealthy())         // validate on return
    .WithHealthChecks());                           // mark pool for health monitoring
```

---

## Circuit Breaker

Protect dynamic factory calls from cascading failures:

```csharp
services.AddDynamicObjectPool<HttpClient>(sp => new HttpClient())
    .WithCircuitBreaker(
        failureThreshold: 5,
        openDuration: TimeSpan.FromSeconds(30))
    .WithCircuitBreakerPercentage(
        failurePercentageThreshold: 50.0,
        minimumThroughput: 20);
```

Manual control:

```csharp
var pool = provider.GetRequiredService<DynamicObjectPool<HttpClient>>();
pool.TripCircuitBreaker();   // force open
pool.ResetCircuitBreaker();  // force closed

var stats = pool.GetCircuitBreakerStatistics();
if (stats is not null)
{
    Console.WriteLine(stats.State);              // Closed | Open | HalfOpen
    Console.WriteLine(stats.FailurePercentage);
}
```

---

## Eviction

Automatically remove stale or idle objects from `DynamicObjectPool<T>`:

```csharp
using Esox.SharpAndRusty.ObjectPool;
using Esox.SharpAndRusty.ObjectPool.DependencyInjection;

services.AddDynamicObjectPool<MyResource>(sp => new MyResource())
    .WithTimeToLive(TimeSpan.FromMinutes(30))
    .WithIdleTimeout(TimeSpan.FromMinutes(5))
    .WithEviction(
        timeToLive: TimeSpan.FromMinutes(30),
        idleTimeout: TimeSpan.FromMinutes(5),
        evictionInterval: TimeSpan.FromMinutes(1));

// Custom eviction predicate
services.AddDynamicObjectPool<MyResource>(sp => new MyResource())
    .WithCustomEviction((obj, meta) =>
        meta.LastAccessedAt < DateTime.UtcNow.AddMinutes(-10));
```

Eviction uses atomic ownership transfer: an object is disposed only after eviction successfully claims it from the available collection, preventing concurrent consumers from receiving a disposed instance.

**Eviction reason propagation (`OnEvict`):** `DynamicObjectPool<T>` propagates the final confirmed `EvictionReason` for every evicted resource (across acquisition-time, background timer, and manual `TriggerEviction()` scans) without re-evaluating predicates. When multiple eviction conditions are simultaneously satisfied, the reported `EvictionReason` follows deterministic precedence:

1. `EvictionReason.CustomPredicateFailed` (custom predicate threw a non-fatal exception; resource conservatively retired)
2. `EvictionReason.TimeToLive` (absolute TTL expired)
3. `EvictionReason.IdleTimeout` (idle timeout expired)
4. `EvictionReason.CustomPredicate` (custom predicate returned `true`)

Eviction statistics (`TtlEvictions`, `IdleEvictions`, `CustomEvictions`) continue to record every satisfied condition independently, while `TotalEvictions` and `OnEvict` fire once per evicted resource. Validation failures invoke `OnValidationFailed` (not `OnEvict`), and pool shutdown invokes `OnDispose`/`OnDisposeAsync` (not `OnEvict`).

---

## Lifecycle Hooks

Execute code at each stage of an object's lifecycle in `DynamicObjectPool<T>`:

```csharp
services.AddObjectPool<MyResource>(builder => builder
    .WithFactory(() => new MyResource())
    .WithLifecycleHooks(hooks =>
    {
        hooks.OnCreate = res => res.Initialize();
        hooks.OnAcquire = res => logger.LogDebug("Resource acquired");
        hooks.OnReturn = res => res.Reset();
        hooks.OnDispose = res => res.Close();
        hooks.OnEvict = (res, reason) => logger.LogDebug("Evicted: {Reason}", reason);
        hooks.OnValidationFailed = res => logger.LogWarning("Validation failed");

        // Async hooks (used on async paths such as ReturnObjectAsync / await using / DisposeAsync)
        hooks.OnReturnAsync = async res => await res.ResetAsync();
        hooks.OnDisposeAsync = async res => await res.CloseAsync();
    }));
```

---

## Warm-Up

Pre-populate a `DynamicObjectPool<T>` before serving traffic:

```csharp
// Absolute count on startup (via IServiceCollection extension)
services.AddDynamicObjectPool<HttpClient>(
        sp => new HttpClient(),
        config => config.MaxPoolSize = 100)
    .WithAutoWarmup<HttpClient>(targetSize: 20);

// Percentage of max capacity on startup (via fluent builder)
services.AddDynamicObjectPool<HttpClient>(sp => new HttpClient())
    .WithMaxSize(100)
    .WithAutoWarmupPercentage(targetPercentage: 75);

// Multiple pools
services.ConfigurePoolWarmup(warmup =>
{
    warmup.WarmupPool<HttpClient>(targetSize: 20);
    warmup.WarmupPool<MyResource>(percentage: 50);
});
```

Manual warm-up and status reporting:

```csharp
var warmer = provider.GetRequiredService<IObjectPoolWarmer<HttpClient>>();
var warmupResult = await warmer.WarmUpAsync(20, cancellationToken);

var status = warmer.GetWarmupStatus(); // thread-safe snapshot
Console.WriteLine(
    $"State={status.State}, IsWarmedUp={status.IsWarmedUp}, " +
    $"Created={status.ObjectsCreated}/{status.TargetSize}, " +
    $"Duration={status.WarmupDuration.TotalMilliseconds:F1}ms");
```

Warm-up behaviour:
- **Status states (`WarmupState`):** `NotStarted`, `InProgress`, `Completed`, `PartiallyCompleted`, `Failed`, `Cancelled`.
- **Idempotent target:** If the pool already holds at least `targetSize` available objects, `WarmUpAsync` returns `Ok` with `WarmupState.Completed` (`IsWarmedUp == true`, `ObjectsCreated == 0`).
- **Partial failures:** If some factory invocations fail or return duplicate references while at least one object is successfully added, `WarmUpAsync` returns `Ok` with `WarmupState.PartiallyCompleted` (`IsWarmedUp == false`) and records all errors in `WarmupStatus.Errors`.
- **Complete failure / cancellation / overlap / shutdown:** When every factory invocation fails (`PoolErrorKind.FactoryFailure`), the circuit breaker opens (`PoolErrorKind.CircuitBreakerOpen`), a warm-up is already running (`PoolErrorKind.WarmupInProgress`), the pool is disposed (`PoolErrorKind.Disposed`), or the caller cancels (`WarmupState.Cancelled`), `WarmUpAsync` returns a failure `ExtendedResult` and retires any unused resources created during the interrupted batch.
- **Ordering guarantee:** Reference ownership, lifecycle hooks, and eviction metadata are registered before each warmed-up resource becomes visible to consumers.

---

## Health Checks

```csharp
using Esox.SharpAndRusty.ObjectPool.HealthChecks;

// ASP.NET Core health checks
builder.Services
    .AddHealthChecks()
    .AddObjectPoolHealthCheck<MyResource>("resource-pool")
    .AddObjectPoolHealthCheck<HttpClient>("http-pool", tags: ["ready"]);
```

Direct query:

```csharp
using Esox.SharpAndRusty.ObjectPool.Interfaces;

var pool = provider.GetRequiredService<IObjectPool<MyResource>>();
var health = ((IPoolHealth)pool).GetHealthStatus();

Console.WriteLine(health.IsHealthy);
Console.WriteLine(health.UtilizationPercentage);
health.Warnings.ForEach(w => Console.WriteLine(w));
```

---

## OpenTelemetry Metrics & Prometheus Export

```csharp
using Esox.SharpAndRusty.ObjectPool.DependencyInjection;

services.AddDynamicObjectPool<HttpClient>(sp => new HttpClient())
    .WithTelemetry(meterName: "MyApp.Pools", poolName: "http");
```

`ObjectPoolMeter<T>` exposes the following `System.Diagnostics.Metrics` instruments:
- `objectpool.objects.active` (ObservableGauge)
- `objectpool.objects.available` (ObservableGauge)
- `objectpool.utilization` (ObservableGauge)
- `objectpool.health.status` (ObservableGauge)
- `objectpool.objects.retrieved` (Counter)
- `objectpool.objects.returned` (Counter)
- `objectpool.events.empty` (Counter)
- `objectpool.operation.duration` (Histogram)

Prometheus exposition export (no additional dependency):

```csharp
using Esox.SharpAndRusty.ObjectPool.Interfaces;
using Esox.SharpAndRusty.ObjectPool.Metrics;

var metrics = (IPoolMetrics)provider.GetRequiredService<IObjectPool<HttpClient>>();
string prometheusText = metrics.ExportMetricsPrometheus();
```

---

## Scoped Pools

Maintain isolated pools per logical scope (tenant, user, request context, or custom resolver):

```csharp
using Esox.SharpAndRusty.ObjectPool.DependencyInjection;
using Esox.SharpAndRusty.ObjectPool.Scoping;

services.AddScopedObjectPool<MyResource>(
    factory: (sp, scope) => new MyResource(),
    configurePool: poolCfg => poolCfg.MaxPoolSize = 20,
    configureScoping: scopeCfg =>
    {
        scopeCfg.MaxScopes = 50;
        scopeCfg.ScopeIdleTimeout = TimeSpan.FromMinutes(15);
        scopeCfg.ResolutionStrategy = ScopeResolutionStrategy.Ambient;
    });

// Resolve for a specific scope
var scopedManager = provider.GetRequiredService<ScopedPoolManager<MyResource>>();
using var lease = scopedManager.GetObjectForScope(PoolScope.FromTenant("tenant-42"));
lease.Unwrap().DoWork();
```

---

## Pooling Policies

Configure object selection policy on `ObjectPoolBuilder<T>`:

```csharp
using Esox.SharpAndRusty.ObjectPool.DependencyInjection;
using Esox.SharpAndRusty.ObjectPool.Policies;

services.AddObjectPool<MyResource>(builder => builder
    .WithFactory(() => new MyResource())
    .WithPoolingPolicy(PoolingPolicyType.Lifo));  // Lifo (default), Fifo, Priority, LeastRecentlyUsed, RoundRobin
```

---

## Benchmarks

Measured on `.NET 10.0.16` (Intel Core Ultra 7 255H, 16 cores, Windows 11, Release `Job.Default` comprehensive run):

| Scenario | Mean | Op/s | Allocated |
|---|---:|---:|---:|
| `ObjectPool<T>` sync acquire/return (`PoolSize = 1..4096`) | 119–142 ns | 7.0–8.4M | 128 B |
| `DynamicObjectPool<T>` sync acquire/return (`PoolSize = 1..4096`) | 122–146 ns | 6.8–8.2M | 128 B |
| `ObjectPool<T>` async immediate + `await using` | 168.8 ns | 5.92M | 200 B |
| `ObjectPool<T>` concurrent acquire/return (8–64 threads, aggregate) | — | 1.78–2.14M pairs/s | 128 B/pair |
| `DynamicObjectPool<T>` circuit breaker open fast-fail (async) | 101.7 ns | 9.83M | 168 B |
| `Microsoft.Extensions.ObjectPool` baseline (`PoolSize = 256`, no ownership/limits) | 12.5 ns | 80.3M | 0 B |

**Guidance:** Use `Esox.SharpAndRusty.ObjectPool` for expensive, stateful, or capacity-bounded resources (DB connections, HTTP/gRPC clients, handles) where ~120–170 ns lease overhead is negligible relative to I/O and strong ownership, `MaxActiveObjects`, async waiting, eviction, and circuit breaking matter. For tiny, cheap-to-allocate objects (e.g., `StringBuilder` or small buffers) in >10M ops/s inner loops, prefer `Microsoft.Extensions.ObjectPool` or direct allocation.

See [BENCHMARKS.md](BENCHMARKS.md) for all 79 comprehensive results, methodology, semantic comparison, and optimization recommendations.

---

## Upgrading to 2.0

See [MIGRATION_2_0.md](MIGRATION_2_0.md) for behavioural changes, breaking changes, and upgrade steps when migrating from 1.x to 2.0.

---

## Disclaimer

> **This library is provided "as is", without warranty of any kind, express or implied, including but not limited to the warranties of merchantability, fitness for a particular purpose, and non-infringement. In no event shall the authors or copyright holders be liable for any claim, damages, or other liability, whether in an action of contract, tort, or otherwise, arising from, out of, or in connection with the software or the use or other dealings in the software.**
>
> This project is independently developed and is not affiliated with, endorsed by, or supported by Microsoft or any other organisation. Always validate the behaviour and performance characteristics of pooled resources in your specific workload before deploying.
>
> Issues and contributions are welcome via [GitHub](https://github.com/snoekiede/Esox.SharpAndRusty.ObjectPool).

---

## License

MIT — see [LICENSE](LICENSE)

---

## Changelog

See [CHANGELOG.md](CHANGELOG.md) for the full version history.
