# Changelog

All notable changes to **Esox.SharpAndRusty.ObjectPool** are documented here.

This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html) and the [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) format.

---

## [2.0.1] — 2026-12-24

### Added
- **Explicit tenant identifier resolver overload for `AddTenantScopedObjectPool<T>`:** Accepts `Func<IServiceProvider, string> tenantIdResolver` so callers can bind tenant isolation to a trusted application identity (such as authenticated claims) without taking an ASP.NET Core dependency in the core package.
- **Consumer-facing integration tests:** Added end-to-end integration tests for all configurable pooling policies (`Lifo`, `Fifo`, `Priority`, `LeastRecentlyUsed`, `RoundRobin`), policy-aware predicate/eviction ordering, throwing priority selectors, and tenant isolation.

### Fixed
- **Connected configured pooling policies:** `ObjectPool<T>` (and derived `DynamicObjectPool<T>` and `QueryableObjectPool<T>`) now consumes `PoolConfiguration<T>.PoolingPolicyType` (`Lifo`, `Fifo`, `Priority`, `LeastRecentlyUsed`, `RoundRobin`) via `PoolingPolicyFactory`, while preserving the zero-overhead `ConcurrentStack<T>` fast path for default `Lifo`.
- **Exception-safe priority selector execution and publication:** `PriorityPoolingPolicy<T>` now evaluates user-provided priority selectors outside its internal lock, and `ObjectPool<T>` / `DynamicObjectPool<T>` / `QueryableObjectPool<T>` roll back available capacity reservations, retire affected resources once, signal waiters, and avoid escaping `Dispose()` / `DisposeAsync()` when policy insertion throws on return, warm-up, or bulk restoration.
- **Policy-aware restoration during predicate searches and eviction:** Replaced unconditional `Array.Reverse` with `RestoreAvailableRange` so predicate searches (matching final element, middle element, no match, or throwing predicate) and eviction passes preserve the relative ordering of unaffected resources in FIFO, RoundRobin, and LRU pools as well as LIFO pools.
- **Prevented silent tenant-isolation fallback:** `ScopedPoolConfiguration.ResolutionStrategy` now defaults to `ScopeResolutionStrategy.Ambient`, and unimplemented `HttpContext` and `DependencyInjection` strategies throw `NotSupportedException` instead of silently falling back to a shared `"default"` scope.
- **Unified tenant identifier validation:** Both `AddTenantScopedObjectPool<T>` overloads now eagerly validate `PoolScope.TenantId` before creating a scoped pool, rejecting non-tenant scopes passed to `GetPoolForScope` / `GetObjectForScope` with `InvalidOperationException`.
- **Deprecated no-op fluent scoping placeholders:** `ObjectPoolBuilder<T>.WithTenantScoping`, `WithUserScoping`, and `WithCustomScoping` are now marked `[Obsolete]` and throw `NotSupportedException` instead of silently registering an unscoped singleton pool.
- **Deterministic O(1) LRU ordering & reference identity:** Upgraded `LeastRecentlyUsedPolicy<T>` to deterministic O(1) `LinkedList<T>` ordering independent of system clock resolution, with reference-identity tracking for reference types.

### Compatibility
- Applications configuring `ScopeResolutionStrategy.HttpContext` or `ScopeResolutionStrategy.DependencyInjection` will now receive `NotSupportedException` instead of silently falling back to a shared `"default"` scope; configure an explicit `CustomScopeResolver` (or the `AddTenantScopedObjectPool<T>` overload accepting `tenantIdResolver`), an `AmbientPoolScope`, or pass an explicit `PoolScope` to `GetPoolForScope` / `GetObjectForScope`.
- Calls to `ObjectPoolBuilder<T>.WithTenantScoping`, `WithUserScoping`, or `WithCustomScoping` now fail fast with `NotSupportedException`; migrate to `AddTenantScopedObjectPool<T>()`, `AddAmbientScopedObjectPool<T>()`, or `AddCustomScopedObjectPool<T>()`.

---

## [2.0.0] — 2026-12-24

See [MIGRATION_2_0.md](MIGRATION_2_0.md) for upgrade guidance and breaking changes.

### Added
- **`.NET 11` support:** Multi-targets `net8.0`, `net9.0`, `net10.0`, and `net11.0`.
- **`IAsyncDisposable` on `PoolModel<T>`:** Enables idiomatic `await using var lease = (await pool.GetObjectAsync()).Unwrap();` delegating to `IObjectPool<T>.ReturnObjectAsync`, with a zero-allocation synchronous fast path and atomic single-return coordination across `Dispose()`, `DisposeAsync()`, `ReturnObject()`, and `ReturnObjectAsync()`.
- **Strongly typed `PoolErrorKind`:** Added `PoolErrorKind` (`Exhausted`, `CapacityReached`, `FactoryFailure`, `ValidationFailed`, `CircuitBreakerOpen`, `Disposed`, `Timeout`, `InvalidLease`, `DuplicateResource`, `WarmupInProgress`, `EvictionFailure`) and `PoolErrorExtensions` (`GetPoolErrorKind`, `TryGetPoolErrorKind`, `IsRetryableInAsyncWait`).
- **Explicit lease ownership & reference-identity tracking:** Unique per-acquisition lease IDs and consolidated pool-wide reference ownership tracking (`_ownedReferences` with `ReferenceEqualityComparer<T>`) preventing double-return, stale-lease interference, and duplicate reference aliasing.
- **Explicit pool shutdown lifecycle (`PoolLifecycleState`):** Atomic `Running → Disposing → Disposed` state transitions, concurrent `Dispose()` / `DisposeAsync()` coordination, immediate wakeup of pending async waiters with `PoolErrorKind.Disposed`, and deferred retirement for outstanding leases. `PoolModel<T>` intentionally omits a finalizer so garbage collection cannot break resource exclusivity or execute callbacks on the finalizer thread.
- **Centralized `ObjectRetirement` pipeline:** Unified sync/async retirement handling validation failure, `MaxPoolSize` overflow, eviction, and shutdown with lifecycle hooks and exactly-once disposal.
- **`WarmupState` & thread-safe `WarmupStatus` snapshots:** Added `NotStarted`, `InProgress`, `Completed`, `PartiallyCompleted`, `Failed`, and `Cancelled` states with concurrent error collection and overlap rejection (`PoolErrorKind.WarmupInProgress`).
- **Expanded BenchmarkDotNet suite & `BENCHMARKS.md`:** Added smoke (`--smoke`) and comprehensive (`--comprehensive`) configurations, `MemoryDiagnoser`, `ThreadingDiagnoser`, parameterized pool sizes (`1..4096`) and concurrency levels (`1..64`), and bottleneck analysis.
- **Deterministic concurrency & ownership test suite:** Added deterministic interleaving tests and reusable `InstrumentedPooledResource` fixtures covering lifecycle, ownership, waiter signalling, warm-up, eviction exception safety, post-notification cancellation, and async lease disposal (400+ tests across `net8.0`, `net9.0`, `net10.0`, and `net11.0`).

### Changed
- **Atomic capacity enforcement:** Replaced check-then-act `MaxActiveObjects` and `MaxPoolSize` checks with lock-free `Interlocked.CompareExchange` capacity reservation and rollback on every unsuccessful path.
- **Async waiter signalling:** Replaced permit-accumulating `SemaphoreSlim` with `AsyncWaiterQueue` and interest-based signalling (`ResourceAvailable`, `CapacityAvailable`, `ScanRestored`), preventing stale permit spin loops and lost wakeups.
- **Fast-fail non-retryable errors in `GetObjectAsync`:** Only `Exhausted` and `CapacityReached` wait for availability; `CircuitBreakerOpen`, `FactoryFailure`, `Disposed`, and `DuplicateResource` return immediately.
- **Deduplicated `QueryableObjectPool<T>`:** Refactored `QueryableObjectPool<T>` to derive directly from `ObjectPool<T>`, eliminating duplicated acquisition, return, validation, metrics, health check, async waiting, and disposal logic.
- **Hardened warm-up:** Registers reference ownership, lifecycle hooks, and eviction metadata before publishing warmed-up objects; retires unused objects on cancellation, failure, or shutdown.

### Fixed
- **`DynamicObjectPool<T>.ReturnObject` / `ReturnObjectAsync`:** Changed from method hiding (`new`) to `virtual` / `override` so `using`, `await using`, and `IObjectPool<T>` dispatch invoke dynamic lifecycle hooks, validation, and eviction tracking.
- **Eviction ownership transfer & accurate `EvictionReason` propagation:** `EvictionManager<T>` claims objects atomically before disposing, adds `EvictionReason.CustomPredicateFailed`, and propagates the final confirmed `EvictionReason` (`CustomPredicateFailed > TimeToLive > IdleTimeout > CustomPredicate`) to `OnEvict` callbacks across acquisition-time, background, and manual eviction scans.
- **Disposal on validation failure:** Invalid objects are now retired and disposed instead of being silently dropped.
- **Stale lease return:** Explicit return followed by disposal after reacquisition can no longer return or affect another consumer's active lease.

---

## [1.0.2] — 2026

### Added

#### Core pool types
- `ObjectPool<T>` — fixed-size, thread-safe generic pool backed by a `SemaphoreSlim` and `ConcurrentStack<T>`.
- `DynamicObjectPool<T>` — grows on demand via a factory delegate; supports circuit breaking, eviction, lifecycle hooks, and warm-up.
- `QueryableObjectPool<T>` — extends `DynamicObjectPool<T>` with predicate-based synchronous and asynchronous object selection.

#### Result-based API
- All `GetObject()` and `ReturnObject()` calls return `ExtendedResult<PoolModel<T>, Error>` or `Result<Unit, Error>` from `Esox.SharpAndRusty` — pool operations never throw unexpectedly.
- `GetObjectAsync()` returns `Task<ExtendedResult<PoolModel<T>, Error>>` with timeout expressed as a failure result; only cancellation propagates `OperationCanceledException`.
- `Match`-friendly design throughout.

#### Dependency injection
- `AddObjectPool<T>(Action<ObjectPoolBuilder<T>>)` — standard fluent pool registration.
- `AddDynamicObjectPool<T>(Func<IServiceProvider, T>)` — **new fluent overload** returning `ObjectPoolBuilder<T>` that supports a full configuration chain:
  ```csharp
  services.AddDynamicObjectPool<DbConnection>(sp => CreateConnection())
	  .WithMaxSize(100)
	  .WithMaxActiveObjects(50)
	  .WithDefaultTimeout(TimeSpan.FromSeconds(5))
	  .WithCircuitBreaker(failureThreshold: 5, openDuration: TimeSpan.FromSeconds(30))
	  .WithTimeToLive(TimeSpan.FromMinutes(30))
	  .WithIdleTimeout(TimeSpan.FromMinutes(5))
	  .WithAutoWarmupPercentage(targetPercentage: 50)
	  .WithTelemetry(meterName: "MyApp.Pools");
  ```
- `AddDynamicObjectPool<T>(Func<IServiceProvider, T>, Action<PoolConfiguration<T>>?)` — legacy overload retained for backwards compatibility; returns `IServiceCollection`.
- `AddQueryableObjectPool<T>`, `AddObjectPoolWithObjects<T>`, `AddObjectPools` registration helpers.
- Automatic registration of `IObjectPool<T>`, `IObjectPoolWarmer<T>`, `DynamicObjectPool<T>` as singletons.

#### ObjectPoolBuilder
- `WithMaxSize(int)`, `WithMaxActiveObjects(int)`, `WithDefaultTimeout(TimeSpan)` — core size and timing constraints.
- `WithValidation(Func<T,bool>)` — per-object validation on return, wired to `ExtendedResult`.
- `WithHealthChecks()`, `AsQueryable()`, `Configure(Action<PoolConfiguration<T>>)`.
- `WithCircuitBreaker(...)` — delegates to `CircuitBreakerExtensions`.
- `WithTimeToLive(TimeSpan)`, `WithIdleTimeout(TimeSpan)`, `WithEviction(...)`, `WithCustomEviction(...)` — delegates to `EvictionBuilderExtensions`.
- `WithAutoWarmupPercentage(double)` — registers a `PoolWarmupHostedService<T>` via the attached `IServiceCollection`.
- `WithTelemetry(string?, string?)` — registers `ObjectPoolMeter<T>` via the attached `IServiceCollection`.

#### Circuit breaker
- `CircuitBreaker` — standalone thread-safe circuit breaker with `Closed → Open → HalfOpen` state machine.
- `Execute<T>()`, `ExecuteAsync<T>()` — throw `CircuitBreakerOpenException` when the circuit is open.
- `TryExecute<T>()` — returns `bool`; safe non-throwing variant.
- Configurable `failureThreshold`, `openDuration`, `successThreshold`, and `enableAutomaticRecovery`.
- `WithCircuitBreaker(...)` and `WithCircuitBreakerPercentage(...)` builder extensions.
- Double-lock bug fixed; `RejectedOperations` counter is correctly incremented in all execution paths.

#### Eviction
- `EvictionConfiguration` — `TimeToLive`, `IdleTimeout`, `EvictionInterval`, `EnableBackgroundEviction`, custom predicate support.
- `EvictionManager<T>` — background timer that removes expired or idle objects.
- Builder extensions: `WithTimeToLive`, `WithIdleTimeout`, `WithEviction`, `WithCustomEviction`, `WithEvictionConfiguration`.
- Service-collection extensions mirror the builder extensions for post-registration configuration.

#### Lifecycle hooks
- `LifecycleHookManager<T>` — `OnCreate`, `OnAcquire`, `OnReturn`, `OnDispose`, `OnEvict` hooks.
- Both synchronous and asynchronous hook variants.
- Configurable `continueOnError`; when `false`, exceptions are rethrown from both sync and async paths.

#### Warm-up
- `IObjectPoolWarmer<T>` — `WarmUpAsync(int)`, `WarmUpToPercentageAsync(double)`.
- `WarmupStatus` — `IsWarmedUp`, `ObjectsCreated`, `WarmupDuration`.
- `PoolWarmupHostedService<T>` — `IHostedService` that warms up on application startup.
- DI extensions: `WithAutoWarmup<T>(int)`, `WithAutoWarmupPercentage<T>(double)`, `ConfigurePoolWarmup(Action<PoolWarmupBuilder>)`.

#### Health checks & metrics
- `IPoolHealth` — `GetHealthStatus()` reporting pool state and saturation.
- `IPoolMetrics` — `GetMetrics()`, `ExportMetrics(IDictionary<string,string>?)`, `ExportMetricsPrometheus()`, `ResetMetrics()`.
- `PoolStatistics` — retrieved, returned, created, failed, active, available counters.
- `ObjectPoolMeter<T>` — OpenTelemetry `Meter`-based instrumentation exposing `pool.retrieved.total`, `pool.returned.total`, `pool.active.current`, `pool.available.current`, `pool.empty.events`, `pool.utilization`.
- `AddObjectPoolMetrics<T>(string?, string?)` DI extension; also accessible via `.WithTelemetry(...)` on the builder.

#### Scoped pools
- `ScopedPoolManager<T>` — per-scope (tenant, user, region) object sets.
- `AddScopedObjectPool<T>` DI extension with `MaxScopes`, `ScopeIdleTimeout`, and `ScopeResolutionStrategy`.

#### Pooling policies
- `PoolingPolicyType` — `Lifo` (default), `Fifo`, `Priority`.
- `WithPoolingPolicy(PoolingPolicyType)` builder extension; priority pools accept a `PrioritySelector` delegate.

#### Multi-targeting
- Targets `net8.0`, `net9.0`, and `net10.0`.
- Language version set to C# 14 (`<LangVersion>14.0</LangVersion>`) enabling `extension` block syntax and unbound-generic `nameof`.
- `System.Threading.Lock` used on .NET 9+ via `#if NET9_0_OR_GREATER`; falls back to `object` on .NET 8.

#### NuGet packaging
- `<PackageReadmeFile>README.md</PackageReadmeFile>` wired in the `.csproj`; `README.md` is embedded in the `.nupkg`.
- `LICENSE` (MIT) included in the repository root.
- Strong-name signing configured via `AssemblyOriginatorKeyFile`.

### Fixed
- `DynamicObjectPool.GetObjectInternal` — removed duplicate `IncrementRetrieved()` call that double-counted retrieval statistics.
- `DynamicObjectPool.GetObject` — factory exceptions now propagate to the circuit breaker before being caught, allowing correct state transitions.
- `CircuitBreaker.ExecuteAsync` / `TryExecute` — `RejectedOperations++` is now protected under the state lock in all branches.
- `LifecycleHookManager` — synchronous hook path now rethrows when `continueOnError` is `false` (previously returned an error result instead of throwing).
- `ServiceCollectionExtensions` — `ObjectPoolBuilder<T>` is registered as a singleton so eviction and other post-registration extensions can locate the builder instance.
- `QueryableObjectPool.GetObjectAsync` — pre-cancelled `CancellationToken` now throws `OperationCanceledException` immediately rather than entering the timeout loop.
- `AsyncPoolTests.TestAsyncWithTimeout` / `QueryableObjectPoolExtendedTests` — test assertions corrected to expect failure results (not exceptions) for timeout paths; cancellation tests still expect `OperationCanceledException`.

### Tests
- 759 tests across `net8.0`, `net9.0`, and `net10.0` — all passing.
- New `FluentDynamicPoolBuilderTests` (18 tests) covering the full `AddDynamicObjectPool` fluent chain: basic registration, interface resolution, `WithMaxActiveObjects`, circuit breaker open/close, TTL/idle timeout, `WithTelemetry` meter registration, `WithAutoWarmupPercentage` with hosted-service startup, full chain integration, and backwards-compatibility of the legacy overload.
- `WarmupDIIntegrationTests` extended with two additional tests exercising the new fluent overload.

---

*For issues and contributions see [GitHub](https://github.com/snoekiede/Esox.SharpAndRusty.ObjectPool).*
