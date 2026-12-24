# Esox.SharpAndRusty.ObjectPool Benchmarks

This document describes the BenchmarkDotNet suite in [Esox.SharpAndRusty.ObjectPool.Benchmarks](Esox.SharpAndRusty.ObjectPool.Benchmarks/), its methodology, execution commands, measured smoke-run results, semantic comparison with `Microsoft.Extensions.ObjectPool`, and evidence-based optimization recommendations.

---

## 1. Methodology & Comparability

### Design Principles

- **Release builds without an attached debugger:** All reported numbers are collected in `Release` configuration (`Optimize=true`) via BenchmarkDotNet child processes.
- **No artificial speedup from failed acquisitions:** Every acquisition benchmark (`FixedAndDynamicPoolBenchmarks`, `ConcurrentPoolBenchmarks`, `DynamicFactoryCreationBenchmarks`, `QueryablePredicateBenchmarks`, `AsyncAndReturnBenchmarks`, `FeatureOverheadBenchmarks`) asserts that acquisitions succeed and verifies `TotalObjectsRetrieved == TotalObjectsReturned` and `CurrentActiveObjects == 0` in `[GlobalCleanup]`.
- **Failure and exhaustion paths isolated:** Intentional failure scenarios (`Exhausted`, `CapacityReached`, `CircuitBreakerOpen`) live exclusively in `CapacityExhaustionBenchmarks`, where each benchmark asserts that the expected `PoolErrorKind` was returned.
- **Minimal harness noise:**
  - Pools are pre-warmed in `[GlobalSetup]`, with logging disabled (`ILogger == null`).
  - `ConcurrentPoolBenchmarks` uses `ConcurrentWorkerHarness` (pre-spawned dedicated `Thread` workers synchronized via `Barrier`) rather than `Parallel.For`, avoiding `ThreadPool` scheduling and task-allocation noise inside the timed loop.
  - `QueryablePredicateBenchmarks` rotates the target `Id` across LIFO stack returns so `MatchMiddle` and `MatchBottom` genuinely scan `PoolSize / 2` and `PoolSize` items on every invocation rather than hitting the top of the stack after the first return.
  - `AsyncAndReturnBenchmarks.Async_GetUnderGenuineContention_WaiterHandOff` holds the sole resource on a size-1 pool so `GetObjectAsync` genuinely suspends on `AsyncWaiterQueue` before the holder releases it — no polling or `Task.Delay`.

### Semantic Differences vs. `Microsoft.Extensions.ObjectPool`

`Microsoft.Extensions.ObjectPool.DefaultObjectPool<T>` is retained as the baseline for synchronous acquire/return, but the two libraries provide fundamentally different guarantees:

| Capability | `Microsoft.Extensions.ObjectPool` | `Esox.SharpAndRusty.ObjectPool` |
|---|---|---|
| Exclusive lease ownership / double-return guard | No (caller can return twice or use after return) | Yes (`PoolModel<T>` unique lease ID + atomic return guard; no finalizer) |
| Atomic `MaxActiveObjects` enforcement | No (creates unbounded instances on demand) | Yes (atomic CAS capacity reservation) |
| Reference-identity duplicate protection | No | Yes (`_ownedReferences` + `ReferenceEqualityComparer`) |
| Result-based error handling (`ExtendedResult<T, Error>`) | No (always returns an instance or throws) | Yes (typed `PoolErrorKind`) |
| Async waiting (`GetObjectAsync`) & `IAsyncDisposable` leases | No | Yes (`AsyncWaiterQueue` + `PoolModel<T>.DisposeAsync()`) |
| Predicate-based retrieval (`QueryableObjectPool<T>`) | No | Yes |
| Validation, lifecycle hooks, eviction, circuit breaker, telemetry | Limited (`IPooledObjectPolicy.Return`) | Full built-in support |
| Thread-safe graceful shutdown (`Dispose` / `DisposeAsync`) | Basic (no deferred retirement for active leases) | Full lifecycle state machine with deferred lease retirement |

> **Note on `DefaultObjectPool` cold creation:** Even with `MaximumRetained = 0`, `Microsoft.Extensions.ObjectPool.DefaultObjectPool<T>` still retains a single `_fastItem` slot, so `MicrosoftExtensions_ColdCreate_AndDiscard` reuses that slot (`0 B` allocated). `Direct_NewPooledBuffer` (`312 B` allocated) serves as the true unpooled allocation baseline in `DynamicFactoryCreationBenchmarks`.

---

## 2. Configuration & Execution Commands

Two BenchmarkDotNet configurations are defined in [BenchmarkConfigs.cs](Esox.SharpAndRusty.ObjectPool.Benchmarks/BenchmarkConfigs.cs):

| Mode | CLI Flag | Job | `PoolSize` Matrix | `Concurrency` Matrix |
|---|---|---|---|---|
| **Smoke** | `--smoke` | `Job.ShortRun` (`LaunchCount=1`, `WarmupCount=2`, `IterationCount=3`) | `16, 256` | `1, 8` |
| **Comprehensive** (default) | `--comprehensive` (or omit flag) | `Job.Default` | `1, 16, 64, 256, 4096` | `1, 4, 8, 16, 32, 64` |

Both configurations enable:
- `MemoryDiagnoser` (`Gen0`, `Gen1`, `Gen2`, `Allocated`, `Alloc Ratio`)
- `ThreadingDiagnoser` (`Completed Work Items`, `Lock Contentions`)
- Statistical columns: `Mean`, `Error`, `StdDev`, `Median`, `P90`, `P95`, `Op/s` (throughput)
- Exporters: GitHub Markdown (`*-report-github.md`) and CSV (`*-report.csv`) under `BenchmarkDotNet.Artifacts/results/`

### Running Benchmarks

```powershell
# Build in Release mode first
dotnet build Esox.SharpAndRusty.ObjectPool.Benchmarks/Esox.SharpAndRusty.ObjectPool.Benchmarks.csproj -c Release

# Run the fast smoke suite across all 7 benchmark classes
dotnet run --project Esox.SharpAndRusty.ObjectPool.Benchmarks/Esox.SharpAndRusty.ObjectPool.Benchmarks.csproj -c Release --no-build -- --smoke --filter "*"

# Run the full comprehensive suite (all pool sizes 1..4096 and concurrency levels 1..64)
dotnet run --project Esox.SharpAndRusty.ObjectPool.Benchmarks/Esox.SharpAndRusty.ObjectPool.Benchmarks.csproj -c Release --no-build -- --comprehensive --filter "*"

# Run a single benchmark class in comprehensive mode
dotnet run --project Esox.SharpAndRusty.ObjectPool.Benchmarks/Esox.SharpAndRusty.ObjectPool.Benchmarks.csproj -c Release --no-build -- --comprehensive --filter "*FixedAndDynamicPoolBenchmarks*"
```

---

## 3. Measured Environment

All results in Section 4 were measured in `Release` mode (no debugger attached) using the **Smoke** configuration (`--smoke`):

```text
BenchmarkDotNet v0.15.8, Windows 11 (10.0.26300.10251)
Intel Core Ultra 7 255H 2.00GHz, 1 CPU, 16 logical and 16 physical cores
.NET SDK 11.0.101
  [Host] : .NET 10.0.16 (10.0.16, 10.0.1626.57010), X64 RyuJIT x86-64-v3
  Smoke  : .NET 10.0.16 (10.0.16, 10.0.1626.57010), X64 RyuJIT x86-64-v3
GC=Concurrent Workstation
Job=Smoke  EnvironmentVariables=ESOX_BENCH_MODE=smoke  IterationCount=3  LaunchCount=1  WarmupCount=2
```

### Execution Coverage Status

- **Executed (42 benchmarks across all 7 classes):** Full `--smoke` suite (`PoolSize` = `16, 256`; `Concurrency` = `1, 8`; all non-parameterized suites).
- **Unexecuted (reserved for `--comprehensive`):** Full precision `Job.Default` runs and extended parameter points `PoolSize = 1, 64, 4096` and `Concurrency = 4, 16, 32, 64`. Run the `--comprehensive` command above to collect the full matrix.

---

## 4. Measured Results (Smoke Configuration)

### 4.1 Fixed-Size and Dynamic Pool Acquisition & Return (`FixedAndDynamicPoolBenchmarks`)

| Method | PoolSize | Mean | Error | StdDev | Median | P90 | P95 | Op/s | Ratio | Completed Work Items | Lock Contentions | Gen0 | Allocated |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `MicrosoftExtensions_DefaultObjectPool` | 16 | 12.05 ns | 28.555 ns | 1.565 ns | 11.88 ns | 13.33 ns | 13.51 ns | 82,995,938.2 | 1.01 | - | - | - | 0 B |
| `Esox_FixedObjectPool_Sync` | 16 | 512.16 ns | 28.346 ns | 1.554 ns | 512.71 ns | 513.24 ns | 513.30 ns | 1,952,501.8 | 42.98 | - | - | 0.0172 | 224 B |
| `Esox_DynamicObjectPool_Sync` | 16 | 503.61 ns | 48.372 ns | 2.651 ns | 502.15 ns | 505.77 ns | 506.22 ns | 1,985,666.6 | 42.27 | - | - | 0.0172 | 224 B |
| `MicrosoftExtensions_DefaultObjectPool` | 256 | 12.17 ns | 7.329 ns | 0.402 ns | 12.15 ns | 12.50 ns | 12.54 ns | 82,139,087.7 | 1.00 | - | - | - | 0 B |
| `Esox_FixedObjectPool_Sync` | 256 | 943.61 ns | 51.204 ns | 2.807 ns | 942.21 ns | 945.91 ns | 946.38 ns | 1,059,760.7 | 77.56 | - | - | 0.0172 | 224 B |
| `Esox_DynamicObjectPool_Sync` | 256 | 971.26 ns | 153.148 ns | 8.395 ns | 967.56 ns | 978.20 ns | 979.53 ns | 1,029,595.3 | 79.84 | - | - | 0.0172 | 224 B |

### 4.2 Concurrent Contention (`ConcurrentPoolBenchmarks`, `OperationsPerInvoke = 256`)

| Method | Concurrency | Mean | Error | StdDev | Median | P90 | P95 | Op/s | Ratio | Completed Work Items | Lock Contentions | Gen0 | Allocated |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `MicrosoftExtensions_DefaultObjectPool_Concurrent` | 1 | 12.73 ns | 11.43 ns | 0.627 ns | 12.47 ns | 13.25 ns | 13.34 ns | 78,574,855.2 | 1.00 | - | - | 0.0000 | 0 B |
| `Esox_FixedObjectPool_Concurrent` | 1 | 504.67 ns | 110.76 ns | 6.071 ns | 501.72 ns | 509.67 ns | 510.66 ns | 1,981,492.7 | 39.72 | - | - | 0.0172 | 224 B |
| `Esox_DynamicObjectPool_Concurrent` | 1 | 576.05 ns | 38.43 ns | 2.106 ns | 575.35 ns | 577.80 ns | 578.11 ns | 1,735,958.7 | 45.33 | - | - | 0.0172 | 224 B |
| `Esox_QueryableObjectPool_Concurrent` | 1 | 495.78 ns | 57.97 ns | 3.178 ns | 494.56 ns | 498.42 ns | 498.90 ns | 2,017,025.4 | 39.02 | - | - | 0.0172 | 224 B |
| `MicrosoftExtensions_DefaultObjectPool_Concurrent` | 8 | 1,237.54 ns | 70.11 ns | 3.843 ns | 1,238.87 ns | 1,240.21 ns | 1,240.38 ns | 808,051.6 | 1.00 | - | 0.0298 | - | 0 B |
| `Esox_FixedObjectPool_Concurrent` | 8 | 8,830.02 ns | 5,984.31 ns | 328.020 ns | 8,752.23 ns | 9,102.40 ns | 9,146.17 ns | 113,250.0 | 7.14 | - | 0.3689 | 0.1373 | 1,792 B |
| `Esox_DynamicObjectPool_Concurrent` | 8 | 7,726.85 ns | 3,268.41 ns | 179.153 ns | 7,656.31 ns | 7,875.69 ns | 7,903.12 ns | 129,418.8 | 6.24 | - | 0.0974 | 0.1373 | 1,792 B |
| `Esox_QueryableObjectPool_Concurrent` | 8 | 7,801.67 ns | 5,164.01 ns | 283.057 ns | 7,799.38 ns | 8,028.56 ns | 8,057.21 ns | 128,177.7 | 6.30 | - | 0.1056 | 0.1373 | 1,792 B |

*(Note: At `Concurrency = 8`, each timed invoke executes `8 * 256 = 2,048` pool acquire+return pairs; `OperationsPerInvoke = 256` normalizes per worker-iteration, so `1,792 B = 8 * 224 B`.)*

### 4.3 Dynamic Factory Creation (`DynamicFactoryCreationBenchmarks`)

| Method | Mean | Error | StdDev | Median | P90 | P95 | Op/s | Ratio | Gen0 | Allocated | Alloc Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Direct_NewPooledBuffer` | 10.39 ns | 6.780 ns | 0.372 ns | 10.39 ns | 10.69 ns | 10.73 ns | 96,225,330.8 | 1.00 | 0.0249 | 312 B | 1.00 |
| `MicrosoftExtensions_ColdCreate_AndDiscard` | 12.86 ns | 17.644 ns | 0.967 ns | 13.08 ns | 13.57 ns | 13.63 ns | 77,782,482.1 | 1.24 | - | 0 B | 0.00 |
| `Esox_DynamicObjectPool_ColdCreate_AndRetire` | 596.30 ns | 251.302 ns | 13.775 ns | 598.16 ns | 606.87 ns | 607.96 ns | 1,677,010.2 | 57.43 | 0.0620 | 784 B | 2.51 |

### 4.4 Queryable Predicate Retrieval (`QueryablePredicateBenchmarks`)

| Method | PoolSize | Mean | Error | StdDev | Median | P90 | P95 | Op/s | Ratio | Gen0 | Gen1 | Allocated | Alloc Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Queryable_NoPredicate_LifoPop` | 16 | 564.8 ns | 429.8 ns | 23.56 ns | 566.8 ns | 583.2 ns | 585.3 ns | 1,770,463.8 | 1.00 | 0.0172 | - | 224 B | 1.00 |
| `Queryable_Predicate_MatchTop` | 16 | 628.1 ns | 1,391.5 ns | 76.27 ns | 590.7 ns | 690.8 ns | 703.3 ns | 1,592,199.7 | 1.11 | 0.0267 | - | 336 B | 1.50 |
| `Queryable_Predicate_MatchMiddle` | 16 | 845.8 ns | 1,395.9 ns | 76.51 ns | 828.6 ns | 909.3 ns | 919.4 ns | 1,182,296.3 | 1.50 | 0.0725 | - | 912 B | 4.07 |
| `Queryable_Predicate_MatchBottom` | 16 | 1,083.6 ns | 1,207.8 ns | 66.20 ns | 1,062.3 ns | 1,138.8 ns | 1,148.3 ns | 922,814.0 | 1.92 | 0.1183 | - | 1,488 B | 6.64 |
| `Queryable_NoPredicate_LifoPop` | 256 | 1,062.2 ns | 500.8 ns | 27.45 ns | 1,054.7 ns | 1,085.0 ns | 1,088.8 ns | 941,436.0 | 1.00 | 0.0172 | - | 224 B | 1.00 |
| `Queryable_Predicate_MatchTop` | 256 | 1,080.9 ns | 387.1 ns | 21.22 ns | 1,082.1 ns | 1,097.6 ns | 1,099.6 ns | 925,137.4 | 1.02 | 0.0267 | - | 336 B | 1.50 |
| `Queryable_Predicate_MatchMiddle` | 256 | 4,995.7 ns | 1,675.4 ns | 91.83 ns | 5,021.7 ns | 5,061.7 ns | 5,066.7 ns | 200,173.5 | 4.71 | 0.7553 | - | 9,552 B | 42.64 |
| `Queryable_Predicate_MatchBottom` | 256 | 8,028.3 ns | 3,279.1 ns | 179.74 ns | 8,110.3 ns | 8,144.0 ns | 8,148.2 ns | 124,559.5 | 7.56 | 1.4954 | 0.0458 | 18,768 B | 83.79 |

### 4.5 Sync vs. Async Return & Genuine Async Contention (`AsyncAndReturnBenchmarks`)

| Method | Mean | Error | StdDev | Median | P90 | P95 | Op/s | Ratio | Completed Work Items | Lock Contentions | Gen0 | Allocated | Alloc Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Sync_GetAndReturn_Explicit` | 521.6 ns | 58.31 ns | 3.20 ns | 520.5 ns | 524.2 ns | 524.7 ns | 1,917,300.5 | 1.00 | - | - | 0.0172 | 224 B | 1.00 |
| `Sync_GetAndUsingDispose` | 538.8 ns | 81.81 ns | 4.48 ns | 537.6 ns | 542.5 ns | 543.1 ns | 1,856,089.0 | 1.03 | - | - | 0.0172 | 224 B | 1.00 |
| `Async_GetImmediate_AndReturnObjectAsync` | 553.5 ns | 154.24 ns | 8.45 ns | 556.1 ns | 559.5 ns | 559.9 ns | 1,806,778.7 | 1.06 | - | - | 0.0229 | 296 B | 1.32 |
| `Async_GetImmediate_AndAwaitUsing` | 567.7 ns | 98.47 ns | 5.40 ns | 569.8 ns | 571.3 ns | 571.5 ns | 1,761,537.0 | 1.09 | - | - | 0.0229 | 296 B | 1.32 |
| `Async_GetUnderGenuineContention_WaiterHandOff` | 2,375.5 ns | 216.31 ns | 11.86 ns | 2,375.8 ns | 2,384.9 ns | 2,386.0 ns | 420,964.0 | 4.55 | 1.0127 | 0.0001 | 0.1678 | 2,144 B | 9.57 |

### 4.6 Capacity Exhaustion & Failure Paths (`CapacityExhaustionBenchmarks`)

| Method | Mean | Error | StdDev | Median | P90 | P95 | Op/s | Ratio | Gen0 | Allocated | Alloc Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `FixedPool_Exhausted_GetObject` | 54.44 ns | 19.81 ns | 1.086 ns | 54.93 ns | 55.14 ns | 55.17 ns | 18,368,434.6 | 1.00 | 0.0166 | 208 B | 1.00 |
| `FixedPool_MaxActiveReached_GetObject` | 78.74 ns | 29.49 ns | 1.617 ns | 78.05 ns | 80.08 ns | 80.33 ns | 12,700,547.0 | 1.45 | 0.0267 | 336 B | 1.62 |
| `DynamicPool_MaxActiveReached_GetObject` | 85.40 ns | 71.81 ns | 3.936 ns | 84.93 ns | 88.62 ns | 89.09 ns | 11,709,880.1 | 1.57 | 0.0267 | 336 B | 1.62 |
| `DynamicPool_CircuitBreakerOpen_GetObjectAsync` | 1,751.12 ns | 317.04 ns | 17.378 ns | 1,742.94 ns | 1,765.45 ns | 1,768.26 ns | 571,063.8 | 32.17 | 0.0801 | 1,008 B | 4.85 |

### 4.7 Feature Overhead (`FeatureOverheadBenchmarks`, `PoolSize = 64`)

| Method | Mean | Error | StdDev | Median | P90 | P95 | Op/s | Ratio | Gen0 | Allocated | Alloc Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `DynamicPool_NoFeatures` | 549.4 ns | 113.94 ns | 6.25 ns | 546.0 ns | 554.5 ns | 555.6 ns | 1,820,111.7 | 1.00 | 0.0172 | 224 B | 1.00 |
| `DynamicPool_SyncValidation` | 600.3 ns | 46.85 ns | 2.57 ns | 600.7 ns | 602.3 ns | 602.5 ns | 1,665,730.3 | 1.09 | 0.0191 | 248 B | 1.11 |
| `DynamicPool_AsyncValidation_AwaitUsing` | 630.0 ns | 226.18 ns | 12.40 ns | 634.2 ns | 638.7 ns | 639.3 ns | 1,587,217.8 | 1.15 | 0.0191 | 248 B | 1.11 |
| `DynamicPool_SyncLifecycleHooks` | 767.2 ns | 862.71 ns | 47.29 ns | 773.8 ns | 803.5 ns | 807.2 ns | 1,303,405.9 | 1.40 | 0.0362 | 464 B | 2.07 |
| `DynamicPool_AsyncLifecycleHooks_AwaitUsing` | 749.8 ns | 472.82 ns | 25.92 ns | 734.9 ns | 770.8 ns | 775.3 ns | 1,333,643.3 | 1.36 | 0.0343 | 440 B | 1.96 |
| `DynamicPool_EvictionEnabled_Healthy` | 719.7 ns | 242.36 ns | 13.28 ns | 719.8 ns | 730.3 ns | 731.6 ns | 1,389,450.3 | 1.31 | 0.0172 | 224 B | 1.00 |
| `DynamicPool_ExpiredResourceRetirement` | 781.6 ns | 417.93 ns | 22.91 ns | 778.8 ns | 800.4 ns | 803.1 ns | 1,279,398.4 | 1.42 | 0.0610 | 776 B | 3.46 |
| `DynamicPool_TelemetryAndStatistics` | 2,720.8 ns | 2,459.22 ns | 134.80 ns | 2,645.2 ns | 2,830.2 ns | 2,853.3 ns | 367,543.2 | 4.95 | 0.1602 | 2,032 B | 9.07 |

---

## 5. Post-Optimization Results & Before/After Comparison

After profiling the initial smoke run, five targeted bookkeeping and hot-path optimizations were implemented (preserving all ownership, shutdown, and API guarantees without unsafe code or wrapper reuse):

1. **O(1) atomic counters (`_committedActiveLeaseCount`, `_publishedAvailableCount`):** Eliminated O(N) `ConcurrentStack<T>.Count` traversals and all-bucket-lock `ConcurrentDictionary.Count` calls on every acquire, return, and metrics poll.
2. **Consolidated reference ownership & lease state machine (`_ownedReferences`):** Replaced `_activeLeases` (`ConcurrentDictionary<long, T>`) and hot-path `ActiveObjects` mutations with atomic `TryUpdate` state transitions (`0 = Available`, `1 = Active`, `2 = InFlight`) in `_ownedReferences` (and eliminated O(N) `_activeLeases.Values.Contains` snapshots for value types).
3. **Zero-allocation `ArrayPool<T>.Shared` scan buffer in `QueryableObjectPool<T>`:** Replaced `new ConcurrentStack<T>()` + `[.. tempStack]` in `AcquireMatchingInternal`.
4. **Non-throwing circuit breaker path & cached static `Error` instances:** Added `CircuitBreaker.TryExecuteInternal` (avoiding `CircuitBreakerOpenException` throw/catch on open circuits) and cached static `PoolErrorExtensions.*Error` instances + `MaxActiveReachedError`.
5. **Two-phase single-pass O(N) background eviction & guarded `Logger.IsEnabled(LogLevel.Debug)`:** Replaced O(K * N) per-object stack re-scans in `PerformEvictionCheck` with a non-blocking candidate pass followed by a single O(N) `ArrayPool<T>.Shared` claim pass.

### Before vs. After Summary (Same Machine, Release `--smoke`, `.NET 10.0.16`)

| Benchmark | Before Mean | After Mean | Speedup | Before Op/s | After Op/s | Before Alloc | After Alloc | Notes |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `Esox_FixedObjectPool_Sync` (`PoolSize=16`) | 512.16 ns | **175.69 ns** | **2.91x** | 1.95M | **5.69M** | 224 B | **136 B** | -39% allocs |
| `Esox_FixedObjectPool_Sync` (`PoolSize=256`) | 943.61 ns | **175.06 ns** | **5.39x** | 1.06M | **5.71M** | 224 B | **136 B** | Now O(1) flat across pool sizes |
| `Esox_DynamicObjectPool_Sync` (`PoolSize=256`) | 971.26 ns | **177.95 ns** | **5.46x** | 1.03M | **5.62M** | 224 B | **136 B** | Now O(1) flat across pool sizes |
| `Esox_FixedObjectPool_Concurrent` (`Concurrency=8`) | 8,830.02 ns | **5,131.34 ns** | **1.72x** | 113.3K | **194.9K** | 1,792 B | **1,088 B** | Lock contentions: **0.3689 → 0.0265** (-93%) |
| `Esox_DynamicObjectPool_ColdCreate_AndRetire` | 596.30 ns | **202.07 ns** | **2.95x** | 1.68M | **4.95M** | 784 B | **512 B** | -35% allocs |
| `Queryable_NoPredicate_LifoPop` (`PoolSize=256`) | 1,062.2 ns | **176.7 ns** | **6.01x** | 941K | **5.66M** | 224 B | **136 B** | -39% allocs |
| `Queryable_Predicate_MatchMiddle` (`PoolSize=256`) | 4,995.7 ns | **2,675.0 ns** | **1.87x** | 200K | **374K** | 9,552 B | **4,288 B** | -55% allocs |
| `Queryable_Predicate_MatchBottom` (`PoolSize=256`) | 8,028.3 ns | **5,440.6 ns** | **1.48x** | 125K | **184K** | 18,768 B | **8,384 B** | -55% allocs; Gen1 **0.0458 → 0.0076** |
| `Async_GetImmediate_AndAwaitUsing` | 567.7 ns | **211.1 ns** | **2.69x** | 1.76M | **4.74M** | 296 B | **208 B** | -30% allocs |
| `Async_GetUnderGenuineContention_WaiterHandOff` | 2,375.5 ns | **1,987.3 ns** | **1.20x** | 421K | **503K** | 2,144 B | **1,231 B** | -43% allocs |
| `FixedPool_Exhausted_GetObject` | 54.44 ns | **23.18 ns** | **2.35x** | 18.4M | **43.1M** | 208 B | **24 B** | -88% allocs |
| `FixedPool_MaxActiveReached_GetObject` | 78.74 ns | **17.21 ns** | **4.58x** | 12.7M | **58.1M** | 336 B | **24 B** | -93% allocs |
| `DynamicPool_CircuitBreakerOpen_GetObjectAsync` | 1,751.12 ns | **98.57 ns** | **17.77x** | 571K | **10.1M** | 1,008 B | **168 B** | -83% allocs |
| `DynamicPool_TelemetryAndStatistics` | 2,720.8 ns | **601.6 ns** | **4.52x** | 368K | **1.66M** | 2,032 B | **1,944 B** | O(1) gauge reads |

---

## 6. Resource Tracking & Bookkeeping Invariants

The remaining bookkeeping structures in `ObjectPool<T>` and derived pools maintain five explicitly separated states:

| State | Tracking Mechanism | Invariants |
|---|---|---|
| **Reserved active capacity** | `int _activeCount` (`TryReserveActiveSlot` / `ReleaseActiveSlot`) | Atomic CAS enforces `0 <= _activeCount <= MaxActiveObjects`. Always rolled back in `finally` if acquisition does not commit a lease. Never reported as `Statistics.CurrentActiveObjects`. |
| **Committed active leases** | `int _committedActiveLeaseCount` (`ActiveLeaseCount`) + `PoolModel<T>` (`_leaseId`, `_returnGuard`) | Incremented only when `TryRegisterActiveLease` succeeds; decremented only when `TryRemoveActiveLease` succeeds after `PoolModel<T>.TryClaimForReturn` wins its atomic CAS (`_returnGuard: 0 → 1`). Always `0 <= _committedActiveLeaseCount <= _activeCount`. |
| **Reserved available capacity** | `int _availableCount` (`TryReserveAvailableSlot` / `ReleaseAvailableSlot`) | Atomic CAS enforces `0 <= _availableCount <= MaxPoolSize`. Decremented upon popping from `AvailableObjects` (acquisition, eviction, or shutdown drain). |
| **Published available resources** | `ConcurrentStack<T> AvailableObjects` + `int _publishedAvailableCount` (`AvailableObjectCount`) | Incremented only via `PushAvailable` / `PushAvailableRange` and decremented only via `TryPopAvailable`. Provides O(1) availability reads without traversing `ConcurrentStack<T>`. |
| **Reference ownership & in-flight states** | `ConcurrentDictionary<T, byte>? _ownedReferences` (`ReferenceEqualityComparer<T>`, `null` for value types) | Every pool-owned reference instance occupies exactly one state: `0` (`Available` in `AvailableObjects`), `1` (`Active` in one `PoolModel<T>`), or `2` (`InFlight`: factory init, warm-up, validation, return, or retirement). Entries are removed (`TryRemove`) only in `ReleaseReferenceOwnership` upon retirement, preventing memory leaks and ensuring duplicate references are rejected in all states. |

### Remaining Bottlenecks & Conscious Trade-offs

- **Remaining `128 B/op` on sync acquire/return (after removing `~PoolModel()`):** Removing the `PoolModel<T>` finalizer and consolidating its 3 guard fields into a single `int _state` bitmask cut sync acquire/return by ~20–25% (`167.6 ns / 136 B` → `128.8 ns / 128 B`, `7.76M ops/s`) and `await using` by ~21.5% (`211.1 ns / 208 B` → `165.7 ns / 200 B`, `6.04M ops/s`). The remaining `128 B/op` consists of `new PoolModel<T>` (40 B) and `ConcurrentStack<T>.Push()` node allocation; keeping `PoolModel<T>` as a reference type without wrapper reuse preserves public API compatibility and ownership safety.
- **Remaining `ActiveObjects` field:** `protected ConcurrentDictionary<T, byte> ActiveObjects` is retained on `ObjectPool<T>` for binary/source compatibility with any external subclasses, but is no longer mutated on the hot path.
- **`QueryableObjectPool<T>` predicate scans:** `ArrayPool<T>.Shared` eliminated temporary stack/array allocations (`-55%` bytes), leaving only `ConcurrentStack<T>.PushRange` node allocations (`O(K)`). Switching to an array-backed storage strategy would eliminate those remaining allocations at the cost of higher synchronization complexity.

---

## 7. Known Limitations

- The results in Section 4 are from the **Smoke** configuration (`IterationCount = 3`, `WarmupCount = 2`, `LaunchCount = 1`). Because `N = 3`, BenchmarkDotNet's 99.9% confidence-interval `Error` margins are wide; use `--comprehensive` (`Job.Default`) before making final micro-optimization sign-offs.
- `PoolSize = 1, 64, 4096` and `Concurrency = 4, 16, 32, 64` are implemented in the benchmark suite but were not executed in the smoke run.
- `ConcurrentPoolBenchmarks` ran on a single 16-core Windows 11 workstation (Concurrent Workstation GC). Server GC (`<ServerGarbageCollection>true</ServerGarbageCollection>`) and Linux/ARM64 environments will exhibit different contention and allocation scaling characteristics.
