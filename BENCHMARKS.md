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
| Exclusive lease ownership / double-return guard | No (caller can return twice or use after return) | Yes (`PoolModel<T>` unique lease ID + atomic return guard + finalizer safety net) |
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

## 5. Interpretation & Bottleneck Analysis

Based on the measured data above, the most significant performance bottlenecks — ranked by impact — are:

### 1. O(N) `ConcurrentStack<T>.Count` on Every Acquire and Return (Critical)

- **Evidence:** `Esox_FixedObjectPool_Sync` nearly doubles from **512.16 ns** at `PoolSize = 16` to **943.61 ns** at `PoolSize = 256` (+431 ns, +84%) with identical `224 B` allocation, while `MicrosoftExtensions_DefaultObjectPool` remains constant (**12.05 ns** vs **12.17 ns**). `Queryable_NoPredicate_LifoPop` shows the exact same jump (**564.8 ns** -> **1,062.2 ns**).
- **Root cause:** `ConcurrentStack<T>.Count` performs an O(N) traversal of its internal linked list. `ObjectPool<T>` and `DynamicObjectPool<T>` call `AvailableObjects.Count` on every `GetObject()` and `ReturnObject()` to update `statistics.CurrentAvailableObjects` and pass arguments to `Logger?.LogDebug(...)`, even though the pool already maintains an O(1) atomic `_availableCount` field. At `PoolSize = 4096`, this will scale into tens of microseconds per operation.
- **Recommendation:** Replace `AvailableObjects.Count` on all hot paths with `Volatile.Read(ref _availableCount)` (O(1)), and guard `Logger?.LogDebug(...)` calls with `Logger?.IsEnabled(LogLevel.Debug)` or `[LoggerMessage]` source generators.

### 2. Steady-State Per-Operation Allocation (`224 B/op`) & Finalizer Registration (High)

- **Evidence:** Every Esox acquire+return allocates **224 B** (vs **0 B** for `Microsoft.Extensions.ObjectPool`), causing `0.0172` Gen0 collections per 1,000 ops. Under 8-thread contention, `Esox_FixedObjectPool_Concurrent` exhibits **0.3689 lock contentions/op** (vs **0.0298** for `Microsoft.Extensions.ObjectPool`).
- **Root cause:**
  1. `new PoolModel<T>(...)` allocates a class with a finalizer (`~PoolModel()`), which registers every single lease on the GC finalization queue on acquire and calls `GC.SuppressFinalize(this)` on return.
  2. Each acquire+return performs 4 `ConcurrentDictionary` mutations across two separate dictionaries (`_activeLeases` and `ActiveObjects`), allocating dictionary nodes and taking bucket locks under contention.
  3. `ConcurrentStack<T>.Push()` allocates a stack node on every return.
- **Recommendation:**
  1. Consolidate `_activeLeases` and `ActiveObjects` (or use a fixed-capacity slot array indexed by lease slot ID for pools with bounded `MaxActiveObjects`) to eliminate `ConcurrentDictionary` bucket locking and node allocations on the hot path.
  2. Make finalizer-based abandoned-lease tracking opt-in (or separate from the hot-path lease wrapper) so normal `using` / `await using` leases avoid finalizer queue overhead.
  3. Consider an array-backed lock-free ring/slot structure (similar to `DefaultObjectPool<T>`'s `_fastItem` + `T?[]`) for `AvailableObjects`.

### 3. `QueryableObjectPool<T>` Predicate Scan Allocates O(K) Memory (High for Large Pools)

- **Evidence:** At `PoolSize = 256`, `Queryable_Predicate_MatchMiddle` takes **4,995.7 ns / 9,552 B** and `Queryable_Predicate_MatchBottom` takes **8,028.3 ns / 18,768 B** (triggering Gen1 GCs), compared to **1,062.2 ns / 224 B** for LIFO pop.
- **Root cause:** `AcquireMatchingInternal` allocates a `new List<T>()` and pops/re-pushes every non-matching element onto `ConcurrentStack<T>`, allocating a stack node per re-pushed element plus list resizing.
- **Recommendation:** Rent the temporary buffer from `ArrayPool<T>.Shared` (instead of `new List<T>()`) and consider an array-backed or segmented storage strategy for `QueryableObjectPool<T>` so predicate scans inspect slots in place without popping and re-allocating stack nodes.

### 4. Circuit Breaker Open Fast-Fail Throws Internally (Medium-High)

- **Evidence:** `DynamicPool_CircuitBreakerOpen_GetObjectAsync` takes **1,751.12 ns / 1,008 B**, which is **20.5x slower** than `DynamicPool_MaxActiveReached_GetObject` (**85.40 ns / 336 B**).
- **Root cause:** `DynamicObjectPool.GetObject()` delegates to `_circuitBreaker.Execute(...)`, which throws `CircuitBreakerOpenException` only for `GetObject()` to immediately catch it and convert it into `PoolErrorKind.CircuitBreakerOpen`.
- **Recommendation:** Add a non-throwing `TryExecute` / `Result`-returning method on `CircuitBreaker` so open-circuit rejections bypass exception throwing/stack-trace capture entirely.

### 5. Async Overhead, `await using`, and Failure-Path Allocations (Low-Medium)

- **Positive finding:** `Async_GetImmediate_AndAwaitUsing` (**567.7 ns / 296 B**) adds only **+28.9 ns / +72 B** over `Sync_GetAndUsingDispose` (**538.8 ns / 224 B**) and is virtually identical to explicit `ReturnObjectAsync` (**553.5 ns / 296 B**), confirming that `PoolModel<T>.DisposeAsync()`'s synchronous fast path avoids extra state-machine allocations.
- **Waiter contention (`Async_GetUnderGenuineContention_WaiterHandOff`):** **2,375.5 ns / 2,144 B** with `1.01` ThreadPool work items and `0.0001` lock contentions per handoff — `CancellationTokenSource.CreateLinkedTokenSource` and `TaskCompletionSource` allocation dominate the contended path. Pooling or avoiding linked `CancellationTokenSource` when `cancellationToken == default` would significantly cut contended async allocations.
- **Error path allocations:** `FixedPool_Exhausted_GetObject` (**54.44 ns / 208 B**) and `FixedPool_MaxActiveReached_GetObject` (**78.74 ns / 336 B**) allocate a new `Error` + metadata dictionary + formatted string on every failure. Pre-allocating static `Error` instances for common exhaustion errors would eliminate failure-path allocations.
- **Lifecycle hooks & telemetry:** `DynamicPool_SyncLifecycleHooks` adds **+218 ns / +240 B** per op due to hook-wrapper and `Stopwatch` overhead; `DynamicPool_TelemetryAndStatistics` (**2,720.8 ns / 2,032 B**) reflects per-op `ObjectPoolMeter` tag array allocations plus synchronous `MeterListener.RecordObservableInstruments()` polling (in production, observable gauges should only be scraped periodically by an OpenTelemetry exporter, not per operation).

---

## 6. Known Limitations

- The results in Section 4 are from the **Smoke** configuration (`IterationCount = 3`, `WarmupCount = 2`, `LaunchCount = 1`). Because `N = 3`, BenchmarkDotNet's 99.9% confidence-interval `Error` margins are wide; use `--comprehensive` (`Job.Default`) before making final micro-optimization sign-offs.
- `PoolSize = 1, 64, 4096` and `Concurrency = 4, 16, 32, 64` are implemented in the benchmark suite but were not executed in the smoke run.
- `ConcurrentPoolBenchmarks` ran on a single 16-core Windows 11 workstation (Concurrent Workstation GC). Server GC (`<ServerGarbageCollection>true</ServerGarbageCollection>`) and Linux/ARM64 environments will exhibit different contention and allocation scaling characteristics.
