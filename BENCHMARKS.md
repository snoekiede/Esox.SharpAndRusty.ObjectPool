# Esox.SharpAndRusty.ObjectPool Benchmarks (v2.0 Baseline)

This document establishes the **version 2.0 comprehensive performance baseline** for [Esox.SharpAndRusty.ObjectPool.Benchmarks](Esox.SharpAndRusty.ObjectPool.Benchmarks/) using BenchmarkDotNet `0.15.8`, alongside methodology, semantic comparisons against `Microsoft.Extensions.ObjectPool`, historical optimization comparisons, workload guidance, and future optimization recommendations.

---

## 1. Methodology & Comparability

### Design Principles

- **Release builds without an attached debugger:** All measurements are collected in `Release` configuration (`Optimize=true`) via isolated BenchmarkDotNet child processes.
- **No artificial speedup from failed acquisitions:** Every success-path benchmark (`FixedAndDynamicPoolBenchmarks`, `ConcurrentPoolBenchmarks`, `DynamicFactoryCreationBenchmarks`, `QueryablePredicateBenchmarks`, `AsyncAndReturnBenchmarks`, `FeatureOverheadBenchmarks`) throws on any unexpected acquisition failure and verifies `TotalObjectsRetrieved == TotalObjectsReturned` and `CurrentActiveObjects == 0` in `[GlobalCleanup]`.
- **Exhaustion and failure paths isolated:** Intentional failure scenarios (`Exhausted`, `CapacityReached`, `CircuitBreakerOpen`) are measured exclusively in `CapacityExhaustionBenchmarks`, asserting the exact expected `PoolErrorKind`.
- **Minimal harness noise:**
  - Pools are pre-warmed in `[GlobalSetup]` with `ILogger == null`.
  - `ConcurrentPoolBenchmarks` uses `ConcurrentWorkerHarness` (pre-spawned dedicated `Thread` workers synchronized via `Barrier`) rather than `Parallel.For`, avoiding ThreadPool scheduling overhead inside the timed section.
  - `QueryablePredicateBenchmarks` rotates the target `Id` across LIFO returns so `MatchMiddle` and `MatchBottom` scan `PoolSize / 2` and `PoolSize` elements on every invocation.
  - `AsyncAndReturnBenchmarks.Async_GetUnderGenuineContention_WaiterHandOff` holds the sole resource on a size-1 pool so `GetObjectAsync` genuinely suspends on `AsyncWaiterQueue` before release — zero polling or `Task.Delay`.

### Throughput Interpretation: Per-Operation vs. Concurrent Batch

- In all **single-threaded** benchmarks (`FixedAndDynamicPoolBenchmarks`, `DynamicFactoryCreationBenchmarks`, `QueryablePredicateBenchmarks`, `AsyncAndReturnBenchmarks`, `CapacityExhaustionBenchmarks`, `FeatureOverheadBenchmarks`), `Op/s` is **individual operations per second** and `Mean` is **latency per single operation**.
- In **`ConcurrentPoolBenchmarks`**, `OperationsPerInvoke = 256` normalizes each invocation to **one synchronized batch of `Concurrency` acquire+return pairs** (1 pair per worker thread). Therefore:
  - **Aggregate pool throughput (pairs/sec)** = `Op/s × Concurrency`
  - **Amortized per-pair latency** = `Mean / Concurrency`
  - **Allocated bytes per pair** = `Allocated / Concurrency` (`128 B/pair` across all concurrency levels)

### Semantic Differences vs. `Microsoft.Extensions.ObjectPool`

| Capability | `Microsoft.Extensions.ObjectPool` | `Esox.SharpAndRusty.ObjectPool` (v2.0) |
|---|---|---|
| Exclusive lease ownership / double-return guard | No (caller can double-return or use after return) | Yes (`PoolModel<T>` unique lease ID + atomic single-return state; no finalizer) |
| Atomic `MaxActiveObjects` enforcement | No (creates unbounded instances under load) | Yes (lock-free `Interlocked.CompareExchange` reservation) |
| Reference-identity duplicate protection | No | Yes (`_ownedReferences` with `ReferenceEqualityComparer<T>`) |
| Result-based error handling (`ExtendedResult<T, Error>`) | No (returns instance or throws) | Yes (typed `PoolErrorKind`) |
| Async waiting (`GetObjectAsync`) & `IAsyncDisposable` leases | No | Yes (`AsyncWaiterQueue` + `PoolModel<T>.DisposeAsync()`) |
| Predicate-based retrieval (`QueryableObjectPool<T>`) | No | Yes |
| Validation, lifecycle hooks, eviction, circuit breaker, telemetry | Limited (`IPooledObjectPolicy.Return`) | Full built-in support |
| Thread-safe graceful shutdown (`Dispose` / `DisposeAsync`) | Basic (no deferred retirement for active leases) | Explicit `Running → Disposing → Disposed` lifecycle with deferred lease retirement |

> **Note on `DefaultObjectPool` cold creation:** Even with `MaximumRetained = 0`, `Microsoft.Extensions.ObjectPool.DefaultObjectPool<T>` still retains a single `_fastItem` slot, so `MicrosoftExtensions_ColdCreate_AndDiscard` reuses that slot (`0 B` allocated). `Direct_NewPooledBuffer` (`12.21 ns / 312 B`) serves as the true unpooled allocation baseline.

---

## 2. Configuration & Execution Commands

Defined in [BenchmarkConfigs.cs](Esox.SharpAndRusty.ObjectPool.Benchmarks/BenchmarkConfigs.cs):

| Mode | CLI Flag | Job | `PoolSize` Matrix | `Concurrency` Matrix |
|---|---|---|---|---|
| **Comprehensive** (default) | `--comprehensive` | `Job.Default` (adaptive precision, ≥15 target iterations, 99.9% CI) | `1, 16, 64, 256, 4096` | `1, 4, 8, 16, 32, 64` |
| **Smoke** | `--smoke` | `Job.ShortRun` (`LaunchCount=1`, `WarmupCount=2`, `IterationCount=3`) | `16, 256` | `1, 8` |

Both configurations enable `MemoryDiagnoser`, `ThreadingDiagnoser` (`Completed Work Items`, `Lock Contentions`), `Median`, `P90`, `P95`, `OperationsPerSecond`, and GitHub Markdown + CSV exporters.

```powershell
# Build in Release mode
dotnet build Esox.SharpAndRusty.ObjectPool.Benchmarks/Esox.SharpAndRusty.ObjectPool.Benchmarks.csproj -c Release

# Run the full comprehensive suite (79 benchmarks)
dotnet run --project Esox.SharpAndRusty.ObjectPool.Benchmarks/Esox.SharpAndRusty.ObjectPool.Benchmarks.csproj -c Release --no-build -- --comprehensive --filter "*"

# Run the fast smoke suite (42 benchmarks)
dotnet run --project Esox.SharpAndRusty.ObjectPool.Benchmarks/Esox.SharpAndRusty.ObjectPool.Benchmarks.csproj -c Release --no-build -- --smoke --filter "*"
```

---

## 3. Measured Environment (v2.0 Comprehensive Baseline)

All **79 of 79** comprehensive benchmarks across all 7 classes completed in `Release` mode with no debugger attached:

```text
BenchmarkDotNet v0.15.8, Windows 11 (10.0.26300.10251)
Intel Core Ultra 7 255H 2.00GHz, 1 CPU, 16 logical and 16 physical cores
.NET SDK 11.0.101
  [Host]        : .NET 10.0.16 (10.0.16, 10.0.1626.57010), X64 RyuJIT x86-64-v3
  Comprehensive : .NET 10.0.16 (10.0.16, 10.0.1626.57010), X64 RyuJIT x86-64-v3
GC=Concurrent Workstation
Job=Comprehensive  EnvironmentVariables=ESOX_BENCH_MODE=comprehensive
```

---

## 4. Comprehensive v2.0 Benchmark Results (All 79 Benchmarks)

*(In all tables below, `Error` is half of the 99.9% confidence interval.)*

### 4.1 Fixed-Size and Dynamic Pool Acquisition & Return (`FixedAndDynamicPoolBenchmarks`)

| Method | PoolSize | Mean | Error (99.9% CI) | StdDev | Median | P90 | P95 | Op/s | Ratio | Gen0 | Allocated |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `MicrosoftExtensions_DefaultObjectPool` | 1 | 15.47 ns | 0.722 ns | 2.095 ns | 15.82 ns | 17.67 ns | 18.55 ns | 64,659,881.2 | 1.02 | - | 0 B |
| `Esox_FixedObjectPool_Sync` | 1 | 140.09 ns | 3.418 ns | 9.697 ns | 138.64 ns | 154.77 ns | 159.38 ns | 7,138,383.2 | 9.24 | 0.0100 | 128 B |
| `Esox_DynamicObjectPool_Sync` | 1 | 146.43 ns | 4.169 ns | 12.228 ns | 143.57 ns | 162.83 ns | 167.35 ns | 6,829,019.7 | 9.66 | 0.0100 | 128 B |
| `MicrosoftExtensions_DefaultObjectPool` | 16 | 13.75 ns | 0.736 ns | 2.135 ns | 13.77 ns | 16.78 ns | 17.80 ns | 72,734,192.4 | 1.02 | - | 0 B |
| `Esox_FixedObjectPool_Sync` | 16 | 142.47 ns | 3.922 ns | 11.254 ns | 139.71 ns | 158.58 ns | 163.06 ns | 7,019,222.2 | 10.61 | 0.0100 | 128 B |
| `Esox_DynamicObjectPool_Sync` | 16 | 137.59 ns | 2.782 ns | 7.030 ns | 136.50 ns | 147.15 ns | 149.82 ns | 7,267,764.9 | 10.24 | 0.0100 | 128 B |
| `MicrosoftExtensions_DefaultObjectPool` | 64 | 13.23 ns | 0.419 ns | 1.181 ns | 13.15 ns | 14.68 ns | 15.19 ns | 75,600,344.2 | 1.01 | - | 0 B |
| `Esox_FixedObjectPool_Sync` | 64 | 126.60 ns | 2.343 ns | 3.207 ns | 125.76 ns | 132.31 ns | 132.54 ns | 7,899,165.6 | 9.65 | 0.0100 | 128 B |
| `Esox_DynamicObjectPool_Sync` | 64 | 126.84 ns | 1.729 ns | 1.617 ns | 126.90 ns | 128.83 ns | 129.13 ns | 7,883,716.8 | 9.67 | 0.0100 | 128 B |
| `MicrosoftExtensions_DefaultObjectPool` | 256 | 12.46 ns | 0.261 ns | 0.636 ns | 12.46 ns | 13.04 ns | 13.55 ns | 80,258,677.6 | 1.00 | - | 0 B |
| `Esox_FixedObjectPool_Sync` | 256 | 119.11 ns | 1.048 ns | 0.929 ns | 118.85 ns | 120.45 ns | 120.59 ns | 8,395,918.7 | 9.58 | 0.0100 | 128 B |
| `Esox_DynamicObjectPool_Sync` | 256 | 122.07 ns | 0.917 ns | 0.766 ns | 122.08 ns | 123.02 ns | 123.22 ns | 8,192,229.5 | 9.82 | 0.0100 | 128 B |
| `MicrosoftExtensions_DefaultObjectPool` | 4096 | 12.13 ns | 0.257 ns | 0.252 ns | 12.07 ns | 12.53 ns | 12.57 ns | 82,442,142.6 | 1.00 | - | 0 B |
| `Esox_FixedObjectPool_Sync` | 4096 | 119.06 ns | 1.259 ns | 1.177 ns | 118.56 ns | 120.74 ns | 121.00 ns | 8,399,206.2 | 9.82 | 0.0100 | 128 B |
| `Esox_DynamicObjectPool_Sync` | 4096 | 129.01 ns | 2.232 ns | 1.978 ns | 128.47 ns | 132.09 ns | 133.01 ns | 7,751,420.7 | 10.64 | 0.0100 | 128 B |

**Pool-size independence confirmed:** Across a **4,096×** increase in pool size (`1 → 4096`), `Esox_FixedObjectPool_Sync` stays O(1) flat at **119–142 ns** (**7.0–8.4M ops/s**, `128 B/op`), and `Esox_DynamicObjectPool_Sync` stays O(1) flat at **122–146 ns** (**6.8–8.2M ops/s**, `128 B/op`).

### 4.2 Concurrent Contention (`ConcurrentPoolBenchmarks`, `OperationsPerInvoke = 256`)

*(Each batch = `Concurrency` acquire+return pairs; **Aggregate Pairs/s** = `Batch Op/s × Concurrency`.)*

| Method | Concurrency | Batch Mean | Error (99.9% CI) | StdDev | Median | P95 | Batch Op/s | Aggregate Pairs/s | Ratio | Lock Contentions | Gen0 | Batch Alloc |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `MicrosoftExtensions_DefaultObjectPool_Concurrent` | 1 | 16.30 ns | 0.223 ns | 0.208 ns | 16.25 ns | 16.64 ns | 61,342,961.4 | 61.34M | 1.00 | - | - | 0 B |
| `Esox_FixedObjectPool_Concurrent` | 1 | 128.50 ns | 2.513 ns | 2.793 ns | 128.84 ns | 132.75 ns | 7,781,989.8 | 7.78M | 7.88 | - | 0.0100 | 128 B |
| `Esox_DynamicObjectPool_Concurrent` | 1 | 132.50 ns | 2.345 ns | 2.079 ns | 132.39 ns | 135.42 ns | 7,547,069.5 | 7.55M | 8.13 | - | 0.0100 | 128 B |
| `Esox_QueryableObjectPool_Concurrent` | 1 | 126.24 ns | 1.484 ns | 1.239 ns | 125.82 ns | 128.14 ns | 7,921,285.6 | 7.92M | 7.75 | - | 0.0100 | 128 B |
| `MicrosoftExtensions_DefaultObjectPool_Concurrent` | 4 | 407.46 ns | 8.111 ns | 20.349 ns | 404.77 ns | 444.03 ns | 2,454,206.6 | 9.82M | 1.00 | 0.0015 | - | 0 B |
| `Esox_FixedObjectPool_Concurrent` | 4 | 1,671.39 ns | 37.079 ns | 109.327 ns | 1,683.44 ns | 1,804.73 ns | 598,303.4 | 2.39M | 4.11 | 0.0025 | 0.0401 | 512 B |
| `Esox_DynamicObjectPool_Concurrent` | 4 | 1,581.98 ns | 35.209 ns | 103.814 ns | 1,566.09 ns | 1,734.97 ns | 632,118.8 | 2.53M | 3.89 | 0.0017 | 0.0401 | 512 B |
| `Esox_QueryableObjectPool_Concurrent` | 4 | 1,708.03 ns | 39.108 ns | 110.305 ns | 1,725.96 ns | 1,859.20 ns | 585,471.3 | 2.34M | 4.20 | 0.0022 | 0.0401 | 512 B |
| `MicrosoftExtensions_DefaultObjectPool_Concurrent` | 8 | 1,084.14 ns | 37.030 ns | 109.185 ns | 1,081.39 ns | 1,255.48 ns | 922,393.5 | 7.38M | 1.01 | 0.0201 | - | 0 B |
| `Esox_FixedObjectPool_Concurrent` | 8 | 4,077.87 ns | 118.126 ns | 348.297 ns | 4,146.56 ns | 4,440.24 ns | 245,226.3 | 1.96M | 3.80 | 0.0171 | 0.0763 | 1,024 B |
| `Esox_DynamicObjectPool_Concurrent` | 8 | 4,036.32 ns | 79.770 ns | 195.678 ns | 4,048.07 ns | 4,327.34 ns | 247,750.6 | 1.98M | 3.76 | 0.0066 | 0.0763 | 1,024 B |
| `Esox_QueryableObjectPool_Concurrent` | 8 | 3,733.96 ns | 106.255 ns | 311.627 ns | 3,755.63 ns | 4,082.56 ns | 267,812.5 | 2.14M | 3.48 | 0.0286 | 0.0763 | 1,024 B |
| `MicrosoftExtensions_DefaultObjectPool_Concurrent` | 16 | 1,934.97 ns | 92.957 ns | 274.086 ns | 1,971.09 ns | 2,273.80 ns | 516,802.7 | 8.27M | 1.02 | 0.0517 | - | 0 B |
| `Esox_FixedObjectPool_Concurrent` | 16 | 8,721.74 ns | 64.479 ns | 60.314 ns | 8,725.93 ns | 8,778.99 ns | 114,656.0 | 1.83M | 4.60 | 0.0940 | 0.1526 | 2,048 B |
| `Esox_DynamicObjectPool_Concurrent` | 16 | 9,251.77 ns | 85.418 ns | 75.721 ns | 9,227.50 ns | 9,392.88 ns | 108,087.4 | 1.73M | 4.88 | 0.0903 | 0.1526 | 2,048 B |
| `Esox_QueryableObjectPool_Concurrent` | 16 | 8,468.93 ns | 95.081 ns | 88.938 ns | 8,487.80 ns | 8,574.93 ns | 118,078.6 | 1.89M | 4.47 | 0.0904 | 0.1526 | 2,048 B |
| `MicrosoftExtensions_DefaultObjectPool_Concurrent` | 32 | 4,676.39 ns | 153.915 ns | 453.823 ns | 4,619.14 ns | 5,184.27 ns | 213,840.3 | 6.84M | 1.01 | 0.2109 | - | 0 B |
| `Esox_FixedObjectPool_Concurrent` | 32 | 17,483.84 ns | 347.315 ns | 804.956 ns | 17,767.07 ns | 17,888.64 ns | 57,195.7 | 1.83M | 3.78 | 0.1312 | 0.3052 | 4,096 B |
| `Esox_DynamicObjectPool_Concurrent` | 32 | 17,962.52 ns | 81.752 ns | 76.471 ns | 17,932.20 ns | 18,107.69 ns | 55,671.5 | 1.78M | 3.88 | 0.2225 | 0.3052 | 4,096 B |
| `Esox_QueryableObjectPool_Concurrent` | 32 | 15,953.26 ns | 517.854 ns | 1,526.903 ns | 16,944.51 ns | 17,542.69 ns | 62,683.1 | 2.01M | 3.45 | 0.2021 | 0.3052 | 4,096 B |
| `MicrosoftExtensions_DefaultObjectPool_Concurrent` | 64 | 8,741.61 ns | 50.592 ns | 44.849 ns | 8,739.88 ns | 8,807.10 ns | 114,395.3 | 7.32M | 1.00 | 0.0138 | - | 0 B |
| `Esox_FixedObjectPool_Concurrent` | 64 | 35,896.52 ns | 188.131 ns | 175.977 ns | 35,868.88 ns | 36,152.49 ns | 27,857.9 | 1.78M | 4.11 | 0.4666 | 0.6104 | 8,192 B |
| `Esox_DynamicObjectPool_Concurrent` | 64 | 34,254.48 ns | 862.457 ns | 2,542.974 ns | 34,729.13 ns | 37,334.46 ns | 29,193.3 | 1.87M | 3.92 | 0.3376 | 0.6104 | 8,192 B |
| `Esox_QueryableObjectPool_Concurrent` | 64 | 33,383.76 ns | 662.136 ns | 1,534.602 ns | 33,903.49 ns | 34,270.66 ns | 29,954.7 | 1.92M | 3.82 | 0.4646 | 0.6409 | 8,192 B |

### 4.3 Dynamic Factory Creation (`DynamicFactoryCreationBenchmarks`)

| Method | Mean | Error (99.9% CI) | StdDev | Median | P90 | P95 | Op/s | Ratio | Gen0 | Allocated | Alloc Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Direct_NewPooledBuffer` | 12.21 ns | 0.449 ns | 1.310 ns | 11.97 ns | 14.17 ns | 14.46 ns | 81,904,586.6 | 1.01 | 0.0249 | 312 B | 1.00 |
| `MicrosoftExtensions_ColdCreate_AndDiscard` | 14.75 ns | 0.499 ns | 1.456 ns | 14.38 ns | 17.27 ns | 17.92 ns | 67,792,157.9 | 1.22 | - | 0 B | 0.00 |
| `Esox_DynamicObjectPool_ColdCreate_AndRetire` | 187.23 ns | 5.945 ns | 17.437 ns | 185.09 ns | 212.99 ns | 219.33 ns | 5,340,959.6 | 15.50 | 0.0401 | 504 B | 1.62 |

### 4.4 Queryable Predicate Retrieval (`QueryablePredicateBenchmarks`)

| Method | PoolSize | Mean | Error (99.9% CI) | StdDev | Median | P90 | P95 | Op/s | Ratio | Gen0 | Gen1 | Allocated |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Queryable_NoPredicate_LifoPop` | 1 | 121.8 ns | 1.92 ns | 1.50 ns | 121.5 ns | 123.6 ns | 123.7 ns | 8,212,102.1 | 1.00 | 0.0100 | - | 128 B |
| `Queryable_Predicate_MatchTop` | 1 | 140.9 ns | 2.71 ns | 2.66 ns | 141.2 ns | 144.1 ns | 145.2 ns | 7,096,097.6 | 1.16 | 0.0172 | - | 216 B |
| `Queryable_Predicate_MatchMiddle` | 1 | 138.0 ns | 2.56 ns | 2.39 ns | 138.3 ns | 140.9 ns | 141.4 ns | 7,247,009.1 | 1.13 | 0.0172 | - | 216 B |
| `Queryable_Predicate_MatchBottom` | 1 | 138.2 ns | 2.73 ns | 3.36 ns | 137.0 ns | 144.1 ns | 145.2 ns | 7,235,645.5 | 1.14 | 0.0172 | - | 216 B |
| `Queryable_NoPredicate_LifoPop` | 16 | 128.8 ns | 2.56 ns | 2.63 ns | 128.4 ns | 131.8 ns | 133.1 ns | 7,761,977.5 | 1.00 | 0.0100 | - | 128 B |
| `Queryable_Predicate_MatchTop` | 16 | 140.0 ns | 2.74 ns | 2.57 ns | 138.8 ns | 143.8 ns | 144.2 ns | 7,140,426.6 | 1.09 | 0.0172 | - | 216 B |
| `Queryable_Predicate_MatchMiddle` | 16 | 255.1 ns | 4.61 ns | 4.09 ns | 255.2 ns | 259.8 ns | 260.8 ns | 3,919,494.3 | 1.98 | 0.0348 | - | 440 B |
| `Queryable_Predicate_MatchBottom` | 16 | 390.0 ns | 7.68 ns | 9.98 ns | 387.0 ns | 406.5 ns | 409.1 ns | 2,564,281.4 | 3.03 | 0.0553 | - | 696 B |
| `Queryable_NoPredicate_LifoPop` | 64 | 119.5 ns | 1.02 ns | 0.91 ns | 119.5 ns | 120.7 ns | 120.9 ns | 8,367,850.2 | 1.00 | 0.0100 | - | 128 B |
| `Queryable_Predicate_MatchTop` | 64 | 136.5 ns | 2.61 ns | 2.44 ns | 135.8 ns | 139.4 ns | 140.2 ns | 7,327,161.3 | 1.14 | 0.0172 | - | 216 B |
| `Queryable_Predicate_MatchMiddle` | 64 | 719.8 ns | 14.39 ns | 25.20 ns | 723.2 ns | 746.6 ns | 766.8 ns | 1,389,329.0 | 6.02 | 0.0954 | - | 1,208 B |
| `Queryable_Predicate_MatchBottom` | 64 | 1,315.7 ns | 26.14 ns | 73.29 ns | 1,313.6 ns | 1,421.8 ns | 1,469.4 ns | 760,066.9 | 11.01 | 0.1774 | - | 2,232 B |
| `Queryable_NoPredicate_LifoPop` | 256 | 139.8 ns | 2.75 ns | 3.38 ns | 140.5 ns | 143.7 ns | 144.9 ns | 7,154,282.4 | 1.00 | 0.0100 | - | 128 B |
| `Queryable_Predicate_MatchTop` | 256 | 159.3 ns | 3.21 ns | 7.64 ns | 157.3 ns | 170.1 ns | 174.6 ns | 6,276,169.1 | 1.14 | 0.0172 | - | 216 B |
| `Queryable_Predicate_MatchMiddle` | 256 | 2,447.5 ns | 48.50 ns | 126.05 ns | 2,416.7 ns | 2,651.1 ns | 2,673.6 ns | 408,584.6 | 17.52 | 0.3395 | - | 4,280 B |
| `Queryable_Predicate_MatchBottom` | 256 | 4,683.7 ns | 93.18 ns | 223.25 ns | 4,627.4 ns | 4,977.7 ns | 5,081.2 ns | 213,508.4 | 33.53 | 0.6638 | 0.0076 | 8,376 B |
| `Queryable_NoPredicate_LifoPop` | 4096 | 154.6 ns | 3.92 ns | 11.13 ns | 154.8 ns | 169.4 ns | 175.3 ns | 6,469,775.7 | 1.01 | 0.0100 | - | 128 B |
| `Queryable_Predicate_MatchTop` | 4096 | 162.5 ns | 3.28 ns | 8.81 ns | 161.5 ns | 176.1 ns | 179.7 ns | 6,154,029.3 | 1.06 | 0.0172 | - | 216 B |
| `Queryable_Predicate_MatchMiddle` | 4096 | 36,929.4 ns | 737.23 ns | 1,808.45 ns | 36,499.5 ns | 39,986.2 ns | 40,535.3 ns | 27,078.7 | 240.15 | 5.1880 | 0.4883 | 65,720 B |
| `Queryable_Predicate_MatchBottom` | 4096 | 73,531.7 ns | 1,464.55 ns | 3,245.33 ns | 73,347.0 ns | 77,625.7 ns | 78,516.7 ns | 13,599.6 | 478.18 | 10.3760 | 1.7090 | 131,256 B |

### 4.5 Sync vs. Async Return & Genuine Async Contention (`AsyncAndReturnBenchmarks`)

| Method | Mean | Error (99.9% CI) | StdDev | Median | P90 | P95 | Op/s | Ratio | Completed Work Items | Lock Contentions | Gen0 | Allocated |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Sync_GetAndReturn_Explicit` | 134.4 ns | 4.61 ns | 13.44 ns | 131.9 ns | 152.5 ns | 157.1 ns | 7,438,459.8 | 1.01 | - | - | 0.0100 | 128 B |
| `Sync_GetAndUsingDispose` | 139.6 ns | 3.02 ns | 8.62 ns | 137.3 ns | 151.4 ns | 155.6 ns | 7,163,869.7 | 1.05 | - | - | 0.0100 | 128 B |
| `Async_GetImmediate_AndReturnObjectAsync` | 170.3 ns | 3.00 ns | 3.21 ns | 171.0 ns | 173.4 ns | 174.3 ns | 5,870,376.8 | 1.28 | - | - | 0.0157 | 200 B |
| `Async_GetImmediate_AndAwaitUsing` | 168.8 ns | 3.42 ns | 9.99 ns | 166.6 ns | 183.5 ns | 187.6 ns | 5,922,826.6 | 1.27 | - | - | 0.0157 | 200 B |
| `Async_GetUnderGenuineContention_WaiterHandOff` | 1,983.7 ns | 91.49 ns | 268.33 ns | 1,925.2 ns | 2,376.1 ns | 2,492.6 ns | 504,118.3 | 14.90 | 1.0147 | 0.0000 | 0.0916 | 1,224 B |

### 4.6 Capacity Exhaustion & Failure Paths (`CapacityExhaustionBenchmarks`)

| Method | Mean | Error (99.9% CI) | StdDev | Median | P90 | P95 | Op/s | Ratio | Gen0 | Allocated |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `FixedPool_Exhausted_GetObject` | 22.37 ns | 0.487 ns | 0.974 ns | 22.42 ns | 23.70 ns | 24.15 ns | 44,703,792.0 | 1.00 | 0.0019 | 24 B |
| `FixedPool_MaxActiveReached_GetObject` | 17.64 ns | 0.321 ns | 0.284 ns | 17.61 ns | 17.94 ns | 18.04 ns | 56,692,872.8 | 0.79 | 0.0019 | 24 B |
| `DynamicPool_MaxActiveReached_GetObject` | 19.04 ns | 0.390 ns | 0.584 ns | 18.85 ns | 19.89 ns | 20.12 ns | 52,533,654.2 | 0.85 | 0.0019 | 24 B |
| `DynamicPool_CircuitBreakerOpen_GetObjectAsync` | 101.73 ns | 2.046 ns | 5.567 ns | 99.74 ns | 109.44 ns | 112.35 ns | 9,830,166.3 | 4.56 | 0.0134 | 168 B |

### 4.7 Feature Overhead (`FeatureOverheadBenchmarks`, `PoolSize = 64`)

| Method | Mean | Error (99.9% CI) | StdDev | Median | P90 | P95 | Op/s | Ratio | Gen0 | Allocated | Alloc Ratio |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `DynamicPool_NoFeatures` | 150.9 ns | 3.41 ns | 9.94 ns | 151.3 ns | 163.2 ns | 167.3 ns | 6,629,052.7 | 1.00 | 0.0100 | 128 B | 1.00 |
| `DynamicPool_SyncValidation` | 145.1 ns | 2.89 ns | 7.82 ns | 143.4 ns | 158.6 ns | 161.9 ns | 6,892,861.6 | 0.97 | 0.0119 | 152 B | 1.19 |
| `DynamicPool_AsyncValidation_AwaitUsing` | 156.0 ns | 3.15 ns | 4.21 ns | 154.2 ns | 161.4 ns | 162.8 ns | 6,412,302.5 | 1.04 | 0.0119 | 152 B | 1.19 |
| `DynamicPool_SyncLifecycleHooks` | 278.9 ns | 6.93 ns | 20.34 ns | 274.0 ns | 307.2 ns | 309.6 ns | 3,585,704.6 | 1.86 | 0.0291 | 368 B | 2.88 |
| `DynamicPool_AsyncLifecycleHooks_AwaitUsing` | 285.0 ns | 5.45 ns | 4.25 ns | 285.7 ns | 288.7 ns | 289.0 ns | 3,508,469.5 | 1.90 | 0.0272 | 344 B | 2.69 |
| `DynamicPool_EvictionEnabled_Healthy` | 275.3 ns | 5.48 ns | 13.75 ns | 270.5 ns | 296.2 ns | 298.8 ns | 3,632,767.8 | 1.83 | 0.0100 | 128 B | 1.00 |
| `DynamicPool_ExpiredResourceRetirement` | 441.4 ns | 8.83 ns | 18.62 ns | 440.2 ns | 463.6 ns | 470.2 ns | 2,265,428.3 | 2.94 | 0.0539 | 680 B | 5.31 |
| `DynamicPool_TelemetryAndStatistics` | 659.6 ns | 35.98 ns | 106.09 ns | 640.6 ns | 816.4 ns | 838.8 ns | 1,516,111.1 | 4.39 | 0.1535 | 1,936 B | 15.12 |

---

## 5. Historical Progression (Pre-Optimization → Optimized Smoke → Final v2.0 Comprehensive)

*(Historical smoke runs used `IterationCount = 3` on the same machine and runtime; kept separate from the `Job.Default` v2.0 comprehensive baseline above.)*

| Benchmark | Pre-Opt Smoke (O(N) Count + `_activeLeases` + Finalizer) | Post-Bookkeeping Smoke (O(1) + `_ownedReferences` + Finalizer) | Final v2.0 Comprehensive (No Finalizer + 1-Field `_state`) | Overall Speedup | Allocation Change |
|---|---:|---:|---:|---:|---:|
| `Esox_FixedObjectPool_Sync` (`PoolSize=16`) | 512.16 ns (224 B) | 175.69 ns (136 B) | **142.47 ns (128 B)** | **3.59×** | **-43%** |
| `Esox_FixedObjectPool_Sync` (`PoolSize=256`) | 943.61 ns (224 B) | 175.06 ns (136 B) | **119.11 ns (128 B)** | **7.92×** | **-43%** |
| `Esox_DynamicObjectPool_Sync` (`PoolSize=256`) | 971.26 ns (224 B) | 177.95 ns (136 B) | **122.07 ns (128 B)** | **7.96×** | **-43%** |
| `Esox_FixedObjectPool_Concurrent` (`Concurrency=8`, batch) | 8,830.02 ns (0.3689 cont.) | 5,131.34 ns (0.0265 cont.) | **4,077.87 ns (0.0171 cont.)** | **2.17×** | **-43% (-95% cont.)** |
| `Esox_DynamicObjectPool_ColdCreate_AndRetire` | 596.30 ns (784 B) | 202.07 ns (512 B) | **187.23 ns (504 B)** | **3.18×** | **-36%** |
| `Queryable_NoPredicate_LifoPop` (`PoolSize=256`) | 1,062.2 ns (224 B) | 176.7 ns (136 B) | **139.8 ns (128 B)** | **7.60×** | **-43%** |
| `Queryable_Predicate_MatchBottom` (`PoolSize=256`) | 8,028.3 ns (18,768 B) | 5,440.6 ns (8,384 B) | **4,683.7 ns (8,376 B)** | **1.71×** | **-55%** |
| `Async_GetImmediate_AndAwaitUsing` | 567.7 ns (296 B) | 211.1 ns (208 B) | **168.8 ns (200 B)** | **3.36×** | **-32%** |
| `Async_GetUnderGenuineContention_WaiterHandOff` | 2,375.5 ns (2,144 B) | 1,987.3 ns (1,231 B) | **1,983.7 ns (1,224 B)** | **1.20×** | **-43%** |
| `FixedPool_MaxActiveReached_GetObject` | 78.74 ns (336 B) | 17.21 ns (24 B) | **17.64 ns (24 B)** | **4.46×** | **-93%** |
| `DynamicPool_CircuitBreakerOpen_GetObjectAsync` | 1,751.12 ns (1,008 B) | 98.57 ns (168 B) | **101.73 ns (168 B)** | **17.21×** | **-83%** |
| `DynamicPool_TelemetryAndStatistics` | 2,720.8 ns (2,032 B) | 601.6 ns (1,944 B) | **659.6 ns (1,936 B)** | **4.12×** | **-5%** |

**Effect of removing `~PoolModel()` finalizer:** Removing the finalizer, eliminating `GC.SuppressFinalize(this)`, and collapsing the 3 guard fields into a single `int _state` bitmask reduced single-threaded acquire/return latency by ~19–32% (`175 ns → 119–142 ns`), cut `await using` by ~20% (`211 ns → 169 ns`), and saved `8 B/op` (`136 B → 128 B`).

---

## 6. Workload Guidance & Trade-Offs

### When `Esox.SharpAndRusty.ObjectPool` Is Recommended
- **Expensive, stateful, or capacity-bounded resources:** Database connections, HTTP/gRPC channels, TCP/socket clients, cryptographic/compression contexts, or license/hardware slots where acquisition/use takes microseconds to milliseconds — making ~120–170 ns lease overhead (<0.02% of a 1 ms I/O call) negligible.
- **Workloads requiring strong safety or resilience:** Atomic `MaxActiveObjects` caps, exclusive reference ownership (no double-return or aliasing), `await using` async validation/disposal, circuit breaking, TTL/idle eviction, warm-up, typed `PoolErrorKind` handling, or graceful shutdown with deferred active-lease retirement.

### When `Microsoft.Extensions.ObjectPool` or Direct Allocation Is Preferable
- **Ultra-hot, tiny, cheap-to-allocate objects:** `StringBuilder`, small `byte[256]` arrays (`Direct_NewPooledBuffer` = `12.21 ns / 312 B`), or tight CPU inner loops exceeding 10M ops/s where `DefaultObjectPool<T>` (`12–16 ns / 0 B`) or direct `new` outperforms a `120 ns / 128 B` full-featured lease wrapper.
- **Large queryable pools with frequent deep predicate scans:** `QueryableObjectPool<T>` performs an O(K) stack pop/re-push scan (`73.5 µs / 131 KB` at `PoolSize = 4096` worst case). Keep queryable pools small-to-medium (≤256 items) or partition by key when predicate matches are frequently deep.

---

## 7. Telemetry Overhead & Future Optimization Recommendations

*(No speculative optimizations were performed during this validation run; recommendations are listed for independent review.)*

1. **Telemetry (`DynamicPool_TelemetryAndStatistics`: `659.6 ns / 1,936 B`):**
   - Most of the `+509 ns / +1,808 B` overhead comes from the benchmark invoking `MeterListener.RecordObservableInstruments()` (scraping all 4 `ObservableGauge`s) on **every single operation**, whereas OpenTelemetry exporters scrape observable gauges periodically (every 10–60s).
   - However, `ObjectPoolMeter<T>.RecordRetrieval` and `RecordReturn` currently allocate `KeyValuePair<string, object?>[]` tags on each call. Using `System.Diagnostics.TagList` or pre-cached tag arrays is a small, worthwhile optimization if high-frequency per-operation counter recording is enabled.
2. **`QueryableObjectPool<T>` storage for large pools (`PoolSize ≥ 256`):**
   - `ArrayPool<T>.Shared` removed temporary buffer allocations, leaving `ConcurrentStack<T>.PushRange` node allocations (`~32 B` per restored element → `131 KB` at `PoolSize = 4096`). If large queryable pools become a primary workload, an array-backed or segmented storage structure would eliminate O(K) node allocations.
3. **Async contention (`Async_GetUnderGenuineContention_WaiterHandOff`: `1,983.7 ns / 1,224 B`):**
   - Avoiding `CancellationTokenSource.CreateLinkedTokenSource` when `cancellationToken == default` (using a standalone `CancellationTokenSource` or `Task.Delay`-free timer) would reduce contended async allocations.
4. **Remaining `128 B/op` on sync hot path:**
   - Consists of `new PoolModel<T>` (40 B) + `ConcurrentStack<T>.Push()` node allocation. Replacing `ConcurrentStack<T>` with an array-backed ring/slot pool could further reduce allocations, at the cost of higher synchronization complexity.

---

## 8. Resource Tracking & Bookkeeping Invariants

| State | Tracking Mechanism | Invariants |
|---|---|---|
| **Reserved active capacity** | `int _activeCount` (`TryReserveActiveSlot` / `ReleaseActiveSlot`) | Atomic CAS enforces `0 <= _activeCount <= MaxActiveObjects`. Rolled back in `finally` on any failed acquisition. Never reported as `CurrentActiveObjects`. |
| **Committed active leases** | `int _committedActiveLeaseCount` (`ActiveLeaseCount`) + `PoolModel<T>` (`_leaseId`, `_state`) | Incremented only on lease registration; decremented only after `PoolModel<T>.TryClaimForReturn` wins its atomic bitmask (`_state`). Always `0 <= _committedActiveLeaseCount <= _activeCount`. |
| **Reserved available capacity** | `int _availableCount` (`TryReserveAvailableSlot` / `ReleaseAvailableSlot`) | Atomic CAS enforces `0 <= _availableCount <= MaxPoolSize`. |
| **Published available resources** | `ConcurrentStack<T> AvailableObjects` + `int _publishedAvailableCount` (`AvailableObjectCount`) | Updated via `TryPopAvailable` / `PushAvailable` / `PushAvailableRange`. Provides O(1) availability reads without traversing `ConcurrentStack<T>`. |
| **Reference ownership & in-flight states** | `ConcurrentDictionary<T, byte>? _ownedReferences` (`ReferenceEqualityComparer<T>`, `null` for value types) | Every pool-owned reference occupies exactly one state: `0` (`Available`), `1` (`Active`), or `2` (`InFlight`: factory init, warm-up, validation, return, or retirement). Removed via `TryRemove` only upon retirement. |

---

## 9. Known Limitations

- Measurements were collected on a single 16-core Windows 11 workstation under Concurrent Workstation GC (`.NET 10.0.16`). Server GC (`<ServerGarbageCollection>true</ServerGarbageCollection>`) and Linux/ARM64 environments will exhibit different contention and GC characteristics.
- At `Concurrency = 32` and `64` on a 16-core CPU, threads are oversubscribed (`2×` and `4×` physical cores), so OS context switching contributes to batch variance.
