# Sail R6 End-to-End Baseline & Ablation Report

- **Machine**: `wz.c.googlers.com` (64 vCPUs, 117 GiB RAM, 3.1 TB NVMe/SSD)
- **Binary**: Native Rust `tpc_bench` (`crates/sail-flight/examples/tpc_bench.rs`, `--release`, `MiMalloc`) exercising Sail's full SQL parser, analyzer, planner, and distributed `local-process-cluster` runtime.
- **Datasets**:
  - **TPC-DS SF100** (37 GB Parquet, 25 tables, 99 queries)
  - **TPC-H SF1000** (1 TB raw / 398 GB Parquet, 8 tables, 22 queries, 6B rows in `lineitem`)

---

## 1. TPC-DS SF100 (99 Queries) — R6 Distributed Ablation Matrix

Cluster topology: `local-process-cluster`, **4 workers × 256 task slots** (pinned `worker_max_count=4`).
Row-count consistency across all 6 configurations on all 92 common passing queries: **0 mismatches**.

| Config | Mode / Flags | Pass | All-99 Total | 92-Common Total | 92-Common Geomean | vs. `A_flight` |
| :--- | :--- | ---: | ---: | ---: | ---: | :--- |
| `local` | Single-process 64 threads | 99/99 | **159.07 s** | 124.78 s | **788.4 ms** | — |
| `A_flight` | `flight` shuffle, AQE off, dynfilter off | 99/99 | **227.46 s** | **185.97 s** | **1,121.8 ms** | **1.00× (baseline)** |
| `B_storage` | `storage` shuffle, AQE off, dynfilter off | 99/99 | 274.00 s | 229.87 s | 1,251.2 ms | 1.24× (+23.6%) |
| `C_storage_aqe` | `storage` + AQE (coalesce + skew + 32 MiB bcast) | 99/99 | 284.39 s | 234.61 s | 1,272.0 ms | 1.26× (+26.2%) |
| `F_flight_dyn` | `flight` + distributed dynamic filter | 92/99* | — | 207.10 s | 1,309.2 ms | 1.11× (+11.4%) |
| `D_storage_aqe_dyn` | `storage` + AQE + distributed dynamic filter | 92/99* | — | 261.63 s | 1,520.7 ms | 1.41× (+40.7%) |

*\*Before our `UnionExec` fix, `q5, q14, q23, q71, q75, q76, q77` crashed with out-of-bounds partition indices. After fixing `task_runner/preparation.rs`, 6 of 7 (`q5, q23, q71, q75, q76, q77`) pass cleanly (98/99), leaving only `q14` hitting a dynamic-filter wait timeout.*

### Distributed Dynamic Filter Polarization (`F_flight_dyn` vs `A_flight`)
- **Top speedups**: `q21` **6.85× faster** (`1273.9ms → 186.0ms`), `q32` **2.79×** (`670.7ms → 240.1ms`), `q16` **2.49×** (`1563.4ms → 628.5ms`), `q37` **1.65×**, `q40` **1.57×**.
- **Worst regressions**: `q88` **2.22× slower** (`1899.7ms → 4212.5ms`), `q8` **2.07×**, `q6` **1.98×**, `q64` **1.95×**, `q10` **1.95×**.

---

## 2. 1 TB TPC-H SF1000 (22 Queries, 398 GB Parquet) — `local` Baseline

Config: `SAIL_MODE=local`, `fair` memory pool = 80 GiB, SSD spill dir = 512 GiB.
- **Passed**: **21 / 22** (`q9` failed cleanly with `Resources exhausted: HashJoinInput` at 80 GiB pool because DataFusion's `HashJoinExec` build side is non-spillable).
- **21-Query Total**: **3,122.09 s (52.0 min)** | **Geomean**: **115.22 s**.
- **Per-query highlights**:
  - Fastest: `q22` (`19.0 s`), `q11` (`24.5 s`), `q2` (`30.5 s`), `q16` (`35.0 s`), `q13` (`54.9 s`)
  - Medium: `q6` (`115.2 s`), `q14` (`118.6 s`), `q4` (`128.0 s`), `q19` (`134.7 s`), `q12` (`137.1 s`), `q1` (`142.6 s`), `q3` (`145.6 s`), `q10` (`155.4 s`), `q18` (`166.1 s`)
  - Heaviest multi-way joins: `q7` (`183.2 s`), `q20` (`204.5 s`), `q8` (`210.0 s`), `q5` (`214.6 s`), `q17` (`229.3 s`), `q15` (`257.6 s`), `q21` (`415.6 s`).

---

## 3. Concrete Bugs Discovered & Fixed During Baseline

1. **Speculation Write-Stage Exclusion (`RESEARCH_PLAN.md` §5.2)** — **FIXED**
   - `crates/sail-execution/src/driver/job_scheduler/speculation.rs`: Added `stage_contains_write_sink()` excluding `DataSinkExec` and non-idempotent writer/commit operators (while keeping `ShuffleWriteExec` eligible), plus unit test `write_stage_is_not_speculated`.
2. **`bench_support` Production Exposure (§5.2)** — **FIXED**
   - `crates/sail-execution/src/lib.rs` & `Cargo.toml`: Gated `pub mod bench_support` behind `#[cfg(any(test, feature = "bench-support"))]`.
3. **AQE Broadcast Join Silent Failure (`adaptive.rs`)** — **FIXED**
   - Root cause: DataFusion 56's post-optimization `FilterPushdown` attaches a local dynamic filter to `HashJoinExec`, causing `HashJoinExec::swap_inputs(PartitionMode::CollectLeft)` to fail with `Assertion failed: self.dynamic_filter.is_none()`.
   - Fix: Reconstruct a clean `HashJoinExec::try_new(...)` before `swap_inputs()`, verified with `rewrite_broadcast_join_swaps_inputs_even_with_dynamic_filter_attached` and zero runtime warnings on TPC-DS SF100.
4. **Distributed Dynamic Filter `UnionExec` Partition-Index Crash (`preparation.rs` & `dynamic_filter.rs`)** — **FIXED (6/7 queries recovered)**
   - Root cause: `rewrite_single_partition_dynamic_filter_joins` passed the stage-level partition ID (e.g., `106` of a 128-partition `UnionExec`) directly into a 64-partition child branch; `DynamicFilterCoordinator` also expected `stage_parts` instead of the producer operator's own partition count.
   - Fix: Top-down branch-offset tracking (`local_p = partition - offset`) + per-producer partition counting (`node_parts.min(stage_parts)`), with unit tests `union_dynamic_filter_join_rewrites_with_branch_local_partition` and `union_branch_producer_uses_operator_partition_count_not_union_total`.
5. **Multi-Process Worker Memory Over-Subscription (Open Finding)**
   - In `local-process-cluster`, default `cluster.task_stream_memory_limit = 0` allocates `1/3 × host RAM` **per worker process** (`4 × 39.3 GiB = 157 GiB` on a 117 GiB host), causing `systemd-oomd` to kill the session cgroup during 1 TB TPC-H `q9`. Dividing default stream budget by `worker_initial_count` (or explicitly setting `SAIL_CLUSTER__TASK_STREAM_MEMORY_LIMIT`) prevents host OOMs.

---

## 4. Data-Driven R1–R5 Optimization Roadmap (Ranked by Measured ROI)

1. **P0 — Fix `q14` Dynamic Filter Deadlock + Add Build-Side Selectivity/Cardinality Gate (R2/R4)**
   - Unlocks 6.85× selective-join wins (`q21`, `q32`, `q16`) without the 2.22× regressions (`q88`, `q64`, `q6`, `q8`) or `q14` deadlock.
2. **P0 — Spillable / SMJ-Fallback Large Joins & Per-Worker Memory Budgeting (1 TB Reliability)**
   - Enables 22/22 completion on 1 TB TPC-H SF1000 (`q9`) within 80 GiB RAM and divides `task_stream_memory_limit` by local worker count in `local-process-cluster`.
3. **P1 — Re-benchmark `C_storage_aqe` Now That Broadcast Swap Is Fixed + Reduce Storage Shuffle Overhead (R1/R3)**
   - `B_storage` currently pays +23.6% over `A_flight` on TPC-DS SF100; optimizing storage shuffle compression/buffering (`LZ4` vs `Zstd` + async prefetch) and verifying AQE broadcast/coalesce gains is the biggest cluster throughput lever.
4. **P2 — Flight Shuffle Multi-Connection / Zero-Copy Tuning (R1)**
   - `A_flight` is currently 1.43× `local` on TPC-DS SF100 (`227.5s` vs `159.1s`); profiling the remaining 68s gap (serialization vs RPC vs task startup) will close the gap toward single-node speed.
