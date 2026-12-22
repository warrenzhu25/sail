# RFC: Structured Streaming Phase 1 — Epoch Control Plane, Stream-Static Join, and Recoverable Lakehouse Incremental ETL

- **Status**: Draft (seeking maintainer feedback before implementation)
- **Target Maintainers**: `@linhr`, `@lonless9`
- **Related PRs / Code**:
  - `crates/sail-common-datafusion/src/streaming/` (`FlowMarker`, `_marker`/`_retracted` flow event schema, `StreamSource`)
  - `crates/sail-plan/src/streaming/rewriter.rs` (`StreamingRewriter`)
  - `crates/sail-plan/src/resolver/command/write_stream.rs` (`resolve_command_write_stream`)
  - `crates/sail-spark-connect/src/streaming.rs` (`StreamingQueryManager`)
  - `#2846` (`@lonless9`: `feat: cdc streaming aggregation for Delta Lake`)

---

## 1. Motivation

Sail already has a clean continuous streaming foundation built around `FlowMarker` (`LatencyTracker`, `Watermark`, `Checkpoint { id }`, `EndOfData`) and retraction-encoded flow events (`_marker`, `_retracted`), plus stateless operators (`Projection`, `StreamFilter`, `StreamLimit`, `Union`) and Spark Connect query lifecycle management (`StreamingQueryManager`).

However, several core Spark Structured Streaming capabilities remain unimplemented (`not_impl_err!` / `PlanError::unsupported`), blocking real-world production adoption:
1. **Stream-Static Joins** (`LogicalPlan::Join` → `not_impl_err!`): enriching an event/CDC stream with a bounded Iceberg/Delta dimension table.
2. **Recoverable Incremental Lakehouse ETL** (`Trigger.AvailableNow` / `Trigger.Once` + transactional Iceberg/Delta sink): the dominant production workload for Spark Structured Streaming (~70% of real pipelines).
3. **`foreachBatch`** (`PlanError::unsupported`): the primary escape hatch for custom `MERGE INTO`, multi-sink writes, and external sinks.
4. **Explicit `OutputMode` vs Retraction Contracts**: preventing retracting streams from silently corrupting append-only sinks.

Rather than attempting a monolithic, Flink-scale distributed state engine upfront, this RFC proposes a **thin Epoch Control Plane layered on top of Sail's existing Continuous Data Plane**, enabling small, independently reviewable PRs that deliver immediate user value while staying **100% orthogonal to `#2846`**.

---

## 2. Architecture Overview: Continuous Data Plane + Epoch Control Plane

We explicitly **keep** Sail's continuous `FlowMarker` + `_retracted` data plane and layer a lightweight **Epoch Control Plane** above it to bridge Spark's micro-batch-oriented user API:

```text
           Spark Structured Streaming API
        Trigger / OutputMode / foreachBatch
                         │
                         ▼
              Epoch Control Plane
        Offsets · Progress · Commit · Recovery
                         │
                         ▼
              Continuous Data Plane
       FlowMarker · _retracted · Operators
                         │
                         ▼
              Transactional Lakehouse
           (Iceberg / Delta Atomic Commits)
```

### Core Mapping
- **Logical Epoch (`batchId`)**: Defined as the interval between two consecutive `FlowMarker::Checkpoint { id }` markers (`batchId == checkpoint.id`).
- **`Trigger.AvailableNow` / `Trigger.Once`**: At query startup, pin the source frontier (e.g., current Iceberg snapshot ID or Kafka high-watermark offsets). Once the source reaches the pinned frontier, emit the final `FlowMarker::Checkpoint { id }` followed by `FlowMarker::EndOfData`, drain cleanly, and terminate.
- **`Trigger.ProcessingTime`**: Maps to the periodic `FlowMarker::Checkpoint { id }` injection interval.
- **Lakehouse Sink Commit Cadence**: Iceberg/Delta sinks buffer data files within an epoch and **only commit when the `Checkpoint { id }` barrier completes**, avoiding metadata bloat and small-file storms.

---

## 3. Proposed Core Contracts

### 3.1 `OutputMode` × Retraction Capability Matrix

Sail's internal `_retracted` boolean column represents `-D/+U` changelog rows, whereas Spark's `OutputMode` (`append`, `update`, `complete`) is a user-facing sink contract. Directly feeding a retracting stream into an append-only sink (Parquet / Iceberg / Console / File) would silently corrupt output by writing retracted rows as inserts.

We propose an explicit planning-time capability check (`operator × output_mode × sink_capability`):
- Every streaming plan node declares whether it emits **insert-only** or **retracting** flow events.
- **`append` mode**: requires an insert-only stream (or watermark-finalized window output in Phase 2); planning rejects unfinalized retracting streams with a clear `PlanError`.
- **`update` / `complete` mode**: requires a sink or adapter that explicitly supports retraction/upsert or epoch-end full emission (integrating cleanly with `#2846`).
- **Phase 1 scope**: insert-only pipelines (`append` mode) first, keeping the boundary crisp.

### 3.2 Stream-Static Broadcast Hash Join (`LogicalPlan::Join`)

A high-ROI, zero-state-backend feature that directly unblocks real-time enrichment (`Kafka / Rate / Iceberg Incremental ⋈ Iceberg / Delta Dimension Table`):

- **Phase 1 Scope**:
  - Join types: `Inner` and stream-on-left `Left Outer` equi-joins.
  - Static side: bounded relation (Parquet / Iceberg / Delta) that fits within a configurable build memory budget.
  - Streaming side: insert-only flow event streams in Phase 1 (explicitly reject retracting inputs until outer-join retraction semantics are verified).
- **Execution Semantics**:
  - **Snapshot pinning**: Pin a single consistent snapshot of the static dimension table at query start (so all workers/tasks and epoch replays see the exact same dimension version).
  - **Build once**: Build the static hash table once (reusing worker-level broadcast / prepared build infrastructure), never rescan per batch.
  - **Marker passthrough**: `FlowMarker` rows bypass the hash probe and propagate downstream in exact arrival order.
- **Explicitly Deferred**: stream-stream interval joins, `AsOfJoin`, dynamic/periodic dimension refresh.

### 3.3 Minimal Epoch Recovery Log & Idempotent Lakehouse Sink

For stateless insert-only pipelines (`Trigger.AvailableNow` / `ProcessingTime`), crash recovery does **not** require a general-purpose stateful backend (RocksDB/SlateDB) or Chandy-Lamport multi-input state snapshots. It only requires:

1. **Minimal Durable Epoch Journal** (stored as atomic JSON/files under the query's checkpoint path on object storage):
   - Fields: `query_id`, `epoch_id`, `source_start_offsets`, `source_end_offsets`, `pinned_dim_snapshots`, `sink_commit_id`, `status` (`Planned → Writing → Prepared → Committed`).
   - **Note**: We explicitly document that Sail's checkpoint directory format is **not** binary-compatible with Apache Spark's `offsets/`/`commits/`/`state/` layout.
2. **Idempotent Transactional Sink Commit**:
   - **Iceberg Sink (primary Phase 1 target)**: Write data files during the epoch; on `Checkpoint { id }`, commit atomically with `(sail.streaming.query_id, sail.streaming.epoch_id)` in the Iceberg snapshot summary (following the Flink Iceberg Sink pattern). On recovery, inspect the latest snapshot summary to skip already-committed epochs and prevent duplicate writes.
   - **Delta Sink**: Reuse Delta's native `txn` action (`appId = query_id`, `version = epoch_id`) — to be coordinated with `#2846` so we do not duplicate work in `crates/sail-delta-lake/src/streaming.rs`.
3. **Delivery Guarantee Gate**:
   - We will **not** claim exactly-once until fault-injection tests pass across all failure windows: crash mid-write, crash after file write before table commit, crash after table commit before journal update, concurrent dual-instance recovery fencing, and expired source snapshot detection.

### 3.4 `foreachBatch` (Phase 1b, After Epoch Boundary Stabilizes)

- Buffer/spill each epoch's data rows into a bounded temporary relation (stripping `_marker` once the epoch closes).
- Invoke the user's Python callback with `(DataFrame, batch_id = epoch_id)` via Spark Connect's Python worker execution path.
- Apply backpressure (pause next `Checkpoint` barrier / source polling) while the user callback executes so epochs remain strictly ordered.

---

## 4. Non-Goals (Explicitly Deferred to Phase 2 / Phase 3)

To keep PRs small, focused, and conflict-free:
- **No overlap with `#2846`**: We will not modify `crates/sail-physical-plan/src/streaming/{aggregate,accumulator,state}.rs` or `crates/sail-delta-lake/src/streaming.rs`. Stateful aggregations, watermark window eviction, and `dropDuplicatesWithinWatermark` will build on top of `#2846`'s state abstraction once merged.
- **No distributed streaming shuffle (`LogicalPlan::Repartition`) in Phase 1**: Long-lived pipelined streaming channels with barrier alignment touch Sail's core execution runtime and should be co-designed separately in Phase 3.
- **No general persistent state store (RocksDB / SlateDB)** or online state rescaling in Phase 1.
- **No native Rust Kafka rewrite in Phase 1**: Once the `StreamSource` offset/frontier contract stabilizes in Phase 1, Phase 2 can introduce a pure-Rust Kafka source (e.g., evaluating `rskafka` to avoid bundling C `librdkafka` into `maturin` wheels, since Spark's Kafka source manages partition offsets manually without consumer groups).
- **No `Watermark` idle-partition policy or stream-stream interval joins in Phase 1**.

---

## 5. Proposed Phased PR Breakdown

| PR | Scope | Dependencies |
|---|---|---|
| **PR 1** | **Streaming Progress, `EndOfData` Drain, & Bounded Source Frontier Contract** (`StreamSource` frontier capability + `OutputMode`/retraction plan validation + `StreamingQueryProgress` basics) | Standalone |
| **PR 2** | **Stream-Static Broadcast Hash Join** (`StreamingRewriter` + `StreamStaticHashJoinExec` for insert-only `Inner`/`Left Outer` equi-joins with pinned static snapshot) | PR 1 |
| **PR 3** | **Iceberg Incremental Snapshot Source + `Trigger.AvailableNow` / `Once`** (bounded `(start_snapshot_id, end_snapshot_id]` append-only scan wired into `StreamSource`) | PR 1 (+ Iceberg incremental scan) |
| **PR 4** | **Minimal Epoch Journal + Idempotent Iceberg Streaming Sink** (snapshot-summary epoch dedup + fault-injection recovery test suite) | PR 3 |
| **PR 5** | **`foreachBatch` Sink** (epoch materialization + backpressured Python callback execution) | PR 4 |

---

## 6. Open Questions for Maintainers (`@linhr`, `@lonless9`)

1. **Epoch & `FlowMarker` Contract**: Does mapping Spark `batchId` to `FlowMarker::Checkpoint { id }` (and `Trigger.AvailableNow` to a pinned frontier + final `Checkpoint` + `EndOfData`) align with your long-term vision for Sail's streaming runtime?
2. **Boundary with `#2846`**: Does `#2846` (`crates/sail-delta-lake/src/streaming.rs`) cover only Delta CDC *source* + streaming aggregation, or does it also plan to include a Delta streaming *sink* and checkpoint state persistence? We want to ensure zero duplication.
3. **`OutputMode` & Retraction**: Are you comfortable with Phase 1 enforcing insert-only (`append`) streams at planning time for sinks that don't understand `_retracted`, while leaving retraction-to-upsert/complete adapters to integrate with `#2846`?
4. **Prioritization**: Between **PR 2 (Stream-Static Join)** and **PR 3–4 (`Trigger.AvailableNow` + Iceberg Incremental Source/Sink)**, which would you prefer to review and land first?
