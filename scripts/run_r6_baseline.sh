#!/usr/bin/env bash
set -euo pipefail

BIN="${SAIL_BENCH_BIN:-./target/release/examples/tpc_bench}"
OUT_DIR="${OUT_DIR:-docs/research/results}"
WORKERS="${SAIL_WORKERS:-4}"
SLOTS="${SAIL_SLOTS:-256}"
mkdir -p "$OUT_DIR"

run_cfg() {
    local suite="$1"
    local data_dir="$2"
    local query_dir="$3"
    local timeout_s="$4"
    local name="$5"
    shift 5

    local shuffle_dir="/tmp/sail-r6-${suite}-${name}"
    rm -rf "$shuffle_dir"
    mkdir -p "$shuffle_dir"
    local out_json="${OUT_DIR}/${suite}_${name}.json"
    if [[ "${SKIP_EXISTING:-0}" == "1" && -f "$out_json" ]]; then
        echo "Skipping existing ${out_json}"
        return 0
    fi

    echo ""
    echo "================================================================"
    echo "Running ${suite} | config=${name} (workers=${WORKERS}x${SLOTS}) -> ${out_json}"
    echo "================================================================"
    env \
        SAIL_CLUSTER__WORKER_INITIAL_COUNT="$WORKERS" \
        SAIL_CLUSTER__WORKER_MAX_COUNT="$WORKERS" \
        SAIL_CLUSTER__WORKER_TASK_SLOTS="$SLOTS" \
        SAIL_CLUSTER__SHUFFLE_BACKEND__STORAGE__PATH="file://${shuffle_dir}" \
        "$@" \
        "$BIN" \
        --data-dir "$data_dir" \
        --query-dir "$query_dir" \
        --rounds 1 \
        --timeout-secs "$timeout_s" \
        --out-json "$out_json"
    rm -rf "$shuffle_dir"
}

SUITE="${1:-tpcds}"

if [[ "$SUITE" == "tpcds" ]]; then
    DATA="/usr/local/google/home/warrenzhu/bench-data/tpcds-sf100"
    QDIR="python/pysail/data/tpcds/queries"
    T=120
    run_cfg tpcds_sf100 "$DATA" "$QDIR" "$T" local \
        SAIL_MODE=local
    run_cfg tpcds_sf100 "$DATA" "$QDIR" "$T" A_flight \
        SAIL_MODE=local-process-cluster \
        SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE=flight \
        SAIL_CLUSTER__ADAPTIVE_COALESCE_ENABLED=false \
        SAIL_CLUSTER__ADAPTIVE_SKEW_JOIN_ENABLED=false \
        SAIL_OPTIMIZER__ENABLE_DISTRIBUTED_DYNAMIC_FILTER_PUSHDOWN=false
    run_cfg tpcds_sf100 "$DATA" "$QDIR" "$T" B_storage \
        SAIL_MODE=local-process-cluster \
        SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE=storage \
        SAIL_CLUSTER__ADAPTIVE_COALESCE_ENABLED=false \
        SAIL_CLUSTER__ADAPTIVE_SKEW_JOIN_ENABLED=false \
        SAIL_OPTIMIZER__ENABLE_DISTRIBUTED_DYNAMIC_FILTER_PUSHDOWN=false
    run_cfg tpcds_sf100 "$DATA" "$QDIR" "$T" C_storage_aqe \
        SAIL_MODE=local-process-cluster \
        SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE=storage \
        SAIL_CLUSTER__ADAPTIVE_COALESCE_ENABLED=true \
        SAIL_CLUSTER__ADAPTIVE_SKEW_JOIN_ENABLED=true \
        SAIL_CLUSTER__ADAPTIVE_BROADCAST_JOIN_THRESHOLD_BYTES=33554432 \
        SAIL_OPTIMIZER__ENABLE_DISTRIBUTED_DYNAMIC_FILTER_PUSHDOWN=false
    run_cfg tpcds_sf100 "$DATA" "$QDIR" "$T" D_storage_aqe_dyn \
        SAIL_MODE=local-process-cluster \
        SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE=storage \
        SAIL_CLUSTER__ADAPTIVE_COALESCE_ENABLED=true \
        SAIL_CLUSTER__ADAPTIVE_SKEW_JOIN_ENABLED=true \
        SAIL_CLUSTER__ADAPTIVE_BROADCAST_JOIN_THRESHOLD_BYTES=33554432 \
        SAIL_OPTIMIZER__ENABLE_DISTRIBUTED_DYNAMIC_FILTER_PUSHDOWN=true
    run_cfg tpcds_sf100 "$DATA" "$QDIR" "$T" F_flight_dyn \
        SAIL_MODE=local-process-cluster \
        SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE=flight \
        SAIL_CLUSTER__ADAPTIVE_COALESCE_ENABLED=false \
        SAIL_CLUSTER__ADAPTIVE_SKEW_JOIN_ENABLED=false \
        SAIL_OPTIMIZER__ENABLE_DISTRIBUTED_DYNAMIC_FILTER_PUSHDOWN=true
elif [[ "$SUITE" == "tpch" ]]; then
    DATA="/usr/local/google/home/warrenzhu/bench-data/tpch-sf1000"
    QDIR="python/pysail/data/tpch/queries"
    T=600
    SPILL_DIR="/tmp/sail-tpch-spill"
    rm -rf "$SPILL_DIR" && mkdir -p "$SPILL_DIR"
    run_cfg tpch_sf1000 "$DATA" "$QDIR" "$T" local \
        SAIL_MODE=local \
        SAIL_RUNTIME__MEMORY_POOL__TYPE=fair \
        SAIL_RUNTIME__MEMORY_POOL__FAIR__MAX_SIZE=85899345920 \
        SAIL_RUNTIME__TEMPORARY_FILES__PATHS="[\"${SPILL_DIR}\"]" \
        SAIL_RUNTIME__TEMPORARY_FILES__MAX_SIZE=549755813888
    rm -rf "$SPILL_DIR" && mkdir -p "$SPILL_DIR"
    run_cfg tpch_sf1000 "$DATA" "$QDIR" "$T" A_flight \
        SAIL_MODE=local-process-cluster \
        SAIL_CLUSTER__SHUFFLE_BACKEND__TYPE=flight \
        SAIL_CLUSTER__ADAPTIVE_COALESCE_ENABLED=false \
        SAIL_CLUSTER__ADAPTIVE_SKEW_JOIN_ENABLED=false \
        SAIL_OPTIMIZER__ENABLE_DISTRIBUTED_DYNAMIC_FILTER_PUSHDOWN=false \
        SAIL_RUNTIME__MEMORY_POOL__TYPE=fair \
        SAIL_RUNTIME__MEMORY_POOL__FAIR__MAX_SIZE=21474836480 \
        SAIL_CLUSTER__TASK_STREAM_MEMORY_LIMIT=4294967296 \
        SAIL_RUNTIME__TEMPORARY_FILES__PATHS="[\"${SPILL_DIR}\"]" \
        SAIL_RUNTIME__TEMPORARY_FILES__MAX_SIZE=549755813888
    rm -rf "$SPILL_DIR"
else
    echo "Unknown suite: $SUITE (use tpcds or tpch)"
    exit 1
fi
