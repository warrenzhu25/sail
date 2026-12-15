// SPDX-License-Identifier: Apache-2.0

//! Native Rust TPC-H / TPC-DS benchmark runner exercising Sail's full SQL
//! planning and distributed execution stack (`local`, `local-cluster`,
//! `local-process-cluster`) controlled via standard `SAIL_*` environment
//! variables (`AppConfig::load()`).
//!
//! When invoked with `worker` as the first argument, this binary acts as a Sail
//! worker process so `SAIL_MODE=local-process-cluster` spawns workers from the
//! exact same compiled binary.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[global_allocator]
static GLOBAL: sail_mimalloc::MiMalloc = sail_mimalloc::MiMalloc;

use futures::StreamExt;
use sail_common::actor::ActorSystem;
use sail_common::config::AppConfig;
use sail_common::runtime::RuntimeManager;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::session::job::JobService;
use sail_flight::session::create_flight_session_manager;
use sail_plan::config::PlanConfig;
use sail_plan::resolve_and_execute_plan;
use sail_session::session_factory::{SessionFactory, WorkerSessionFactory};
use sail_sql_analyzer::parser::parse_one_statement;
use sail_sql_analyzer::statement::from_ast_statement;
use sail_telemetry::telemetry::{init_telemetry, shutdown_telemetry};
use sail_telemetry::{ResourceKind, ResourceOptions};

struct Args {
    data_dir: PathBuf,
    query_dir: PathBuf,
    queries: Option<HashSet<String>>,
    rounds: usize,
    warmup: usize,
    timeout_secs: u64,
    out_json: Option<PathBuf>,
}

fn parse_args() -> Result<Args, String> {
    let mut data_dir = None;
    let mut query_dir = None;
    let mut queries = None;
    let mut rounds = 1usize;
    let mut warmup = 0usize;
    let mut timeout_secs = 300u64;
    let mut out_json = None;

    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--data-dir" => data_dir = Some(PathBuf::from(it.next().ok_or("missing --data-dir")?)),
            "--query-dir" => {
                query_dir = Some(PathBuf::from(it.next().ok_or("missing --query-dir")?))
            }
            "--queries" => {
                let raw = it.next().ok_or("missing --queries")?;
                let set: HashSet<String> = raw
                    .split(',')
                    .map(|s| s.trim().to_ascii_lowercase())
                    .filter(|s| !s.is_empty())
                    .collect();
                queries = Some(set);
            }
            "--rounds" => {
                rounds = it
                    .next()
                    .ok_or("missing --rounds")?
                    .parse()
                    .map_err(|e| format!("invalid --rounds: {e}"))?;
            }
            "--warmup" => {
                warmup = it
                    .next()
                    .ok_or("missing --warmup")?
                    .parse()
                    .map_err(|e| format!("invalid --warmup: {e}"))?;
            }
            "--timeout-secs" => {
                timeout_secs = it
                    .next()
                    .ok_or("missing --timeout-secs")?
                    .parse()
                    .map_err(|e| format!("invalid --timeout-secs: {e}"))?;
            }
            "--out-json" => {
                out_json = Some(PathBuf::from(it.next().ok_or("missing --out-json")?));
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    Ok(Args {
        data_dir: data_dir.ok_or("required: --data-dir <path>")?,
        query_dir: query_dir.ok_or("required: --query-dir <path>")?,
        queries,
        rounds: rounds.max(1),
        warmup,
        timeout_secs,
        out_json,
    })
}

/// Splits a SQL file into individual semicolon-delimited statements while
/// respecting single-quoted string literals and `--` line comments.
fn split_sql_statements(sql: &str) -> Vec<String> {
    let mut stmts = Vec::new();
    let mut cur = String::new();
    let mut in_single_quote = false;
    let mut chars = sql.chars().peekable();

    while let Some(c) = chars.next() {
        if !in_single_quote && c == '-' && chars.peek() == Some(&'-') {
            // Skip line comment until newline.
            for ch in chars.by_ref() {
                if ch == '\n' {
                    cur.push('\n');
                    break;
                }
            }
            continue;
        }
        if c == '\'' {
            in_single_quote = !in_single_quote;
            cur.push(c);
            continue;
        }
        if !in_single_quote && c == ';' {
            let trimmed = cur.trim();
            if !trimmed.is_empty() {
                stmts.push(trimmed.to_string());
            }
            cur.clear();
            continue;
        }
        cur.push(c);
    }
    let trimmed = cur.trim();
    if !trimmed.is_empty() {
        stmts.push(trimmed.to_string());
    }
    stmts
}

fn query_sort_key(name: &str) -> (u32, String) {
    let stripped = name.strip_prefix('q').unwrap_or(name);
    let digits: String = stripped.chars().take_while(|c| c.is_ascii_digit()).collect();
    let num = digits.parse::<u32>().unwrap_or(u32::MAX);
    (num, name.to_string())
}

fn load_queries(
    query_dir: &Path,
    filter: &Option<HashSet<String>>,
) -> Result<Vec<(String, String)>, String> {
    let mut items = Vec::new();
    let entries = fs::read_dir(query_dir)
        .map_err(|e| format!("failed to read query dir {}: {e}", query_dir.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| e.to_string())?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) != Some("sql") {
            continue;
        }
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        if let Some(f) = filter
            && !f.contains(&stem)
        {
            continue;
        }
        let sql = fs::read_to_string(&path)
            .map_err(|e| format!("failed to read {}: {e}", path.display()))?;
        items.push((stem, sql));
    }
    items.sort_by(|a, b| query_sort_key(&a.0).cmp(&query_sort_key(&b.0)));
    Ok(items)
}

async fn execute_sql(
    ctx: &datafusion::prelude::SessionContext,
    base_config: &Arc<PlanConfig>,
    sql: &str,
) -> Result<usize, String> {
    let statement = parse_one_statement(sql).map_err(|e| format!("parse error: {e}"))?;
    let plan = from_ast_statement(statement).map_err(|e| format!("plan error: {e}"))?;
    let time_zone = ctx
        .state_ref()
        .read()
        .config()
        .options()
        .execution
        .time_zone
        .clone();
    let config = match time_zone {
        Some(tz) => Arc::new(PlanConfig {
            session_timezone: tz.as_str().into(),
            ..(**base_config).clone()
        }),
        None => Arc::clone(base_config),
    };
    let (physical_plan, _) = resolve_and_execute_plan(ctx, config, plan)
        .await
        .map_err(|e| format!("resolve error: {e}"))?;
    let service = ctx
        .extension::<JobService>()
        .map_err(|e| format!("job service missing: {e}"))?;
    let mut stream = service
        .runner()
        .execute(ctx, physical_plan)
        .await
        .map_err(|e| format!("exec error: {e}"))?;
    let mut rows = 0usize;
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(|e| format!("stream error: {e}"))?;
        rows += batch.num_rows();
    }
    Ok(rows)
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn run_worker_mode() -> Result<(), Box<dyn std::error::Error>> {
    let config = Arc::new(AppConfig::load()?);
    let runtime = RuntimeManager::try_new(&config.runtime)?;
    runtime.handle().primary().block_on(async {
        init_telemetry(
            &config.telemetry,
            &config.catalog.system,
            ResourceOptions {
                kind: ResourceKind::Worker,
            },
        )
    })?;
    let session = WorkerSessionFactory::new(config.clone(), runtime.handle()).create(())?;
    runtime
        .handle()
        .primary()
        .block_on(sail_execution::run_worker(
            &config,
            runtime.handle(),
            session,
        ))?;
    shutdown_telemetry();
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    pyo3::Python::initialize();
    if std::env::args().nth(1).as_deref() == Some("worker") {
        return run_worker_mode();
    }

    let args = parse_args().map_err(|e| format!("Argument error: {e}"))?;
    let config = Arc::new(AppConfig::load()?);
    let runtime = RuntimeManager::try_new(&config.runtime)?;

    let queries = load_queries(&args.query_dir, &args.queries)?;
    eprintln!(
        "Sail tpc_bench: mode={:?} shuffle={:?} aqe_coalesce={} aqe_skew={} aqe_bcast={} dynfilter={} workers={} slots={} | {} queries x {} rounds (warmup={})",
        config.mode,
        config.cluster.shuffle_backend,
        config.cluster.adaptive_coalesce_enabled,
        config.cluster.adaptive_skew_join_enabled,
        config.cluster.adaptive_broadcast_join_threshold_bytes,
        config.optimizer.enable_distributed_dynamic_filter_pushdown,
        config.cluster.worker_initial_count,
        config.cluster.worker_task_slots,
        queries.len(),
        args.rounds,
        args.warmup,
    );

    let handle = runtime.handle();
    let result: Result<(), Box<dyn std::error::Error>> = handle.primary().block_on(async {
        init_telemetry(
            &config.telemetry,
            &config.catalog.system,
            ResourceOptions {
                kind: ResourceKind::Server,
            },
        )?;
        let mut system = ActorSystem::new();
        let session_manager =
            create_flight_session_manager(config.clone(), runtime.handle(), &mut system).await?;
        let ctx = session_manager
            .get_or_create_session_context("bench-session".to_string(), "bench-user".to_string())
            .await?;
        let plan_config = Arc::new(PlanConfig::default());

        // Register every table directory in `--data-dir` as an external Parquet table.
        let mut tables = Vec::new();
        for entry in fs::read_dir(&args.data_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                if let Some(name) = path.file_name().and_then(|s| s.to_str()) {
                    tables.push((name.to_string(), path));
                }
            }
        }
        tables.sort_by(|a, b| a.0.cmp(&b.0));
        for (name, path) in &tables {
            let loc = format!("{}/", path.display());
            let ddl = format!(
                "CREATE EXTERNAL TABLE {name} STORED AS PARQUET LOCATION '{}'",
                loc.replace('\'', "''")
            );
            execute_sql(&ctx, &plan_config, &ddl)
                .await
                .map_err(|e| format!("failed to register table {name}: {e}"))?;
        }
        eprintln!("Registered {} tables from {}", tables.len(), args.data_dir.display());

        let mut json_entries = Vec::new();
        let mut passed = 0usize;
        let mut failed = 0usize;
        let mut total_median_ms = 0.0f64;
        let mut log_sum = 0.0f64;

        for (qname, sql) in &queries {
            let stmts = split_sql_statements(sql);
            let mut round_times_ms = Vec::new();
            let mut last_rows = 0usize;
            let mut err_msg: Option<String> = None;

            for r in 0..(args.warmup + args.rounds) {
                let start = Instant::now();
                let fut = async {
                    let mut rows = 0usize;
                    for stmt in &stmts {
                        let n = execute_sql(&ctx, &plan_config, stmt).await?;
                        if !stmt.to_ascii_lowercase().starts_with("create ")
                            && !stmt.to_ascii_lowercase().starts_with("drop ")
                        {
                            rows = n;
                        }
                    }
                    Ok::<usize, String>(rows)
                };
                match tokio::time::timeout(Duration::from_secs(args.timeout_secs), fut).await {
                    Ok(Ok(rows)) => {
                        let ms = start.elapsed().as_secs_f64() * 1000.0;
                        last_rows = rows;
                        if r >= args.warmup {
                            round_times_ms.push(ms);
                        }
                    }
                    Ok(Err(e)) => {
                        err_msg = Some(e);
                        break;
                    }
                    Err(_) => {
                        err_msg = Some(format!("timeout after {}s", args.timeout_secs));
                        break;
                    }
                }
            }

            if let Some(err) = err_msg {
                failed += 1;
                eprintln!("  [{qname:>5}] FAIL: {err}");
                json_entries.push(format!(
                    "    {{\"query\": {}, \"status\": \"error\", \"error\": {}}}",
                    json_escape(qname),
                    json_escape(&err),
                ));
            } else {
                passed += 1;
                round_times_ms.sort_by(|a, b| a.total_cmp(b));
                let med = round_times_ms[round_times_ms.len() / 2];
                total_median_ms += med;
                log_sum += med.max(0.001).ln();
                eprintln!(
                    "  [{qname:>5}] OK   {:>8.1} ms | rows={last_rows}",
                    med
                );
                let times_str = round_times_ms
                    .iter()
                    .map(|v| format!("{v:.2}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                json_entries.push(format!(
                    "    {{\"query\": {}, \"status\": \"ok\", \"median_ms\": {:.2}, \"rows\": {}, \"rounds_ms\": [{}]}}",
                    json_escape(qname),
                    med,
                    last_rows,
                    times_str,
                ));
            }
        }

        let geomean_ms = if passed > 0 {
            (log_sum / passed as f64).exp()
        } else {
            0.0
        };
        eprintln!(
            "\nSUMMARY: passed={passed}/{} failed={failed} total={:.2}s geomean={:.1}ms",
            queries.len(),
            total_median_ms / 1000.0,
            geomean_ms
        );

        if let Some(out_path) = &args.out_json {
            if let Some(parent) = out_path.parent() {
                fs::create_dir_all(parent)?;
            }
            let json = format!(
                "{{\n  \"mode\": {:?},\n  \"passed\": {},\n  \"failed\": {},\n  \"total_median_ms\": {:.2},\n  \"geomean_ms\": {:.2},\n  \"queries\": [\n{}\n  ]\n}}\n",
                format!("{:?}", config.mode),
                passed,
                failed,
                total_median_ms,
                geomean_ms,
                json_entries.join(",\n"),
            );
            fs::write(out_path, json)?;
            eprintln!("Wrote JSON results to {}", out_path.display());
        }

        drop(ctx);
        drop(session_manager);
        // Shut down cleanly.
        let _ = tokio::time::timeout(Duration::from_secs(5), system.join()).await;
        Ok(())
    });

    shutdown_telemetry();
    result
}
