// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchemaRef, NullEquality, Result, TableReference};
use datafusion_expr::expr::{AggregateFunction, Alias, Cast};
use datafusion_expr::logical_plan::{
    Aggregate, Filter, Join, Projection, SubqueryAlias, TableScan, build_join_schema,
};
use datafusion_expr::{Expr, JoinType, LogicalPlan, TableSource};

/// Eliminates a redundant self-join scan when an outer `Aggregate` joins a relation `O` with a
/// `TableScan(L)` on `outer_k = L.k`, where `O` is already `LeftSemi`-joined with an aggregate
/// subquery `T = Filter(HAVING, Aggregate(L, group_by=[L.k], aggr=[...]))` on the same key and
/// `outer_agg` only consumes `L` via matching decomposable aggregates (`SUM`, `MIN`, `MAX`).
///
/// For example, in TPC-H Q18:
/// ```text
/// Aggregate(group_by=[c_name, ..., o_orderkey], aggr=[SUM(l_quantity)])
///   InnerJoin(o_orderkey = l_orderkey)
///     InnerJoin(c_custkey = o_custkey)
///       customer
///       LeftSemiJoin(o_orderkey = sub.l_orderkey)
///         orders
///         Filter(SUM(l_quantity) > 313)
///           Aggregate(group_by=[l_orderkey], aggr=[SUM(l_quantity)])
///             lineitem
///     lineitem
/// ```
/// Because `sub.l_orderkey` is unique in `T` (single `GROUP BY` key), turning the `LeftSemiJoin`
/// into an `InnerJoin` carrying `T`'s pre-aggregated `SUM(l_quantity)` and dropping the outer
/// `InnerJoin(..., lineitem)` is mathematically exact (even if `o_orderkey` has duplicates or
/// `l_quantity` contains NULLs) and eliminates an entire redundant scan of `lineitem`.
#[derive(Debug, Default)]
pub struct ReuseSemiJoinAggregate;

#[derive(Clone)]
struct ScanInfo {
    table_name: TableReference,
    source: Arc<dyn TableSource>,
    filters: Vec<Expr>,
    /// Maps output column of the peeled scan subtree -> underlying `TableScan` column name.
    col_map: HashMap<Column, String>,
}

/// Traces a pure scan subtree (`SubqueryAlias` / column-only `Projection` / `TableScan`) back to
/// its underlying `TableScan`, returning the table identity, pushed filters, and output-to-base
/// column mapping.
fn extract_scan_info(plan: &LogicalPlan) -> Option<ScanInfo> {
    match plan {
        LogicalPlan::TableScan(TableScan {
            table_name,
            source,
            filters,
            fetch: None,
            projected_schema,
            ..
        }) => {
            let mut col_map = HashMap::new();
            for (qual, field) in projected_schema.iter() {
                let col = Column::new(qual.cloned(), field.name());
                col_map.insert(col, field.name().clone());
            }
            Some(ScanInfo {
                table_name: table_name.clone(),
                source: Arc::clone(source),
                filters: filters.clone(),
                col_map,
            })
        }
        LogicalPlan::SubqueryAlias(SubqueryAlias {
            input,
            alias,
            schema,
            ..
        }) => {
            let inner = extract_scan_info(input)?;
            let mut col_map = HashMap::new();
            for ((_, out_field), (in_qual, in_field)) in schema.iter().zip(input.schema().iter()) {
                let in_col = Column::new(in_qual.cloned(), in_field.name());
                if let Some(base_name) = inner.col_map.get(&in_col) {
                    col_map.insert(
                        Column::new(Some(alias.clone()), out_field.name()),
                        base_name.clone(),
                    );
                }
            }
            Some(ScanInfo {
                table_name: inner.table_name,
                source: inner.source,
                filters: inner.filters,
                col_map,
            })
        }
        LogicalPlan::Projection(Projection {
            expr,
            input,
            schema,
            ..
        }) => {
            let inner = extract_scan_info(input)?;
            let mut col_map = HashMap::new();
            for (e, (out_qual, out_field)) in expr.iter().zip(schema.iter()) {
                let raw = peel_alias(e);
                if let Expr::Column(in_col) = raw
                    && let Some(base_name) = lookup_col(&inner.col_map, in_col)
                {
                    col_map.insert(
                        Column::new(out_qual.cloned(), out_field.name()),
                        base_name.clone(),
                    );
                }
            }
            Some(ScanInfo {
                table_name: inner.table_name,
                source: inner.source,
                filters: inner.filters,
                col_map,
            })
        }
        _ => None,
    }
}

/// Checks if two scans refer to the same underlying table snapshot and pushed filters.
fn scans_match(a: &ScanInfo, b: &ScanInfo) -> bool {
    a.table_name == b.table_name
        && a.filters == b.filters
        && (Arc::ptr_eq(&a.source, &b.source)
            || (a.source.table_type() == b.source.table_type()
                && a.source.schema() == b.source.schema()))
}

/// Returns `true` if `expr` is a duplicate-insensitive aggregate (`MIN`, `MAX`, or any `DISTINCT`
/// aggregate without `FILTER`/`ORDER BY`), whose value is unaffected when eliminating a 1:N join.
fn is_duplicate_insensitive_agg(expr: &Expr) -> bool {
    let Expr::AggregateFunction(AggregateFunction { func, params }) = peel_alias(expr) else {
        return false;
    };
    if params.filter.is_some()
        || !params.order_by.is_empty()
        || params.null_treatment.is_some()
    {
        return false;
    }
    params.distinct || matches!(func.name().to_ascii_lowercase().as_str(), "min" | "max")
}

fn peel_alias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(Alias { expr: inner, .. }) = expr {
        expr = inner.as_ref();
    }
    expr
}

fn lookup_col<'a, V>(map: &'a HashMap<Column, V>, col: &Column) -> Option<&'a V> {
    if let Some(v) = map.get(col) {
        return Some(v);
    }
    if col.relation.is_none() {
        let mut matches = map.iter().filter(|(k, _)| k.name == col.name);
        let first = matches.next()?;
        if matches.next().is_none() {
            return Some(first.1);
        }
    }
    None
}

/// Checks if `expr` is a simple decomposable aggregate (`sum`, `min`, `max`) over a single column
/// with no `DISTINCT`, `FILTER`, `ORDER BY`, or `NULL` treatment modifiers.
fn as_decomposable_col_agg(expr: &Expr) -> Option<(String, Column)> {
    let Expr::AggregateFunction(AggregateFunction { func, params }) = peel_alias(expr) else {
        return None;
    };
    let name = func.name().to_ascii_lowercase();
    if !matches!(name.as_str(), "sum" | "min" | "max") {
        return None;
    }
    if params.distinct
        || params.filter.is_some()
        || !params.order_by.is_empty()
        || params.null_treatment.is_some()
        || params.args.len() != 1
    {
        return None;
    }
    let Expr::Column(col) = peel_alias(&params.args[0]) else {
        return None;
    };
    Some((name, col.clone()))
}

/// Describes a needed aggregate `(func_name, base_scan_col_name)` that must be satisfied by the
/// inner `LeftSemi` aggregate subquery.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct NeededAgg {
    func_name: String,
    base_col: String,
}

/// Inspects a `LeftSemi` right-hand subtree (`SubqueryAlias` / `Projection` / `Filter` /
/// `Aggregate` over `TableScan`) to check whether it aggregates the exact same scan & key and
/// already computes every aggregate in `needed`.
///
/// If it matches, returns a rewritten right-hand `LogicalPlan` whose output schema is strictly
/// `[__semi_key, __semi_agg_0, __semi_agg_1, ...]` with guaranteed-fresh column names.
fn try_rewrite_semi_right(
    plan: &LogicalPlan,
    semi_r_key: &Column,
    target_scan: &ScanInfo,
    target_key_base: &str,
    needed: &[NeededAgg],
    key_alias: &str,
    agg_aliases: &[String],
) -> Result<Option<LogicalPlan>> {
    // Peel `SubqueryAlias` and column-only `Projection`s down to `Filter` / `Aggregate`,
    // tracking `semi_r_key` down to the `Filter`/`Aggregate` schema.
    let mut cur = plan;
    let mut cur_key = semi_r_key.clone();
    loop {
        match cur {
            LogicalPlan::SubqueryAlias(SubqueryAlias {
                input,
                alias,
                schema,
                ..
            }) => {
                let idx = schema.index_of_column(&cur_key).ok();
                let Some(idx) = idx else {
                    return Ok(None);
                };
                let (in_qual, in_field) = input.schema().qualified_field(idx);
                if cur_key.relation.as_ref().is_some_and(|r| r != alias) {
                    return Ok(None);
                }
                cur_key = Column::new(in_qual.cloned(), in_field.name());
                cur = input.as_ref();
            }
            LogicalPlan::Projection(Projection {
                expr,
                input,
                schema,
                ..
            }) => {
                let Ok(idx) = schema.index_of_column(&cur_key) else {
                    return Ok(None);
                };
                let Expr::Column(in_col) = peel_alias(&expr[idx]) else {
                    return Ok(None);
                };
                cur_key = in_col.clone();
                cur = input.as_ref();
            }
            _ => break,
        }
    }

    // Optional `Filter` (HAVING) directly above `Aggregate`.
    let agg_node = match cur {
        LogicalPlan::Filter(Filter { input, .. }) => input.as_ref(),
        other => other,
    };
    let LogicalPlan::Aggregate(inner_agg) = agg_node else {
        return Ok(None);
    };

    // Single `GROUP BY` key guarantees uniqueness of the key column in `inner_agg`.
    if inner_agg.group_expr.len() != 1 {
        return Ok(None);
    }
    let Expr::Column(inner_key_col) = peel_alias(&inner_agg.group_expr[0]) else {
        return Ok(None);
    };
    let Some(inner_scan) = extract_scan_info(inner_agg.input.as_ref()) else {
        return Ok(None);
    };
    if !scans_match(&inner_scan, target_scan) {
        return Ok(None);
    }
    let Some(inner_key_base) = lookup_col(&inner_scan.col_map, inner_key_col) else {
        return Ok(None);
    };
    if inner_key_base != target_key_base {
        return Ok(None);
    }

    // Verify `cur_key` refers to `inner_agg`'s single group-by output column (index 0).
    let Ok(cur_key_idx) = cur.schema().index_of_column(&cur_key) else {
        return Ok(None);
    };
    if cur_key_idx != 0 {
        return Ok(None);
    }

    // Match every `NeededAgg` to an existing aggregate expression in `inner_agg.aggr_expr`.
    let mut matched_indices = Vec::with_capacity(needed.len());
    for req in needed {
        let mut found = None;
        for (i, aggr_expr) in inner_agg.aggr_expr.iter().enumerate() {
            if let Some((func_name, col)) = as_decomposable_col_agg(aggr_expr)
                && func_name == req.func_name
                && lookup_col(&inner_scan.col_map, &col).is_some_and(|b| b == &req.base_col)
            {
                found = Some(inner_agg.group_expr.len() + i);
                break;
            }
        }
        let Some(out_idx) = found else {
            return Ok(None);
        };
        matched_indices.push(out_idx);
    }

    // Build a clean `Projection` directly on top of `cur` (`Filter(HAVING)` or `Aggregate`)
    // exposing ONLY `[key AS key_alias, agg_0 AS agg_aliases[0], ...]`.
    let cur_schema = cur.schema();
    let mut proj_exprs = Vec::with_capacity(1 + matched_indices.len());
    let (k_qual, k_field) = cur_schema.qualified_field(0);
    proj_exprs.push(Expr::Column(Column::new(k_qual.cloned(), k_field.name())).alias(key_alias));
    for (&out_idx, alias) in matched_indices.iter().zip(agg_aliases.iter()) {
        let (a_qual, a_field) = cur_schema.qualified_field(out_idx);
        proj_exprs.push(Expr::Column(Column::new(a_qual.cloned(), a_field.name())).alias(alias));
    }
    let Ok(proj) = Projection::try_new(proj_exprs, Arc::new(cur.clone())) else {
        return Ok(None);
    };
    Ok(Some(LogicalPlan::Projection(proj)))
}

/// Recursively searches `plan` (traversing only `Inner`/`LeftSemi` joins, `Projection`, and
/// `Filter` so every surviving row is strictly filtered by the `LeftSemi` join) for a matching
/// `LeftSemi` join on `target_outer_key`, converts it to an `Inner` join carrying `agg_aliases`,
/// and propagates `agg_aliases` back up to `plan`'s root.
fn rewrite_left_tree(
    plan: &LogicalPlan,
    target_outer_key: &Column,
    target_scan: &ScanInfo,
    target_key_base: &str,
    needed: &[NeededAgg],
    key_alias: &str,
    agg_aliases: &[String],
) -> Result<Option<LogicalPlan>> {
    match plan {
        LogicalPlan::Join(join)
            if join.join_type == JoinType::LeftSemi
                && join.null_equality == NullEquality::NullEqualsNothing
                && !join.null_aware
                && join.filter.is_none()
                && join.on.len() == 1 =>
        {
            let (l_expr, r_expr) = &join.on[0];
            if let (Expr::Column(l_col), Expr::Column(r_col)) =
                (peel_alias(l_expr), peel_alias(r_expr))
                && columns_match(join.left.schema(), l_col, target_outer_key)
                && let Some(new_right) = try_rewrite_semi_right(
                    join.right.as_ref(),
                    r_col,
                    target_scan,
                    target_key_base,
                    needed,
                    key_alias,
                    agg_aliases,
                )?
            {
                let new_schema = build_join_schema(
                    join.left.schema(),
                    new_right.schema(),
                    &JoinType::Inner,
                )?;
                let new_join = Join {
                    left: Arc::clone(&join.left),
                    right: Arc::new(new_right),
                    on: vec![(l_expr.clone(), Expr::Column(Column::from_name(key_alias)))],
                    filter: None,
                    join_type: JoinType::Inner,
                    schema: Arc::new(new_schema),
                    ..join.clone()
                };
                return Ok(Some(LogicalPlan::Join(new_join)));
            }
            // Otherwise recurse into `join.left` (another `LeftSemi` might sit underneath).
            if let Some(new_left) = rewrite_left_tree(
                join.left.as_ref(),
                target_outer_key,
                target_scan,
                target_key_base,
                needed,
                key_alias,
                agg_aliases,
            )? {
                let new_schema =
                    build_join_schema(new_left.schema(), join.right.schema(), &join.join_type)?;
                return Ok(Some(LogicalPlan::Join(Join {
                    left: Arc::new(new_left),
                    schema: Arc::new(new_schema),
                    ..join.clone()
                })));
            }
            Ok(None)
        }
        LogicalPlan::Join(join) if join.join_type == JoinType::Inner => {
            if join.left.schema().has_column(target_outer_key)
                && let Some(new_left) = rewrite_left_tree(
                    join.left.as_ref(),
                    target_outer_key,
                    target_scan,
                    target_key_base,
                    needed,
                    key_alias,
                    agg_aliases,
                )?
            {
                let new_schema =
                    build_join_schema(new_left.schema(), join.right.schema(), &JoinType::Inner)?;
                return Ok(Some(LogicalPlan::Join(Join {
                    left: Arc::new(new_left),
                    schema: Arc::new(new_schema),
                    ..join.clone()
                })));
            }
            if join.right.schema().has_column(target_outer_key)
                && let Some(new_right) = rewrite_left_tree(
                    join.right.as_ref(),
                    target_outer_key,
                    target_scan,
                    target_key_base,
                    needed,
                    key_alias,
                    agg_aliases,
                )?
            {
                let new_schema =
                    build_join_schema(join.left.schema(), new_right.schema(), &JoinType::Inner)?;
                return Ok(Some(LogicalPlan::Join(Join {
                    right: Arc::new(new_right),
                    schema: Arc::new(new_schema),
                    ..join.clone()
                })));
            }
            Ok(None)
        }
        LogicalPlan::Filter(filter) => {
            let Some(new_input) = rewrite_left_tree(
                filter.input.as_ref(),
                target_outer_key,
                target_scan,
                target_key_base,
                needed,
                key_alias,
                agg_aliases,
            )?
            else {
                return Ok(None);
            };
            Ok(Some(LogicalPlan::Filter(Filter::try_new(
                filter.predicate.clone(),
                Arc::new(new_input),
            )?)))
        }
        LogicalPlan::Projection(proj) => {
            let Ok(idx) = proj.schema.index_of_column(target_outer_key) else {
                return Ok(None);
            };
            let Expr::Column(in_key) = peel_alias(&proj.expr[idx]) else {
                return Ok(None);
            };
            let Some(new_input) = rewrite_left_tree(
                proj.input.as_ref(),
                in_key,
                target_scan,
                target_key_base,
                needed,
                key_alias,
                agg_aliases,
            )?
            else {
                return Ok(None);
            };
            let mut new_exprs = proj.expr.clone();
            for alias in agg_aliases {
                new_exprs.push(Expr::Column(Column::from_name(alias)));
            }
            Ok(Some(LogicalPlan::Projection(Projection::try_new(
                new_exprs,
                Arc::new(new_input),
            )?)))
        }
        _ => Ok(None),
    }
}

fn columns_match(schema: &DFSchemaRef, a: &Column, b: &Column) -> bool {
    match (schema.index_of_column(a), schema.index_of_column(b)) {
        (Ok(ia), Ok(ib)) => ia == ib,
        _ => false,
    }
}

fn fresh_prefix(plan: &LogicalPlan) -> String {
    let mut existing: HashSet<String> = HashSet::new();
    let _ = plan.apply(|node| {
        for f in node.schema().fields() {
            existing.insert(f.name().clone());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    let mut n = 0usize;
    loop {
        let prefix = format!("__semi_agg_{n}");
        if !existing.iter().any(|name| name.starts_with(&prefix)) {
            return prefix;
        }
        n += 1;
    }
}

fn try_rewrite_aggregate(agg: &Aggregate) -> Result<Option<LogicalPlan>> {
    // Allow an optional column-only `Projection` between `outer_agg` and `outer_join`.
    let (intervening_proj, join_plan) = match agg.input.as_ref() {
        LogicalPlan::Projection(proj) => (Some(proj), proj.input.as_ref()),
        other => (None, other),
    };
    let LogicalPlan::Join(outer_join) = join_plan else {
        return Ok(None);
    };
    if outer_join.join_type != JoinType::Inner
        || outer_join.null_equality != NullEquality::NullEqualsNothing
        || outer_join.filter.is_some()
        || outer_join.on.len() != 1
    {
        return Ok(None);
    }

    // Build column map from `agg.input` schema -> `outer_join` schema.
    let mut agg_in_to_join: HashMap<Column, Column> = HashMap::new();
    if let Some(proj) = intervening_proj {
        for (e, (out_qual, out_field)) in proj.expr.iter().zip(proj.schema.iter()) {
            let Expr::Column(in_col) = peel_alias(e) else {
                // Non-column expression in intervening projection; skip conservatively.
                return Ok(None);
            };
            agg_in_to_join.insert(
                Column::new(out_qual.cloned(), out_field.name()),
                in_col.clone(),
            );
        }
    }

    let resolve_to_join_col = |col: &Column| -> Option<Column> {
        if intervening_proj.is_some() {
            lookup_col(&agg_in_to_join, col).cloned()
        } else {
            Some(col.clone())
        }
    };

    // Try right side as redundant `TableScan`, then left side.
    let (l_key_expr, r_key_expr) = &outer_join.on[0];
    let (Expr::Column(l_key_col), Expr::Column(r_key_col)) =
        (peel_alias(l_key_expr), peel_alias(r_key_expr))
    else {
        return Ok(None);
    };

    for (other_plan, scan_plan, other_key, scan_key) in [
        (
            outer_join.left.as_ref(),
            outer_join.right.as_ref(),
            l_key_col,
            r_key_col,
        ),
        (
            outer_join.right.as_ref(),
            outer_join.left.as_ref(),
            r_key_col,
            l_key_col,
        ),
    ] {
        let Some(scan_info) = extract_scan_info(scan_plan) else {
            continue;
        };
        let Some(scan_key_base) = lookup_col(&scan_info.col_map, scan_key).cloned() else {
            continue;
        };
        let scan_schema = scan_plan.schema();

        // Check `group_expr`: any column from `scan_plan` must ONLY be `scan_key`.
        let mut group_ok = true;
        for g in &agg.group_expr {
            for col in g.column_refs() {
                let Some(jcol) = resolve_to_join_col(col) else {
                    group_ok = false;
                    break;
                };
                if scan_schema.has_column(&jcol) && !columns_match(scan_schema, &jcol, scan_key) {
                    group_ok = false;
                    break;
                }
            }
            if !group_ok {
                break;
            }
        }
        if !group_ok {
            continue;
        }

        // Check `aggr_expr`: any expression referencing `scan_plan` must be a simple
        // decomposable aggregate (`sum`, `min`, `max`) over a single column of `scan_plan`.
        let mut needed: Vec<NeededAgg> = Vec::new();
        let mut needed_index: HashMap<NeededAgg, usize> = HashMap::new();
        let mut aggr_rewrites: Vec<Option<usize>> = Vec::with_capacity(agg.aggr_expr.len());
        let mut aggr_ok = true;

        for a in &agg.aggr_expr {
            let mut refs_scan = false;
            for col in a.column_refs() {
                let Some(jcol) = resolve_to_join_col(col) else {
                    aggr_ok = false;
                    break;
                };
                if scan_schema.has_column(&jcol) {
                    refs_scan = true;
                }
            }
            if !aggr_ok {
                break;
            }
            if !refs_scan {
                // Eliminating the 1:N join with `L` changes row multiplicity of `other_plan`,
                // so any aggregate not referencing `L` (e.g. `COUNT(*)`, `SUM(o_totalprice)`)
                // is only safe if it is duplicate-insensitive (`MIN`, `MAX`, or `DISTINCT`).
                if !is_duplicate_insensitive_agg(a) {
                    aggr_ok = false;
                    break;
                }
                aggr_rewrites.push(None);
                continue;
            }
            let Some((func_name, arg_col)) = as_decomposable_col_agg(a) else {
                aggr_ok = false;
                break;
            };
            let Some(jcol) = resolve_to_join_col(&arg_col) else {
                aggr_ok = false;
                break;
            };
            let Some(base_col) = lookup_col(&scan_info.col_map, &jcol).cloned() else {
                aggr_ok = false;
                break;
            };
            let req = NeededAgg {
                func_name,
                base_col,
            };
            let idx = *needed_index.entry(req.clone()).or_insert_with(|| {
                let i = needed.len();
                needed.push(req);
                i
            });
            aggr_rewrites.push(Some(idx));
        }
        if !aggr_ok || needed.is_empty() {
            continue;
        }

        let prefix = fresh_prefix(join_plan);
        let key_alias = format!("{prefix}_k");
        let agg_aliases: Vec<String> = (0..needed.len()).map(|i| format!("{prefix}_{i}")).collect();

        let Some(new_other) = rewrite_left_tree(
            other_plan,
            other_key,
            &scan_info,
            &scan_key_base,
            &needed,
            &key_alias,
            &agg_aliases,
        )?
        else {
            continue;
        };

        // Rebuild the input to `outer_agg` (with optional projection preserved for non-scan cols).
        let new_input: LogicalPlan = if let Some(proj) = intervening_proj {
            let mut new_exprs = Vec::new();
            for (e, (out_qual, out_field)) in proj.expr.iter().zip(proj.schema.iter()) {
                let Expr::Column(in_col) = peel_alias(e) else {
                    continue;
                };
                if scan_schema.has_column(in_col) {
                    if columns_match(scan_schema, in_col, scan_key) {
                        new_exprs.push(
                            Expr::Column(other_key.clone())
                                .alias_qualified(out_qual.cloned(), out_field.name()),
                        );
                    }
                } else {
                    new_exprs.push(e.clone());
                }
            }
            for alias in &agg_aliases {
                new_exprs.push(Expr::Column(Column::from_name(alias)));
            }
            LogicalPlan::Projection(Projection::try_new(new_exprs, Arc::new(new_other))?)
        } else {
            new_other
        };

        // Rewrite `group_expr` (replace any reference to `scan_key` with `other_key`).
        let new_group_expr: Vec<Expr> = agg
            .group_expr
            .iter()
            .map(|g| {
                g.clone()
                    .transform(|e| {
                        if let Expr::Column(c) = &e
                            && intervening_proj.is_none()
                            && scan_schema.has_column(c)
                            && columns_match(scan_schema, c, scan_key)
                        {
                            return Ok(Transformed::yes(Expr::Column(other_key.clone())));
                        }
                        Ok(Transformed::no(e))
                    })
                    .map(|t| t.data)
            })
            .collect::<Result<Vec<_>>>()?;

        // Rewrite `aggr_expr` to aggregate the pre-aggregated `__semi_agg_*` columns.
        let mut new_aggr_expr: Vec<Expr> = Vec::with_capacity(agg.aggr_expr.len());
        for (orig_expr, rewrite_idx) in agg.aggr_expr.iter().zip(aggr_rewrites.iter()) {
            let Some(&idx) = rewrite_idx.as_ref() else {
                new_aggr_expr.push(orig_expr.clone());
                continue;
            };
            let Expr::AggregateFunction(af) = peel_alias(orig_expr) else {
                return Ok(None);
            };
            let mut new_params = af.params.clone();
            new_params.args = vec![Expr::Column(Column::from_name(&agg_aliases[idx]))];
            let new_af = Expr::AggregateFunction(AggregateFunction {
                func: Arc::clone(&af.func),
                params: new_params,
            });
            // Preserve the exact original output column name.
            let orig_name = orig_expr.schema_name().to_string();
            let rewritten = match orig_expr {
                Expr::Alias(Alias {
                    relation, name, ..
                }) => new_af.alias_qualified(relation.clone(), name.clone()),
                _ => new_af.alias(orig_name),
            };
            new_aggr_expr.push(rewritten);
        }

        let Ok(new_agg) = Aggregate::try_new(Arc::new(new_input), new_group_expr, new_aggr_expr)
        else {
            continue;
        };

        // Ensure 100% schema invariance (including nullability, metadata, and Decimal precision).
        let orig_schema = &agg.schema;
        let new_schema = &new_agg.schema;
        if orig_schema.fields().len() != new_schema.fields().len() {
            continue;
        }
        let compat_nullability_and_meta = orig_schema
            .iter()
            .zip(new_schema.iter())
            .all(|((_, of), (_, nf))| {
                of.is_nullable() == nf.is_nullable() && of.metadata() == nf.metadata()
            });
        if !compat_nullability_and_meta {
            continue;
        }
        let needs_cast_or_rename = orig_schema
            .iter()
            .zip(new_schema.iter())
            .any(|((oq, of), (nq, nf))| {
                oq != nq || of.name() != nf.name() || of.data_type() != nf.data_type()
            });
        if !needs_cast_or_rename {
            return Ok(Some(LogicalPlan::Aggregate(new_agg)));
        }
        let proj_exprs: Vec<Expr> = orig_schema
            .iter()
            .zip(new_schema.iter())
            .map(|((oq, of), (nq, nf))| {
                let col_expr = Expr::Column(Column::new(nq.cloned(), nf.name()));
                let typed = if of.data_type() != nf.data_type() {
                    Expr::Cast(Cast::new(Box::new(col_expr), of.data_type().clone()))
                } else {
                    col_expr
                };
                typed.alias_qualified(oq.cloned(), of.name())
            })
            .collect();
        let Ok(wrapped) = Projection::try_new(proj_exprs, Arc::new(LogicalPlan::Aggregate(new_agg)))
        else {
            continue;
        };
        return Ok(Some(LogicalPlan::Projection(wrapped)));
    }

    Ok(None)
}

impl OptimizerRule for ReuseSemiJoinAggregate {
    fn name(&self) -> &str {
        "reuse_semi_join_aggregate"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Aggregate(agg) = plan else {
            return Ok(Transformed::no(plan));
        };
        match try_rewrite_aggregate(&agg)? {
            Some(rewritten) => Ok(Transformed::yes(rewritten)),
            None => Ok(Transformed::no(LogicalPlan::Aggregate(agg))),
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::functions_aggregate::expr_fn::{max, sum};
    use datafusion::optimizer::OptimizerContext;
    use datafusion_expr::{LogicalPlanBuilder, col, lit, table_scan};

    use super::*;

    fn scan(name: &str, cols: &[(&str, DataType)]) -> Result<LogicalPlan> {
        let fields: Vec<Field> = cols
            .iter()
            .map(|(n, dt)| Field::new(*n, dt.clone(), false))
            .collect();
        table_scan(Some(name), &Schema::new(fields), None)?.build()
    }

    fn apply_rule(plan: LogicalPlan) -> Result<LogicalPlan> {
        let rule = ReuseSemiJoinAggregate;
        let config = OptimizerContext::new();
        plan.transform_up(|p| rule.rewrite(p, &config))
            .map(|t| t.data)
    }

    fn count_table_scans(plan: &LogicalPlan, table: &str) -> usize {
        let mut count = 0;
        let _ = plan.apply(|node| {
            if let LogicalPlan::TableScan(ts) = node
                && ts.table_name.table() == table
            {
                count += 1;
            }
            Ok(datafusion_common::tree_node::TreeNodeRecursion::Continue)
        });
        count
    }

    #[test]
    fn eliminates_redundant_lineitem_scan_in_tpch_q18_shape() -> Result<()> {
        let customer = scan(
            "customer",
            &[("c_custkey", DataType::Int64), ("c_name", DataType::Utf8)],
        )?;
        let orders = scan(
            "orders",
            &[
                ("o_orderkey", DataType::Int64),
                ("o_custkey", DataType::Int64),
                ("o_totalprice", DataType::Decimal128(15, 2)),
            ],
        )?;
        let lineitem1 = scan(
            "lineitem",
            &[
                ("l_orderkey", DataType::Int64),
                ("l_quantity", DataType::Decimal128(15, 2)),
            ],
        )?;
        let lineitem2 = scan(
            "lineitem",
            &[
                ("l_orderkey", DataType::Int64),
                ("l_quantity", DataType::Decimal128(15, 2)),
            ],
        )?;

        // Subquery: SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 313
        let sub = LogicalPlanBuilder::from(lineitem1)
            .aggregate(vec![col("l_orderkey")], vec![sum(col("l_quantity"))])?
            .filter(col("sum(lineitem.l_quantity)").gt(lit(313i64)))?
            .project(vec![col("l_orderkey")])?
            .alias("sub")?
            .build()?;

        // customer ⋈ (orders ⋉ sub) ⋈ lineitem
        let o_semi = LogicalPlanBuilder::from(orders)
            .join_with_expr_keys(
                sub,
                JoinType::LeftSemi,
                (vec![col("orders.o_orderkey")], vec![col("sub.l_orderkey")]),
                None,
            )?
            .build()?;
        let c_o = LogicalPlanBuilder::from(customer)
            .join(
                o_semi,
                JoinType::Inner,
                (vec!["c_custkey"], vec!["o_custkey"]),
                None,
            )?
            .build()?;
        let c_o_l = LogicalPlanBuilder::from(c_o)
            .join(
                lineitem2,
                JoinType::Inner,
                (vec!["o_orderkey"], vec!["l_orderkey"]),
                None,
            )?
            .build()?;
        let plan = LogicalPlanBuilder::from(c_o_l)
            .aggregate(
                vec![
                    col("c_name"),
                    col("c_custkey"),
                    col("o_orderkey"),
                    col("o_totalprice"),
                ],
                vec![sum(col("l_quantity"))],
            )?
            .build()?;

        let orig_schema = Arc::clone(plan.schema());
        assert_eq!(count_table_scans(&plan, "lineitem"), 2);

        let optimized = apply_rule(plan)?;
        assert_eq!(
            count_table_scans(&optimized, "lineitem"),
            1,
            "expected redundant outer lineitem scan to be eliminated: {optimized}"
        );
        assert_eq!(
            optimized.schema().fields(),
            orig_schema.fields(),
            "output schema (including Decimal128 precision/scale) must be preserved"
        );
        Ok(())
    }

    #[test]
    fn skips_when_outer_aggregate_differs_from_subquery_aggregate() -> Result<()> {
        let orders = scan("orders", &[("o_orderkey", DataType::Int64)])?;
        let lineitem1 = scan(
            "lineitem",
            &[
                ("l_orderkey", DataType::Int64),
                ("l_quantity", DataType::Int64),
            ],
        )?;
        let lineitem2 = scan(
            "lineitem",
            &[
                ("l_orderkey", DataType::Int64),
                ("l_quantity", DataType::Int64),
            ],
        )?;

        let sub = LogicalPlanBuilder::from(lineitem1)
            .aggregate(vec![col("l_orderkey")], vec![sum(col("l_quantity"))])?
            .filter(col("sum(lineitem.l_quantity)").gt(lit(313i64)))?
            .project(vec![col("l_orderkey")])?
            .alias("sub")?
            .build()?;
        let o_semi = LogicalPlanBuilder::from(orders)
            .join_with_expr_keys(
                sub,
                JoinType::LeftSemi,
                (vec![col("orders.o_orderkey")], vec![col("sub.l_orderkey")]),
                None,
            )?
            .build()?;
        let o_l = LogicalPlanBuilder::from(o_semi)
            .join(
                lineitem2,
                JoinType::Inner,
                (vec!["o_orderkey"], vec!["l_orderkey"]),
                None,
            )?
            .build()?;
        // Outer computes MAX(l_quantity) while subquery computed SUM(l_quantity): must NOT rewrite!
        let plan = LogicalPlanBuilder::from(o_l)
            .aggregate(vec![col("o_orderkey")], vec![max(col("l_quantity"))])?
            .build()?;

        let optimized = apply_rule(plan)?;
        assert_eq!(count_table_scans(&optimized, "lineitem"), 2);
        Ok(())
    }

    #[test]
    fn skips_when_scan_filters_differ_or_non_key_column_referenced() -> Result<()> {
        let orders = scan("orders", &[("o_orderkey", DataType::Int64)])?;
        let li_schema = Schema::new(vec![
            Field::new("l_orderkey", DataType::Int64, false),
            Field::new("l_quantity", DataType::Int64, false),
            Field::new("l_linenumber", DataType::Int64, false),
        ]);
        let li_unfiltered = table_scan(Some("lineitem"), &li_schema, None)?.build()?;
        let mut li_filtered_builder = table_scan(Some("lineitem"), &li_schema, None)?;
        li_filtered_builder = li_filtered_builder.filter(col("l_linenumber").gt(lit(1i64)))?;
        let li_filtered = li_filtered_builder.build()?;

        let sub = LogicalPlanBuilder::from(li_unfiltered.clone())
            .aggregate(vec![col("l_orderkey")], vec![sum(col("l_quantity"))])?
            .filter(col("sum(lineitem.l_quantity)").gt(lit(313i64)))?
            .project(vec![col("l_orderkey")])?
            .alias("sub")?
            .build()?;

        // Case 1: Outer scan has extra filter -> must NOT rewrite.
        let o_semi = LogicalPlanBuilder::from(orders.clone())
            .join_with_expr_keys(
                sub.clone(),
                JoinType::LeftSemi,
                (vec![col("orders.o_orderkey")], vec![col("sub.l_orderkey")]),
                None,
            )?
            .build()?;
        let o_l_filtered = LogicalPlanBuilder::from(o_semi)
            .join(
                li_filtered,
                JoinType::Inner,
                (vec!["o_orderkey"], vec!["l_orderkey"]),
                None,
            )?
            .build()?;
        let plan1 = LogicalPlanBuilder::from(o_l_filtered)
            .aggregate(vec![col("o_orderkey")], vec![sum(col("l_quantity"))])?
            .build()?;
        assert_eq!(count_table_scans(&apply_rule(plan1)?, "lineitem"), 2);

        // Case 2: Outer GROUP BY references non-key column `l_linenumber` -> must NOT rewrite.
        let o_semi2 = LogicalPlanBuilder::from(orders)
            .join_with_expr_keys(
                sub,
                JoinType::LeftSemi,
                (vec![col("orders.o_orderkey")], vec![col("sub.l_orderkey")]),
                None,
            )?
            .build()?;
        let o_l2 = LogicalPlanBuilder::from(o_semi2)
            .join(
                li_unfiltered,
                JoinType::Inner,
                (vec!["o_orderkey"], vec!["l_orderkey"]),
                None,
            )?
            .build()?;
        let plan2 = LogicalPlanBuilder::from(o_l2)
            .aggregate(
                vec![col("o_orderkey"), col("l_linenumber")],
                vec![sum(col("l_quantity"))],
            )?
            .build()?;
        assert_eq!(count_table_scans(&apply_rule(plan2)?, "lineitem"), 2);
        Ok(())
    }

    #[test]
    fn skips_when_outer_has_multiplicity_sensitive_non_scan_aggregate() -> Result<()> {
        use datafusion::functions_aggregate::expr_fn::count;

        let orders = scan(
            "orders",
            &[
                ("o_orderkey", DataType::Int64),
                ("o_totalprice", DataType::Int64),
            ],
        )?;
        let lineitem1 = scan(
            "lineitem",
            &[
                ("l_orderkey", DataType::Int64),
                ("l_quantity", DataType::Int64),
            ],
        )?;
        let lineitem2 = scan(
            "lineitem",
            &[
                ("l_orderkey", DataType::Int64),
                ("l_quantity", DataType::Int64),
            ],
        )?;
        let sub = LogicalPlanBuilder::from(lineitem1)
            .aggregate(vec![col("l_orderkey")], vec![sum(col("l_quantity"))])?
            .filter(col("sum(lineitem.l_quantity)").gt(lit(313i64)))?
            .project(vec![col("l_orderkey")])?
            .alias("sub")?
            .build()?;
        let o_semi = LogicalPlanBuilder::from(orders)
            .join_with_expr_keys(
                sub,
                JoinType::LeftSemi,
                (vec![col("orders.o_orderkey")], vec![col("sub.l_orderkey")]),
                None,
            )?
            .build()?;
        let o_l = LogicalPlanBuilder::from(o_semi)
            .join(
                lineitem2,
                JoinType::Inner,
                (vec!["o_orderkey"], vec!["l_orderkey"]),
                None,
            )?
            .build()?;

        // Case 1: `COUNT(o_orderkey)` changes under 1:N join elimination -> must NOT rewrite.
        let plan_count = LogicalPlanBuilder::from(o_l.clone())
            .aggregate(
                vec![col("o_orderkey")],
                vec![count(col("o_orderkey")), sum(col("l_quantity"))],
            )?
            .build()?;
        assert_eq!(count_table_scans(&apply_rule(plan_count)?, "lineitem"), 2);

        // Case 2: `SUM(o_totalprice)` changes under 1:N join elimination -> must NOT rewrite.
        let plan_sum_outer = LogicalPlanBuilder::from(o_l)
            .aggregate(
                vec![col("o_orderkey")],
                vec![sum(col("o_totalprice")), sum(col("l_quantity"))],
            )?
            .build()?;
        assert_eq!(
            count_table_scans(&apply_rule(plan_sum_outer)?, "lineitem"),
            2
        );
        Ok(())
    }
}
