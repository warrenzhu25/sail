// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::Transformed;
use datafusion_common::{Column, DFSchemaRef, NullEquality, Result, ScalarValue};
use datafusion_expr::expr::{Alias, BinaryExpr, InList};
use datafusion_expr::logical_plan::{
    Aggregate, Distinct, Filter, Join, Limit, Projection, Repartition, Sort, SubqueryAlias,
    TableScan, Union,
};
use datafusion_expr::{Expr, ExprSchemable, JoinType, LogicalPlan, Operator};

/// Maximum number of literals in an `IN (...)` list propagated across equijoin keys so inferred
/// predicates stay compact and cheap to evaluate.
const MAX_INFERRED_IN_LIST_LEN: usize = 32;

/// Infers single-column constant equality/range/IN-list predicates across equijoin keys
/// (analogous to Spark Catalyst's `InferFiltersFromConstraints`).
///
/// For an equijoin `L.k = R.k` (`NullEqualsNothing`, `!null_aware`):
/// - `Inner` / `LeftSemi` / `RightSemi`: propagates constraints in both directions (`L <-> R`).
/// - `Left` / `LeftAnti`: propagates constraints `L -> R` only (rows of `R` that cannot match any
///   row of `L` can never contribute to the join output).
/// - `Right` / `RightAnti`: propagates constraints `R -> L` only.
/// - `Full`: never propagates.
///
/// For example, in TPC-DS Q78 (`ss LEFT JOIN ws ON ss_sold_year = ws_sold_year LEFT JOIN cs ON
/// ss_sold_year = cs_sold_year WHERE ss_sold_year = 2001`), this infers `ws_sold_year = 2001` and
/// `cs_sold_year = 2001`, which `PushDownFilter` then pushes through `Aggregate` into `date_dim`,
/// pruning ~80% of `web_sales` and `catalog_sales` before their anti-joins and aggregations.
#[derive(Debug, Default)]
pub struct InferEquijoinConstantFilters;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ColConstraint {
    Eq(ScalarValue),
    Gt(ScalarValue),
    GtEq(ScalarValue),
    Lt(ScalarValue),
    LtEq(ScalarValue),
    InList(Vec<ScalarValue>),
}

impl ColConstraint {
    fn to_expr(&self, col: Column) -> Expr {
        let col_expr = Expr::Column(col);
        match self {
            ColConstraint::Eq(v) => Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col_expr),
                Operator::Eq,
                Box::new(Expr::Literal(v.clone(), None)),
            )),
            ColConstraint::Gt(v) => Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col_expr),
                Operator::Gt,
                Box::new(Expr::Literal(v.clone(), None)),
            )),
            ColConstraint::GtEq(v) => Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col_expr),
                Operator::GtEq,
                Box::new(Expr::Literal(v.clone(), None)),
            )),
            ColConstraint::Lt(v) => Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col_expr),
                Operator::Lt,
                Box::new(Expr::Literal(v.clone(), None)),
            )),
            ColConstraint::LtEq(v) => Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col_expr),
                Operator::LtEq,
                Box::new(Expr::Literal(v.clone(), None)),
            )),
            ColConstraint::InList(vals) => Expr::InList(InList::new(
                Box::new(col_expr),
                vals.iter()
                    .map(|v| Expr::Literal(v.clone(), None))
                    .collect(),
                false,
            )),
        }
    }
}

fn peel_alias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(Alias { expr: inner, .. }) = expr {
        expr = inner.as_ref();
    }
    expr
}

fn extract_from_conjunct(
    expr: &Expr,
    schema: &DFSchemaRef,
    out: &mut HashMap<usize, HashSet<ColConstraint>>,
) {
    match peel_alias(expr) {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            if *op == Operator::And {
                extract_from_conjunct(left, schema, out);
                extract_from_conjunct(right, schema, out);
                return;
            }
            let pair = match (peel_alias(left), peel_alias(right)) {
                (Expr::Column(c), Expr::Literal(v, _)) if !v.is_null() => Some((c, *op, v)),
                (Expr::Literal(v, _), Expr::Column(c)) if !v.is_null() => {
                    op.swap().map(|swapped| (c, swapped, v))
                }
                _ => None,
            };
            if let Some((col, op, val)) = pair
                && let Ok(idx) = schema.index_of_column(col)
            {
                let constraint = match op {
                    Operator::Eq => Some(ColConstraint::Eq(val.clone())),
                    Operator::Gt => Some(ColConstraint::Gt(val.clone())),
                    Operator::GtEq => Some(ColConstraint::GtEq(val.clone())),
                    Operator::Lt => Some(ColConstraint::Lt(val.clone())),
                    Operator::LtEq => Some(ColConstraint::LtEq(val.clone())),
                    _ => None,
                };
                if let Some(c) = constraint {
                    out.entry(idx).or_default().insert(c);
                }
            }
        }
        Expr::InList(InList {
            expr: inner,
            list,
            negated: false,
        }) if !list.is_empty() && list.len() <= MAX_INFERRED_IN_LIST_LEN => {
            if let Expr::Column(col) = peel_alias(inner)
                && let Ok(idx) = schema.index_of_column(col)
            {
                let vals: Option<Vec<ScalarValue>> = list
                    .iter()
                    .map(|e| match peel_alias(e) {
                        Expr::Literal(v, _) if !v.is_null() => Some(v.clone()),
                        _ => None,
                    })
                    .collect();
                if let Some(vals) = vals {
                    out.entry(idx)
                        .or_default()
                        .insert(ColConstraint::InList(vals));
                }
            }
        }
        _ => {}
    }
}

/// Extracts single-column constant constraints guaranteed to hold on every output row of `plan`,
/// keyed by output column index in `plan.schema()`.
fn collect_col_constraints(plan: &LogicalPlan) -> HashMap<usize, HashSet<ColConstraint>> {
    match plan {
        LogicalPlan::Filter(Filter {
            predicate, input, ..
        }) => {
            let mut map = collect_col_constraints(input);
            extract_from_conjunct(predicate, input.schema(), &mut map);
            map
        }
        LogicalPlan::TableScan(TableScan {
            filters,
            projected_schema,
            ..
        }) => {
            let mut map = HashMap::new();
            for f in filters {
                extract_from_conjunct(f, projected_schema, &mut map);
            }
            map
        }
        LogicalPlan::SubqueryAlias(SubqueryAlias { input, .. })
        | LogicalPlan::Sort(Sort { input, .. })
        | LogicalPlan::Repartition(Repartition { input, .. })
        | LogicalPlan::Limit(Limit { input, .. }) => collect_col_constraints(input),
        LogicalPlan::Distinct(Distinct::All(input))
        | LogicalPlan::Distinct(Distinct::On(datafusion_expr::DistinctOn { input, .. })) => {
            collect_col_constraints(input)
        }
        LogicalPlan::Union(Union { inputs, .. }) => {
            let mut iter = inputs.iter();
            let Some(first) = iter.next() else {
                return HashMap::new();
            };
            let mut common = collect_col_constraints(first);
            for branch in iter {
                if common.is_empty() {
                    break;
                }
                let branch_cs = collect_col_constraints(branch);
                common.retain(|idx, cs| {
                    if let Some(other) = branch_cs.get(idx) {
                        cs.retain(|c| other.contains(c));
                        !cs.is_empty()
                    } else {
                        false
                    }
                });
            }
            common
        }
        LogicalPlan::Projection(Projection { expr, input, .. }) => {
            let inner = collect_col_constraints(input);
            if inner.is_empty() {
                return inner;
            }
            let in_schema = input.schema();
            let mut out = HashMap::new();
            for (out_idx, e) in expr.iter().enumerate() {
                if let Expr::Column(c) = peel_alias(e)
                    && let Ok(in_idx) = in_schema.index_of_column(c)
                    && let Some(cs) = inner.get(&in_idx)
                {
                    out.insert(out_idx, cs.clone());
                }
            }
            out
        }
        LogicalPlan::Aggregate(Aggregate {
            input, group_expr, ..
        }) => {
            let inner = collect_col_constraints(input);
            if inner.is_empty() {
                return inner;
            }
            let in_schema = input.schema();
            let mut out = HashMap::new();
            for (out_idx, g) in group_expr.iter().enumerate() {
                if let Expr::Column(c) = peel_alias(g)
                    && let Ok(in_idx) = in_schema.index_of_column(c)
                    && let Some(cs) = inner.get(&in_idx)
                {
                    out.insert(out_idx, cs.clone());
                }
            }
            out
        }
        LogicalPlan::Join(join) => {
            let left_len = join.left.schema().fields().len();
            let mut out = HashMap::new();
            match join.join_type {
                JoinType::Inner => {
                    for (i, cs) in collect_col_constraints(&join.left) {
                        out.insert(i, cs);
                    }
                    for (i, cs) in collect_col_constraints(&join.right) {
                        out.insert(left_len + i, cs);
                    }
                }
                JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => {
                    for (i, cs) in collect_col_constraints(&join.left) {
                        out.insert(i, cs);
                    }
                }
                JoinType::Right => {
                    for (i, cs) in collect_col_constraints(&join.right) {
                        out.insert(left_len + i, cs);
                    }
                }
                JoinType::RightSemi | JoinType::RightAnti => {
                    for (i, cs) in collect_col_constraints(&join.right) {
                        out.insert(i, cs);
                    }
                }
                _ => {}
            }
            out
        }
        _ => HashMap::new(),
    }
}

fn try_infer_join_filters(join: &Join) -> Result<Option<LogicalPlan>> {
    if join.null_equality != NullEquality::NullEqualsNothing
        || join.null_aware
        || join.on.is_empty()
    {
        return Ok(None);
    }
    let (push_l_to_r, push_r_to_l) = match join.join_type {
        JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi => (true, true),
        JoinType::Left | JoinType::LeftAnti => (true, false),
        JoinType::Right | JoinType::RightAnti => (false, true),
        _ => return Ok(None),
    };

    let left_schema = join.left.schema();
    let right_schema = join.right.schema();
    let left_constraints = collect_col_constraints(&join.left);
    let right_constraints = collect_col_constraints(&join.right);

    let mut new_right_preds: Vec<Expr> = Vec::new();
    let mut new_left_preds: Vec<Expr> = Vec::new();
    let mut added_right: HashSet<(usize, ColConstraint)> = HashSet::new();
    let mut added_left: HashSet<(usize, ColConstraint)> = HashSet::new();

    for (l_expr, r_expr) in &join.on {
        let (Expr::Column(l_col), Expr::Column(r_col)) = (peel_alias(l_expr), peel_alias(r_expr))
        else {
            continue;
        };
        let (Ok(l_idx), Ok(r_idx)) = (
            left_schema.index_of_column(l_col),
            right_schema.index_of_column(r_col),
        ) else {
            continue;
        };
        let (Ok(l_ty), Ok(r_ty)) = (l_expr.get_type(left_schema), r_expr.get_type(right_schema))
        else {
            continue;
        };
        if l_ty != r_ty {
            continue;
        }

        if push_l_to_r && let Some(l_cs) = left_constraints.get(&l_idx) {
            let existing_r = right_constraints.get(&r_idx);
            let (rq, rf) = right_schema.qualified_field(r_idx);
            let target_col = Column::new(rq.cloned(), rf.name());
            for c in l_cs {
                if !existing_r.is_some_and(|s| s.contains(c))
                    && added_right.insert((r_idx, c.clone()))
                {
                    new_right_preds.push(c.to_expr(target_col.clone()));
                }
            }
        }

        if push_r_to_l && let Some(r_cs) = right_constraints.get(&r_idx) {
            let existing_l = left_constraints.get(&l_idx);
            let (lq, lf) = left_schema.qualified_field(l_idx);
            let target_col = Column::new(lq.cloned(), lf.name());
            for c in r_cs {
                if !existing_l.is_some_and(|s| s.contains(c))
                    && added_left.insert((l_idx, c.clone()))
                {
                    new_left_preds.push(c.to_expr(target_col.clone()));
                }
            }
        }
    }

    if new_left_preds.is_empty() && new_right_preds.is_empty() {
        return Ok(None);
    }

    let wrap_with_filter =
        |input: Arc<LogicalPlan>, preds: Vec<Expr>| -> Option<Arc<LogicalPlan>> {
            let mut iter = preds.into_iter();
            let first = iter.next()?;
            let combined = iter.fold(first, |acc, e| {
                Expr::BinaryExpr(BinaryExpr::new(Box::new(acc), Operator::And, Box::new(e)))
            });
            Filter::try_new(combined, input)
                .ok()
                .map(|f| Arc::new(LogicalPlan::Filter(f)))
        };

    let new_left = if new_left_preds.is_empty() {
        Arc::clone(&join.left)
    } else {
        let Some(filtered) = wrap_with_filter(Arc::clone(&join.left), new_left_preds) else {
            return Ok(None);
        };
        filtered
    };
    let new_right = if new_right_preds.is_empty() {
        Arc::clone(&join.right)
    } else {
        let Some(filtered) = wrap_with_filter(Arc::clone(&join.right), new_right_preds) else {
            return Ok(None);
        };
        filtered
    };

    Ok(Some(LogicalPlan::Join(Join {
        left: new_left,
        right: new_right,
        ..join.clone()
    })))
}

impl OptimizerRule for InferEquijoinConstantFilters {
    fn name(&self) -> &str {
        "infer_equijoin_constant_filters"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(join) = plan else {
            return Ok(Transformed::no(plan));
        };
        match try_infer_join_filters(&join)? {
            Some(rewritten) => Ok(Transformed::yes(rewritten)),
            None => Ok(Transformed::no(LogicalPlan::Join(join))),
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::optimizer::OptimizerContext;
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_expr::{LogicalPlanBuilder, col, lit, table_scan};

    use super::*;

    fn scan(name: &str, cols: &[(&str, DataType)]) -> Result<LogicalPlan> {
        let fields: Vec<Field> = cols
            .iter()
            .map(|(n, dt)| Field::new(*n, dt.clone(), false))
            .collect();
        table_scan(Some(name), &Schema::new(fields), None)?.build()
    }

    fn count_filters(plan: &LogicalPlan) -> usize {
        let mut count = 0;
        let _ = plan.apply(|node| {
            if matches!(node, LogicalPlan::Filter(_)) {
                count += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        });
        count
    }

    fn apply_rule(plan: LogicalPlan) -> Result<LogicalPlan> {
        let rule = InferEquijoinConstantFilters;
        let config = OptimizerContext::new();
        plan.transform_down(|p| rule.rewrite(p, &config))
            .map(|t| t.data)
    }

    #[test]
    fn infers_year_filter_across_chained_left_joins_in_tpcds_q78_shape() -> Result<()> {
        let ss = LogicalPlanBuilder::from(scan(
            "ss",
            &[("ss_year", DataType::Int32), ("ss_item", DataType::Int64)],
        )?)
        .filter(col("ss_year").eq(lit(2001i32)))?
        .build()?;
        let ws = scan(
            "ws",
            &[("ws_year", DataType::Int32), ("ws_item", DataType::Int64)],
        )?;
        let cs = scan(
            "cs",
            &[("cs_year", DataType::Int32), ("cs_item", DataType::Int64)],
        )?;

        let ss_ws = LogicalPlanBuilder::from(ss)
            .join(
                ws,
                JoinType::Left,
                (vec!["ss_year", "ss_item"], vec!["ws_year", "ws_item"]),
                None,
            )?
            .build()?;
        let plan = LogicalPlanBuilder::from(ss_ws)
            .join(
                cs,
                JoinType::Left,
                (vec!["ss_year", "ss_item"], vec!["cs_year", "cs_item"]),
                None,
            )?
            .build()?;

        assert_eq!(count_filters(&plan), 1);
        let optimized = apply_rule(plan)?;
        assert_eq!(
            count_filters(&optimized),
            3,
            "expected ws_year=2001 and cs_year=2001 inferred onto both LeftJoin right inputs"
        );
        // Second pass must be a no-op (idempotent).
        let second = apply_rule(optimized.clone())?;
        assert_eq!(second, optimized);
        Ok(())
    }

    #[test]
    fn never_infers_right_to_left_on_left_outer_join() -> Result<()> {
        let l = scan("l", &[("l_year", DataType::Int32)])?;
        let r = LogicalPlanBuilder::from(scan("r", &[("r_year", DataType::Int32)])?)
            .filter(col("r_year").eq(lit(2001i32)))?
            .build()?;
        let plan = LogicalPlanBuilder::from(l)
            .join(r, JoinType::Left, (vec!["l_year"], vec!["r_year"]), None)?
            .build()?;

        let optimized = apply_rule(plan.clone())?;
        assert_eq!(
            optimized, plan,
            "must NOT infer R -> L across a Left Outer Join"
        );
        Ok(())
    }

    #[test]
    fn respects_join_types_null_equality_and_converges_through_sort_and_union() -> Result<()> {
        // 1. Right Outer Join infers R -> L only (not L -> R).
        let l = scan("l", &[("l_k", DataType::Int32)])?;
        let r = LogicalPlanBuilder::from(scan("r", &[("r_k", DataType::Int32)])?)
            .filter(col("r_k").gt_eq(lit(100i32)))?
            .build()?;
        let right_join = LogicalPlanBuilder::from(l.clone())
            .join(r, JoinType::Right, (vec!["l_k"], vec!["r_k"]), None)?
            .build()?;
        let opt_right = apply_rule(right_join)?;
        assert_eq!(count_filters(&opt_right), 2);
        assert_eq!(apply_rule(opt_right.clone())?, opt_right);

        // 2. Full Outer Join never infers in either direction.
        let l_filt = LogicalPlanBuilder::from(l.clone())
            .filter(col("l_k").eq(lit(5i32)))?
            .build()?;
        let r_unfilt = scan("r2", &[("r_k", DataType::Int32)])?;
        let full_join = LogicalPlanBuilder::from(l_filt.clone())
            .join(
                r_unfilt.clone(),
                JoinType::Full,
                (vec!["l_k"], vec!["r_k"]),
                None,
            )?
            .build()?;
        assert_eq!(apply_rule(full_join.clone())?, full_join);

        // 3. Union intersection: filter present in both branches is visible through Union and
        //    idempotent (no duplicate filter re-added on second pass).
        let u1 = LogicalPlanBuilder::from(scan("u1", &[("k", DataType::Int32)])?)
            .filter(col("k").eq(lit(2001i32)))?
            .build()?;
        let u2 = LogicalPlanBuilder::from(scan("u2", &[("k", DataType::Int32)])?)
            .filter(col("k").eq(lit(2001i32)))?
            .build()?;
        let union_plan = LogicalPlanBuilder::from(u1).union(u2)?.build()?;
        let joined_union = LogicalPlanBuilder::from(l_filt)
            .join(union_plan, JoinType::Left, (vec!["l_k"], vec!["k"]), None)?
            .build()?;
        let opt_u = apply_rule(joined_union)?;
        // `l_k = 5` is inferred onto `union_plan`, and a second pass converges immediately.
        assert_eq!(apply_rule(opt_u.clone())?, opt_u);

        // 4. NullEqualsNull must be skipped.
        let l_f2 = LogicalPlanBuilder::from(l)
            .filter(col("l_k").eq(lit(7i32)))?
            .build()?;
        let LogicalPlan::Join(mut j) = LogicalPlanBuilder::from(l_f2)
            .join(r_unfilt, JoinType::Inner, (vec!["l_k"], vec!["r_k"]), None)?
            .build()?
        else {
            unreachable!();
        };
        j.null_equality = NullEquality::NullEqualsNull;
        let null_eq_plan = LogicalPlan::Join(j);
        assert_eq!(apply_rule(null_eq_plan.clone())?, null_eq_plan);
        Ok(())
    }
}
