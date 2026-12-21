// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchemaRef, Result};
use datafusion_expr::expr::{Alias, BinaryExpr, Cast, ScalarFunction};
use datafusion_expr::logical_plan::{Join, Projection, build_join_schema};
use datafusion_expr::{Expr, ExprSchemable, JoinType, LogicalPlan, Operator};

/// Pushes width-reducing or cardinality-reducing scalar expressions in a `Projection` above an
/// `Inner` `Join` down into the single child whose schema supplies all their referenced columns.
///
/// Specifically pushes an expression `e` into `left` (or `right`) when:
/// 1. `e` is a safe, deterministic, non-throwing scalar expression (arithmetic `+`/`-`/`*` or
///    date/timestamp part extraction such as `extract(year from ...)` / `date_part(...)`).
/// 2. All columns referenced by `e` come strictly from that single join child.
/// 3. Pushing `e` strictly shrinks the join/shuffle tuple:
///    - Either `e` drops `>= 2` columns that are not referenced elsewhere (e.g. TPC-H Q9
///      `l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity` collapses 4 `Decimal128`
///      columns into 1 before shuffling into the `orders` join), or
///    - `e` is a date/timestamp part extraction dropping its 1 source column (e.g.
///      `extract(year from o_orderdate)` collapses 2,400+ dates into ~7 integers that Zstd
///      compresses nearly to zero in shuffle).
///
/// Runs `TopDown` so expressions cascade all the way down through multi-way `Inner` join trees
/// to the lowest join that has all required input columns.
#[derive(Debug, Default)]
pub struct PushDownProjectionExpressionsThroughJoin;

fn peel_alias(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(Alias { expr: inner, .. }) = expr {
        expr = inner.as_ref();
    }
    expr
}

fn is_date_extract_name(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "date_part" | "year" | "month" | "day" | "quarter"
    )
}

fn is_lossless_cast(from: &DataType, to: &DataType) -> bool {
    if from == to {
        return true;
    }
    match (from, to) {
        (DataType::Int8, DataType::Int16 | DataType::Int32 | DataType::Int64)
        | (DataType::Int16, DataType::Int32 | DataType::Int64)
        | (DataType::Int32, DataType::Int64)
        | (DataType::Float32, DataType::Float64) => true,
        (DataType::Int8, DataType::Decimal128(p, s)) => *s >= 0 && (*p as i16 - *s as i16) >= 3,
        (DataType::Int16, DataType::Decimal128(p, s)) => *s >= 0 && (*p as i16 - *s as i16) >= 5,
        (DataType::Int32, DataType::Decimal128(p, s)) => *s >= 0 && (*p as i16 - *s as i16) >= 10,
        (DataType::Int64, DataType::Decimal128(p, s)) => *s >= 0 && (*p as i16 - *s as i16) >= 19,
        (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) => {
            *s2 >= *s1 && (*p2 as i16 - *s2 as i16) >= (*p1 as i16 - *s1 as i16)
        }
        _ => false,
    }
}

fn is_date_extract_expr(expr: &Expr) -> bool {
    let raw = peel_alias(expr);
    match raw {
        Expr::ScalarFunction(ScalarFunction { func, .. }) => is_date_extract_name(func.name()),
        Expr::Cast(Cast { expr: inner, .. }) => is_date_extract_expr(inner),
        _ => false,
    }
}

/// Returns `true` if `expr` consists solely of safe, deterministic, non-throwing scalar
/// operations (wrapping `+`/`-`/`*`, lossless numeric widening casts, and date-part extraction)
/// that can be evaluated before an `Inner` join without changing error semantics.
fn is_safe_pushdown_expr(expr: &Expr, schema: &DFSchemaRef) -> bool {
    let mut ok = true;
    let _ = expr.apply(|e| {
        let allowed = match e {
            Expr::Column(_) | Expr::Literal(_, _) | Expr::Alias(_) => true,
            Expr::Cast(Cast { expr: inner, field }) => inner
                .get_type(schema)
                .is_ok_and(|from| is_lossless_cast(&from, field.data_type())),
            Expr::BinaryExpr(BinaryExpr { op, .. }) => {
                matches!(op, Operator::Plus | Operator::Minus | Operator::Multiply)
            }
            Expr::ScalarFunction(ScalarFunction { func, .. }) => is_date_extract_name(func.name()),
            _ => false,
        };
        if !allowed {
            ok = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    ok
}

fn fresh_prefix(schema: &DFSchemaRef) -> String {
    let existing: HashSet<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let mut n = 0usize;
    loop {
        let prefix = format!("__push_proj_{n}");
        if !existing.iter().any(|name| name.starts_with(&prefix)) {
            return prefix;
        }
        n += 1;
    }
}

fn col_index_in(schema: &DFSchemaRef, col: &Column) -> Option<usize> {
    schema.index_of_column(col).ok()
}

fn try_push_through_join(proj: &Projection) -> Result<Option<LogicalPlan>> {
    let LogicalPlan::Join(join) = proj.input.as_ref() else {
        return Ok(None);
    };
    if join.join_type != JoinType::Inner {
        return Ok(None);
    }

    let left_schema = join.left.schema();
    let right_schema = join.right.schema();

    // Collect column indices (in `left_schema` / `right_schema`) referenced by `join.on` and
    // `join.filter`, since those columns MUST remain available at the join.
    let mut join_left_pinned: HashSet<usize> = HashSet::new();
    let mut join_right_pinned: HashSet<usize> = HashSet::new();
    for (l_expr, r_expr) in &join.on {
        for c in l_expr.column_refs() {
            if let Some(i) = col_index_in(left_schema, c) {
                join_left_pinned.insert(i);
            }
        }
        for c in r_expr.column_refs() {
            if let Some(i) = col_index_in(right_schema, c) {
                join_right_pinned.insert(i);
            }
        }
    }
    if let Some(filter) = &join.filter {
        for c in filter.column_refs() {
            if let Some(i) = col_index_in(left_schema, c) {
                join_left_pinned.insert(i);
            }
            if let Some(i) = col_index_in(right_schema, c) {
                join_right_pinned.insert(i);
            }
        }
    }

    // Count how many expressions in `proj.expr` reference each left/right column index.
    let mut left_ref_counts: Vec<usize> = vec![0; left_schema.fields().len()];
    let mut right_ref_counts: Vec<usize> = vec![0; right_schema.fields().len()];
    let mut expr_left_cols: Vec<HashSet<usize>> = Vec::with_capacity(proj.expr.len());
    let mut expr_right_cols: Vec<HashSet<usize>> = Vec::with_capacity(proj.expr.len());

    for e in &proj.expr {
        let mut l_set = HashSet::new();
        let mut r_set = HashSet::new();
        for c in e.column_refs() {
            let in_l = col_index_in(left_schema, c);
            let in_r = col_index_in(right_schema, c);
            match (in_l, in_r) {
                (Some(i), None) => {
                    l_set.insert(i);
                }
                (None, Some(i)) => {
                    r_set.insert(i);
                }
                _ => {
                    // Ambiguous or unresolved column: bail out of the whole projection so
                    // child column pruning never drops a column referenced by another expr.
                    return Ok(None);
                }
            }
        }
        for &i in &l_set {
            if i < left_ref_counts.len() {
                left_ref_counts[i] += 1;
            }
        }
        for &i in &r_set {
            if i < right_ref_counts.len() {
                right_ref_counts[i] += 1;
            }
        }
        expr_left_cols.push(l_set);
        expr_right_cols.push(r_set);
    }

    #[derive(Clone, Copy)]
    enum PushSide {
        Left(usize),
        Right(usize),
    }

    let mut push_plan: Vec<Option<PushSide>> = vec![None; proj.expr.len()];
    let mut left_pushed: Vec<(usize, Expr)> = Vec::new();
    let mut right_pushed: Vec<(usize, Expr)> = Vec::new();

    for (idx, e) in proj.expr.iter().enumerate() {
        let raw = peel_alias(e);
        if matches!(raw, Expr::Column(_) | Expr::Literal(_, _))
            || !is_safe_pushdown_expr(raw, &join.schema)
        {
            continue;
        }
        let l_cols = &expr_left_cols[idx];
        let r_cols = &expr_right_cols[idx];
        let is_extract = is_date_extract_expr(raw);

        if !l_cols.is_empty() && r_cols.is_empty() && !l_cols.contains(&usize::MAX) {
            let dropped = l_cols
                .iter()
                .filter(|&&i| left_ref_counts[i] == 1 && !join_left_pinned.contains(&i))
                .count();
            if dropped >= 2 || (is_extract && dropped == 1) {
                let slot = left_pushed.len();
                left_pushed.push((idx, raw.clone()));
                push_plan[idx] = Some(PushSide::Left(slot));
            }
        } else if !r_cols.is_empty() && l_cols.is_empty() && !r_cols.contains(&usize::MAX) {
            let dropped = r_cols
                .iter()
                .filter(|&&i| right_ref_counts[i] == 1 && !join_right_pinned.contains(&i))
                .count();
            if dropped >= 2 || (is_extract && dropped == 1) {
                let slot = right_pushed.len();
                right_pushed.push((idx, raw.clone()));
                push_plan[idx] = Some(PushSide::Right(slot));
            }
        }
    }

    if left_pushed.is_empty() && right_pushed.is_empty() {
        return Ok(None);
    }

    let prefix = fresh_prefix(&join.schema);
    let left_aliases: Vec<String> = (0..left_pushed.len())
        .map(|i| format!("{prefix}_l_{i}"))
        .collect();
    let right_aliases: Vec<String> = (0..right_pushed.len())
        .map(|i| format!("{prefix}_r_{i}"))
        .collect();

    // Determine which original columns on each side are still needed above or at the join.
    let mut left_needed: HashSet<usize> = join_left_pinned;
    let mut right_needed: HashSet<usize> = join_right_pinned;
    for (idx, side) in push_plan.iter().enumerate() {
        if side.is_none() {
            for &i in &expr_left_cols[idx] {
                if i < left_schema.fields().len() {
                    left_needed.insert(i);
                }
            }
            for &i in &expr_right_cols[idx] {
                if i < right_schema.fields().len() {
                    right_needed.insert(i);
                }
            }
        }
    }

    let new_left = if left_pushed.is_empty() {
        Arc::clone(&join.left)
    } else {
        let mut exprs: Vec<Expr> = Vec::with_capacity(left_needed.len() + left_pushed.len());
        for (i, (qual, field)) in left_schema.iter().enumerate() {
            if left_needed.contains(&i) {
                exprs.push(Expr::Column(Column::new(qual.cloned(), field.name())));
            }
        }
        for ((_, expr), alias) in left_pushed.iter().zip(left_aliases.iter()) {
            exprs.push(expr.clone().alias(alias));
        }
        Arc::new(LogicalPlan::Projection(Projection::try_new(
            exprs,
            Arc::clone(&join.left),
        )?))
    };

    let new_right = if right_pushed.is_empty() {
        Arc::clone(&join.right)
    } else {
        let mut exprs: Vec<Expr> = Vec::with_capacity(right_needed.len() + right_pushed.len());
        for (i, (qual, field)) in right_schema.iter().enumerate() {
            if right_needed.contains(&i) {
                exprs.push(Expr::Column(Column::new(qual.cloned(), field.name())));
            }
        }
        for ((_, expr), alias) in right_pushed.iter().zip(right_aliases.iter()) {
            exprs.push(expr.clone().alias(alias));
        }
        Arc::new(LogicalPlan::Projection(Projection::try_new(
            exprs,
            Arc::clone(&join.right),
        )?))
    };

    let new_join_schema =
        build_join_schema(new_left.schema(), new_right.schema(), &JoinType::Inner)?;
    let new_join = LogicalPlan::Join(Join {
        left: new_left,
        right: new_right,
        schema: Arc::new(new_join_schema),
        ..join.clone()
    });

    // Rebuild the outer `Projection` preserving exact output field qualifiers and names.
    let new_proj_exprs: Vec<Expr> = proj
        .expr
        .iter()
        .zip(proj.schema.iter())
        .enumerate()
        .map(|(idx, (orig_expr, (out_qual, out_field)))| match push_plan[idx] {
            Some(PushSide::Left(slot)) => {
                Expr::Column(Column::from_name(&left_aliases[slot]))
                    .alias_qualified(out_qual.cloned(), out_field.name())
            }
            Some(PushSide::Right(slot)) => {
                Expr::Column(Column::from_name(&right_aliases[slot]))
                    .alias_qualified(out_qual.cloned(), out_field.name())
            }
            None => orig_expr.clone(),
        })
        .collect();

    let new_proj = Projection::try_new(new_proj_exprs, Arc::new(new_join))?;
    Ok(Some(LogicalPlan::Projection(new_proj)))
}

impl OptimizerRule for PushDownProjectionExpressionsThroughJoin {
    fn name(&self) -> &str {
        "push_down_projection_expressions_through_join"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Projection(proj) = plan else {
            return Ok(Transformed::no(plan));
        };
        match try_push_through_join(&proj)? {
            Some(rewritten) => Ok(Transformed::yes(rewritten)),
            None => Ok(Transformed::no(LogicalPlan::Projection(proj))),
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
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
        let rule = PushDownProjectionExpressionsThroughJoin;
        let config = OptimizerContext::new();
        plan.transform_down(|p| rule.rewrite(p, &config))
            .map(|t| t.data)
    }

    #[test]
    fn pushes_multi_column_amount_below_orders_join_in_q9_shape() -> Result<()> {
        let li_ps = scan(
            "li_ps",
            &[
                ("l_orderkey", DataType::Int64),
                ("l_extendedprice", DataType::Decimal128(15, 2)),
                ("l_discount", DataType::Decimal128(15, 2)),
                ("ps_supplycost", DataType::Decimal128(15, 2)),
                ("l_quantity", DataType::Decimal128(15, 2)),
                ("n_name", DataType::Utf8),
            ],
        )?;
        let orders = scan(
            "orders",
            &[
                ("o_orderkey", DataType::Int64),
                ("o_orderdate", DataType::Date32),
            ],
        )?;
        let joined = LogicalPlanBuilder::from(li_ps)
            .join(
                orders,
                JoinType::Inner,
                (vec!["l_orderkey"], vec!["o_orderkey"]),
                None,
            )?
            .build()?;
        let amount = (col("l_extendedprice") * (lit(1i64) - col("l_discount"))
            - col("ps_supplycost") * col("l_quantity"))
        .alias("amount");
        let plan = LogicalPlanBuilder::from(joined)
            .project(vec![col("n_name"), col("o_orderdate"), amount])?
            .build()?;
        let orig_schema = Arc::clone(plan.schema());

        let optimized = apply_rule(plan)?;
        assert_eq!(optimized.schema().fields(), orig_schema.fields());

        // The inner join's left input should now have only 3 columns (l_orderkey, n_name,
        // __push_proj_0_l_0) instead of 6!
        let LogicalPlan::Projection(top_proj) = &optimized else {
            panic!("expected top Projection");
        };
        let LogicalPlan::Join(join) = top_proj.input.as_ref() else {
            panic!("expected Join under top Projection");
        };
        assert_eq!(
            join.left.schema().fields().len(),
            3,
            "expected 4 Decimal columns collapsed into 1 before join: {}",
            join.left.schema()
        );
        Ok(())
    }

    #[test]
    fn skips_division_and_shared_column_expressions() -> Result<()> {
        let left = scan(
            "left_t",
            &[
                ("k", DataType::Int64),
                ("a", DataType::Int64),
                ("b", DataType::Int64),
            ],
        )?;
        let right = scan("right_t", &[("rk", DataType::Int64)])?;
        let joined = LogicalPlanBuilder::from(left)
            .join(right, JoinType::Inner, (vec!["k"], vec!["rk"]), None)?
            .build()?;

        // Division may throw divide-by-zero on filtered-out rows -> must NOT push.
        let plan_div = LogicalPlanBuilder::from(joined.clone())
            .project(vec![(col("a") / col("b")).alias("q")])?
            .build()?;
        let opt_div = apply_rule(plan_div.clone())?;
        assert_eq!(opt_div, plan_div);

        // Both `a` and `b` are still projected separately -> pushing `a + b` would INCREASE width!
        let plan_shared = LogicalPlanBuilder::from(joined)
            .project(vec![col("a"), col("b"), (col("a") + col("b")).alias("s")])?
            .build()?;
        let opt_shared = apply_rule(plan_shared.clone())?;
        assert_eq!(opt_shared, plan_shared);

        // Lossy `CAST(utf8 AS INT)` may throw on rows filtered out by the join -> must NOT push.
        let left_str = scan(
            "left_s",
            &[
                ("k", DataType::Int64),
                ("s", DataType::Utf8),
                ("x", DataType::Int64),
            ],
        )?;
        let right_str = scan("right_s", &[("rk", DataType::Int64)])?;
        let joined_str = LogicalPlanBuilder::from(left_str)
            .join(right_str, JoinType::Inner, (vec!["k"], vec!["rk"]), None)?
            .build()?;
        let lossy_cast =
            (Expr::Cast(Cast::new(Box::new(col("s")), DataType::Int64)) + col("x")).alias("v");
        let plan_cast = LogicalPlanBuilder::from(joined_str)
            .project(vec![lossy_cast])?
            .build()?;
        let opt_cast = apply_rule(plan_cast.clone())?;
        assert_eq!(opt_cast, plan_cast);
        Ok(())
    }
}
