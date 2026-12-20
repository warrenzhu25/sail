// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Debug, Formatter};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, ScalarValue, internal_err};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, DynamicFilterPhysicalExpr, lit};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, RecordBatchStream,
    SendableRecordBatchStream,
};
use futures::Stream;

use crate::bloom_filter::{
    BloomFilterPhysicalExpr, MAX_BLOOM_FILL_RATIO, SplitBlockBloomFilter, array_min_max,
    build_bounds_expr, cast_scalar_bounds, merge_scalar_bounds,
};

/// Specification for a single runtime Bloom filter collected by [`RuntimeFilterCollectExec`].
#[derive(Debug, Clone)]
pub struct RuntimeFilterSpec {
    /// Wire dynamic filter ID matching the consumer [`DynamicFilterPhysicalExpr`].
    pub filter_id: u64,
    /// Producer-side [`DynamicFilterPhysicalExpr`] watched by `watch_producer_dynamic_filter`.
    pub dynamic_filter: Arc<DynamicFilterPhysicalExpr>,
    /// Key expression evaluated on the build stage's batches.
    pub build_key_expr: Arc<dyn PhysicalExpr>,
    /// Key expression evaluated on the probe stage's batches (wrapped inside `BloomFilterPhysicalExpr`).
    pub probe_key_expr: Arc<dyn PhysicalExpr>,
    /// Schema used to encode/decode `probe_key_expr`.
    pub probe_schema: SchemaRef,
    /// Power-of-two block count for the [`SplitBlockBloomFilter`].
    pub num_blocks: usize,
}

/// Pass-through execution plan placed on top of a blocking build stage to collect
/// [`SplitBlockBloomFilter`]s over join key columns as batches stream into `ShuffleWriteExec`.
///
/// Zero extra I/O is performed: each batch is passed downstream unmodified, and upon stream
/// EOF each spec's `dynamic_filter` is updated with either `lit(false)` (empty partition),
/// `lit(true)` (saturated or unsupported), or `BloomFilterPhysicalExpr` and marked complete.
#[derive(Debug, Clone)]
pub struct RuntimeFilterCollectExec {
    input: Arc<dyn ExecutionPlan>,
    specs: Vec<RuntimeFilterSpec>,
    properties: Arc<PlanProperties>,
}

impl RuntimeFilterCollectExec {
    pub fn new(input: Arc<dyn ExecutionPlan>, specs: Vec<RuntimeFilterSpec>) -> Self {
        let properties = Arc::clone(input.properties());
        Self {
            input,
            specs,
            properties,
        }
    }

    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }

    pub fn specs(&self) -> &[RuntimeFilterSpec] {
        &self.specs
    }
}

impl DisplayAs for RuntimeFilterCollectExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        let ids: Vec<String> = self
            .specs
            .iter()
            .map(|s| format!("id={}(blocks={})", s.filter_id, s.num_blocks))
            .collect();
        write!(f, "RuntimeFilterCollectExec: filters=[{}]", ids.join(", "))
    }
}

impl ExecutionPlan for RuntimeFilterCollectExec {
    fn name(&self) -> &str {
        "RuntimeFilterCollectExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        for spec in &self.specs {
            match f(&spec.build_key_expr)? {
                TreeNodeRecursion::Stop => return Ok(TreeNodeRecursion::Stop),
                TreeNodeRecursion::Continue | TreeNodeRecursion::Jump => {}
            }
        }
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return internal_err!(
                "RuntimeFilterCollectExec expects 1 child, got {}",
                children.len()
            );
        }
        Ok(Arc::new(Self::new(
            Arc::clone(&children[0]),
            self.specs.clone(),
        )))
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.specs
            .iter()
            .map(|s| Arc::clone(&s.dynamic_filter) as Arc<dyn PhysicalExpr>)
            .collect()
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = self.input.execute(partition, context)?;
        let collectors = self
            .specs
            .iter()
            .map(|spec| SpecCollector {
                spec: spec.clone(),
                bloom: SplitBlockBloomFilter::new(spec.num_blocks),
                bounds: None,
                bounds_valid: true,
                inserted_rows: 0,
                aborted: false,
            })
            .collect();
        Ok(Box::pin(RuntimeFilterCollectStream {
            stream,
            collectors,
            finished: false,
        }))
    }
}

struct SpecCollector {
    spec: RuntimeFilterSpec,
    bloom: SplitBlockBloomFilter,
    bounds: Option<(ScalarValue, ScalarValue)>,
    bounds_valid: bool,
    inserted_rows: usize,
    aborted: bool,
}

impl SpecCollector {
    fn observe_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.aborted || batch.num_rows() == 0 {
            return Ok(());
        }
        let val = self.spec.build_key_expr.evaluate(batch)?;
        let array = val.into_array(batch.num_rows())?;
        match self.bloom.insert_array(array.as_ref())? {
            Some(n) => {
                self.inserted_rows = self.inserted_rows.saturating_add(n);
                if self.bounds_valid && n > 0 {
                    if let Some((min_v, max_v)) = array_min_max(array.as_ref()) {
                        if !merge_scalar_bounds(&mut self.bounds, min_v, max_v) {
                            self.bounds_valid = false;
                            self.bounds = None;
                        }
                    } else {
                        // Missing bounds for a non-null batch (e.g. oversized string): disable
                        // bounds completely so we never emit a partial/unsound range.
                        self.bounds_valid = false;
                        self.bounds = None;
                    }
                }
            }
            None => {
                self.aborted = true;
            }
        }
        Ok(())
    }

    fn finalize(self) {
        if self.aborted {
            let _ = self.spec.dynamic_filter.update(lit(true));
            self.spec.dynamic_filter.mark_complete();
            return;
        }
        if self.inserted_rows == 0 {
            let _ = self.spec.dynamic_filter.update(lit(false));
            self.spec.dynamic_filter.mark_complete();
            return;
        }
        let bounds_expr = if self.bounds_valid {
            self.bounds.and_then(|(lo, hi)| {
                let target_type = self
                    .spec
                    .probe_key_expr
                    .data_type(&self.spec.probe_schema)
                    .ok()?;
                let (lo, hi) = cast_scalar_bounds(lo, hi, &target_type)?;
                Some(build_bounds_expr(&self.spec.probe_key_expr, lo, hi))
            })
        } else {
            None
        };
        if self.bloom.fill_ratio() > MAX_BLOOM_FILL_RATIO {
            // A saturated Bloom filter implies very high key cardinality whose [min, max] range
            // typically spans the entire table; short-circuit to `lit(true)` so Parquet skips
            // `RowFilter` overhead on billions of rows (e.g. TPC-H Q21 `l2`).
            let _ = self.spec.dynamic_filter.update(lit(true));
            self.spec.dynamic_filter.mark_complete();
            return;
        }
        let bloom_expr: Arc<dyn PhysicalExpr> = Arc::new(BloomFilterPhysicalExpr::new(
            Arc::clone(&self.spec.probe_key_expr),
            Arc::new(self.bloom),
        ));
        let expr: Arc<dyn PhysicalExpr> = match bounds_expr {
            Some(bounds) => Arc::new(BinaryExpr::new(bounds, Operator::And, bloom_expr)),
            None => bloom_expr,
        };
        let _ = self.spec.dynamic_filter.update(expr);
        self.spec.dynamic_filter.mark_complete();
    }

    fn cancel(&self) {
        if !self.spec.dynamic_filter.is_complete() {
            let _ = self.spec.dynamic_filter.update(lit(true));
            self.spec.dynamic_filter.mark_complete();
        }
    }
}

struct RuntimeFilterCollectStream {
    stream: SendableRecordBatchStream,
    collectors: Vec<SpecCollector>,
    finished: bool,
}

impl Drop for RuntimeFilterCollectStream {
    fn drop(&mut self) {
        if !self.finished {
            self.finished = true;
            for c in &self.collectors {
                c.cancel();
            }
        }
    }
}

impl Stream for RuntimeFilterCollectStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.stream).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(batch))) => {
                for collector in &mut self.collectors {
                    if let Err(err) = collector.observe_batch(&batch) {
                        self.finished = true;
                        for c in &self.collectors {
                            c.cancel();
                        }
                        return Poll::Ready(Some(Err(err)));
                    }
                }
                Poll::Ready(Some(Ok(batch)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.finished = true;
                for c in &self.collectors {
                    c.cancel();
                }
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                if !self.finished {
                    self.finished = true;
                    for collector in self.collectors.drain(..) {
                        collector.finalize();
                    }
                }
                Poll::Ready(None)
            }
        }
    }
}

impl RecordBatchStream for RuntimeFilterCollectStream {
    fn schema(&self) -> SchemaRef {
        self.stream.schema()
    }
}
