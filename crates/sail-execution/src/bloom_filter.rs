// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, BooleanArray, BooleanBufferBuilder, Date32Array, Date64Array, Int32Array, Int64Array,
    LargeStringArray, StringArray, StringViewArray, UInt32Array, UInt64Array,
};
use datafusion::arrow::compute::{
    max, max_string, max_string_view, min, min_string, min_string_view,
};
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result, ScalarValue, internal_err};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
use datafusion::physical_plan::ColumnarValue;

/// Parquet/Impala Split-Block Bloom Filter odd salt constants (Putze et al. 2009).
const SALT: [u32; 8] = [
    0x47b6_137b,
    0x4497_4d91,
    0x8824_ad5b,
    0xa2b7_289d,
    0x7054_95c7,
    0x2df1_424b,
    0x9efc_4947,
    0x5c6b_fb31,
];

/// Minimum number of 256-bit blocks (64 blocks = 2 KiB).
pub const MIN_BLOOM_BLOCKS: usize = 64;
/// Maximum number of 256-bit blocks (1,048,576 blocks = 32 MiB).
pub const MAX_BLOOM_BLOCKS: usize = 1_048_576;
/// Default number of 256-bit blocks when build-side cardinality is unknown (131,072 blocks = 4 MiB).
pub const DEFAULT_BLOOM_BLOCKS: usize = 131_072;
/// Maximum bit fill ratio above which a Bloom filter is considered saturated and discarded.
pub const MAX_BLOOM_FILL_RATIO: f64 = 0.85;
/// Maximum estimated build-side row count for planning a cross-blocking-shuffle Bloom filter.
/// Above ~60M distinct keys, a 32 MiB 8-hash Split-Block Bloom Filter exceeds `MAX_BLOOM_FILL_RATIO`
/// (0.85) and would saturate, so skipping at planning time avoids delaying the probe scan stage.
pub const MAX_BLOOM_BUILD_ROWS: usize = 60_000_000;
/// Heuristic maximum build-side raw Parquet scan size (16 GiB) when row statistics are absent.
/// At `BLOOM_BYTES_PER_ROW_ESTIMATE` (64 B/row), 16 GiB corresponds to ~256M raw rows; even after
/// moderate predicate selectivity (~25% pass rate), the build side still exceeds
/// `MAX_BLOOM_BUILD_ROWS` (60M) and saturates a 32 MiB Bloom filter while delaying the probe scan.
pub const MAX_BLOOM_BUILD_SCAN_BYTES: u64 = 16 * 1024 * 1024 * 1024;
/// Conservative Parquet bytes-per-row estimate used when build-side row statistics are absent.
pub const BLOOM_BYTES_PER_ROW_ESTIMATE: u64 = 64;
/// Probe scan byte thresholds for sizing join-stage Bloom filters when build scan bytes are absent.
pub const LARGE_PROBE_SCAN_BYTES: u64 = 50 * 1024 * 1024 * 1024;
pub const MEDIUM_PROBE_SCAN_BYTES: u64 = 5 * 1024 * 1024 * 1024;
pub const LARGE_JOIN_BLOOM_BLOCKS: usize = 524_288;
pub const MEDIUM_JOIN_BLOOM_BLOCKS: usize = 65_536;
pub const SMALL_JOIN_BLOOM_BLOCKS: usize = 8_192;

/// Deterministic, cross-process 64-bit integer mixer (SplitMix64 finalizer).
#[inline]
pub fn hash_u64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// Deterministic, cross-process 64-bit byte-slice hash (FNV-1a + SplitMix64 finalizer).
#[inline]
pub fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash_u64(h)
}

/// Cache-line-friendly Split-Block Bloom Filter (256-bit blocks = 8 x `u32`).
///
/// Two filters with identical `num_blocks` can be merged losslessly via bitwise OR,
/// making this ideal for distributed multi-partition build aggregation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitBlockBloomFilter {
    num_blocks: usize,
    /// Flattened array of `num_blocks * 8` little-endian `u32` words.
    blocks: Vec<u32>,
}

impl SplitBlockBloomFilter {
    /// Creates an empty filter with `num_blocks` rounded up to a power of two and clamped
    /// to `[MIN_BLOOM_BLOCKS, MAX_BLOOM_BLOCKS]`.
    pub fn new(num_blocks: usize) -> Self {
        let num_blocks = num_blocks
            .clamp(MIN_BLOOM_BLOCKS, MAX_BLOOM_BLOCKS)
            .next_power_of_two()
            .min(MAX_BLOOM_BLOCKS);
        Self {
            num_blocks,
            blocks: vec![0u32; num_blocks * 8],
        }
    }

    /// Computes a power-of-two `num_blocks` sized for `estimated_rows` at ~10 bits/key (~1% FPR).
    pub fn num_blocks_for_rows(estimated_rows: Option<usize>) -> usize {
        match estimated_rows {
            Some(rows) => {
                // 10 bits/key / 256 bits/block
                let blocks =
                    ((rows as u128).saturating_mul(10) / 256).max(MIN_BLOOM_BLOCKS as u128);
                let blocks = (blocks as usize).min(MAX_BLOOM_BLOCKS);
                blocks.next_power_of_two().min(MAX_BLOOM_BLOCKS)
            }
            None => DEFAULT_BLOOM_BLOCKS,
        }
    }

    pub fn num_blocks(&self) -> usize {
        self.num_blocks
    }

    pub fn byte_len(&self) -> usize {
        self.blocks.len() * std::mem::size_of::<u32>()
    }

    #[inline]
    fn block_offset(&self, hash: u64) -> usize {
        let block_idx = ((hash >> 32) as usize) & (self.num_blocks - 1);
        block_idx << 3
    }

    #[inline]
    pub fn insert_hash(&mut self, hash: u64) {
        let offset = self.block_offset(hash);
        let key = hash as u32;
        let block = &mut self.blocks[offset..offset + 8];
        for i in 0..8 {
            block[i] |= 1u32 << (key.wrapping_mul(SALT[i]) >> 27);
        }
    }

    #[inline]
    pub fn contains_hash(&self, hash: u64) -> bool {
        let offset = self.block_offset(hash);
        let key = hash as u32;
        let block = &self.blocks[offset..offset + 8];
        for i in 0..8 {
            let bit = 1u32 << (key.wrapping_mul(SALT[i]) >> 27);
            if (block[i] & bit) == 0 {
                return false;
            }
        }
        true
    }

    /// Merges `other` into `self` using bitwise OR. Both filters must have the same `num_blocks`.
    pub fn merge(&mut self, other: &Self) -> Result<()> {
        if self.num_blocks != other.num_blocks || self.blocks.len() != other.blocks.len() {
            return internal_err!(
                "cannot merge SplitBlockBloomFilters with mismatched block counts: {} vs {}",
                self.num_blocks,
                other.num_blocks
            );
        }
        for (dst, &src) in self.blocks.iter_mut().zip(other.blocks.iter()) {
            *dst |= src;
        }
        Ok(())
    }

    /// Returns the fraction of bits set in `[0.0, 1.0]`.
    pub fn fill_ratio(&self) -> f64 {
        let total_bits = (self.blocks.len() * 32) as f64;
        if total_bits == 0.0 {
            return 0.0;
        }
        let ones: u64 = self.blocks.iter().map(|w| w.count_ones() as u64).sum();
        ones as f64 / total_bits
    }

    /// Returns `true` if no bits are set.
    pub fn is_empty(&self) -> bool {
        self.blocks.iter().all(|&w| w == 0)
    }

    /// Folds an oversized power-of-two filter down to the smallest power-of-two block count
    /// (in `[MIN_BLOOM_BLOCKS, self.num_blocks]`) that maintains ~48 bits/key (~0.00001% FPR)
    /// based on the observed bit fill ratio.
    ///
    /// Because `block_offset` uses `((hash >> 32) as usize) & (num_blocks - 1)`, OR-ing blocks
    /// at stride `target_blocks` is mathematically lossless (zero false negatives) while
    /// shrinking oversized multi-MiB filters down to L2-resident sizes when actual build
    /// cardinality is much smaller than the planning estimate.
    pub fn shrink_to_fit(&mut self) {
        if !self.num_blocks.is_power_of_two() || self.blocks.len() != self.num_blocks * 8 {
            return;
        }
        let ratio = self.fill_ratio();
        if ratio <= 0.0 || ratio >= 0.25 {
            return;
        }
        let total_bits = (self.blocks.len() * 32) as f64;
        // Standard Bloom filter distinct-key estimate with k = 8 hash functions:
        // n ≈ -(m / k) * ln(1 - fill_ratio)
        let est_keys = (-(total_bits / 8.0) * (1.0 - ratio).ln()).ceil() as usize;
        // Target 48 bits/key (~0.00001% FPR) so billion-row probe scans (e.g. 6B-row lineitem)
        // suffer virtually zero false positives while still shrinking oversized multi-MiB
        // filters down to L2-resident sizes (e.g. 16K keys -> 4096 blocks = 128 KiB).
        let target_blocks = ((est_keys as u128).saturating_mul(48) / 256)
            .max(MIN_BLOOM_BLOCKS as u128)
            .min(self.num_blocks as u128) as usize;
        let target_blocks = target_blocks.next_power_of_two().min(self.num_blocks);
        if target_blocks >= self.num_blocks {
            return;
        }
        let target_words = target_blocks * 8;
        let (dst, rest) = self.blocks.split_at_mut(target_words);
        for chunk in rest.chunks_exact(target_words) {
            for (d, &s) in dst.iter_mut().zip(chunk.iter()) {
                *d |= s;
            }
        }
        self.blocks.truncate(target_words);
        self.num_blocks = target_blocks;
    }

    /// Serializes the filter words in little-endian order compressed with LZ4.
    pub fn to_lz4_bytes(&self) -> Vec<u8> {
        let mut raw = Vec::with_capacity(self.byte_len());
        for &word in &self.blocks {
            raw.extend_from_slice(&word.to_le_bytes());
        }
        lz4_flex::compress_prepend_size(&raw)
    }

    /// Deserializes a filter produced by [`Self::to_lz4_bytes`].
    pub fn from_lz4_bytes(num_blocks: usize, compressed: &[u8]) -> Result<Self> {
        if !(MIN_BLOOM_BLOCKS..=MAX_BLOOM_BLOCKS).contains(&num_blocks)
            || !num_blocks.is_power_of_two()
        {
            return internal_err!("invalid SplitBlockBloomFilter num_blocks: {num_blocks}");
        }
        let expected_bytes = num_blocks * 32;
        if compressed.len() < 4 {
            return internal_err!(
                "SplitBlockBloomFilter compressed payload too short: {} bytes",
                compressed.len()
            );
        }
        let declared_len =
            u32::from_le_bytes([compressed[0], compressed[1], compressed[2], compressed[3]])
                as usize;
        if declared_len != expected_bytes {
            return internal_err!(
                "SplitBlockBloomFilter declared uncompressed length mismatch: expected {expected_bytes}, got {declared_len}"
            );
        }
        let raw = lz4_flex::decompress_size_prepended(compressed).map_err(|e| {
            DataFusionError::Internal(format!("failed to decompress SplitBlockBloomFilter: {e}"))
        })?;
        if raw.len() != expected_bytes {
            return internal_err!(
                "SplitBlockBloomFilter decompressed length mismatch: expected {expected_bytes}, got {}",
                raw.len()
            );
        }
        let mut blocks = Vec::with_capacity(num_blocks * 8);
        let (chunks, _) = raw.as_chunks::<4>();
        for chunk in chunks {
            blocks.push(u32::from_le_bytes(*chunk));
        }
        Ok(Self { num_blocks, blocks })
    }

    /// Returns whether `data_type` is supported by the Bloom filter fast paths.
    pub fn supports_data_type(data_type: &DataType) -> bool {
        matches!(
            data_type,
            DataType::Int32
                | DataType::Int64
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Date32
                | DataType::Date64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
        )
    }

    /// Inserts all non-null values from `array` into the filter.
    /// Returns the number of non-null values inserted, or `Ok(None)` if the type is unsupported.
    pub fn insert_array(&mut self, array: &dyn Array) -> Result<Option<usize>> {
        let mut inserted = 0usize;
        match array.data_type() {
            DataType::Int32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Int32Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        self.insert_hash(hash_u64(v as i64 as u64));
                    }
                    inserted = arr.len();
                } else {
                    for v in arr.iter().flatten() {
                        self.insert_hash(hash_u64(v as i64 as u64));
                        inserted += 1;
                    }
                }
            }
            DataType::Int64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Int64Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        self.insert_hash(hash_u64(v as u64));
                    }
                    inserted = arr.len();
                } else {
                    for v in arr.iter().flatten() {
                        self.insert_hash(hash_u64(v as u64));
                        inserted += 1;
                    }
                }
            }
            DataType::UInt32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected UInt32Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        self.insert_hash(hash_u64(v as u64));
                    }
                    inserted = arr.len();
                } else {
                    for v in arr.iter().flatten() {
                        self.insert_hash(hash_u64(v as u64));
                        inserted += 1;
                    }
                }
            }
            DataType::UInt64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected UInt64Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        self.insert_hash(hash_u64(v));
                    }
                    inserted = arr.len();
                } else {
                    for v in arr.iter().flatten() {
                        self.insert_hash(hash_u64(v));
                        inserted += 1;
                    }
                }
            }
            DataType::Date32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Date32Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        self.insert_hash(hash_u64(v as i64 as u64));
                    }
                    inserted = arr.len();
                } else {
                    for v in arr.iter().flatten() {
                        self.insert_hash(hash_u64(v as i64 as u64));
                        inserted += 1;
                    }
                }
            }
            DataType::Date64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Date64Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Date64Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        self.insert_hash(hash_u64(v as u64));
                    }
                    inserted = arr.len();
                } else {
                    for v in arr.iter().flatten() {
                        self.insert_hash(hash_u64(v as u64));
                        inserted += 1;
                    }
                }
            }
            DataType::Utf8 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| DataFusionError::Internal("expected StringArray".into()))?;
                for v in arr.iter().flatten() {
                    self.insert_hash(hash_bytes(v.as_bytes()));
                    inserted += 1;
                }
            }
            DataType::LargeUtf8 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or_else(|| DataFusionError::Internal("expected LargeStringArray".into()))?;
                for v in arr.iter().flatten() {
                    self.insert_hash(hash_bytes(v.as_bytes()));
                    inserted += 1;
                }
            }
            DataType::Utf8View => {
                let arr = array
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| DataFusionError::Internal("expected StringViewArray".into()))?;
                for v in arr.iter().flatten() {
                    self.insert_hash(hash_bytes(v.as_bytes()));
                    inserted += 1;
                }
            }
            _ => return Ok(None),
        }
        Ok(Some(inserted))
    }

    /// Probes every row of `array`. NULL entries always evaluate to `false` (SQL equi-join
    /// semantics with `NullEquality::NullEqualsNothing`).
    pub fn probe_array(&self, array: &dyn Array) -> Result<BooleanArray> {
        let len = array.len();
        let mut builder = BooleanBufferBuilder::new(len);
        match array.data_type() {
            DataType::Int32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Int32Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        builder.append(self.contains_hash(hash_u64(v as i64 as u64)));
                    }
                } else {
                    for v in arr.iter() {
                        builder.append(
                            v.is_some_and(|x| self.contains_hash(hash_u64(x as i64 as u64))),
                        );
                    }
                }
            }
            DataType::Int64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Int64Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        builder.append(self.contains_hash(hash_u64(v as u64)));
                    }
                } else {
                    for v in arr.iter() {
                        builder.append(v.is_some_and(|x| self.contains_hash(hash_u64(x as u64))));
                    }
                }
            }
            DataType::UInt32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<UInt32Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected UInt32Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        builder.append(self.contains_hash(hash_u64(v as u64)));
                    }
                } else {
                    for v in arr.iter() {
                        builder.append(v.is_some_and(|x| self.contains_hash(hash_u64(x as u64))));
                    }
                }
            }
            DataType::UInt64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected UInt64Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        builder.append(self.contains_hash(hash_u64(v)));
                    }
                } else {
                    for v in arr.iter() {
                        builder.append(v.is_some_and(|x| self.contains_hash(hash_u64(x))));
                    }
                }
            }
            DataType::Date32 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Date32Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        builder.append(self.contains_hash(hash_u64(v as i64 as u64)));
                    }
                } else {
                    for v in arr.iter() {
                        builder.append(
                            v.is_some_and(|x| self.contains_hash(hash_u64(x as i64 as u64))),
                        );
                    }
                }
            }
            DataType::Date64 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Date64Array>()
                    .ok_or_else(|| DataFusionError::Internal("expected Date64Array".into()))?;
                if arr.null_count() == 0 {
                    for &v in arr.values() {
                        builder.append(self.contains_hash(hash_u64(v as u64)));
                    }
                } else {
                    for v in arr.iter() {
                        builder.append(v.is_some_and(|x| self.contains_hash(hash_u64(x as u64))));
                    }
                }
            }
            DataType::Utf8 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| DataFusionError::Internal("expected StringArray".into()))?;
                for v in arr.iter() {
                    builder.append(v.is_some_and(|x| self.contains_hash(hash_bytes(x.as_bytes()))));
                }
            }
            DataType::LargeUtf8 => {
                let arr = array
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or_else(|| DataFusionError::Internal("expected LargeStringArray".into()))?;
                for v in arr.iter() {
                    builder.append(v.is_some_and(|x| self.contains_hash(hash_bytes(x.as_bytes()))));
                }
            }
            DataType::Utf8View => {
                let arr = array
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| DataFusionError::Internal("expected StringViewArray".into()))?;
                for v in arr.iter() {
                    builder.append(v.is_some_and(|x| self.contains_hash(hash_bytes(x.as_bytes()))));
                }
            }
            other => {
                return internal_err!(
                    "BloomFilterPhysicalExpr unsupported probe data type: {other:?}"
                );
            }
        }
        Ok(BooleanArray::new(builder.finish(), None))
    }
}

/// Physical expression that tests whether `expr` is a member of a [`SplitBlockBloomFilter`].
#[derive(Debug, Clone)]
pub struct BloomFilterPhysicalExpr {
    expr: Arc<dyn PhysicalExpr>,
    filter: Arc<SplitBlockBloomFilter>,
}

impl BloomFilterPhysicalExpr {
    pub fn new(expr: Arc<dyn PhysicalExpr>, filter: Arc<SplitBlockBloomFilter>) -> Self {
        Self { expr, filter }
    }

    pub fn expr(&self) -> &Arc<dyn PhysicalExpr> {
        &self.expr
    }

    pub fn filter(&self) -> &Arc<SplitBlockBloomFilter> {
        &self.filter
    }
}

impl Display for BloomFilterPhysicalExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "BloomFilter({}, blocks={})",
            self.expr,
            self.filter.num_blocks()
        )
    }
}

impl PartialEq for BloomFilterPhysicalExpr {
    fn eq(&self, other: &Self) -> bool {
        self.expr.eq(&other.expr) && self.filter.eq(&other.filter)
    }
}

impl Eq for BloomFilterPhysicalExpr {}

impl Hash for BloomFilterPhysicalExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.expr.hash(state);
        self.filter.num_blocks().hash(state);
        // Hash a small sample of words for O(1) hashing while PartialEq checks exact equality.
        for word in self.filter.blocks.iter().take(16) {
            word.hash(state);
        }
    }
}

impl PhysicalExpr for BloomFilterPhysicalExpr {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(false)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let val = self.expr.evaluate(batch)?;
        let array = val.into_array(batch.num_rows())?;
        let mask = self.filter.probe_array(array.as_ref())?;
        Ok(ColumnarValue::Array(Arc::new(mask)))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.expr]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        if children.len() != 1 {
            return internal_err!(
                "BloomFilterPhysicalExpr expects 1 child, got {}",
                children.len()
            );
        }
        Ok(Arc::new(Self {
            expr: Arc::clone(&children[0]),
            filter: Arc::clone(&self.filter),
        }))
    }

    fn fmt_sql(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(self, f)
    }
}

/// Maximum UTF-8 byte length for string Min/Max runtime filter bounds to avoid bloating RPCs.
const MAX_STRING_BOUND_BYTES: usize = 1024;

/// Computes the non-null `(min, max)` scalar bounds of `array` for types supported by
/// [`SplitBlockBloomFilter`], enabling Parquet RowGroup and PageIndex pruning alongside
/// row-level Bloom filtering. Returns `None` if `array` has no non-null values or the type
/// is unsupported (or string bounds exceed [`MAX_STRING_BOUND_BYTES`]).
pub fn array_min_max(array: &dyn Array) -> Option<(ScalarValue, ScalarValue)> {
    if array.null_count() == array.len() {
        return None;
    }
    match array.data_type() {
        DataType::Int32 => {
            let arr = array.as_any().downcast_ref::<Int32Array>()?;
            Some((ScalarValue::Int32(min(arr)), ScalarValue::Int32(max(arr))))
        }
        DataType::Int64 => {
            let arr = array.as_any().downcast_ref::<Int64Array>()?;
            Some((ScalarValue::Int64(min(arr)), ScalarValue::Int64(max(arr))))
        }
        DataType::UInt32 => {
            let arr = array.as_any().downcast_ref::<UInt32Array>()?;
            Some((ScalarValue::UInt32(min(arr)), ScalarValue::UInt32(max(arr))))
        }
        DataType::UInt64 => {
            let arr = array.as_any().downcast_ref::<UInt64Array>()?;
            Some((ScalarValue::UInt64(min(arr)), ScalarValue::UInt64(max(arr))))
        }
        DataType::Date32 => {
            let arr = array.as_any().downcast_ref::<Date32Array>()?;
            Some((ScalarValue::Date32(min(arr)), ScalarValue::Date32(max(arr))))
        }
        DataType::Date64 => {
            let arr = array.as_any().downcast_ref::<Date64Array>()?;
            Some((ScalarValue::Date64(min(arr)), ScalarValue::Date64(max(arr))))
        }
        DataType::Utf8 => {
            let arr = array.as_any().downcast_ref::<StringArray>()?;
            let lo = min_string(arr)?;
            let hi = max_string(arr)?;
            if lo.len() > MAX_STRING_BOUND_BYTES || hi.len() > MAX_STRING_BOUND_BYTES {
                return None;
            }
            Some((
                ScalarValue::Utf8(Some(lo.to_string())),
                ScalarValue::Utf8(Some(hi.to_string())),
            ))
        }
        DataType::LargeUtf8 => {
            let arr = array.as_any().downcast_ref::<LargeStringArray>()?;
            let lo = min_string(arr)?;
            let hi = max_string(arr)?;
            if lo.len() > MAX_STRING_BOUND_BYTES || hi.len() > MAX_STRING_BOUND_BYTES {
                return None;
            }
            Some((
                ScalarValue::LargeUtf8(Some(lo.to_string())),
                ScalarValue::LargeUtf8(Some(hi.to_string())),
            ))
        }
        DataType::Utf8View => {
            let arr = array.as_any().downcast_ref::<StringViewArray>()?;
            let lo = min_string_view(arr)?;
            let hi = max_string_view(arr)?;
            if lo.len() > MAX_STRING_BOUND_BYTES || hi.len() > MAX_STRING_BOUND_BYTES {
                return None;
            }
            Some((
                ScalarValue::Utf8View(Some(lo.to_string())),
                ScalarValue::Utf8View(Some(hi.to_string())),
            ))
        }
        _ => None,
    }
}

/// Merges `(min_val, max_val)` into `current` by taking the element-wise minimum and maximum.
/// Returns `false` if `min_val` or `max_val` is incomparable with `current` (e.g., mismatched
/// scalar types), in which case callers must invalidate bounds so a narrower range is never
/// emitted.
#[must_use]
pub fn merge_scalar_bounds(
    current: &mut Option<(ScalarValue, ScalarValue)>,
    min_val: ScalarValue,
    max_val: ScalarValue,
) -> bool {
    if min_val.is_null() || max_val.is_null() {
        return false;
    }
    match current {
        Some((cur_min, cur_max)) => {
            let Some(min_ord) = min_val.partial_cmp(cur_min) else {
                return false;
            };
            let Some(max_ord) = max_val.partial_cmp(cur_max) else {
                return false;
            };
            if min_ord == std::cmp::Ordering::Less {
                *cur_min = min_val;
            }
            if max_ord == std::cmp::Ordering::Greater {
                *cur_max = max_val;
            }
            true
        }
        None => {
            *current = Some((min_val, max_val));
            true
        }
    }
}

/// Casts `(min_val, max_val)` to `target_type` if needed, returning `None` if casting fails or
/// produces a null scalar.
pub fn cast_scalar_bounds(
    min_val: ScalarValue,
    max_val: ScalarValue,
    target_type: &DataType,
) -> Option<(ScalarValue, ScalarValue)> {
    let lo = if min_val.data_type() == *target_type {
        min_val
    } else {
        min_val.cast_to(target_type).ok()?
    };
    let hi = if max_val.data_type() == *target_type {
        max_val
    } else {
        max_val.cast_to(target_type).ok()?
    };
    if lo.is_null() || hi.is_null() {
        return None;
    }
    Some((lo, hi))
}

/// Constructs the canonical range predicate `key >= min_val AND key <= max_val` recognized by
/// DataFusion's `PruningPredicate` for Parquet RowGroup/PageIndex pruning and by
/// `DynamicFilterCoordinator` for O(1) multi-partition min/max merging.
pub fn build_bounds_expr(
    key: &Arc<dyn PhysicalExpr>,
    min_val: ScalarValue,
    max_val: ScalarValue,
) -> Arc<dyn PhysicalExpr> {
    let ge: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::clone(key),
        Operator::GtEq,
        Arc::new(Literal::new(min_val)),
    ));
    let le: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::clone(key),
        Operator::LtEq,
        Arc::new(Literal::new(max_val)),
    ));
    Arc::new(BinaryExpr::new(ge, Operator::And, le))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{Field, Schema};
    use datafusion::physical_expr::expressions::col;

    use super::*;

    #[test]
    fn split_block_bloom_filter_zero_false_negatives_and_merge() -> Result<()> {
        let mut f1 = SplitBlockBloomFilter::new(1024);
        let mut f2 = SplitBlockBloomFilter::new(1024);

        let a1 = Int64Array::from((0..5_000i64).collect::<Vec<_>>());
        let a2 = Int64Array::from((5_000..10_000i64).collect::<Vec<_>>());
        assert_eq!(f1.insert_array(&a1)?, Some(5_000));
        assert_eq!(f2.insert_array(&a2)?, Some(5_000));

        f1.merge(&f2)?;

        // Zero false negatives for all 10,000 inserted keys.
        let all = Int64Array::from((0..10_000i64).collect::<Vec<_>>());
        let res = f1.probe_array(&all)?;
        assert_eq!(res.true_count(), 10_000);

        // Low false positive rate on 10,000 absent keys.
        let absent = Int64Array::from((100_000..110_000i64).collect::<Vec<_>>());
        let fp = f1.probe_array(&absent)?.true_count();
        assert!(fp < 200, "expected low FPR (<2%), got {fp}/10000");

        // LZ4 round-trip preserves exact bits.
        let bytes = f1.to_lz4_bytes();
        let restored = SplitBlockBloomFilter::from_lz4_bytes(f1.num_blocks(), &bytes)?;
        assert_eq!(f1, restored);
        Ok(())
    }

    #[test]
    fn bloom_filter_expr_handles_nulls_and_strings() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)]));
        let mut bf = SplitBlockBloomFilter::new(256);
        let build = StringArray::from(vec![Some("alpha"), None, Some("beta")]);
        assert_eq!(bf.insert_array(&build)?, Some(2));

        let expr = BloomFilterPhysicalExpr::new(col("k", &schema)?, Arc::new(bf));
        let probe = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from(vec![
                Some("alpha"),
                None,
                Some("gamma"),
                Some("beta"),
            ]))],
        )?;
        let out = expr.evaluate(&probe)?.into_array(4)?;
        let bools = out.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(bools.value(0));
        assert!(!bools.value(1)); // NULL always false
        assert!(!bools.value(2));
        assert!(bools.value(3));
        Ok(())
    }

    #[test]
    fn array_min_max_and_merge_handle_edge_cases_and_type_mismatches() {
        // Empty and all-null arrays return None.
        let empty = Int64Array::from(Vec::<i64>::new());
        assert_eq!(array_min_max(&empty), None);
        let all_null = Int64Array::from(vec![None, None]);
        assert_eq!(array_min_max(&all_null), None);

        // Oversized string (>1024B) returns None so we never bloat RPCs or emit partial bounds.
        let big = "x".repeat(MAX_STRING_BOUND_BYTES + 1);
        let big_arr = StringArray::from(vec![Some("a"), Some(big.as_str())]);
        assert_eq!(array_min_max(&big_arr), None);

        // Utf8View and LargeUtf8 succeed.
        let view_arr = StringViewArray::from(vec![Some("zeta"), None, Some("alpha")]);
        assert_eq!(
            array_min_max(&view_arr),
            Some((
                ScalarValue::Utf8View(Some("alpha".to_string())),
                ScalarValue::Utf8View(Some("zeta".to_string())),
            ))
        );
        let large_arr = LargeStringArray::from(vec![Some("b"), Some("a")]);
        assert_eq!(
            array_min_max(&large_arr),
            Some((
                ScalarValue::LargeUtf8(Some("a".to_string())),
                ScalarValue::LargeUtf8(Some("b".to_string())),
            ))
        );

        // Mismatched scalar types (Utf8 vs Utf8View) return false from merge_scalar_bounds.
        let mut bounds = Some((
            ScalarValue::Utf8(Some("a".to_string())),
            ScalarValue::Utf8(Some("m".to_string())),
        ));
        assert!(!merge_scalar_bounds(
            &mut bounds,
            ScalarValue::Utf8View(Some("n".to_string())),
            ScalarValue::Utf8View(Some("z".to_string())),
        ));

        // cast_scalar_bounds casts Utf8 -> Utf8View cleanly.
        let cast = cast_scalar_bounds(
            ScalarValue::Utf8(Some("a".to_string())),
            ScalarValue::Utf8(Some("z".to_string())),
            &DataType::Utf8View,
        );
        assert_eq!(
            cast,
            Some((
                ScalarValue::Utf8View(Some("a".to_string())),
                ScalarValue::Utf8View(Some("z".to_string())),
            ))
        );
    }

    #[test]
    fn shrink_to_fit_folds_oversized_filter_without_false_negatives() {
        let mut filter = SplitBlockBloomFilter::new(LARGE_JOIN_BLOOM_BLOCKS);
        assert_eq!(filter.num_blocks(), LARGE_JOIN_BLOOM_BLOCKS);

        // Empty filter is a no-op.
        filter.shrink_to_fit();
        assert_eq!(filter.num_blocks(), LARGE_JOIN_BLOOM_BLOCKS);

        // Insert 2,000 distinct keys into the 16 MiB filter, then fold down.
        for k in 0..2_000u64 {
            filter.insert_hash(hash_u64(k));
        }
        filter.shrink_to_fit();
        assert!(
            filter.num_blocks() <= 1024,
            "expected oversized filter to shrink dramatically, got {} blocks",
            filter.num_blocks()
        );
        // Zero false negatives across all inserted keys.
        for k in 0..2_000u64 {
            assert!(
                filter.contains_hash(hash_u64(k)),
                "false negative for key {k} after shrink_to_fit"
            );
        }
        // Very low false positive rate on absent keys.
        let fps = (100_000..110_000u64)
            .filter(|&k| filter.contains_hash(hash_u64(k)))
            .count();
        assert!(
            fps < 50,
            "unexpectedly high false positive count after shrink_to_fit: {fps}/10000"
        );
    }
}
