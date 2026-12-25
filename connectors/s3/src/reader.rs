//! Random access over an S3 object, backed by ranged `GET` requests.
//!
//! Parquet is read footer-first and then one column chunk at a time, so it
//! needs to seek rather than consume a byte stream. Serving those seeks as
//! HTTP range requests keeps reads proportional to the columns actually
//! projected, instead of downloading the whole object to read part of it.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use commons::api::connector::QueryOutput;
use commons::api::errors::ConnectorError;
use commons::utils::memory_budget::{MemoryBudget, MetadataReservation, Reservation};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::{AsyncFileReader, MetadataSuffixFetch};
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};

use crate::client::{ByteRange, S3Client};
use crate::page_header;
use crate::parquet_plan::{self, Chunk};

/// How many range requests to keep in flight when Parquet asks for several at
/// once. Reading a row group fetches one range per projected column, and
/// issuing them together hides most of the per-request latency; the cap keeps
/// a wide projection from opening a connection per column.
const MAX_CONCURRENT_RANGES: usize = 8;

/// Parquet otherwise probes the last 8 bytes and then fetches the footer in a
/// second request. Most footers fit in this much, so one request suffices.
const METADATA_PREFETCH: usize = 64 * 1024;

/// Parsing a footer needs about this many times its encoded size at its
/// peak: 64 columns by 1024 row groups measured 6.7 MiB encoded, 27.6 MiB
/// parsed and 34.5 MiB while parsing.
const METADATA_EXPANSION: u64 = 5;

/// The parsed offset index takes about two to two and a half times its
/// encoded size, plus about 80 bytes per column chunk, which dominates when
/// row groups hold a row or two.
const OFFSET_INDEX_EXPANSION: u64 = 3;
const OFFSET_INDEX_BYTES_PER_CHUNK: u64 = 96;

/// A footer or offset index parsed larger than reserved is dropped and read
/// again under the larger reservation. The second attempt reserves what the
/// first one measured, so it fits unless the file changed in between.
const METADATA_ATTEMPTS: usize = 2;

/// arrow-flight's default message size, which the Flight service keeps.
const FLIGHT_MESSAGE_BYTES: usize = 2 * 1024 * 1024;

/// Adjacent ranges, such as the consecutive pages of a row range, are fetched
/// in one request up to this size. Larger requests would serialize what
/// separate column chunks fetch in parallel.
const COALESCE_LIMIT: u64 = 4 * 1024 * 1024;

/// Every column chunk of the file, ordered by offset, so a fetched range can
/// be traced to the column it belongs to. It refers to the read's metadata
/// rather than copying it, since that metadata is held to a share of the
/// budget.
pub(crate) struct ColumnChunks {
    metadata: Arc<ParquetMetaData>,
    spans: Vec<ChunkSpan>,
}

struct ChunkSpan {
    start: u64,
    end: u64,
    row_group: usize,
    column: usize,
}

impl ColumnChunks {
    pub(crate) fn new(metadata: Arc<ParquetMetaData>) -> Self {
        let mut spans: Vec<ChunkSpan> = metadata
            .row_groups()
            .iter()
            .enumerate()
            .flat_map(|(row_group, group)| {
                group.columns().iter().enumerate().map(move |(column, chunk)| {
                    let (start, length) = chunk.byte_range();
                    ChunkSpan {
                        start,
                        end: start.saturating_add(length),
                        row_group,
                        column,
                    }
                })
            })
            .collect();
        spans.sort_unstable_by_key(|span| span.start);
        Self { metadata, spans }
    }

    /// The indexes of `ranges` grouped by the column chunk they fall in.
    fn by_chunk(&self, ranges: &[Range<u64>]) -> BTreeMap<usize, Vec<usize>> {
        let mut chunks: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for (position, range) in ranges.iter().enumerate() {
            let Some(index) = self
                .spans
                .partition_point(|span| span.start <= range.start)
                .checked_sub(1)
            else {
                continue;
            };
            if range.start < self.spans[index].end {
                chunks.entry(index).or_default().push(position);
            }
        }
        chunks
    }

    fn chunk(&self, index: usize) -> Chunk<'_> {
        let span = &self.spans[index];
        Chunk::new(&self.metadata, span.row_group, span.column)
    }

    /// The decode estimate of each column chunk the ranges fall in, for the
    /// ranges read from it.
    fn decode_estimate(&self, ranges: &[Range<u64>]) -> u64 {
        self.by_chunk(ranges)
            .into_iter()
            .map(|(index, positions)| {
                let read: Vec<Range<u64>> = positions.iter().map(|&p| ranges[p].clone()).collect();
                self.chunk(index).fetched_decode_estimate(&read)
            })
            .sum()
    }

    /// What decoding the fetched `data` needs: each column's dictionary and
    /// largest data page, decompressed, as their page headers state. A column
    /// whose headers cannot be read keeps its estimate.
    fn decode_need(&self, ranges: &[Range<u64>], data: &[Bytes]) -> u64 {
        self.by_chunk(ranges)
            .into_iter()
            .map(|(index, positions)| {
                let headers: Option<Vec<(u64, u64)>> = positions
                    .iter()
                    .map(|&p| page_header::largest_pages(&data[p]))
                    .collect();
                match headers {
                    Some(pages) => {
                        let dictionary = pages.iter().map(|&(dictionary, _)| dictionary).max().unwrap_or(0);
                        let largest = pages.iter().map(|&(_, largest)| largest).max().unwrap_or(0);
                        dictionary + largest
                    },
                    None => {
                        let read: Vec<Range<u64>> = positions.iter().map(|&p| ranges[p].clone()).collect();
                        self.chunk(index).fetched_decode_estimate(&read)
                    },
                }
            })
            .sum()
    }
}

/// A parsed footer and the part of the metadata budget it holds, which is
/// returned when the footer drops.
pub struct Footer {
    metadata: ArrowReaderMetadata,
    reservation: Option<MetadataReservation>,
}

impl Footer {
    pub fn metadata(&self) -> &ArrowReaderMetadata {
        &self.metadata
    }

    fn parsed_size(&self) -> u64 {
        self.metadata.metadata().memory_size() as u64
    }

    /// Resizes the reservation to `bytes` without waiting, and tells whether
    /// it now holds that much.
    fn hold(&mut self, budget: &MemoryBudget, bytes: u64) -> bool {
        self.reservation
            .as_mut()
            .is_none_or(|reservation| reservation.try_resize(budget, bytes))
    }
}

/// What adding the offset index to a footer came to.
enum WithIndex {
    Done(Footer),
    /// The footer was dropped because holding it with its index needs this
    /// many bytes more than were free.
    Retry(u64),
}

pub enum FooterError {
    /// The footer can never fit the metadata budget.
    TooLarge(ConnectorError),
    Failed(ConnectorError),
}

impl From<FooterError> for ConnectorError {
    fn from(error: FooterError) -> Self {
        match error {
            FooterError::TooLarge(error) | FooterError::Failed(error) => error,
        }
    }
}

/// The encoded metadata length from the last 8 bytes of a Parquet file.
fn footer_length(tail: &[u8]) -> Option<u64> {
    let footer = tail.get(tail.len().checked_sub(8)?..)?;
    let magic = &footer[4..];
    (magic == b"PAR1" || magic == b"PARE")
        .then(|| u64::from(u32::from_le_bytes([footer[0], footer[1], footer[2], footer[3]])))
}

#[derive(Clone)]
pub struct S3AsyncFileReader {
    client: Arc<S3Client>,
    key: String,
    budget: Option<Arc<MemoryBudget>>,
    budget_wait: Duration,
    column_chunks: Option<Arc<ColumnChunks>>,
}

impl S3AsyncFileReader {
    pub fn new(client: Arc<S3Client>, key: String) -> Self {
        Self {
            client,
            key,
            budget: None,
            budget_wait: Duration::ZERO,
            column_chunks: None,
        }
    }

    /// Every fetch first reserves its size, plus the memory its columns need
    /// to decode, waiting up to `wait` for other reads to release theirs.
    pub fn with_budget(mut self, budget: Arc<MemoryBudget>, wait: Duration) -> Self {
        self.budget = Some(budget);
        self.budget_wait = wait;
        self
    }

    /// Lets fetches of column data reserve the decode estimate of the columns
    /// they read. Without it only the fetched bytes are reserved, which is
    /// all reading the footer needs.
    fn with_column_chunks(mut self, metadata: Arc<ParquetMetaData>) -> Self {
        self.column_chunks = Some(Arc::new(ColumnChunks::new(metadata)));
        self
    }

    /// Adds the offset index, which locates each page, to `metadata`.
    async fn load_offset_index(&mut self, metadata: ParquetMetaData) -> Result<ParquetMetaData, ConnectorError> {
        let mut reader = ParquetMetaDataReader::new_with_metadata(metadata)
            .with_offset_index_policy(PageIndexPolicy::Optional)
            .with_column_index_policy(PageIndexPolicy::Skip);
        reader
            .load_page_index(&mut *self)
            .await
            .and_then(|()| reader.finish())
            .map_err(|e| format_readers::map_parquet_error(e, "Failed to read the Parquet offset index"))
    }

    /// Reads and parses the footer. Under a budget, the encoded length in
    /// the last 8 bytes is checked and its parsing estimate reserved from the
    /// metadata budget before parsing, so a footer too large to hold is
    /// refused without being parsed.
    pub async fn load_footer(&mut self) -> Result<Footer, FooterError> {
        let result = self.parse_footer().await;
        if let Err(FooterError::TooLarge(error) | FooterError::Failed(error)) = &result {
            self.log_refusal(error);
        }
        result
    }

    async fn parse_footer(&mut self) -> Result<Footer, FooterError> {
        self.parse_footer_holding(0).await
    }

    /// Parses the footer holding at least `at_least` of the metadata budget.
    /// A footer parsed larger than reserved is dropped before waiting for its
    /// size, so the pool never misses memory held while a read waits.
    async fn parse_footer_holding(&mut self, at_least: u64) -> Result<Footer, FooterError> {
        let mut at_least = at_least;
        for _ in 0..METADATA_ATTEMPTS {
            match self.try_parse_footer(at_least).await? {
                Ok(footer) => return Ok(footer),
                Err(parsed) => at_least = parsed,
            }
        }
        Err(FooterError::Failed(self.metadata_changed()))
    }

    async fn try_parse_footer(&mut self, at_least: u64) -> Result<Result<Footer, u64>, FooterError> {
        let prefetch = self.metadata_prefetch();
        let tail = {
            let _reservation = self.reserve(prefetch as u64).await.map_err(failed)?;
            self.fetch(ByteRange::suffix(prefetch as u64)).await.map_err(failed)?
        };
        let budget = self.budget.clone();
        let reservation = match &budget {
            Some(budget) => {
                let estimate = footer_length(&tail)
                    .map_or(0, |encoded| encoded.saturating_mul(METADATA_EXPANSION))
                    .max(at_least);
                parquet_plan::check_metadata_size("parsing the Parquet footer", estimate, budget)
                    .map_err(FooterError::TooLarge)?;
                Some(
                    budget
                        .reserve_metadata(estimate, self.budget_wait)
                        .await
                        .map_err(FooterError::Failed)?,
                )
            },
            None => None,
        };
        let metadata = ParquetMetaDataReader::new()
            .with_prefetch_hint(Some(prefetch))
            .load_via_suffix_and_finish(Prefetched {
                reader: self,
                tail: Some(tail),
                prefetch,
            })
            .await
            .and_then(|metadata| ArrowReaderMetadata::try_new(Arc::new(metadata), ArrowReaderOptions::new()))
            .map_err(|e| {
                FooterError::Failed(format_readers::map_parquet_error(e, "Failed to read Parquet metadata"))
            })?;
        let mut footer = Footer { metadata, reservation };
        if let Some(budget) = &budget {
            parquet_plan::check_metadata(footer.metadata.metadata(), budget).map_err(FooterError::TooLarge)?;
            let bytes = footer.parsed_size().max(at_least);
            if !footer.hold(budget, bytes) {
                return Ok(Err(bytes));
            }
        }
        Ok(Ok(footer))
    }

    fn metadata_changed(&self) -> ConnectorError {
        ConnectorError::IOError(format!(
            "the Parquet metadata of {} changed while it was read; retry the request",
            self.key
        ))
    }

    /// Streams every row of the object in batches of at most `batch_size`
    /// rows, reusing `footer` when it was already read. Under a budget, the
    /// read is refused before any row when the plan shows it could never fit.
    pub async fn read_batches(mut self, footer: Option<Footer>, batch_size: usize) -> QueryOutput {
        let footer = match footer {
            Some(footer) => footer,
            None => self.load_footer().await?,
        };
        let footer = self.fit_to_budget(footer).await.inspect_err(|e| self.log_refusal(e))?;
        let slices = parquet_plan::plan(footer.metadata.metadata(), self.budget.as_deref(), batch_size)
            .inspect_err(|e| self.log_refusal(e))?;
        let Footer { metadata, reservation } = footer;
        let reader = self.with_column_chunks(metadata.metadata().clone());
        let join = format_readers::JoinBatches {
            max_rows: batch_size,
            target_bytes: parquet_plan::TARGET_BATCH_BYTES,
            message_bytes: FLIGHT_MESSAGE_BYTES,
        };
        let stream = format_readers::read_parquet_slices(reader, metadata, slices, Some(join));
        Ok(Box::pin(stream.inspect(move |_| {
            let _reservation = &reservation;
        })))
    }

    /// Refuses metadata too large to hold, and adds the offset index when the
    /// plan needs it: to read a row group in parts, or to find pages and rows
    /// larger than the column averages suggest.
    async fn fit_to_budget(&mut self, footer: Footer) -> Result<Footer, ConnectorError> {
        let Some(budget) = self.budget.clone() else {
            return Ok(footer);
        };
        parquet_plan::check_metadata(footer.metadata.metadata(), &budget)?;
        let has_offset_index = footer
            .metadata
            .metadata()
            .page_index()
            .is_some_and(|index| index.has_offset_indexes());
        let required = parquet_plan::needs_row_ranges(footer.metadata.metadata(), &budget);
        if has_offset_index || !(required || parquet_plan::offset_index_helps(footer.metadata.metadata())) {
            return Ok(footer);
        }
        let mut footer = footer;
        for _ in 0..METADATA_ATTEMPTS {
            match self.add_offset_index(footer, required, &budget).await? {
                WithIndex::Done(footer) => return Ok(footer),
                WithIndex::Retry(bytes) => footer = self.parse_footer_holding(bytes).await?,
            }
        }
        Err(self.metadata_changed())
    }

    /// Reserves the offset index's parsing estimate before fetching it. An
    /// index that only sharpens estimates is skipped when it would not fit;
    /// one the plan requires is waited for, with the footer dropped first.
    async fn add_offset_index(
        &mut self,
        mut footer: Footer,
        required: bool,
        budget: &MemoryBudget,
    ) -> Result<WithIndex, ConnectorError> {
        let estimate = footer.parsed_size() + offset_index_estimate(footer.metadata.metadata());
        if required {
            parquet_plan::check_metadata_size("loading the Parquet offset index", estimate, budget)?;
        } else if estimate > budget.metadata_cap() {
            return Ok(WithIndex::Done(footer));
        }
        if !footer.hold(budget, estimate) {
            return Ok(if required {
                WithIndex::Retry(estimate)
            } else {
                WithIndex::Done(footer)
            });
        }
        let Footer { metadata, reservation } = footer;
        // With the reader metadata dropped the footer has one owner, so
        // adding the index moves it rather than holding two copies.
        let parsed = metadata.metadata().clone();
        drop(metadata);
        let with_index = self.load_offset_index(Arc::unwrap_or_clone(parsed)).await?;
        let mut footer = Footer {
            metadata: arrow_metadata(with_index.clone())?,
            reservation,
        };
        if required {
            parquet_plan::check_metadata(footer.metadata.metadata(), budget)?;
            let bytes = footer.parsed_size();
            return Ok(if footer.hold(budget, bytes) {
                WithIndex::Done(footer)
            } else {
                WithIndex::Retry(bytes)
            });
        }
        let bytes = footer.parsed_size();
        if bytes > budget.metadata_cap() || !footer.hold(budget, bytes) {
            // The index only sharpens estimates here, so a file that fits
            // without it is read without it rather than refused.
            drop(footer.metadata);
            footer.metadata = arrow_metadata(with_index.into_builder().set_page_index(None).build())?;
            let bytes = footer.parsed_size();
            footer.hold(budget, bytes);
        }
        Ok(WithIndex::Done(footer))
    }

    fn log_refusal(&self, error: &ConnectorError) {
        if matches!(error, ConnectorError::ResourceExhausted(_)) {
            tracing::warn!(
                path = self.key,
                budget_bytes = self.budget.as_ref().map(|budget| budget.bytes()),
                reason = %error,
                "Parquet read refused by the read buffer budget"
            );
        }
    }

    /// A budget smaller than the default prefetch would refuse even a tiny
    /// file's footer.
    fn metadata_prefetch(&self) -> usize {
        self.budget.as_ref().map_or(METADATA_PREFETCH, |budget| {
            METADATA_PREFETCH.min(usize::try_from(budget.bytes()).unwrap_or(usize::MAX))
        })
    }

    /// Carries the [`ConnectorError`] through Parquet's error type so the
    /// actionable S3 message survives; `format_readers` unwraps it again.
    async fn fetch(&self, range: ByteRange) -> parquet::errors::Result<Bytes> {
        self.client
            .get_range(&self.key, range)
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))
    }

    fn refuse(&self, error: ConnectorError, bytes: u64) -> ParquetError {
        tracing::warn!(
            path = self.key,
            bytes,
            budget_bytes = self.budget.as_ref().map(|budget| budget.bytes()),
            reason = %error,
            "Parquet read refused by the read buffer budget"
        );
        ParquetError::External(Box::new(error))
    }

    async fn reserve(&self, bytes: u64) -> parquet::errors::Result<Option<Reservation>> {
        let Some(budget) = &self.budget else {
            return Ok(None);
        };
        budget
            .reserve(bytes, self.budget_wait)
            .await
            .map(Some)
            .map_err(|e| self.refuse(e, bytes))
    }

    async fn fetch_ranges(&self, ranges: Vec<Range<u64>>) -> parquet::errors::Result<Vec<Bytes>> {
        let fetched: u64 = ranges.iter().map(|range| range.end.saturating_sub(range.start)).sum();
        let estimate = self
            .column_chunks
            .as_ref()
            .map_or(0, |chunks| chunks.decode_estimate(&ranges));
        // Reserved as one amount: a reader holding part of a row group while
        // it waits for the rest could deadlock with another doing the same.
        let reservation = self.reserve(fetched + estimate).await?;
        let data = self.download(&ranges, reservation.as_ref()).await?;
        let need = match (&self.budget, &self.column_chunks) {
            (Some(_), Some(chunks)) => fetched + chunks.decode_need(&ranges, &data),
            _ => 0,
        };
        if need <= fetched + estimate {
            return Ok(data);
        }
        // The page headers show larger pages than the estimate allowed for.
        // Everything is given back before waiting for the larger amount, so
        // the read never holds part of the budget while it waits for more.
        drop(data);
        drop(reservation);
        if let Some(budget) = &self.budget
            && !budget.fits(need)
        {
            let error = budget.refuse(budget.exceeds_budget(
                "decoding the pages of a row group",
                need,
                "raise the Flight memory limit or write the file with smaller pages",
            ));
            return Err(self.refuse(error, need));
        }
        let reservation = self.reserve(need).await?;
        self.download(&ranges, reservation.as_ref()).await
    }

    /// Fetches `ranges`, joining adjacent ones into single requests, and ties
    /// every returned piece to `reservation`.
    async fn download(
        &self,
        ranges: &[Range<u64>],
        reservation: Option<&Reservation>,
    ) -> parquet::errors::Result<Vec<Bytes>> {
        let groups = coalesce_ranges(ranges);
        let requests: Vec<ByteRange> = groups.iter().map(|(range, _)| to_byte_range(range)).collect();
        let fetched: Vec<Bytes> = futures::stream::iter(requests.into_iter().map(|range| self.fetch(range)))
            .buffered(MAX_CONCURRENT_RANGES)
            .try_collect()
            .await?;
        // An empty range is not expressible as an HTTP range header, and S3
        // would answer 416 rather than an empty body.
        let mut data = vec![Bytes::new(); ranges.len()];
        for ((group, members), bytes) in groups.iter().zip(fetched) {
            let bytes = reservation.map_or(bytes.clone(), |reservation| reservation.hold(bytes));
            for &member in members {
                let range = &ranges[member];
                data[member] = bytes.slice((range.start - group.start) as usize..(range.end - group.start) as usize);
            }
        }
        Ok(data)
    }
}

/// Groups non-empty `ranges` into requests: each range in order joins the
/// previous group when it starts where that group ends and the group stays
/// within [`COALESCE_LIMIT`].
fn coalesce_ranges(ranges: &[Range<u64>]) -> Vec<(Range<u64>, Vec<usize>)> {
    let mut groups: Vec<(Range<u64>, Vec<usize>)> = Vec::new();
    for (index, range) in ranges.iter().enumerate() {
        if range.start >= range.end {
            continue;
        }
        match groups.last_mut() {
            Some((group, members)) if group.end == range.start && range.end - group.start <= COALESCE_LIMIT => {
                group.end = range.end;
                members.push(index);
            },
            _ => groups.push((range.clone(), vec![index])),
        }
    }
    groups
}

fn arrow_metadata(metadata: ParquetMetaData) -> Result<ArrowReaderMetadata, ConnectorError> {
    ArrowReaderMetadata::try_new(Arc::new(metadata), ArrowReaderOptions::new())
        .map_err(|e| format_readers::map_parquet_error(e, "Failed to read Parquet metadata"))
}

/// What the offset index adds to the parsed metadata, from the encoded
/// lengths the footer records.
fn offset_index_estimate(metadata: &ParquetMetaData) -> u64 {
    metadata
        .row_groups()
        .iter()
        .flat_map(|row_group| row_group.columns())
        .filter_map(|column| column.offset_index_length())
        .map(|length| (length.max(0) as u64).saturating_mul(OFFSET_INDEX_EXPANSION) + OFFSET_INDEX_BYTES_PER_CHUNK)
        .sum()
}

fn failed(error: ParquetError) -> FooterError {
    FooterError::Failed(format_readers::map_parquet_error(
        error,
        "Failed to read Parquet metadata",
    ))
}

/// Serves Parquet's first footer request from the tail already fetched to
/// read the footer length, so the footer costs no extra request.
struct Prefetched<'a> {
    reader: &'a mut S3AsyncFileReader,
    tail: Option<Bytes>,
    prefetch: usize,
}

impl parquet::arrow::async_reader::MetadataFetch for Prefetched<'_> {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        self.reader.get_bytes(range)
    }
}

impl MetadataSuffixFetch for Prefetched<'_> {
    fn fetch_suffix(&mut self, suffix: usize) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        // A tail shorter than the prefetch is the whole object.
        let prefetch = self.prefetch;
        if let Some(tail) = self.tail.take_if(|tail| suffix <= tail.len() || tail.len() < prefetch) {
            return futures::future::ready(Ok(tail.slice(tail.len().saturating_sub(suffix)..))).boxed();
        }
        let mut reader = &mut *self.reader;
        async move { reader.fetch_suffix(suffix).await }.boxed()
    }
}

/// Parquet asks for a half-open `start..end`; HTTP ranges are inclusive.
fn to_byte_range(range: &Range<u64>) -> ByteRange {
    ByteRange::new(range.start, Some(range.end - 1))
}

impl AsyncFileReader for S3AsyncFileReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            let mut data = self.fetch_ranges(vec![range]).await?;
            Ok(data.pop().unwrap_or_default())
        }
        .boxed()
    }

    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        async move { self.fetch_ranges(ranges).await }.boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let prefetch = self.metadata_prefetch();
            let metadata = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .with_prefetch_hint(Some(prefetch))
                .load_via_suffix_and_finish(&mut *self)
                .await?;
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
}

/// Lets Parquet read the footer with `bytes=-n` before the object length is
/// known, which avoids a `HEAD` on every open.
impl MetadataSuffixFetch for &mut S3AsyncFileReader {
    fn fetch_suffix(&mut self, suffix: usize) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            let reservation = self.reserve(suffix as u64).await?;
            let data = self.fetch(ByteRange::suffix(suffix as u64)).await?;
            // Parquet keeps the prefetched tail while it fetches a footer
            // larger than the prefetch. Holding the reservation on that tail
            // as well would make the footer fetch wait on its own read.
            Ok(match reservation {
                Some(reservation) if suffix > self.metadata_prefetch() => reservation.hold(data),
                _ => data,
            })
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{S3Client, S3ClientConfig};
    use crate::parquet_plan::{DECODE_BYTES_PER_COLUMN, row_group_reservation};
    use crate::signing::Credentials;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use commons::api::errors::ConnectorError;
    use std::sync::Mutex;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn sample_parquet(rows: usize) -> Bytes {
        sample_parquet_with_row_groups(rows, rows)
    }

    /// Names are padded so each row group is several KiB, well above the
    /// budget's 1 KiB granularity.
    fn sample_parquet_with_row_groups(rows: usize, row_group_rows: usize) -> Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let ids: Vec<i32> = (0..rows as i32).collect();
        let names: Vec<String> = (0..rows).map(|i| format!("name-{i}-{}", "x".repeat(i % 97))).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(ids)), Arc::new(StringArray::from(names))],
        )
        .unwrap();

        let mut buffer = Vec::new();
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group_rows))
            .build();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buffer)
    }

    fn metadata(object: &Bytes) -> ParquetMetaData {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        SerializedFileReader::new(object.clone()).unwrap().metadata().clone()
    }

    fn row_group_needs(object: &Bytes) -> Vec<u64> {
        let metadata = metadata(object);
        (0..metadata.num_row_groups())
            .map(|index| row_group_reservation(&metadata, index))
            .collect()
    }

    fn write_parquet(batches: &[RecordBatch], props: parquet::file::properties::WriterProperties) -> Bytes {
        let mut buffer = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, batches[0].schema(), Some(props)).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
        Bytes::from(buffer)
    }

    fn names_batch(rows: usize, name: impl Fn(usize) -> String) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let ids: Vec<i32> = (0..rows as i32).collect();
        let names: Vec<String> = (0..rows).map(name).collect();
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(ids)), Arc::new(StringArray::from(names))],
        )
        .unwrap()
    }

    fn ranges_fetched(server: &RangeServer) -> Vec<String> {
        server.ranges.lock().unwrap().clone()
    }

    fn column_ranges(object: &Bytes) -> Vec<(u64, u64)> {
        metadata(object)
            .row_groups()
            .iter()
            .flat_map(|row_group| row_group.columns())
            .map(|column| column.byte_range())
            .collect()
    }

    /// The footer and page index follow every column chunk, so a refusal
    /// before any row fetches nothing below the end of the last chunk.
    fn assert_no_column_data_fetched(server: &RangeServer, object: &Bytes) {
        let data_end = column_ranges(object)
            .iter()
            .map(|(start, length)| start + length)
            .max()
            .unwrap();
        for header in ranges_fetched(server) {
            let spec = header.strip_prefix("bytes=").unwrap();
            if spec.starts_with('-') {
                continue;
            }
            let start: u64 = spec.split_once('-').unwrap().0.parse().unwrap();
            assert!(start >= data_end, "{header} reads column data below byte {data_end}");
        }
    }

    fn small_pages() -> parquet::file::properties::WriterProperties {
        parquet::file::properties::WriterProperties::builder()
            .set_data_page_size_limit(16 * 1024)
            .set_dictionary_enabled(false)
            .build()
    }

    fn without_offset_index() -> parquet::file::properties::WriterProperties {
        parquet::file::properties::WriterProperties::builder()
            .set_data_page_size_limit(16 * 1024)
            .set_dictionary_enabled(false)
            .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
            .set_offset_index_disabled(true)
            .build()
    }

    async fn collect(reader: S3AsyncFileReader, batch_size: usize) -> Vec<RecordBatch> {
        reader
            .read_batches(None, batch_size)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap()
    }

    struct RangeServer {
        addr: std::net::SocketAddr,
        ranges: Arc<Mutex<Vec<String>>>,
    }

    /// Serves `object` over HTTP, honouring `Range` in both the `start-end`
    /// and suffix forms, and recording every range header it is asked for.
    async fn spawn_range_server(object: Bytes) -> RangeServer {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let recorded = ranges.clone();

        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let object = object.clone();
                let recorded = recorded.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let n = sock.read(&mut buf).await.unwrap();
                    let request = String::from_utf8_lossy(&buf[..n]).into_owned();

                    let header = request
                        .lines()
                        .find_map(|line| line.strip_prefix("range: ").or_else(|| line.strip_prefix("Range: ")))
                        .map(str::trim)
                        .map(str::to_string);
                    recorded
                        .lock()
                        .unwrap()
                        .push(header.clone().unwrap_or_else(|| "<no range>".to_string()));

                    let total = object.len() as u64;
                    let (status, body) = match header.as_deref().and_then(|h| h.strip_prefix("bytes=")) {
                        Some(spec) if spec.starts_with('-') => {
                            let n: u64 = spec[1..].parse().unwrap();
                            let start = total.saturating_sub(n);
                            ("206 Partial Content", object.slice(start as usize..))
                        },
                        Some(spec) => {
                            let (start, end) = spec.split_once('-').unwrap();
                            let start: u64 = start.parse().unwrap();
                            let end: u64 = if end.is_empty() {
                                total - 1
                            } else {
                                end.parse::<u64>().unwrap().min(total - 1)
                            };
                            ("206 Partial Content", object.slice(start as usize..=end as usize))
                        },
                        None => ("200 OK", object.clone()),
                    };

                    let head = format!(
                        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        body.len()
                    );
                    sock.write_all(head.as_bytes()).await.unwrap();
                    sock.write_all(&body).await.unwrap();
                });
            }
        });

        RangeServer { addr, ranges }
    }

    fn budgeted_reader(addr: std::net::SocketAddr, budget: &Arc<MemoryBudget>, wait: Duration) -> S3AsyncFileReader {
        reader_for(addr, "data/a.parquet").with_budget(budget.clone(), wait)
    }

    async fn read_all(reader: S3AsyncFileReader) -> Result<usize, ConnectorError> {
        let stream = reader.read_batches(None, 100).await?;
        let batches: Vec<RecordBatch> = stream.try_collect().await?;
        Ok(batches.iter().map(|b| b.num_rows()).sum())
    }

    fn reader_for(addr: std::net::SocketAddr, key: &str) -> S3AsyncFileReader {
        S3AsyncFileReader::new(client_for(addr), key.to_string())
    }

    fn client_for(addr: std::net::SocketAddr) -> Arc<S3Client> {
        let client = S3Client::new(S3ClientConfig {
            bucket: "test-bucket".to_string(),
            region: "us-east-1".to_string(),
            endpoint: Some(format!("http://{addr}")),
            credentials: Credentials {
                access_key_id: "test-access-key".to_string(),
                secret_access_key: "test-secret-key".to_string(),
                session_token: None,
            },
            ca_cert: None,
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(5),
        })
        .unwrap();
        Arc::new(client)
    }

    /// GetFlightInfo and DoGet each read the schema before reading, so the
    /// footer read for the schema is reused rather than fetched again.
    #[tokio::test]
    async fn a_request_reads_the_footer_once() {
        use commons::api::connector::{DataReader, QueryOptions};
        let server = spawn_range_server(sample_parquet(100)).await;
        let reader = crate::connector::S3Reader::new(
            client_for(server.addr),
            None,
            commons::utils::config::ConnectorConfig::default(),
        );

        let query = reader.schema("data/a.parquet").await.unwrap();
        let batches: Vec<RecordBatch> = reader
            .read_tabular(query, &QueryOptions::default())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 100);
        let footers = ranges_fetched(&server)
            .iter()
            .filter(|range| range.starts_with("bytes=-"))
            .count();
        assert_eq!(footers, 1, "{:?}", ranges_fetched(&server));
    }

    #[tokio::test]
    async fn reads_a_parquet_schema_over_ranges() {
        let server = spawn_range_server(sample_parquet(100)).await;
        let schema = format_readers::read_parquet_schema_from(reader_for(server.addr, "data/a.parquet"))
            .await
            .unwrap();

        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).name(), "id");
        assert_eq!(schema.field(1).name(), "name");
    }

    #[tokio::test]
    async fn reads_parquet_batches_over_ranges() {
        let server = spawn_range_server(sample_parquet(100)).await;
        let stream = format_readers::read_parquet_batches_from(reader_for(server.addr, "data/a.parquet"), 25)
            .await
            .unwrap();

        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 100);
        assert!(batches.len() > 1, "a batch size below the row count should split");
    }

    /// The point of the exercise: reading the file must not pull it whole.
    #[tokio::test]
    async fn never_requests_the_whole_object() {
        let object = sample_parquet(20_000);
        let total = object.len() as u64;
        assert!(
            total > 4 * METADATA_PREFETCH as u64,
            "the object must dwarf the footer prefetch"
        );
        let server = spawn_range_server(object).await;

        let stream = format_readers::read_parquet_batches_from(reader_for(server.addr, "data/a.parquet"), 1_000)
            .await
            .unwrap();
        let _: Vec<RecordBatch> = stream.try_collect().await.unwrap();

        let ranges = ranges_fetched(&server);
        assert!(!ranges.is_empty());
        for header in &ranges {
            let spec = header
                .strip_prefix("bytes=")
                .unwrap_or_else(|| panic!("unranged request: {header}"));
            let length: u64 = match spec.strip_prefix('-') {
                Some(suffix) => suffix.parse().unwrap(),
                None => {
                    let (start, end) = spec.split_once('-').unwrap();
                    end.parse::<u64>().unwrap() - start.parse::<u64>().unwrap() + 1
                },
            };
            assert!(length < total, "{header} covers the whole {total} byte object");
        }
    }

    #[tokio::test]
    async fn footer_is_read_as_a_suffix_range() {
        let server = spawn_range_server(sample_parquet(10)).await;
        format_readers::read_parquet_schema_from(reader_for(server.addr, "data/a.parquet"))
            .await
            .unwrap();

        let ranges = server.ranges.lock().unwrap().clone();
        assert!(
            ranges.first().is_some_and(|r| r.starts_with("bytes=-")),
            "the first read should be a suffix fetch of the footer, got {ranges:?}"
        );
    }

    #[tokio::test]
    async fn empty_range_is_served_without_a_request() {
        let server = spawn_range_server(sample_parquet(10)).await;
        let mut reader = reader_for(server.addr, "data/a.parquet");

        assert!(reader.get_bytes(10..10).await.unwrap().is_empty());
        assert!(
            server.ranges.lock().unwrap().is_empty(),
            "an empty range should not reach the network"
        );
    }

    #[tokio::test]
    async fn concurrent_ranges_return_in_request_order() {
        let object = sample_parquet(50);
        let server = spawn_range_server(object.clone()).await;
        let mut reader = reader_for(server.addr, "data/a.parquet");

        let got = reader.get_byte_ranges(vec![0..4, 8..12, 4..8]).await.unwrap();

        assert_eq!(got[0], object.slice(0..4));
        assert_eq!(got[1], object.slice(8..12));
        assert_eq!(got[2], object.slice(4..8));
    }

    /// If Parquet kept a finished row group's buffers while fetching the
    /// next, a budget holding only one row group would stall here and the
    /// short wait would fail the read.
    #[tokio::test]
    async fn reads_every_row_group_under_a_budget_that_fits_one() {
        let object = sample_parquet_with_row_groups(4_000, 1_000);
        let needs = row_group_needs(&object);
        assert_eq!(needs.len(), 4);
        let largest = *needs.iter().max().unwrap();
        let budget = Arc::new(MemoryBudget::new(largest + largest / 2 + 16 * 1024));
        assert!(
            budget.bytes() < needs.iter().sum(),
            "the budget must not hold the whole file"
        );
        assert!(budget.bytes() > METADATA_PREFETCH as u64);

        let server = spawn_range_server(object).await;
        let rows = read_all(budgeted_reader(server.addr, &budget, Duration::from_secs(2)))
            .await
            .unwrap();

        assert_eq!(rows, 4_000);
        assert_eq!(
            budget.available_bytes(),
            budget.bytes(),
            "every reservation is returned"
        );
    }

    /// A row group written as a single page cannot be split, so it is
    /// refused before any row even though the file has an offset index.
    #[tokio::test]
    async fn a_row_group_of_one_page_larger_than_the_budget_is_refused_before_any_row() {
        let object = sample_parquet(4_000);
        let budget = Arc::new(MemoryBudget::new(row_group_needs(&object)[0] / 2));
        let server = spawn_range_server(object.clone()).await;

        let reader = budgeted_reader(server.addr, &budget, Duration::from_secs(30));
        let error = reader.read_batches(None, 100).await.err().unwrap();

        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");
        assert!(
            error.message().starts_with("one page of every column needs"),
            "{}",
            error.message()
        );
        assert!(error.message().contains("read buffer budget"), "{}", error.message());
        assert_no_column_data_fetched(&server, &object);
        assert_eq!(budget.available_bytes(), budget.bytes());
    }

    #[tokio::test]
    async fn a_row_group_larger_than_the_budget_without_an_offset_index_is_refused_before_any_row() {
        let batch = names_batch(8_000, |i| format!("name-{i}-{}", "x".repeat(i % 97)));
        let object = write_parquet(&[batch], without_offset_index());
        let budget = Arc::new(MemoryBudget::new(row_group_needs(&object)[0] / 3));
        let server = spawn_range_server(object.clone()).await;

        let reader = budgeted_reader(server.addr, &budget, Duration::from_secs(30));
        let error = reader.read_batches(None, 100).await.err().unwrap();

        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");
        assert!(error.message().starts_with("a row group needs"), "{}", error.message());
        assert!(error.message().contains("page index"), "{}", error.message());
        assert_no_column_data_fetched(&server, &object);
    }

    /// With an offset index, a row group larger than the budget is read a
    /// range of rows at a time, fetching only the pages holding them.
    #[tokio::test]
    async fn a_row_group_larger_than_the_budget_is_read_in_parts() {
        let batch = names_batch(8_000, |i| format!("name-{i}-{}", "x".repeat(i % 97)));
        let object = write_parquet(&[batch], small_pages());
        let need = row_group_needs(&object)[0];
        let budget = Arc::new(MemoryBudget::new(need / 3));
        assert!(budget.bytes() > METADATA_PREFETCH as u64);
        let server = spawn_range_server(object.clone()).await;

        let batches = collect(budgeted_reader(server.addr, &budget, Duration::from_secs(5)), 100).await;

        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                ids.values().to_vec()
            })
            .collect();
        assert_eq!(ids, (0..8_000).collect::<Vec<_>>(), "every row once, in order");
        let whole_chunks: Vec<String> = column_ranges(&object)
            .iter()
            .map(|(start, length)| format!("bytes={start}-{}", start + length - 1))
            .collect();
        let fetched = ranges_fetched(&server);
        assert!(
            fetched.iter().all(|range| !whole_chunks.contains(range)),
            "no column chunk is fetched whole: {fetched:?}"
        );
        assert_eq!(budget.available_bytes(), budget.bytes());
    }

    /// The refusal must not wait until the oversized row group is reached,
    /// by which time earlier row groups have already been streamed.
    #[tokio::test]
    async fn a_later_oversized_row_group_is_refused_before_any_row() {
        let small = names_batch(200, |i| format!("name-{i}"));
        let large = names_batch(8_000, |i| format!("name-{i}-{}", "x".repeat(i % 97)));
        let object = write_parquet(&[small, large], Default::default());
        let needs = row_group_needs(&object);
        let budget = Arc::new(MemoryBudget::new(
            (needs[1] / 2).max(METADATA_PREFETCH as u64 + 16 * 1024),
        ));
        assert!(needs[0] < budget.bytes() && budget.bytes() < needs[1]);
        let server = spawn_range_server(object.clone()).await;

        let reader = budgeted_reader(server.addr, &budget, Duration::from_secs(30));
        let error = reader.read_batches(None, 100).await.err().unwrap();

        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");
        assert_no_column_data_fetched(&server, &object);
    }

    /// Repeated strings dictionary-encode to almost nothing but decode in
    /// full, so batches are sized from the unencoded size, not `batch_size`.
    #[tokio::test]
    async fn wide_rows_are_read_in_batches_of_bounded_size() {
        let schema = Arc::new(Schema::new(vec![Field::new("payload", DataType::Utf8, false)]));
        let payload = StringArray::from(vec!["x".repeat(64 * 1024); 512]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(payload)]).unwrap();
        let object = write_parquet(&[batch], Default::default());
        assert!(object.len() < 256 * 1024, "the file is {} bytes", object.len());
        let server = spawn_range_server(object).await;

        let batches = collect(reader_for(server.addr, "data/a.parquet"), 512).await;

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 512);
        let rows_per_batch = (crate::parquet_plan::TARGET_BATCH_BYTES / (64 * 1024)) as usize;
        assert!(
            batches.iter().all(|batch| batch.num_rows() <= rows_per_batch),
            "{:?}",
            batches.iter().map(RecordBatch::num_rows).collect::<Vec<_>>()
        );
    }

    /// Repeated text compresses to almost nothing, so its page decompresses
    /// to far more than the column's average ratio suggests. Only the page
    /// header states its size, and the file has no page index.
    fn one_packed_page(rows: usize) -> Bytes {
        let batch = names_batch(rows, |_| "A".repeat(64 * 1024));
        let props = parquet::file::properties::WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
            .set_data_page_size_limit(64 * 1024 * 1024)
            .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
            .set_offset_index_disabled(true)
            .build();
        let object = write_parquet(&[batch], props);
        assert!(object.len() < 256 * 1024, "the file is {} bytes", object.len());
        object
    }

    #[tokio::test]
    async fn a_page_larger_than_its_estimate_is_reserved_from_its_header() {
        let object = one_packed_page(128);
        let page = 128 * 64 * 1024;
        assert!(row_group_needs(&object)[0] < 3 * DECODE_BYTES_PER_COLUMN);

        let budget = Arc::new(MemoryBudget::new(3 * page));
        let server = spawn_range_server(object.clone()).await;
        let rows = read_all(budgeted_reader(server.addr, &budget, Duration::from_secs(5)))
            .await
            .unwrap();
        assert_eq!(rows, 128);
        assert_eq!(budget.available_bytes(), budget.bytes());
        let data: Vec<String> = ranges_fetched(&server)
            .into_iter()
            .filter(|range| !range.starts_with("bytes=-"))
            .collect();
        assert_eq!(
            data.len(),
            2,
            "the row group is fetched again once its pages are known: {data:?}"
        );
        assert_eq!(data[0], data[1]);

        let budget = Arc::new(MemoryBudget::new(page / 2));
        let server = spawn_range_server(object).await;
        let error = read_all(budgeted_reader(server.addr, &budget, Duration::from_secs(5)))
            .await
            .err()
            .unwrap();
        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");
        assert!(
            error
                .message()
                .starts_with("decoding the pages of a row group needs 9 MiB"),
            "{}",
            error.message()
        );
        assert_eq!(budget.available_bytes(), budget.bytes());
    }

    /// Wide rows among many short ones in the same page are invisible to
    /// metadata, so rows are decoded in parts and joined by measured size.
    #[tokio::test]
    async fn wide_rows_inside_a_page_of_short_rows_get_bounded_batches() {
        let batch = names_batch(200_512, |i| {
            if i < 512 {
                "A".repeat(64 * 1024)
            } else {
                "x".to_string()
            }
        });
        let object = write_parquet(&[batch], Default::default());
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024));
        let server = spawn_range_server(object).await;

        let batches = collect(budgeted_reader(server.addr, &budget, Duration::from_secs(5)), 512).await;

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 200_512);
        let largest = batches.iter().map(RecordBatch::get_array_memory_size).max().unwrap() as u64;
        assert!(
            largest <= crate::parquet_plan::TARGET_BATCH_BYTES + 64 * 1024,
            "a batch of {largest} bytes"
        );
        assert!(batches.iter().all(|batch| batch.num_rows() <= 512));
    }

    #[test]
    fn adjacent_ranges_share_a_request_up_to_the_limit() {
        let limit = COALESCE_LIMIT;
        let ranges = vec![0..10, 10..20, 30..40, 40..40, 40..50, 50..limit + 31];
        let groups = coalesce_ranges(&ranges);
        assert_eq!(
            groups,
            vec![(0..20, vec![0, 1]), (30..50, vec![2, 4]), (50..limit + 31, vec![5])]
        );
        assert_eq!(coalesce_ranges(&[0..10, 10..limit]), vec![(0..limit, vec![0, 1])]);
    }

    /// Reading a row range fetches every selected page as its own range.
    #[tokio::test]
    async fn consecutive_pages_are_fetched_together() {
        let object = many_pages();
        let mut index = ParquetMetaDataReader::new().with_offset_index_policy(PageIndexPolicy::Required);
        index.try_parse(&object).unwrap();
        let pages: usize = index
            .finish()
            .unwrap()
            .page_index()
            .unwrap()
            .offset_index(0, 1)
            .unwrap()
            .page_locations()
            .len();
        let budget = Arc::new(MemoryBudget::new(row_group_needs(&object)[0] / 3));
        let server = spawn_range_server(object).await;

        let rows = read_all(budgeted_reader(server.addr, &budget, Duration::from_secs(5)))
            .await
            .unwrap();

        assert_eq!(rows, 8_000);
        let requests = ranges_fetched(&server).len();
        assert!(requests * 10 < pages, "{requests} requests for {pages} pages");
    }

    /// View arrays decoded from uncompressed pages refer to the fetched
    /// bytes, and with them the row group's reservation. A batch carried
    /// from one row group into the next would hold that reservation while
    /// the next row group waits for it.
    #[tokio::test]
    async fn a_batch_referring_to_one_row_group_is_sent_before_the_next_is_fetched() {
        use arrow::array::StringViewArray;
        let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8View, false)]));
        let group = |first: usize| {
            let names = StringViewArray::from_iter_values(
                (first..first + 1_200).map(|i| format!("{i:06}{}", "x".repeat(1024))),
            );
            RecordBatch::try_new(schema.clone(), vec![Arc::new(names)]).unwrap()
        };
        let props = parquet::file::properties::WriterProperties::builder()
            .set_dictionary_enabled(false)
            .build();
        let object = write_parquet(&[group(0), group(1_200)], props);
        let needs = row_group_needs(&object);
        assert_eq!(needs.len(), 2);
        let budget = Arc::new(MemoryBudget::new(needs[0] + needs[0] / 2));
        assert!(
            needs[0] + needs[1] > budget.bytes(),
            "the two row groups cannot be held at once"
        );
        let server = spawn_range_server(object).await;

        // Like Flight, each batch is dropped once sent.
        let mut stream = budgeted_reader(server.addr, &budget, Duration::from_millis(500))
            .read_batches(None, 1_000)
            .await
            .unwrap();
        let mut rows = 0;
        while let Some(batch) = stream.try_next().await.unwrap() {
            assert_eq!(batch.schema().field(0).data_type(), &DataType::Utf8View);
            rows += batch.num_rows();
        }

        assert_eq!(rows, 2_400);
        drop(stream);
        assert_eq!(budget.available_bytes(), budget.bytes());
    }

    /// An Arrow dictionary column measures as one copy of each value, but
    /// Flight sends it hydrated, a copy per row.
    #[tokio::test]
    async fn dictionary_columns_are_sent_hydrated_in_bounded_batches() {
        use arrow::array::DictionaryArray;
        use arrow::datatypes::Int32Type;
        let width = 64 * 1024;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        )]));
        let payload = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0; 512]),
            Arc::new(StringArray::from(vec!["x".repeat(width)])),
        )
        .unwrap();
        let batch = RecordBatch::try_new(schema, vec![Arc::new(payload)]).unwrap();
        let object = write_parquet(&[batch], Default::default());
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024));
        let server = spawn_range_server(object).await;

        let batches = collect(budgeted_reader(server.addr, &budget, Duration::from_secs(5)), 512).await;

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 512);
        for batch in &batches {
            assert_eq!(batch.schema().field(0).data_type(), &DataType::Utf8);
            assert!(
                batch.get_array_memory_size() as u64 <= parquet_plan::TARGET_BATCH_BYTES + 2 * width as u64,
                "{} rows of {width} bytes",
                batch.num_rows()
            );
        }
    }

    fn many_pages() -> Bytes {
        let batch = names_batch(8_000, |i| format!("name-{i}-{}", "x".repeat(i % 97)));
        let props = parquet::file::properties::WriterProperties::builder()
            .set_data_page_size_limit(1024)
            .set_write_batch_size(16)
            .set_dictionary_enabled(false)
            .build();
        write_parquet(&[batch], props)
    }

    fn parsed_without_index(object: &Bytes) -> ParquetMetaData {
        let mut reader = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Skip);
        reader.try_parse(object).unwrap();
        reader.finish().unwrap()
    }

    fn kib(bytes: u64) -> u64 {
        bytes.div_ceil(1024) * 1024
    }

    /// An offset index that only sharpens estimates is not fetched when the
    /// metadata budget has no room for it, rather than parsed and then held
    /// while waiting for room.
    #[tokio::test]
    async fn an_optional_offset_index_is_skipped_without_room_in_the_metadata_budget() {
        let batch = names_batch(4_000, |i| format!("{i:05}{}", "x".repeat(1024)));
        let object = write_parquet(&[batch], small_pages());
        assert!(
            offset_index_estimate(&parsed_without_index(&object)) > 1024,
            "the index needs room of its own"
        );
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024).with_metadata_budget(1024 * 1024));
        let server = spawn_range_server(object.clone()).await;
        let mut reader = budgeted_reader(server.addr, &budget, Duration::from_secs(5));
        let footer = reader.load_footer().await.ok().unwrap();
        assert!(parquet_plan::offset_index_helps(footer.metadata().metadata()));
        let held = budget.metadata_bytes() - budget.available_metadata_bytes();
        let full = budget
            .reserve_metadata(budget.available_metadata_bytes(), Duration::ZERO)
            .await
            .unwrap();
        let requests = ranges_fetched(&server).len();

        let WithIndex::Done(footer) = reader.add_offset_index(footer, false, &budget).await.unwrap() else {
            panic!("an optional index never makes the footer wait");
        };
        assert!(footer.metadata().metadata().page_index().is_none());
        assert_eq!(ranges_fetched(&server).len(), requests, "the index is not fetched");
        assert_eq!(
            budget.metadata_bytes() - budget.available_metadata_bytes(),
            held + full.bytes()
        );

        drop(full);
        let WithIndex::Done(footer) = reader.add_offset_index(footer, false, &budget).await.unwrap() else {
            panic!("an optional index never makes the footer wait");
        };
        assert!(
            footer
                .metadata()
                .metadata()
                .page_index()
                .is_some_and(|index| index.has_offset_indexes())
        );
        drop(footer);
        assert_eq!(budget.available_metadata_bytes(), budget.metadata_bytes());
    }

    /// A read that needs the offset index but finds no room for it drops its
    /// parsed footer before waiting, then reads the footer again.
    #[tokio::test]
    async fn a_required_offset_index_waits_without_holding_the_parsed_footer() {
        let object = many_pages();
        let plain = parsed_without_index(&object);
        let footer_estimate = kib(footer_length(&object).unwrap() * METADATA_EXPANSION);
        let with_index = plain.memory_size() as u64 + offset_index_estimate(&plain);
        assert!(
            with_index > footer_estimate,
            "the index does not fit where the footer was parsed"
        );
        let budget = Arc::new(MemoryBudget::new(row_group_needs(&object)[0] / 3).with_metadata_budget(4 * 1024 * 1024));
        let other = budget
            .reserve_metadata(budget.metadata_bytes() - footer_estimate, Duration::ZERO)
            .await
            .unwrap();
        let server = spawn_range_server(object).await;
        let reader = budgeted_reader(server.addr, &budget, Duration::from_secs(5));

        let footers = |server: &RangeServer| {
            ranges_fetched(server)
                .iter()
                .filter(|range| range.starts_with("bytes=-"))
                .count()
        };

        let read = tokio::spawn(read_all(reader));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!read.is_finished(), "the read waits for room for the index");
        assert_eq!(footers(&server), 2, "the footer was dropped and is read again");

        drop(other);
        assert_eq!(read.await.unwrap().unwrap(), 8_000);
        assert_eq!(footers(&server), 2);
        assert_eq!(budget.available_metadata_bytes(), budget.metadata_bytes());
    }

    /// The footer length in the last 8 bytes shows how much parsing needs,
    /// so a footer too large to hold is refused before it is fetched whole.
    #[tokio::test]
    async fn a_footer_too_large_to_parse_is_refused_before_parsing() {
        let batches: Vec<RecordBatch> = (0..1_000).map(|_| names_batch(10, |i| format!("name-{i}"))).collect();
        let object = write_parquet(&batches, Default::default());
        let encoded = footer_length(&object).unwrap();
        assert!(encoded > METADATA_PREFETCH as u64, "the footer is {encoded} bytes");
        let budget =
            Arc::new(MemoryBudget::new(64 * 1024 * 1024).with_metadata_budget(4 * METADATA_EXPANSION * encoded / 2));
        assert!(budget.metadata_cap() < METADATA_EXPANSION * encoded);
        let server = spawn_range_server(object.clone()).await;

        let reader = budgeted_reader(server.addr, &budget, Duration::from_secs(5));
        let error = reader.read_batches(None, 100).await.err().unwrap();

        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");
        assert!(
            error.message().starts_with("parsing the Parquet footer needs"),
            "{}",
            error.message()
        );
        assert!(
            error.message().contains("Parquet metadata budget"),
            "{}",
            error.message()
        );
        assert_eq!(ranges_fetched(&server), vec![format!("bytes=-{METADATA_PREFETCH}")]);
        assert_eq!(budget.available_metadata_bytes(), budget.metadata_bytes());
    }

    /// The parsed footer stays in memory until the stream drops, and so does
    /// its share of the metadata budget, sized to what parsing produced.
    #[tokio::test]
    async fn a_read_holds_its_parsed_footer_in_the_metadata_budget() {
        let object = sample_parquet_with_row_groups(4_000, 100);
        let parsed = metadata(&object).memory_size() as u64;
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024).with_metadata_budget(64 * 1024 * 1024));
        let server = spawn_range_server(object).await;

        let mut stream = budgeted_reader(server.addr, &budget, Duration::from_secs(5))
            .read_batches(None, 100)
            .await
            .unwrap();
        stream.try_next().await.unwrap().unwrap();

        let held = budget.metadata_bytes() - budget.available_metadata_bytes();
        assert_eq!(held, parsed.div_ceil(1024) * 1024);
        drop(stream);
        assert_eq!(budget.available_metadata_bytes(), budget.metadata_bytes());
    }

    #[tokio::test]
    async fn a_budget_smaller_than_the_footer_prefetch_still_reads_a_small_file() {
        let object = sample_parquet(10);
        let budget = Arc::new(MemoryBudget::new(32 * 1024).with_metadata_budget(64 * 1024));
        assert!(budget.bytes() < METADATA_PREFETCH as u64);
        let server = spawn_range_server(object).await;

        let batches = collect(budgeted_reader(server.addr, &budget, Duration::from_secs(1)), 100).await;

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 10);
        assert!(ranges_fetched(&server)[0] == "bytes=-32768");
    }

    /// Listing tables reads every schema and must not fail on a file it
    /// could never read in full.
    #[tokio::test]
    async fn a_schema_read_ignores_oversized_row_groups() {
        let object = sample_parquet(4_000);
        let budget = Arc::new(MemoryBudget::new(row_group_needs(&object)[0] / 2));
        let server = spawn_range_server(object).await;

        let schema =
            format_readers::read_parquet_schema_from(budgeted_reader(server.addr, &budget, Duration::from_secs(1)))
                .await
                .unwrap();

        assert_eq!(schema.fields().len(), 2);
    }

    /// Compressed bytes understate what decoding holds: a row group that
    /// compresses well still needs room for its decompressed pages.
    #[tokio::test]
    async fn a_well_compressed_row_group_reserves_its_decoded_pages() {
        let batch = names_batch(4_000, |i| format!("{i:06}-{}", "x".repeat(500)));
        let props = parquet::file::properties::WriterProperties::builder()
            .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
            .set_dictionary_enabled(false)
            .build();
        let object = write_parquet(&[batch], props);
        let metadata = metadata(&object);
        let row_group = metadata.row_group(0);
        let compressed = row_group.compressed_size() as u64;
        let need = row_group_reservation(&metadata, 0);
        assert!(need > 10 * compressed, "need {need}, compressed {compressed}");
        let expected: u64 = row_group
            .columns()
            .iter()
            .map(|column| {
                column.compressed_size() as u64 + (column.uncompressed_size() as u64).min(DECODE_BYTES_PER_COLUMN)
            })
            .sum();
        assert_eq!(need, expected);

        let budget = Arc::new(MemoryBudget::new(
            (4 * compressed).max(METADATA_PREFETCH as u64 + 16 * 1024),
        ));
        assert!(budget.bytes() < need);
        let server = spawn_range_server(object.clone()).await;
        let reader = budgeted_reader(server.addr, &budget, Duration::from_secs(1));
        let error = reader.read_batches(None, 100).await.err().unwrap();
        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");

        let budget = Arc::new(MemoryBudget::new(need + 16 * 1024));
        let server = spawn_range_server(object).await;
        let rows = read_all(budgeted_reader(server.addr, &budget, Duration::from_secs(1)))
            .await
            .unwrap();
        assert_eq!(rows, 4_000);
    }

    #[test]
    fn decode_estimate_counts_each_column_chunk_once() {
        let object = sample_parquet_with_row_groups(2_000, 1_000);
        let metadata = Arc::new(metadata(&object));
        let chunks = ColumnChunks::new(metadata.clone());
        let allowance = |column: &parquet::file::metadata::ColumnChunkMetaData| {
            (column.uncompressed_size() as u64).min(DECODE_BYTES_PER_COLUMN)
        };
        let column = metadata.row_group(1).column(1);
        let (start, length) = column.byte_range();

        let halves = vec![start..start + length / 2, start + length / 2..start + length];
        assert_eq!(chunks.decode_estimate(&halves), allowance(column));

        let footer = object.len() as u64 - 8..object.len() as u64;
        assert_eq!(chunks.decode_estimate(&[footer]), 0);

        let whole_row_group: Vec<_> = metadata
            .row_group(0)
            .columns()
            .iter()
            .map(|column| {
                let (start, length) = column.byte_range();
                start..start + length
            })
            .collect();
        assert_eq!(
            chunks.decode_estimate(&whole_row_group),
            metadata.row_group(0).columns().iter().map(allowance).sum::<u64>()
        );
    }

    /// One 8 MiB page, far over the default allowance; only the offset index
    /// reveals it. pyarrow writes such pages by default, since 256 values are
    /// fewer than one write batch; parquet-rs needs its page limit raised.
    fn one_large_page() -> Bytes {
        let batch = names_batch(256, |i| format!("{i:05}{}", "x".repeat(32 * 1024)));
        let props = parquet::file::properties::WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_data_page_size_limit(64 * 1024 * 1024)
            .build();
        let object = write_parquet(&[batch], props);
        let mut reader = ParquetMetaDataReader::new().with_offset_index_policy(PageIndexPolicy::Required);
        reader.try_parse(&object).unwrap();
        let metadata = reader.finish().unwrap();
        let pages = metadata
            .page_index()
            .unwrap()
            .offset_index(0, 1)
            .unwrap()
            .page_locations();
        assert_eq!(pages.len(), 1);
        assert!(pages[0].compressed_page_size as u64 > 4 * DECODE_BYTES_PER_COLUMN);
        object
    }

    #[tokio::test]
    async fn a_page_larger_than_the_default_allowance_is_reserved_whole() {
        let object = one_large_page();
        let page = 8 * 1024 * 1024;
        assert!(row_group_needs(&object)[0] < page + DECODE_BYTES_PER_COLUMN + 64 * 1024);

        let budget = Arc::new(MemoryBudget::new(page + page / 2));
        let server = spawn_range_server(object.clone()).await;
        let reader = budgeted_reader(server.addr, &budget, Duration::from_secs(5));
        let error = reader.read_batches(None, 100).await.err().unwrap();
        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");
        assert!(
            error.message().starts_with("one page of every column needs 17 MiB"),
            "{}",
            error.message()
        );
        assert_no_column_data_fetched(&server, &object);

        let budget = Arc::new(MemoryBudget::new(3 * page));
        let server = spawn_range_server(object).await;
        let rows = read_all(budgeted_reader(server.addr, &budget, Duration::from_secs(5)))
            .await
            .unwrap();
        assert_eq!(rows, 256);
        assert_eq!(budget.available_bytes(), budget.bytes());
    }

    /// A few wide rows among many short ones barely move the average width,
    /// so batches sized from it would hold every wide row at once. Pages of
    /// 64 rows let the offset index place the wide rows.
    #[tokio::test]
    async fn rows_far_wider_than_the_average_get_smaller_batches() {
        let wide = 64 * 1024;
        let batch = names_batch(20_000, |i| if i < 256 { "x".repeat(wide) } else { format!("{i}") });
        let props = parquet::file::properties::WriterProperties::builder()
            .set_write_batch_size(64)
            .set_data_page_row_count_limit(64)
            .build();
        let object = write_parquet(&[batch], props);
        let average = row_group_needs(&object);
        assert_eq!(average.len(), 1);
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024));
        let server = spawn_range_server(object).await;

        let batches = collect(budgeted_reader(server.addr, &budget, Duration::from_secs(5)), 8_192).await;

        let rows: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(rows.iter().sum::<usize>(), 20_000);
        let rows_per_batch = (crate::parquet_plan::TARGET_BATCH_BYTES / wide as u64) as usize;
        assert!(rows[0] <= rows_per_batch, "{rows:?}");
        assert!(
            batches
                .iter()
                .all(|batch| batch.get_array_memory_size() as u64 <= 2 * crate::parquet_plan::TARGET_BATCH_BYTES),
            "{rows:?}"
        );
    }

    /// Without the offset index the same file falls back to the average,
    /// the documented limit of files written without a page index.
    #[tokio::test]
    async fn without_an_offset_index_batches_follow_the_average_width() {
        let wide = 64 * 1024;
        let batch = names_batch(20_000, |i| if i < 256 { "x".repeat(wide) } else { format!("{i}") });
        let object = write_parquet(&[batch], without_offset_index());
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024));
        let server = spawn_range_server(object).await;

        let batches = collect(budgeted_reader(server.addr, &budget, Duration::from_secs(5)), 8_192).await;

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 20_000);
        assert!(batches[0].num_rows() > 256);
    }

    /// Parquet keeps the prefetched tail while it fetches a larger footer; a
    /// budget that fits the footer alone must not deadlock on that tail.
    #[tokio::test]
    async fn a_footer_larger_than_the_prefetch_fits_a_budget_of_its_own_size() {
        let fields: Vec<Field> = (0..2_000)
            .map(|i| Field::new(format!("column_{i}"), DataType::Int32, false))
            .collect();
        let columns: Vec<arrow::array::ArrayRef> = (0..2_000)
            .map(|_| Arc::new(Int32Array::from(vec![1, 2, 3])) as arrow::array::ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let object = write_parquet(&[batch], Default::default());
        let tail = &object[object.len() - 8..object.len() - 4];
        let footer = u32::from_le_bytes(tail.try_into().unwrap()) as u64 + 8;
        assert!(footer > 2 * METADATA_PREFETCH as u64, "footer {footer}");

        let budget = Arc::new(MemoryBudget::new(footer + 8 * 1024));
        let server = spawn_range_server(object).await;
        let schema =
            format_readers::read_parquet_schema_from(budgeted_reader(server.addr, &budget, Duration::from_millis(200)))
                .await
                .unwrap();

        assert_eq!(schema.fields().len(), 2_000);
        assert_eq!(budget.available_bytes(), budget.bytes());
    }

    #[tokio::test]
    async fn concurrent_reads_take_turns_within_the_budget() {
        let object = sample_parquet(4_000);
        let need = row_group_needs(&object)[0];
        let budget = Arc::new(MemoryBudget::new(need + need / 2 + 16 * 1024));
        let server = spawn_range_server(object).await;

        let reads = (0..4).map(|_| read_all(budgeted_reader(server.addr, &budget, Duration::from_secs(5))));
        for rows in futures::future::join_all(reads).await {
            assert_eq!(rows.unwrap(), 4_000);
        }
        assert_eq!(budget.available_bytes(), budget.bytes());
    }

    #[tokio::test]
    async fn a_read_waiting_on_a_full_budget_times_out() {
        let object = sample_parquet(4_000);
        let budget = Arc::new(MemoryBudget::new(1024 * 1024));
        let held = budget.reserve(budget.bytes(), Duration::from_secs(1)).await.unwrap();
        let server = spawn_range_server(object).await;

        let error = read_all(budgeted_reader(server.addr, &budget, Duration::from_millis(100)))
            .await
            .unwrap_err();

        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");
        assert!(
            error.message().contains("too many concurrent reads"),
            "{}",
            error.message()
        );
        assert!(
            ranges_fetched(&server).is_empty(),
            "nothing is fetched before the budget admits it"
        );
        drop(held);
    }

    /// A refusal must keep its S3 message rather than surfacing as a generic
    /// Parquet IO error.
    #[tokio::test]
    async fn access_denied_survives_the_parquet_layer() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let _ = sock.read(&mut buf).await.unwrap();
                let body = r#"<Error><Code>AccessDenied</Code><Message>m</Message></Error>"#;
                let response = format!(
                    "HTTP/1.1 403 Forbidden\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                sock.write_all(response.as_bytes()).await.unwrap();
            }
        });

        let error = format_readers::read_parquet_schema_from(reader_for(addr, "datasets/a.parquet"))
            .await
            .unwrap_err();

        assert!(matches!(error, ConnectorError::ConnectionError(_)), "{error:?}");
        assert_eq!(
            error.message(),
            "access denied for 'datasets/a.parquet', the credentials lack permission (AccessDenied)"
        );
    }
}
