//! Splits a Parquet read into slices that each fit the read buffer budget.
//!
//! Parquet buffers every selected page of a row group before decoding it, so
//! a whole row group is the default slice. A row group larger than the
//! budget is read a range of rows at a time instead, which fetches only the
//! pages holding those rows and needs the file's offset index to find them.

use std::ops::Range;

use commons::api::errors::ConnectorError;
use commons::utils::memory_budget::{MemoryBudget, Rounding, describe_size};
use format_readers::ParquetSlice;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::page_index::offset_index::{OffsetIndexMetaData, PageLocation};

/// Memory a column needs while its chunk is decoded: about one decompressed
/// page plus its dictionary. Writers default to 1 MiB pages and 1 MiB
/// dictionary pages, and this does not depend on how well the data compressed.
/// Some writers, pyarrow among them, check the page size only after each
/// batch of values (1024 by default), so wide values make far larger pages;
/// only the offset index shows those, and with it the largest page is
/// reserved instead.
pub(crate) const DECODE_BYTES_PER_COLUMN: u64 = 2 * 1024 * 1024;

/// Decoded bytes each batch aims for. The Flight encoder holds a whole batch
/// encoded while it sends it, so a streaming read holds about twice this
/// outside the budget, which is what the default read slot count allows for.
pub const TARGET_BATCH_BYTES: u64 = 4 * 1024 * 1024;

/// A row group read in parts aims for parts this fraction of the budget, so
/// several such reads can make progress at once.
const ROW_RANGE_BUDGET_DIVISOR: u64 = 4;

/// Rows of variable-width values are decoded this many times smaller than
/// the planned batch and joined back by measured size. Metadata cannot show
/// a few wide rows among many short ones in the same page, so a batch decoded
/// at the planned size could hold them all.
const DECODE_PARTS: usize = 8;

/// Row widths are kept in 1/1024 bytes, so a boolean column's bit per row
/// is not rounded up to a byte.
const WIDTH_UNITS_PER_BYTE: u128 = 1024;

fn size(value: i64) -> u64 {
    value.max(0) as u64
}

fn first_row(location: &PageLocation) -> usize {
    location.first_row_index.max(0) as usize
}

fn page_end(location: &PageLocation) -> u64 {
    size(location.offset).saturating_add(size(i64::from(location.compressed_page_size)))
}

fn width(bytes: u64, rows: usize) -> u128 {
    (u128::from(bytes) * WIDTH_UNITS_PER_BYTE).div_ceil(rows.max(1) as u128)
}

/// One column chunk of a row group and, once the offset index is loaded,
/// the location of each of its data pages.
pub(crate) struct Chunk<'a> {
    column: &'a ColumnChunkMetaData,
    offsets: Option<&'a OffsetIndexMetaData>,
    rows: usize,
}

impl<'a> Chunk<'a> {
    pub(crate) fn new(metadata: &'a ParquetMetaData, row_group: usize, column: usize) -> Self {
        let group = metadata.row_group(row_group);
        Self {
            column: group.column(column),
            offsets: metadata
                .page_index()
                .and_then(|index| index.offset_index(row_group, column)),
            rows: group.num_rows().max(0) as usize,
        }
    }

    fn pages(&self) -> &'a [PageLocation] {
        self.offsets.map_or(&[], |offsets| offsets.page_locations())
    }

    fn page_size(&self, page: usize) -> u64 {
        size(i64::from(self.pages()[page].compressed_page_size))
    }

    fn compressed(&self) -> u64 {
        size(self.column.compressed_size())
    }

    /// The dictionary page, which precedes the first data page.
    fn dictionary(&self) -> u64 {
        let (start, _) = self.column.byte_range();
        self.pages()
            .first()
            .map_or(0, |first| size(first.offset).saturating_sub(start))
    }

    /// `compressed` bytes of the chunk once decompressed, at the chunk's ratio.
    fn uncompressed(&self, compressed: u64) -> u64 {
        let uncompressed = u128::from(size(self.column.uncompressed_size()));
        let total = u128::from(self.compressed().max(1));
        u64::try_from(u128::from(compressed) * uncompressed / total).unwrap_or(u64::MAX)
    }

    /// What decoding `fetched` compressed bytes of the chunk holds, when the
    /// largest data page among them is `largest_page` compressed bytes: its
    /// dictionary and largest page decompressed, and at least
    /// [`DECODE_BYTES_PER_COLUMN`] unless all of `fetched` decompresses to
    /// less. Without the offset index the largest page is unknown and passed
    /// as 0.
    fn decode_estimate(&self, fetched: u64, largest_page: u64) -> u64 {
        let pages = self.uncompressed(self.dictionary() + largest_page);
        self.uncompressed(fetched).min(DECODE_BYTES_PER_COLUMN.max(pages))
    }

    /// What reading the whole chunk reserves: its compressed size plus its
    /// decode estimate.
    fn reservation(&self) -> u64 {
        let largest = (0..self.pages().len()).map(|page| self.page_size(page)).max();
        self.compressed() + self.decode_estimate(self.compressed(), largest.unwrap_or(0))
    }

    /// The decode estimate for the byte `ranges` read from this chunk. It
    /// matches what the read plan reserved for the same pages, so a planned
    /// slice never reserves more than the plan allowed for.
    pub(crate) fn fetched_decode_estimate(&self, ranges: &[Range<u64>]) -> u64 {
        let pages = self.pages();
        let fetched = ranges.iter().map(|range| range.end.saturating_sub(range.start)).sum();
        let largest = ranges
            .iter()
            .flat_map(|range| {
                let first = pages.partition_point(|location| page_end(location) <= range.start);
                pages[first..]
                    .iter()
                    .take_while(move |location| size(location.offset) < range.end)
            })
            .map(|location| size(i64::from(location.compressed_page_size)))
            .max();
        self.decode_estimate(fetched, largest.unwrap_or(0))
    }

    /// The data pages holding any of `rows`.
    fn pages_for(&self, rows: &Range<usize>) -> Range<usize> {
        let pages = self.pages();
        let first = pages
            .partition_point(|location| first_row(location) <= rows.start)
            .saturating_sub(1);
        let end = pages.partition_point(|location| first_row(location) < rows.end);
        first..end.max(first)
    }

    fn page_rows(&self, page: usize) -> usize {
        let pages = self.pages();
        let end = pages.get(page + 1).map_or(self.rows, first_row);
        end.saturating_sub(first_row(&pages[page]))
    }

    /// Decoded bytes per row of `rows`, in [`WIDTH_UNITS_PER_BYTE`]. For
    /// variable-width values the offset index gives each page's size, and the
    /// densest page holding one of the rows stands for all of them; without
    /// it the chunk's average stands in, which misses rows wider than the rest.
    fn row_width(&self, rows: &Range<usize>) -> u128 {
        let average = width(decoded_bytes(self.column), self.rows);
        if self.column.column_type() != PhysicalType::BYTE_ARRAY || self.offsets.is_none() {
            return average;
        }
        let unencoded = self
            .offsets
            .and_then(|offsets| offsets.unencoded_byte_array_data_bytes());
        let offsets_width = width(4 * size(self.column.num_values()), self.rows);
        self.pages_for(rows)
            .map(|page| {
                let data = unencoded
                    .and_then(|sizes| sizes.get(page))
                    .map_or_else(|| self.uncompressed(self.page_size(page)), |&bytes| size(bytes));
                width(data, self.page_rows(page)) + offsets_width
            })
            .max()
            .unwrap_or(average)
    }
}

fn chunks(metadata: &ParquetMetaData, row_group: usize) -> Vec<Chunk<'_>> {
    (0..metadata.row_group(row_group).num_columns())
        .map(|column| Chunk::new(metadata, row_group, column))
        .collect()
}

/// What reading every column of row group `index` whole reserves.
pub(crate) fn row_group_reservation(metadata: &ParquetMetaData, index: usize) -> u64 {
    chunks(metadata, index).iter().map(Chunk::reservation).sum()
}

/// The size of `column` once decoded into Arrow. Variable-width values use
/// the writer's unencoded size statistic where present; without it the
/// encoded size stands in, which understates dictionary-encoded columns.
fn decoded_bytes(column: &ColumnChunkMetaData) -> u64 {
    let values = size(column.num_values());
    match column.column_type() {
        PhysicalType::BOOLEAN => values.div_ceil(8),
        PhysicalType::INT32 | PhysicalType::FLOAT => 4 * values,
        PhysicalType::INT64 | PhysicalType::DOUBLE => 8 * values,
        PhysicalType::INT96 => 12 * values,
        PhysicalType::FIXED_LEN_BYTE_ARRAY => column.column_descr().type_length().max(0) as u64 * values,
        PhysicalType::BYTE_ARRAY => {
            let data = column
                .unencoded_byte_array_data_bytes()
                .unwrap_or_else(|| column.uncompressed_size());
            size(data) + 4 * values
        },
    }
}

/// Rows per batch for `rows` of a row group, so a batch of wide rows stays
/// near [`TARGET_BATCH_BYTES`] instead of `batch_size` times the row width.
fn batch_rows(chunks: &[Chunk], rows: &Range<usize>, batch_size: usize) -> usize {
    let batch_size = batch_size.max(1);
    if rows.is_empty() {
        return batch_size;
    }
    let width: u128 = chunks.iter().map(|chunk| chunk.row_width(rows)).sum();
    usize::try_from(u128::from(TARGET_BATCH_BYTES) * WIDTH_UNITS_PER_BYTE / width.max(1))
        .unwrap_or(usize::MAX)
        .clamp(1, batch_size)
}

/// Rows per decoded batch: the planned batch, or a part of it when the row
/// group has variable-width values whose rows may be far wider than planned.
fn decode_rows(chunks: &[Chunk], planned: usize) -> usize {
    let variable = chunks
        .iter()
        .any(|chunk| chunk.column.column_type() == PhysicalType::BYTE_ARRAY);
    if variable {
        (planned / DECODE_PARTS).max(1)
    } else {
        planned
    }
}

/// Whether any row group needs more than the whole budget, so the plan
/// needs the offset index to read it in parts.
pub(crate) fn needs_row_ranges(metadata: &ParquetMetaData, budget: &MemoryBudget) -> bool {
    (0..metadata.num_row_groups()).any(|index| row_group_reservation(metadata, index) > budget.bytes())
}

/// Whether the file's offset index would sharpen the estimates: a column
/// chunk large enough to hold pages over [`DECODE_BYTES_PER_COLUMN`], or a
/// row group decoding to more than one batch, whose rows may be far wider in
/// places than on average.
pub(crate) fn offset_index_helps(metadata: &ParquetMetaData) -> bool {
    metadata.row_groups().iter().any(|row_group| {
        let columns = row_group.columns();
        columns.iter().any(|column| column.offset_index_range().is_some())
            && (columns
                .iter()
                .any(|column| size(column.uncompressed_size()) > DECODE_BYTES_PER_COLUMN)
                || columns.iter().map(decoded_bytes).sum::<u64>() > TARGET_BATCH_BYTES)
    })
}

/// Refuses metadata that needs `bytes` when that is more than one file may
/// hold of the metadata pool.
pub(crate) fn check_metadata_size(what: &str, bytes: u64, budget: &MemoryBudget) -> Result<(), ConnectorError> {
    if bytes <= budget.metadata_cap() {
        return Ok(());
    }
    Err(budget.refuse(format!(
        "{what} needs {} of memory, more than the {} one file may hold of the {} Parquet metadata budget; \
         raise the Flight memory limit or write the file with fewer row groups or columns",
        describe_size(bytes, Rounding::Up),
        describe_size(budget.metadata_cap(), Rounding::Down),
        describe_size(budget.metadata_bytes(), Rounding::Down)
    )))
}

pub(crate) fn check_metadata(metadata: &ParquetMetaData, budget: &MemoryBudget) -> Result<(), ConnectorError> {
    check_metadata_size("the Parquet metadata", metadata.memory_size() as u64, budget)
}

/// The slices to read `metadata` in, each sized for `budget` when one is set.
pub(crate) fn plan(
    metadata: &ParquetMetaData,
    budget: Option<&MemoryBudget>,
    batch_size: usize,
) -> Result<Vec<ParquetSlice>, ConnectorError> {
    let mut slices = Vec::new();
    for index in 0..metadata.num_row_groups() {
        let chunks = chunks(metadata, index);
        let all_rows = 0..metadata.row_group(index).num_rows().max(0) as usize;
        let reservation: u64 = chunks.iter().map(Chunk::reservation).sum();
        let ranges = match budget.filter(|budget| reservation > budget.bytes()) {
            None => vec![None],
            Some(budget) => row_ranges(&chunks, &all_rows, reservation, budget)?
                .into_iter()
                .map(Some)
                .collect(),
        };
        for rows in ranges {
            let planned = batch_rows(&chunks, rows.as_ref().unwrap_or(&all_rows), batch_size);
            let batch_size = decode_rows(&chunks, planned);
            slices.push(ParquetSlice {
                row_group: index,
                rows,
                batch_size,
            });
        }
    }
    Ok(slices)
}

/// A column chunk with running totals of its page sizes, so the planner can
/// price many row ranges cheaply.
struct PagedChunk<'a, 'b> {
    chunk: &'b Chunk<'a>,
    sizes_before: Vec<u64>,
}

impl<'a, 'b> PagedChunk<'a, 'b> {
    fn new(chunk: &'b Chunk<'a>) -> Self {
        let mut sizes_before = Vec::with_capacity(chunk.pages().len() + 1);
        sizes_before.push(0);
        for page in 0..chunk.pages().len() {
            let total = sizes_before.last().copied().unwrap_or(0);
            sizes_before.push(total + chunk.page_size(page));
        }
        Self { chunk, sizes_before }
    }

    fn cursor(&self, start: usize) -> PageCursor {
        let pages = self.chunk.pages_for(&(start..start + 1));
        PageCursor {
            first: pages.start,
            end: pages.start,
            largest: 0,
        }
    }

    /// What Parquet fetches and decodes for the rows from the cursor's start
    /// to `end`: the dictionary page and every data page holding one of the
    /// rows. Ends only grow for a cursor, so its largest page is kept rather
    /// than found again.
    fn reservation(&self, cursor: &mut PageCursor, end: usize) -> u64 {
        let last = self.chunk.pages_for(&(end.saturating_sub(1)..end)).end;
        for page in cursor.end..last {
            cursor.largest = cursor.largest.max(self.chunk.page_size(page));
        }
        cursor.end = cursor.end.max(last);
        let fetched = self.chunk.dictionary() + self.sizes_before[cursor.end] - self.sizes_before[cursor.first];
        fetched + self.chunk.decode_estimate(fetched, cursor.largest)
    }
}

struct PageCursor {
    first: usize,
    end: usize,
    largest: u64,
}

/// Consecutive row ranges covering `rows`, each aiming for a fraction of the
/// budget. Ranges start and end on page boundaries, since a page is fetched
/// whole however few of its rows are selected.
fn row_ranges(
    chunks: &[Chunk],
    rows: &Range<usize>,
    whole: u64,
    budget: &MemoryBudget,
) -> Result<Vec<Range<usize>>, ConnectorError> {
    if chunks.iter().any(|chunk| chunk.offsets.is_none()) {
        return Err(budget.refuse(budget.exceeds_budget(
            "a row group",
            whole,
            "raise the Flight memory limit, or write the file with smaller row groups or with a page index \
             so it can be read in parts",
        )));
    }
    let columns: Vec<PagedChunk> = chunks.iter().map(PagedChunk::new).collect();
    let mut boundaries: Vec<usize> = chunks
        .iter()
        .flat_map(Chunk::pages)
        .map(first_row)
        .filter(|&row| rows.start < row && row < rows.end)
        .chain(std::iter::once(rows.end))
        .collect();
    boundaries.sort_unstable();
    boundaries.dedup();

    let target = budget.bytes() / ROW_RANGE_BUDGET_DIVISOR;
    let mut ranges = Vec::new();
    let mut start = rows.start;
    let mut next = 0;
    while start < rows.end {
        let mut cursors: Vec<PageCursor> = columns.iter().map(|column| column.cursor(start)).collect();
        let mut reservation = |end: usize| -> u64 {
            columns
                .iter()
                .zip(cursors.iter_mut())
                .map(|(column, cursor)| column.reservation(cursor, end))
                .sum()
        };
        let mut end = boundaries[next];
        let smallest = reservation(end);
        if smallest > budget.bytes() {
            return Err(budget.refuse(budget.exceeds_budget(
                "one page of every column",
                smallest,
                "raise the Flight memory limit or write the file with smaller pages",
            )));
        }
        while next + 1 < boundaries.len() && reservation(boundaries[next + 1]) <= target {
            next += 1;
            end = boundaries[next];
        }
        ranges.push(start..end);
        start = end;
        next += 1;
    }
    Ok(ranges)
}
