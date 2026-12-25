//! Reads the sizes in Parquet page headers.
//!
//! A page header is a Thrift compact struct in front of every page, and is
//! the only place a page's decompressed size is written. The offset index
//! records only compressed sizes, and how well one page compresses says
//! little about another. parquet-rs keeps its header parser private, so this
//! reads just the fields it needs and skips the rest.

const DICTIONARY_PAGE: i32 = 2;
const MAX_DEPTH: usize = 32;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PageHeader {
    pub(crate) dictionary: bool,
    pub(crate) uncompressed: u64,
    pub(crate) compressed: u64,
    pub(crate) header_len: usize,
}

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl Cursor<'_> {
    fn byte(&mut self) -> Option<u8> {
        let byte = *self.data.get(self.pos)?;
        self.pos += 1;
        Some(byte)
    }

    fn advance(&mut self, n: usize) -> Option<()> {
        let end = self.pos.checked_add(n)?;
        (end <= self.data.len()).then(|| self.pos = end)
    }

    fn varint(&mut self) -> Option<u64> {
        let mut value = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some(value);
            }
        }
        None
    }

    fn zigzag(&mut self) -> Option<i64> {
        let n = self.varint()?;
        Some((n >> 1) as i64 ^ -((n & 1) as i64))
    }

    fn skip(&mut self, kind: u8, depth: usize) -> Option<()> {
        if depth > MAX_DEPTH {
            return None;
        }
        match kind {
            1 | 2 => Some(()),
            3 => self.advance(1),
            4..=6 => self.varint().map(drop),
            7 => self.advance(8),
            8 => {
                let len = usize::try_from(self.varint()?).ok()?;
                self.advance(len)
            },
            9 | 10 => {
                let header = self.byte()?;
                let mut size = u64::from(header >> 4);
                if size == 15 {
                    size = self.varint()?;
                }
                let element = header & 0x0f;
                for _ in 0..size {
                    if matches!(element, 1 | 2) {
                        self.advance(1)?;
                    } else {
                        self.skip(element, depth + 1)?;
                    }
                }
                Some(())
            },
            11 => {
                let size = self.varint()?;
                if size > 0 {
                    let kinds = self.byte()?;
                    for _ in 0..size {
                        self.skip(kinds >> 4, depth + 1)?;
                        self.skip(kinds & 0x0f, depth + 1)?;
                    }
                }
                Some(())
            },
            12 => self.skip_struct(depth + 1),
            _ => None,
        }
    }

    fn field(&mut self, last: &mut i64) -> Option<Option<(i64, u8)>> {
        let header = self.byte()?;
        if header == 0 {
            return Some(None);
        }
        let delta = header >> 4;
        let id = if delta == 0 {
            self.zigzag()?
        } else {
            *last + i64::from(delta)
        };
        *last = id;
        Some(Some((id, header & 0x0f)))
    }

    fn skip_struct(&mut self, depth: usize) -> Option<()> {
        let mut last = 0;
        while let Some((_, kind)) = self.field(&mut last)? {
            self.skip(kind, depth)?;
        }
        Some(())
    }
}

/// The header at the start of `data`, or `None` when `data` does not start
/// with a complete, plausible one.
pub(crate) fn parse(data: &[u8]) -> Option<PageHeader> {
    let mut cursor = Cursor { data, pos: 0 };
    let (mut kind, mut uncompressed, mut compressed) = (None, None, None);
    let mut last = 0;
    while let Some((id, field)) = cursor.field(&mut last)? {
        match (id, field) {
            (1, 5) => kind = Some(cursor.zigzag()?),
            (2, 5) => uncompressed = Some(cursor.zigzag()?),
            (3, 5) => compressed = Some(cursor.zigzag()?),
            _ => cursor.skip(field, 0)?,
        }
    }
    let kind = i32::try_from(kind?).ok().filter(|kind| (0..=3).contains(kind))?;
    Some(PageHeader {
        dictionary: kind == DICTIONARY_PAGE,
        uncompressed: u64::try_from(uncompressed?).ok()?,
        compressed: u64::try_from(compressed?).ok()?,
        header_len: cursor.pos,
    })
}

/// The largest dictionary page and the largest data page decompressed, over
/// pages laid end to end in `data`. `None` unless the pages fill `data`
/// exactly, which a range starting anywhere but at a page would not.
pub(crate) fn largest_pages(data: &[u8]) -> Option<(u64, u64)> {
    let (mut dictionary, mut largest) = (0, 0);
    let mut pos = 0;
    while pos < data.len() {
        let header = parse(&data[pos..])?;
        if header.dictionary {
            dictionary = dictionary.max(header.uncompressed);
        } else {
            largest = largest.max(header.uncompressed);
        }
        let compressed = usize::try_from(header.compressed).ok()?;
        pos = pos.checked_add(header.header_len)?.checked_add(compressed)?;
    }
    (pos == data.len()).then_some((dictionary, largest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use bytes::Bytes;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use std::sync::Arc;

    fn write(props: parquet::file::properties::WriterProperties) -> Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let names: Vec<Option<String>> = (0..5_000)
            .map(|i| (i % 7 != 0).then(|| format!("name-{i}-{}", "x".repeat(i % 50))))
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from((0..5_000).collect::<Vec<_>>())),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap();
        let mut buffer = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buffer)
    }

    /// Compares against the pages parquet-rs itself reads, so every header
    /// field this parser skips, statistics included, is exercised.
    fn assert_matches_parquet(object: &Bytes) {
        let reader = SerializedFileReader::new(object.clone()).unwrap();
        let row_group = reader.metadata().row_group(0);
        for index in 0..row_group.num_columns() {
            let column = row_group.column(index);
            let (start, length) = column.byte_range();
            let chunk = &object[start as usize..(start + length) as usize];

            let mut pages = reader.get_row_group(0).unwrap().get_column_page_reader(index).unwrap();
            let (mut dictionary, mut largest) = (0, 0);
            while let Some(page) = pages.get_next_page().unwrap() {
                let size = page.buffer().len() as u64;
                match page.page_type() {
                    parquet::basic::PageType::DICTIONARY_PAGE => dictionary = dictionary.max(size),
                    _ => largest = largest.max(size),
                }
            }
            let (parsed_dictionary, parsed_largest) = largest_pages(chunk).unwrap();
            assert_eq!(parsed_dictionary, dictionary, "column {index}");
            assert_eq!(parsed_largest, largest, "column {index}");
        }
    }

    #[test]
    fn reads_the_pages_parquet_writes() {
        use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
        assert_matches_parquet(&write(
            WriterProperties::builder().set_data_page_size_limit(4096).build(),
        ));
        assert_matches_parquet(&write(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_2_0)
                .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
                .set_statistics_enabled(EnabledStatistics::Page)
                .set_write_page_header_statistics(true)
                .set_data_page_size_limit(4096)
                .build(),
        ));
    }

    #[test]
    fn a_range_that_does_not_start_at_a_page_is_not_read() {
        let object = write(Default::default());
        let reader = SerializedFileReader::new(object.clone()).unwrap();
        let (start, length) = reader.metadata().row_group(0).column(1).byte_range();
        let chunk = &object[start as usize..(start + length) as usize];
        assert!(largest_pages(&chunk[1..]).is_none());
        assert!(largest_pages(&chunk[..chunk.len() - 1]).is_none());
        assert!(parse(&[]).is_none());
        assert!(parse(&[0x15]).is_none());
    }
}
