//! Joins small batches into batches near a byte target.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, StructArray, UInt32Array};
use arrow::compute::{cast, concat_batches, take};
use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use arrow::record_batch::RecordBatch;
use commons::api::connector::OutputStream;
use commons::api::errors::ConnectorError;
use futures::TryStreamExt;

/// How [`coalesce_batches`] joins batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinBatches {
    pub max_rows: usize,
    pub target_bytes: u64,
    /// The largest message the transport sends a batch in. Batches with
    /// columns the transport sends whole with each slice are joined up to
    /// this size, and cut into parts that fit it.
    pub message_bytes: usize,
}

struct Pending {
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: u64,
}

impl Pending {
    fn push(&mut self, batch: RecordBatch) {
        self.rows += batch.num_rows();
        self.bytes += batch.get_array_memory_size() as u64;
        self.batches.push(batch);
    }

    fn take(&mut self) -> Result<RecordBatch, ConnectorError> {
        self.rows = 0;
        self.bytes = 0;
        let batches = std::mem::take(&mut self.batches);
        if let [batch] = batches.as_slice() {
            return Ok(batch.clone());
        }
        concat_batches(&batches[0].schema(), &batches)
            .map_err(|e| ConnectorError::IOError(format!("Failed to join batches: {e}")))
    }
}

/// Joins consecutive batches of `stream` until adding the next would pass
/// `max_rows` rows or `target_bytes` in memory. A reader that decodes in
/// small batches, because it cannot know how wide its rows are, bounds each
/// batch by what it has measured rather than by a row count, and still sends
/// batches near the target. A batch larger than the target on its own is
/// passed through whole.
///
/// Each batch is first made what Flight will send. Dictionary columns are
/// hydrated, since Flight sends them hydrated and a batch measured by its
/// keys and dictionary alone could join into one many times the target.
/// String and binary views that refer to buffers far larger than the bytes
/// they use are compacted: Flight slices a batch by its buffer size and
/// writes every buffer a view refers to, and the whole values of a list
/// view, into each slice. For the same reason batches with such columns are
/// joined only up to `message_bytes`, and one larger on its own is cut into
/// parts that fit a message, each copied into buffers of its own. The
/// reader's schema must be passed through [`hydrated_schema`] to match.
pub fn coalesce_batches(stream: OutputStream, join: JoinBatches) -> OutputStream {
    let JoinBatches {
        max_rows,
        target_bytes,
        message_bytes,
    } = join;
    let max_rows = max_rows.max(1);
    Box::pin(async_stream::try_stream! {
        let mut input = stream;
        let mut pending = Pending { batches: Vec::new(), rows: 0, bytes: 0 };
        loop {
            let next = match input.try_next().await {
                Ok(next) => next,
                Err(error) => {
                    if !pending.batches.is_empty() {
                        for part in fit_messages(pending.take()?, message_bytes)? {
                            yield part;
                        }
                    }
                    Err(error)?
                },
            };
            let Some(batch) = next else { break };
            if batch.num_rows() == 0 {
                continue;
            }
            let batch = compact_views(hydrate_dictionaries(batch)?)?;
            let size = batch.get_array_memory_size() as u64;
            let target_bytes = if sent_whole(&batch.schema()) {
                target_bytes.min(message_bytes as u64)
            } else {
                target_bytes
            };
            if !pending.batches.is_empty()
                && (pending.rows + batch.num_rows() > max_rows || pending.bytes + size > target_bytes)
            {
                for part in fit_messages(pending.take()?, message_bytes)? {
                    yield part;
                }
            }
            pending.push(batch);
            if pending.rows >= max_rows || pending.bytes >= target_bytes {
                for part in fit_messages(pending.take()?, message_bytes)? {
                    yield part;
                }
            }
        }
        if !pending.batches.is_empty() {
            for part in fit_messages(pending.take()?, message_bytes)? {
                yield part;
            }
        }
    })
}

fn hydrated(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Dictionary(_, value) => hydrated(value),
        DataType::List(field) => DataType::List(hydrated_field(field)),
        DataType::LargeList(field) => DataType::LargeList(hydrated_field(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(hydrated_field(field), *size),
        DataType::ListView(field) => DataType::ListView(hydrated_field(field)),
        DataType::LargeListView(field) => DataType::LargeListView(hydrated_field(field)),
        DataType::Map(field, sorted) => DataType::Map(hydrated_field(field), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(hydrated_field).collect()),
        other => other.clone(),
    }
}

/// The schema of the batches [`coalesce_batches`] yields for input batches
/// of `schema`.
pub fn hydrated_schema(schema: &Schema) -> Schema {
    let fields: Vec<FieldRef> = schema.fields().iter().map(hydrated_field).collect();
    Schema::new(fields).with_metadata(schema.metadata().clone())
}

fn hydrated_field(field: &FieldRef) -> FieldRef {
    Arc::new(Field::clone(field).with_data_type(hydrated(field.data_type())))
}

fn hydrate_dictionaries(batch: RecordBatch) -> Result<RecordBatch, ConnectorError> {
    let schema = batch.schema();
    if schema
        .fields()
        .iter()
        .all(|field| hydrated(field.data_type()) == *field.data_type())
    {
        return Ok(batch);
    }
    let hydrated = Arc::new(hydrated_schema(&schema));
    let columns = batch
        .columns()
        .iter()
        .zip(hydrated.fields())
        .map(|(column, field)| cast(column, field.data_type()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| ConnectorError::IOError(format!("Failed to hydrate dictionary columns: {e}")))?;
    RecordBatch::try_new(hydrated, columns)
        .map_err(|e| ConnectorError::IOError(format!("Failed to hydrate dictionary columns: {e}")))
}

/// Views referring to less than this much are left alone, whatever their
/// buffers hold.
const MIN_COMPACTED_BUFFER_BYTES: usize = 64 * 1024;

/// Whether views using `used` bytes of buffers holding `held` are worth
/// copying into buffers of their own.
fn worth_compacting(held: usize, used: usize) -> bool {
    held > MIN_COMPACTED_BUFFER_BYTES && held > 2 * used
}

fn held(buffers: &[arrow::buffer::Buffer]) -> usize {
    buffers.iter().map(arrow::buffer::Buffer::len).sum()
}

/// Compacts top-level and struct view columns worth it. Views nested in
/// lists and maps are left as they are.
fn compact_view_array(array: &ArrayRef) -> Option<ArrayRef> {
    match array.data_type() {
        DataType::Utf8View => {
            let views = array.as_string_view();
            worth_compacting(held(views.data_buffers()), views.total_buffer_bytes_used())
                .then(|| Arc::new(views.gc()) as ArrayRef)
        },
        DataType::BinaryView => {
            let views = array.as_binary_view();
            worth_compacting(held(views.data_buffers()), views.total_buffer_bytes_used())
                .then(|| Arc::new(views.gc()) as ArrayRef)
        },
        DataType::Struct(fields) => {
            let parent = array.as_struct();
            let compacted: Vec<Option<ArrayRef>> = parent.columns().iter().map(compact_view_array).collect();
            if compacted.iter().all(Option::is_none) {
                return None;
            }
            let columns = compacted
                .into_iter()
                .zip(parent.columns())
                .map(|(compacted, column)| compacted.unwrap_or_else(|| column.clone()))
                .collect();
            Some(Arc::new(StructArray::new(
                fields.clone(),
                columns,
                parent.nulls().cloned(),
            )))
        },
        _ => None,
    }
}

fn compact_views(batch: RecordBatch) -> Result<RecordBatch, ConnectorError> {
    let compacted: Vec<Option<ArrayRef>> = batch.columns().iter().map(compact_view_array).collect();
    if compacted.iter().all(Option::is_none) {
        return Ok(batch);
    }
    let columns = compacted
        .into_iter()
        .zip(batch.columns())
        .map(|(compacted, column)| compacted.unwrap_or_else(|| column.clone()))
        .collect();
    RecordBatch::try_new(batch.schema(), columns)
        .map_err(|e| ConnectorError::IOError(format!("Failed to compact view columns: {e}")))
}

/// Whether Flight writes more than a slice of this column into each slice.
fn sent_whole_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View | DataType::BinaryView | DataType::ListView(_) | DataType::LargeListView(_) => true,
        DataType::Struct(fields) => fields.iter().any(|field| sent_whole_type(field.data_type())),
        _ => false,
    }
}

fn sent_whole(schema: &Schema) -> bool {
    schema.fields().iter().any(|field| sent_whole_type(field.data_type()))
}

/// Copies `array` into buffers that hold only its own values, so the size
/// Flight measures it by is the size it sends. A slice otherwise reports
/// the whole buffers of the array it was cut from.
fn tighten(array: &ArrayRef) -> Result<ArrayRef, arrow::error::ArrowError> {
    match array.data_type() {
        DataType::Utf8View => Ok(Arc::new(array.as_string_view().gc())),
        DataType::BinaryView => Ok(Arc::new(array.as_binary_view().gc())),
        DataType::ListView(field) => cast(&cast(array, &DataType::List(field.clone()))?, array.data_type()),
        DataType::LargeListView(field) => cast(&cast(array, &DataType::LargeList(field.clone()))?, array.data_type()),
        DataType::Struct(fields) => {
            let parent = array.as_struct();
            let columns = parent.columns().iter().map(tighten).collect::<Result<_, _>>()?;
            Ok(Arc::new(StructArray::try_new(
                fields.clone(),
                columns,
                parent.nulls().cloned(),
            )?))
        },
        _ => take(array, &UInt32Array::from_iter_values(0..array.len() as u32), None),
    }
}

fn tighten_batch(batch: &RecordBatch) -> Result<RecordBatch, ConnectorError> {
    let columns = batch
        .columns()
        .iter()
        .map(tighten)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| ConnectorError::IOError(format!("Failed to cut a batch into messages: {e}")))?;
    RecordBatch::try_new(batch.schema(), columns)
        .map_err(|e| ConnectorError::IOError(format!("Failed to cut a batch into messages: {e}")))
}

/// The size arrow-flight measures a batch by to decide how to slice it.
fn message_size(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| column.get_buffer_memory_size())
        .sum()
}

/// Cuts a batch with columns Flight sends whole into parts that each fit
/// one message, so Flight does not slice them.
fn fit_messages(batch: RecordBatch, message_bytes: usize) -> Result<Vec<RecordBatch>, ConnectorError> {
    let size = message_size(&batch);
    let rows = batch.num_rows();
    if rows <= 1 || size <= message_bytes || !sent_whole(&batch.schema()) {
        return Ok(vec![batch]);
    }
    let parts = size.div_ceil(message_bytes.max(1)).min(rows);
    let mut fitted = Vec::with_capacity(parts);
    for part in 0..parts {
        let start = rows * part / parts;
        let end = rows * (part + 1) / parts;
        let piece = tighten_batch(&batch.slice(start, end - start))?;
        let piece_size = message_size(&piece);
        // Stops once cutting no longer shrinks the parts, so a column that
        // stays a slice of large buffers cannot cut a batch into a part per row.
        if piece_size > message_bytes && piece.num_rows() > 1 && piece_size < size {
            fitted.extend(fit_messages(piece, message_bytes)?);
        } else {
            fitted.push(piece);
        }
    }
    Ok(fitted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    fn batch(first: i32, rows: usize, width: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let ids = Int32Array::from((first..first + rows as i32).collect::<Vec<_>>());
        let payload = StringArray::from(vec!["x".repeat(width); rows]);
        RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(payload)]).unwrap()
    }

    async fn run(batches: Vec<Result<RecordBatch, ConnectorError>>, max_rows: usize, target: u64) -> Vec<RecordBatch> {
        coalesce_batches(
            Box::pin(futures::stream::iter(batches)),
            JoinBatches {
                max_rows,
                target_bytes: target,
                message_bytes: usize::MAX,
            },
        )
        .try_collect()
        .await
        .unwrap()
    }

    fn ids(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|batch| {
                let ids = batch.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                ids.values().to_vec()
            })
            .collect()
    }

    #[tokio::test]
    async fn small_batches_join_up_to_the_row_limit() {
        let input = (0..10).map(|i| Ok(batch(i * 10, 10, 1))).collect();
        let output = run(input, 25, u64::MAX).await;
        assert_eq!(
            output.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
            vec![20, 20, 20, 20, 20]
        );
        assert_eq!(ids(&output), (0..100).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn wide_batches_stop_at_the_byte_target() {
        let piece = batch(0, 8, 64 * 1024).get_array_memory_size() as u64;
        let input = (0..8).map(|i| Ok(batch(i * 8, 8, 64 * 1024))).collect();
        let output = run(input, 1_000, 3 * piece).await;
        assert!(
            output
                .iter()
                .all(|b| b.get_array_memory_size() as u64 <= 3 * piece + 4096),
            "{:?}",
            output.iter().map(RecordBatch::num_rows).collect::<Vec<_>>()
        );
        assert_eq!(ids(&output), (0..64).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_batch_over_the_target_passes_through_whole() {
        let input = vec![Ok(batch(0, 2, 1)), Ok(batch(2, 4, 1024 * 1024)), Ok(batch(6, 2, 1))];
        let output = run(input, 1_000, 1024 * 1024).await;
        assert_eq!(
            output.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
            vec![2, 4, 2]
        );
    }

    #[tokio::test]
    async fn rows_before_an_error_are_delivered_first() {
        let input = vec![
            Ok(batch(0, 3, 1)),
            Err(ConnectorError::IOError("boom".to_string())),
            Ok(batch(3, 3, 1)),
        ];
        let results: Vec<_> = futures::StreamExt::collect::<Vec<_>>(coalesce_batches(
            Box::pin(futures::stream::iter(input)),
            JoinBatches {
                max_rows: 100,
                target_bytes: u64::MAX,
                message_bytes: usize::MAX,
            },
        ))
        .await;
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].as_ref().unwrap().num_rows(), 3);
        assert!(results[1].is_err());
    }

    fn dictionary_batch(first: i32, rows: usize, width: usize) -> RecordBatch {
        use arrow::array::{DictionaryArray, Int32Array as Keys};
        use arrow::datatypes::Int32Type;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "payload",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ]));
        let ids = Int32Array::from((first..first + rows as i32).collect::<Vec<_>>());
        let payload = DictionaryArray::<Int32Type>::try_new(
            Keys::from(vec![0; rows]),
            Arc::new(StringArray::from(vec!["x".repeat(width)])),
        )
        .unwrap();
        RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(payload)]).unwrap()
    }

    /// Each batch's dictionary holds one wide value however many rows refer
    /// to it, so measured as sent each batch is its rows times the value.
    #[tokio::test]
    async fn dictionary_batches_are_hydrated_and_joined_by_their_sent_size() {
        let width = 64 * 1024;
        let input = (0..64).map(|i| Ok(dictionary_batch(i * 8, 8, width))).collect();
        let output = run(input, 1_000, 1024 * 1024).await;

        assert_eq!(ids(&output), (0..512).collect::<Vec<_>>());
        for batch in &output {
            assert_eq!(batch.schema().field(1).data_type(), &DataType::Utf8);
            assert!(batch.num_rows() <= 16, "{} rows of {width} bytes", batch.num_rows());
            let payload = batch.column(1).as_any().downcast_ref::<StringArray>().unwrap();
            assert!(payload.iter().all(|value| value.unwrap().len() == width));
        }
    }

    fn one_column(name: &str, array: ArrayRef) -> RecordBatch {
        let field = Field::new(name, array.data_type().clone(), true);
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap()
    }

    /// Flight refuses a batch whose schema differs from the one it was
    /// given, so every hydrated batch must match the hydrated schema.
    #[test]
    fn dictionaries_in_maps_and_list_views_are_hydrated_to_the_hydrated_schema() {
        use arrow::array::builder::{GenericListViewBuilder, MapBuilder, StringBuilder, StringDictionaryBuilder};
        use arrow::datatypes::Int32Type;
        let wide = "x".repeat(1024);

        let mut map = MapBuilder::new(None, StringBuilder::new(), StringDictionaryBuilder::<Int32Type>::new());
        let mut keyed = MapBuilder::new(None, StringDictionaryBuilder::<Int32Type>::new(), StringBuilder::new());
        let mut list = GenericListViewBuilder::<i32, _>::new(StringDictionaryBuilder::<Int32Type>::new());
        let mut large = GenericListViewBuilder::<i64, _>::new(StringDictionaryBuilder::<Int32Type>::new());
        for row in 0..4 {
            map.keys().append_value(format!("k{row}"));
            map.values().append_value(&wide);
            map.append(true).unwrap();
            keyed.keys().append_value(&wide);
            keyed.values().append_value("v");
            keyed.append(true).unwrap();
            list.values().append_value(&wide);
            list.append(true);
            large.values().append_value(&wide);
            large.append(true);
        }
        for batch in [
            one_column("map", Arc::new(map.finish())),
            one_column("keyed", Arc::new(keyed.finish())),
            one_column("list", Arc::new(list.finish())),
            one_column("large", Arc::new(large.finish())),
        ] {
            let hydrated = hydrate_dictionaries(batch.clone()).unwrap();
            assert_eq!(hydrated.schema().as_ref(), &hydrated_schema(&batch.schema()));
            let types = format!("{:?}", hydrated.schema().field(0).data_type());
            assert!(!types.contains("Dictionary"), "{types}");
            assert_eq!(hydrated.num_rows(), 4);
        }
    }

    #[test]
    fn views_into_much_larger_buffers_are_compacted() {
        use arrow::array::{BinaryViewArray, StringViewArray, StructArray};
        let wide = "x".repeat(32 * 1024);
        let views = StringViewArray::from_iter_values((0..512).map(|_| wide.as_str()));
        let piece = views.slice(0, 16);
        let held_before = held(piece.data_buffers());
        let binary = BinaryViewArray::from_iter_values((0..512).map(|_| wide.as_bytes())).slice(16, 16);
        let nested = StructArray::from(vec![(
            Arc::new(Field::new("inner", DataType::Utf8View, false)),
            Arc::new(views.slice(32, 16)) as ArrayRef,
        )]);
        let batch = RecordBatch::try_from_iter([
            ("text", Arc::new(piece) as ArrayRef),
            ("bytes", Arc::new(binary) as ArrayRef),
            ("nested", Arc::new(nested) as ArrayRef),
        ])
        .unwrap();

        let compacted = compact_views(batch.clone()).unwrap();

        assert_eq!(compacted.schema(), batch.schema());
        let text = compacted.column(0).as_string_view();
        assert!(
            held(text.data_buffers()) < held_before / 8,
            "{} of {held_before}",
            held(text.data_buffers())
        );
        assert!(text.iter().all(|value| value == Some(wide.as_str())));
        assert!(held(compacted.column(1).as_binary_view().data_buffers()) <= 16 * wide.len() + 4096);
        let inner = compacted.column(2).as_struct().column(0).as_string_view();
        assert!(held(inner.data_buffers()) <= 16 * wide.len() + 4096);
        assert!(compacted.get_array_memory_size() < 3 * 3 * 16 * wide.len());
    }

    #[test]
    fn a_view_batch_is_cut_into_compacted_parts_of_one_message() {
        use arrow::array::StringViewArray;
        let message = 2 * 1024 * 1024;
        let width = 32 * 1024;
        let skewed = (0..256).map(|row| {
            if row < 8 {
                "w".repeat(16 * width)
            } else {
                "v".repeat(width)
            }
        });
        let views = one_column("text", Arc::new(StringViewArray::from_iter_values(skewed)));

        let parts = fit_messages(views.clone(), message).unwrap();

        assert!(parts.len() > 1);
        assert_eq!(parts.iter().map(RecordBatch::num_rows).sum::<usize>(), 256);
        for part in &parts {
            assert!(
                message_size(part) <= message || part.num_rows() == 1,
                "{} bytes",
                message_size(part)
            );
        }
        let rejoined = concat_batches(&views.schema(), &parts).unwrap();
        assert_eq!(rejoined.column(0).as_string_view(), views.column(0).as_string_view());

        let plain = batch(0, 256, width);
        assert_eq!(
            fit_messages(plain, message).unwrap().len(),
            1,
            "only view batches are cut"
        );
    }

    const MESSAGE: usize = 2 * 1024 * 1024;

    /// Rows of `widths` in a wide column of the given kind, beside a short
    /// view column when `flag`.
    fn mixed(widths: &[usize], list_view: bool, flag: bool) -> RecordBatch {
        use arrow::array::StringViewArray;
        use arrow::array::builder::{GenericListViewBuilder, StringBuilder};
        let ids = Int32Array::from((0..widths.len() as i32).collect::<Vec<_>>());
        let payload: ArrayRef = if list_view {
            let mut list = GenericListViewBuilder::<i32, _>::new(StringBuilder::new());
            for width in widths {
                list.values().append_value("p".repeat(*width));
                list.append(true);
            }
            Arc::new(list.finish())
        } else {
            Arc::new(StringArray::from_iter_values(
                widths.iter().map(|width| "p".repeat(*width)),
            ))
        };
        let mut columns = vec![("id", Arc::new(ids) as ArrayRef), ("payload", payload)];
        if flag {
            let flags = StringViewArray::from_iter_values(widths.iter().map(|_| "f"));
            columns.push(("flag", Arc::new(flags)));
        }
        RecordBatch::try_from_iter(columns).unwrap()
    }

    fn assert_fits_messages(parts: &[RecordBatch], whole: &RecordBatch, logical: usize, most: usize) {
        assert!(parts.len() <= most, "{} parts", parts.len());
        for part in parts {
            assert!(
                message_size(part) <= MESSAGE,
                "{} bytes in {} rows",
                message_size(part),
                part.num_rows()
            );
        }
        let sent: usize = parts.iter().map(message_size).sum();
        assert!(sent < logical * 3 / 2, "{sent} bytes for {logical} bytes of values");
        assert_eq!(&concat_batches(&whole.schema(), parts).unwrap(), whole);
    }

    /// A short view column beside wide plain strings: a batch joined past
    /// one message used to be cut until each part was a row, since a slice
    /// of the strings reports their whole buffer.
    #[tokio::test]
    async fn a_short_view_column_beside_wide_values_keeps_batches_to_a_message() {
        let width = 6000;
        let whole = mixed(&[width; 512], false, true);
        let input = (0..8)
            .map(|part| Ok(whole.slice(part * 64, 64)))
            .map(|b| b.map(|b| tighten_batch(&b).unwrap()));
        let output: Vec<RecordBatch> = coalesce_batches(
            Box::pin(futures::stream::iter(input.collect::<Vec<_>>())),
            JoinBatches {
                max_rows: 100_000,
                target_bytes: 4 * 1024 * 1024,
                message_bytes: MESSAGE,
            },
        )
        .try_collect()
        .await
        .unwrap();

        assert_fits_messages(&output, &whole, 512 * width, 3);
    }

    /// A part decoded larger than a message, with wide rows first: each cut
    /// part is copied into its own buffers, so it is measured by its rows.
    #[test]
    fn a_batch_larger_than_a_message_is_cut_into_parts_of_their_own_size() {
        let widths: Vec<usize> = (0..512).map(|row| if row < 64 { 48 * 1024 } else { 16 }).collect();
        let logical = widths.iter().sum();
        for (list_view, flag) in [(false, true), (true, false), (true, true)] {
            let whole = tighten_batch(&mixed(&widths, list_view, flag)).unwrap();
            assert!(message_size(&whole) > MESSAGE);

            let parts = fit_messages(whole.clone(), MESSAGE).unwrap();

            assert_fits_messages(&parts, &whole, logical, 6);
        }
    }

    #[test]
    fn views_that_use_most_of_their_buffers_are_left_alone() {
        use arrow::array::StringViewArray;
        let views = StringViewArray::from_iter_values((0..64).map(|_| "y".repeat(32 * 1024)));
        let batch = one_column("text", Arc::new(views));
        let compacted = compact_views(batch.clone()).unwrap();
        let before = batch.column(0).as_string_view().data_buffers()[0].as_ptr();
        let after = compacted.column(0).as_string_view().data_buffers()[0].as_ptr();
        assert_eq!(before, after, "a compact view array is not copied");
    }

    #[test]
    fn nested_dictionaries_are_hydrated_and_other_batches_left_alone() {
        let plain = batch(0, 4, 8);
        let same = hydrate_dictionaries(plain.clone()).unwrap();
        assert_eq!(same.schema(), plain.schema());

        let list = DataType::List(Arc::new(Field::new(
            "item",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::LargeUtf8)),
            true,
        )));
        assert_eq!(
            hydrated(&list),
            DataType::List(Arc::new(Field::new("item", DataType::LargeUtf8, true)))
        );
    }
}
