#!/usr/bin/env bash
# Verify concurrent S3 Parquet reads stay within the read buffer budget that
# Flight derives from its memory limit, instead of OOM killing the pod.
set -euo pipefail
source "$(cd "$(dirname "$0")" && pwd)/lib.sh"

if ! has_connector s3; then
    echo "Skipping the read buffer budget test because s3 is disabled"
    exit 0
fi
# The test patches the Flight memory limit and restarts Flight.
if [[ "$(kubectl config current-context)" != "kind-$CI_KIND_CLUSTER_NAME" ]]; then
    echo "Expected the disposable kind-$CI_KIND_CLUSTER_NAME context" >&2
    exit 1
fi
if ! grep -q '^DCH_S3_SECRET=.' "$CI_REPO_ROOT/e2e/.env"; then
    echo "Run the E2E setup with S3 enabled first" >&2
    exit 1
fi

# Flight leaves 64 MiB of its memory limit for itself and splits the rest:
# of 320Mi, half of 256 MiB (128 MiB) is the read buffer budget, an eighth
# (32 MiB) the metadata budget, and one read slot per 8 MiB of the remaining
# 96 MiB gives 12.
memory_limit="320Mi"
budget_bytes=$((128 * 1024 * 1024))
metadata_bytes=$((32 * 1024 * 1024))
max_reads=12
batch_size=512
concurrent_readers=8
slot_readers=24
prefix="datasets/read-budget"
# Each row carries 1 KiB of random hex, which Snappy cannot shrink, so a row
# group of N MiB has about N * 1024 rows.
rows_per_mib=1024
fits_rows=$((40 * rows_per_mib))
multi_groups=4
over_rows=$((136 * rows_per_mib))
# Many 1 MiB row groups: more readers than read slots fit the byte budget at
# once, and each stream is too long for the gateway to buffer whole.
slot_groups=32
slot_rows_per_group=$rows_per_mib
wide_rows=256
wide_row_bytes=$((64 * 1024))
# Fewer values than pyarrow's 1024-value write batch land in one page, here
# 68 MiB: within the budget under the default 2 MiB decoding allowance, over
# it once the page index shows the page.
huge_page_rows=544
huge_page_row_bytes=$((128 * 1024))
# A first page of 512 wide and 512 short rows among many short pages.
skewed_wide_rows=512
skewed_wide_row_bytes=$((64 * 1024))
skewed_rows=$((200 * 1024))
# One page each of repeated values that zstd packs to almost nothing, without
# a page index, so only the page headers show how large the pages decode.
packed_rows=1000
packed_over_row_bytes=$((136 * 1024))
packed_fits_row_bytes=$((48 * 1024))
# A dictionary-encoded column whose first rows repeat one wide value among
# many short ones, without a page index: the column average plans full
# batches, which would decode to tens of MiB where the wide rows are.
dict_skewed_wide_rows=512
dict_skewed_wide_row_bytes=$((64 * 1024))
dict_skewed_rows=$((200 * 1024))
# Two uncompressed row groups of string_view values, which decode by
# referring to the fetched bytes: each fits the budget, both together do not.
view_rows_per_group=$((64 * 1024))
view_row_bytes=1024
# Columns that keep their Arrow dictionary type, at the top level and in a
# list, list view, map and struct: one value each, so each batch is tiny
# until Flight hydrates it.
arrow_dict_rows=512
arrow_dict_row_bytes=$((64 * 1024))
arrow_dict_nested_bytes=4096
# Equal string_view values in one zstd page: each decoded part refers to the
# whole page, which Flight would send with every slice of a batch.
packed_view_rows=512
packed_view_row_bytes=$((32 * 1024))
# Wide strings and list views beside a one-character string_view column,
# the first rows far wider than the rest: a batch cut to fit a Flight message
# must be copied, or each part reports the whole buffers it was cut from.
mixed_rows=512
mixed_wide_rows=64
mixed_wide_row_bytes=$((128 * 1024))
mixed_row_bytes=6000
# One value per page with an offset index: the parsed index takes about
# 3.5 MiB, so more concurrent readers than the metadata budget holds.
index_rows=$((64 * 1024))

resource="dataconnectservices.dataconnecthub.opendatahub.io/$CI_DCS_CR_NAME"
original=$(kubectl get "$resource" -n "$CI_SVC_NAMESPACE" -o json | jq -c '.spec.flightService.resources // null')

rollout() {
    local generation
    generation=$(kubectl get "$resource" -n "$CI_SVC_NAMESPACE" -o jsonpath='{.metadata.generation}')
    kubectl wait "$resource" -n "$CI_SVC_NAMESPACE" \
        --for="jsonpath={.status.observedGeneration}=$generation" --timeout=180s
    # The single-node Kind cluster cannot host two Flight pods during rollout.
    kubectl patch deployment "$CI_FLIGHT_SERVICE_NAME" -n "$CI_SVC_NAMESPACE" --type=merge \
        -p '{"spec":{"strategy":{"type":"Recreate","rollingUpdate":null}}}'
    kubectl wait "$resource" -n "$CI_SVC_NAMESPACE" --for="jsonpath={.status.phase}=Ready" --timeout=180s
    kubectl rollout status "deployment/$CI_FLIGHT_SERVICE_NAME" -n "$CI_SVC_NAMESPACE" --timeout=180s
}

seed_pod="dch-e2e-read-budget-seed"

restore() {
    kubectl delete pod "$seed_pod" -n "$CI_TENANT_NAMESPACE" --ignore-not-found --wait=false >/dev/null || true
    echo "=== Restoring the Flight resources ==="
    if [[ "$original" == "null" ]]; then
        kubectl patch "$resource" -n "$CI_SVC_NAMESPACE" --type=json \
            -p '[{"op":"remove","path":"/spec/flightService/resources"}]' || return 0
    else
        kubectl patch "$resource" -n "$CI_SVC_NAMESPACE" --type=json \
            -p "[{\"op\":\"add\",\"path\":\"/spec/flightService/resources\",\"value\":$original}]" || return 0
    fi
    rollout || return 0
}
trap restore EXIT

echo "=== Setting a ${memory_limit} Flight memory limit ==="
kubectl patch "$resource" -n "$CI_SVC_NAMESPACE" --type=json -p "[{\"op\":\"add\",\"path\":\"/spec/flightService/resources\",\"value\":{\"limits\":{\"memory\":\"${memory_limit}\"},\"requests\":{\"memory\":\"${memory_limit}\"}}}]"
rollout
actual=$(kubectl get "deployment/$CI_FLIGHT_SERVICE_NAME" -n "$CI_SVC_NAMESPACE" \
    -o jsonpath='{.spec.template.spec.containers[?(@.name=="flight-server")].resources.limits.memory}')
if [[ "$actual" != "$memory_limit" ]]; then
    echo "ERROR: Flight memory limit is '$actual', expected $memory_limit" >&2
    exit 1
fi

echo "=== Generating Parquet objects sized against the ${budget_bytes} byte budget ==="
data_dir="$CI_TEMP_DIR/read-budget"
mkdir -p "$data_dir"
"$CI_REPO_ROOT/e2e/.venv/bin/python" - "$data_dir" "$fits_rows" "$multi_groups" "$over_rows" \
    "$budget_bytes" "$concurrent_readers" "$max_reads" "$slot_readers" "$slot_groups" "$slot_rows_per_group" \
    "$wide_rows" "$wide_row_bytes" "$huge_page_rows" "$huge_page_row_bytes" "$skewed_wide_rows" \
    "$skewed_wide_row_bytes" "$skewed_rows" "$metadata_bytes" "$batch_size" "$packed_rows" \
    "$packed_over_row_bytes" "$packed_fits_row_bytes" "$dict_skewed_wide_rows" "$dict_skewed_wide_row_bytes" \
    "$dict_skewed_rows" "$view_rows_per_group" "$view_row_bytes" "$arrow_dict_rows" "$arrow_dict_row_bytes" \
    "$index_rows" "$arrow_dict_nested_bytes" "$packed_view_rows" "$packed_view_row_bytes" \
    "$mixed_rows" "$mixed_wide_rows" "$mixed_wide_row_bytes" "$mixed_row_bytes" <<'PY'
import os
import struct
import sys

import pyarrow as pa
import pyarrow.parquet as pq

out = sys.argv[1]
(
    fits_rows,
    multi_groups,
    over_rows,
    budget,
    readers,
    max_reads,
    slot_readers,
    slot_groups,
    slot_rows_per_group,
    wide_rows,
    wide_row_bytes,
    huge_page_rows,
    huge_page_row_bytes,
    skewed_wide_rows,
    skewed_wide_row_bytes,
    skewed_rows,
    metadata_budget,
    batch_size,
    packed_rows,
    packed_over_row_bytes,
    packed_fits_row_bytes,
    dict_skewed_wide_rows,
    dict_skewed_wide_row_bytes,
    dict_skewed_rows,
    view_rows_per_group,
    view_row_bytes,
    arrow_dict_rows,
    arrow_dict_row_bytes,
    index_rows,
    arrow_dict_nested_bytes,
    packed_view_rows,
    packed_view_row_bytes,
    mixed_rows,
    mixed_wide_rows,
    mixed_wide_row_bytes,
    mixed_row_bytes,
) = map(int, sys.argv[2:38])
ROW_BYTES = 1024
# Mirrors the S3 reader: a footer reserves five times its size on disk before
# it is parsed, and one file may hold a quarter of the metadata budget.
METADATA_EXPANSION = 5
METADATA_SHARES = 4
TARGET_BATCH_BYTES = 4 * 2**20
DECODE_PARTS = 8
# Mirrors the S3 reader without a page index: each column chunk reserves its
# compressed size plus its uncompressed size, at most 2 MiB, for decoding.
DECODE_BYTES_PER_COLUMN = 2 * 2**20
WRITE_BATCH_VALUES = 1024


def random_strings(rows: int, row_bytes: int) -> pa.StringArray:
    data = os.urandom(rows * row_bytes // 2).hex().encode()
    offsets = pa.array(range(0, (rows + 1) * row_bytes, row_bytes), type=pa.int32())
    return pa.StringArray.from_buffers(rows, offsets.buffers()[1], pa.py_buffer(data))


def table(rows: int, first_id: int) -> pa.Table:
    payload = random_strings(rows, ROW_BYTES)
    return pa.table({"id": pa.array(range(first_id, first_id + rows), type=pa.int64()), "payload": payload})


def needs(path: str) -> list[int]:
    meta = pq.ParquetFile(path).metadata
    result = []
    for i in range(meta.num_row_groups):
        row_group = meta.row_group(i)
        columns = [row_group.column(c) for c in range(row_group.num_columns)]
        result.append(
            sum(c.total_compressed_size + min(c.total_uncompressed_size, DECODE_BYTES_PER_COLUMN) for c in columns)
        )
    return result


def write(name: str, groups: int, rows_per_group: int, page_index: bool = False) -> list[int]:
    path = os.path.join(out, name)
    with pq.ParquetWriter(path, table(1, 0).schema, compression="snappy", write_page_index=page_index) as writer:
        for group in range(groups):
            writer.write_table(table(rows_per_group, group * rows_per_group), row_group_size=rows_per_group)
    result = needs(path)
    print(f"{name}: {pq.ParquetFile(path).metadata.num_rows} rows, row groups needing {[n / 2**20 for n in result]} MiB")
    return result


fits = write("fits.parquet", 1, fits_rows)
multi = write("multi.parquet", multi_groups, fits_rows)
over = write("over.parquet", 1, over_rows)
over_indexed = write("over-indexed.parquet", 1, over_rows, page_index=True)
slots = write("slots.parquet", slot_groups, slot_rows_per_group)

# Repeated strings dictionary-encode to almost nothing but decode in full.
wide_path = os.path.join(out, "wide.parquet")
pq.write_table(pa.table({"payload": ["x" * wide_row_bytes] * wide_rows}), wide_path, compression="snappy")

# One-row row groups over many columns: a small file whose parsed metadata is
# large. 64 x 1024 measures about 27 MiB parsed in parquet-rs.
many_path = os.path.join(out, "many-groups.parquet")
many = pa.table({f"c{i}": pa.array(range(1024), type=pa.int64()) for i in range(64)})
pq.write_table(many, many_path, row_group_size=1)

huge_page_path = os.path.join(out, "huge-page.parquet")
huge_page = pa.table(
    {
        "id": pa.array(range(huge_page_rows), type=pa.int64()),
        "payload": random_strings(huge_page_rows, huge_page_row_bytes),
    }
)
pq.write_table(huge_page, huge_page_path, compression="snappy", use_dictionary=False, write_page_index=True)
huge_page_chunk = pq.ParquetFile(huge_page_path).metadata.row_group(0).column(1)

skewed_path = os.path.join(out, "skewed.parquet")
short = [str(i) for i in range(skewed_wide_rows, skewed_rows)]
skewed = pa.table(
    {
        "id": pa.array(range(skewed_rows), type=pa.int64()),
        "payload": pa.concat_arrays(
            [random_strings(skewed_wide_rows, skewed_wide_row_bytes), pa.array(short, type=pa.string())]
        ),
    }
)
pq.write_table(skewed, skewed_path, compression="snappy", use_dictionary=False, write_page_index=True)
skewed_group = pq.ParquetFile(skewed_path).metadata.row_group(0)


def footer_bytes(path: str) -> int:
    with open(path, "rb") as file:
        file.seek(-8, os.SEEK_END)
        return struct.unpack("<I", file.read(4))[0]


def packed(name: str, row_bytes: int):
    path = os.path.join(out, name)
    data = pa.table(
        {
            "id": pa.array(range(packed_rows), type=pa.int64()),
            "payload": pa.array(["A" * row_bytes] * packed_rows, type=pa.string()),
        }
    )
    pq.write_table(data, path, compression="zstd", use_dictionary=False, data_page_size=64 * 2**20)
    return path, pq.ParquetFile(path).metadata.row_group(0)


packed_over_path, packed_over = packed("packed-over.parquet", packed_over_row_bytes)
packed_fits_path, packed_fits = packed("packed-fits.parquet", packed_fits_row_bytes)


def decoded(group) -> int:
    return sum(group.column(c).total_compressed_size + group.column(c).total_uncompressed_size for c in range(group.num_columns))


dict_skewed_path = os.path.join(out, "dict-skewed.parquet")
dict_skewed_short = [str(i % 64) for i in range(dict_skewed_wide_rows, dict_skewed_rows)]
dict_skewed = pa.table(
    {
        "id": pa.array(range(dict_skewed_rows), type=pa.int64()),
        "payload": pa.array(["A" * dict_skewed_wide_row_bytes] * dict_skewed_wide_rows + dict_skewed_short),
    }
)
pq.write_table(dict_skewed, dict_skewed_path, compression="snappy")
dict_skewed_chunk = pq.ParquetFile(dict_skewed_path).metadata.row_group(0).column(1)
dict_skewed_average = (
    dict_skewed_wide_rows * dict_skewed_wide_row_bytes + sum(map(len, dict_skewed_short))
) / dict_skewed_rows + 8 + 8

indexed = pq.ParquetFile(os.path.join(out, "over-indexed.parquet")).metadata.row_group(0)
view_path = os.path.join(out, "views.parquet")
view_schema = pa.schema([("id", pa.int64()), ("payload", pa.string_view())])
with pq.ParquetWriter(view_path, view_schema, compression="none", use_dictionary=False) as writer:
    for group in range(2):
        first = group * view_rows_per_group
        writer.write_table(
            pa.table(
                {
                    "id": pa.array(range(first, first + view_rows_per_group), type=pa.int64()),
                    "payload": random_strings(view_rows_per_group, view_row_bytes).cast(pa.string_view()),
                },
                schema=view_schema,
            ),
            row_group_size=view_rows_per_group,
        )
views = needs(view_path)

arrow_dict_path = os.path.join(out, "arrow-dict.parquet")
nested_values = pa.array(["B" * arrow_dict_nested_bytes] * arrow_dict_rows).dictionary_encode()
one_each = pa.array(range(arrow_dict_rows + 1), type=pa.int32())
arrow_dict = pa.table(
    {
        "id": pa.array(range(arrow_dict_rows), type=pa.int64()),
        "payload": pa.array(["A" * arrow_dict_row_bytes] * arrow_dict_rows).dictionary_encode(),
        "list": pa.ListArray.from_arrays(one_each, nested_values),
        "list_view": pa.ListViewArray.from_arrays(
            pa.array(range(arrow_dict_rows), type=pa.int32()), pa.array([1] * arrow_dict_rows, type=pa.int32()), nested_values
        ),
        "map": pa.MapArray.from_arrays(one_each, pa.array([f"k{i}" for i in range(arrow_dict_rows)]), nested_values),
        "struct": pa.StructArray.from_arrays([nested_values], ["inner"]),
    }
)
pq.write_table(arrow_dict, arrow_dict_path, compression="snappy")
arrow_dict_schema = pq.read_schema(arrow_dict_path)

packed_views_path = os.path.join(out, "packed-views.parquet")
packed_views = pa.table(
    {
        "id": pa.array(range(packed_view_rows), type=pa.int64()),
        "payload": pa.array(
            [f"{i:05}" + "C" * (packed_view_row_bytes - 5) for i in range(packed_view_rows)], type=pa.string_view()
        ),
    }
)
pq.write_table(packed_views, packed_views_path, compression="zstd", use_dictionary=False)
packed_views_chunk = pq.ParquetFile(packed_views_path).metadata.row_group(0).column(1)

mixed_path = os.path.join(out, "mixed-views.parquet")
mixed_widths = [mixed_wide_row_bytes if i < mixed_wide_rows else mixed_row_bytes for i in range(mixed_rows)]
mixed = pa.table(
    {
        "id": pa.array(range(mixed_rows), type=pa.int64()),
        "payload": pa.array([f"{i:05}" + "D" * (width - 5) for i, width in enumerate(mixed_widths)]),
        "items": pa.ListViewArray.from_arrays(
            pa.array(range(mixed_rows), type=pa.int32()),
            pa.array([1] * mixed_rows, type=pa.int32()),
            pa.array([f"{i:05}" + "E" * (mixed_row_bytes - 5) for i in range(mixed_rows)]),
        ),
        "flag": pa.array(["f"] * mixed_rows, type=pa.string_view()),
    }
)
pq.write_table(mixed, mixed_path, compression="snappy", use_dictionary=False)
mixed_schema = pq.read_schema(mixed_path)

index_path = os.path.join(out, "page-per-value.parquet")
index_table = pa.table(
    {
        "id": pa.array(range(index_rows), type=pa.int64()),
        "payload": pa.array([f"{i:08}" + "x" * 56 for i in range(index_rows)]),
    }
)
pq.write_table(
    index_table,
    index_path,
    compression="snappy",
    use_dictionary=False,
    write_page_index=True,
    data_page_size=1,
    write_batch_size=1,
)
index_meta = pq.ParquetFile(index_path).metadata
index_chunks = [index_meta.row_group(0).column(c) for c in range(index_meta.num_columns)]
# The page index lies between the last column chunk and the footer.
index_region = (
    os.path.getsize(index_path)
    - 8
    - footer_bytes(index_path)
    - max((chunk.dictionary_page_offset or chunk.data_page_offset) + chunk.total_compressed_size for chunk in index_chunks)
)

checks = {
    f"{readers} concurrent reads of fits.parquet exceed the budget": readers * fits[0] > budget,
    "two reads of fits.parquet fit the budget at once": 2 * fits[0] <= budget,
    "multi.parquet as a whole exceeds the budget": sum(multi) > budget,
    "each row group of multi.parquet fits the budget": max(multi) <= budget,
    "over.parquet exceeds the budget": over[0] > budget,
    "over-indexed.parquet exceeds the budget": over_indexed[0] > budget,
    "over-indexed.parquet has an offset index": all(
        indexed.column(c).has_offset_index for c in range(indexed.num_columns)
    ),
    "over.parquet has no offset index": not pq.ParquetFile(os.path.join(out, "over.parquet"))
    .metadata.row_group(0)
    .column(0)
    .has_offset_index,
    f"{slot_readers} readers of slots.parquet outnumber the read slots": slot_readers > max_reads,
    f"{slot_readers} readers of slots.parquet fit the byte budget": slot_readers * max(slots) <= budget // 2,
    "a slots.parquet stream outlasts the gateway's buffers": sum(slots) >= 32 * 2**20,
    "wide.parquet is far smaller than it decodes to": os.path.getsize(wide_path) * 100 < wide_rows * wide_row_bytes,
    "huge-page.parquet holds fewer values than one write batch, so one page": huge_page_rows < WRITE_BATCH_VALUES,
    "huge-page.parquet fits the budget under the default allowance": needs(huge_page_path)[0] <= budget,
    "huge-page.parquet's page decoded exceeds the budget": huge_page_chunk.total_compressed_size
    + huge_page_chunk.total_uncompressed_size
    > budget,
    "huge-page.parquet has an offset index": huge_page_chunk.has_offset_index,
    "skewed.parquet's first page holds wide and short rows": skewed_wide_rows < WRITE_BATCH_VALUES < skewed_rows,
    "skewed.parquet fits the budget with every page decoded": sum(
        skewed_group.column(c).total_compressed_size + skewed_group.column(c).total_uncompressed_size
        for c in range(skewed_group.num_columns)
    )
    <= budget,
    "skewed.parquet has an offset index": skewed_group.column(1).has_offset_index,
    "many-groups.parquet's footer is refused before it is parsed": METADATA_EXPANSION * footer_bytes(many_path)
    > metadata_budget // METADATA_SHARES,
    "fits.parquet's footer is accepted": METADATA_EXPANSION * footer_bytes(os.path.join(out, "fits.parquet"))
    <= metadata_budget // METADATA_SHARES,
    "packed pages hold fewer values than one write batch, so one page": packed_rows < WRITE_BATCH_VALUES,
    "packed-over.parquet fits the budget under the default allowance": needs(packed_over_path)[0] <= budget,
    "packed-over.parquet's page decoded exceeds the budget": decoded(packed_over) > budget,
    "packed-fits.parquet's page decoded is over the default allowance": decoded(packed_fits)
    > needs(packed_fits_path)[0] + 16 * 2**20,
    "packed-fits.parquet's page decoded fits the budget": decoded(packed_fits) <= budget,
    "packed files have no offset index": not packed_over.column(1).has_offset_index
    and not packed_fits.column(1).has_offset_index,
    "packed files compress far below their decoded size": os.path.getsize(packed_over_path) * 100
    < packed_rows * packed_over_row_bytes,
    "dict-skewed.parquet is dictionary encoded": dict_skewed_chunk.has_dictionary_page,
    "dict-skewed.parquet has no offset index": not dict_skewed_chunk.has_offset_index,
    "dict-skewed.parquet's column average plans full batches": dict_skewed_average * batch_size
    < TARGET_BATCH_BYTES,
    "a full batch of dict-skewed.parquet's wide rows exceeds 8 MiB": batch_size * dict_skewed_wide_row_bytes
    > 2 * TARGET_BATCH_BYTES,
    "a part of a batch of its wide rows stays within 4 MiB": batch_size // DECODE_PARTS * dict_skewed_wide_row_bytes
    <= TARGET_BATCH_BYTES,
    "views.parquet keeps the string_view type": pq.read_schema(view_path).field("payload").type == pa.string_view(),
    "views.parquet is uncompressed": all(
        pq.ParquetFile(view_path).metadata.row_group(g).column(c).compression == "UNCOMPRESSED"
        for g in range(2)
        for c in range(2)
    ),
    "each row group of views.parquet fits the budget": max(views) <= budget,
    "both row groups of views.parquet exceed the budget": sum(views) > budget,
    "arrow-dict.parquet keeps the dictionary type, nested too": all(
        "dictionary" in str(arrow_dict_schema.field(name).type)
        for name in ("payload", "list", "list_view", "map", "struct")
    ),
    "packed-views.parquet keeps the string_view type": pq.read_schema(packed_views_path).field("payload").type
    == pa.string_view(),
    "packed-views.parquet's values are one page, larger than a Flight message": packed_view_rows < WRITE_BATCH_VALUES
    and packed_view_rows * packed_view_row_bytes > 2 * 2**20,
    "mixed-views.parquet keeps its list_view and string_view types": pa.types.is_list_view(
        mixed_schema.field("items").type
    )
    and mixed_schema.field("flag").type == pa.string_view(),
    "mixed-views.parquet's wide rows alone are larger than a Flight message": mixed_wide_rows * mixed_wide_row_bytes
    > 2 * 2**20,
    "mixed-views.parquet is one row group": pq.ParquetFile(mixed_path).metadata.num_row_groups == 1,
    "packed-views.parquet compresses far below its decoded size": packed_views_chunk.total_compressed_size * 100
    < packed_view_rows * packed_view_row_bytes,
    "arrow-dict.parquet hydrated in one batch exceeds 8 MiB": arrow_dict_rows * arrow_dict_row_bytes
    > 2 * TARGET_BATCH_BYTES,
    "page-per-value.parquet has an offset index": all(chunk.has_offset_index for chunk in index_chunks),
    "page-per-value.parquet decodes to more than one batch, so its index helps": index_rows * (8 + 64 + 4)
    > TARGET_BATCH_BYTES,
    "page-per-value.parquet's page index is a large share of the metadata budget": index_region
    > metadata_budget // 16,
}
failed = [check for check, ok in checks.items() if not ok]
if failed:
    sys.exit(f"generated objects do not exercise the budget: {failed}")
PY

s3_scheme=http
tls_args=""
if [[ "$CI_SSL_ENABLED" == "true" ]]; then
    s3_scheme=https
    tls_args="--no-verify-ssl"
fi
s3_endpoint="${s3_scheme}://${CI_TENANT_S3_RELEASE}.${CI_TENANT_NAMESPACE}.svc:9000"
run_as_user=$(kubectl get namespace "$CI_TENANT_NAMESPACE" \
    -o jsonpath='{.metadata.annotations.openshift\.io/sa\.scc\.uid-range}' | cut -d/ -f1)
: "${run_as_user:=1001}"

kubectl delete pod "$seed_pod" -n "$CI_TENANT_NAMESPACE" --ignore-not-found >/dev/null
kubectl apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${seed_pod}
  namespace: ${CI_TENANT_NAMESPACE}
spec:
  restartPolicy: Never
  securityContext:
    runAsNonRoot: true
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: aws-cli
      image: ${CI_TENANT_S3_CLIENT_IMAGE}
      imagePullPolicy: IfNotPresent
      command: ["sleep", "900"]
      securityContext:
        allowPrivilegeEscalation: false
        capabilities:
          drop: ["ALL"]
        runAsNonRoot: true
        runAsUser: ${run_as_user}
      env:
        - name: AWS_ACCESS_KEY_ID
          value: "${CI_TENANT_S3_ACCESS_KEY}"
        - name: AWS_SECRET_ACCESS_KEY
          value: "${CI_TENANT_S3_SECRET_KEY}"
        - name: AWS_DEFAULT_REGION
          value: us-east-1
        - name: HOME
          value: /tmp
EOF
kubectl wait pod "$seed_pod" -n "$CI_TENANT_NAMESPACE" --for=condition=Ready --timeout=180s
for name in fits multi over over-indexed slots wide many-groups huge-page skewed packed-over packed-fits dict-skewed \
    views arrow-dict page-per-value packed-views mixed-views; do
    echo "uploading ${prefix}/${name}.parquet"
    kubectl exec -i "$seed_pod" -n "$CI_TENANT_NAMESPACE" -- \
        aws $tls_args --endpoint-url "$s3_endpoint" s3 cp - "s3://${CI_TENANT_S3_BUCKET}/${prefix}/${name}.parquet" \
        <"$data_dir/${name}.parquet"
done
kubectl delete pod "$seed_pod" -n "$CI_TENANT_NAMESPACE" --wait=false

echo "=== Running the read buffer budget E2E test ==="
if ! DCH_READ_BUDGET_BYTES="$budget_bytes" \
    DCH_READ_BUDGET_METADATA_BYTES="$metadata_bytes" \
    DCH_READ_BUDGET_MAX_READS="$max_reads" \
    DCH_READ_BUDGET_READERS="$concurrent_readers" \
    DCH_READ_BUDGET_FITS_KEY="${prefix}/fits.parquet" \
    DCH_READ_BUDGET_FITS_ROWS="$fits_rows" \
    DCH_READ_BUDGET_MULTI_KEY="${prefix}/multi.parquet" \
    DCH_READ_BUDGET_MULTI_ROWS=$((multi_groups * fits_rows)) \
    DCH_READ_BUDGET_OVER_KEY="${prefix}/over.parquet" \
    DCH_READ_BUDGET_OVER_ROWS="$over_rows" \
    DCH_READ_BUDGET_OVER_INDEXED_KEY="${prefix}/over-indexed.parquet" \
    DCH_READ_BUDGET_SLOTS_KEY="${prefix}/slots.parquet" \
    DCH_READ_BUDGET_SLOTS_ROWS=$((slot_groups * slot_rows_per_group)) \
    DCH_READ_BUDGET_SLOT_READERS="$slot_readers" \
    DCH_READ_BUDGET_WIDE_KEY="${prefix}/wide.parquet" \
    DCH_READ_BUDGET_WIDE_ROWS="$wide_rows" \
    DCH_READ_BUDGET_WIDE_ROW_BYTES="$wide_row_bytes" \
    DCH_READ_BUDGET_MANY_GROUPS_KEY="${prefix}/many-groups.parquet" \
    DCH_READ_BUDGET_HUGE_PAGE_KEY="${prefix}/huge-page.parquet" \
    DCH_READ_BUDGET_SKEWED_KEY="${prefix}/skewed.parquet" \
    DCH_READ_BUDGET_SKEWED_ROWS="$skewed_rows" \
    DCH_READ_BUDGET_SKEWED_WIDE_ROWS="$skewed_wide_rows" \
    DCH_READ_BUDGET_SKEWED_WIDE_ROW_BYTES="$skewed_wide_row_bytes" \
    DCH_READ_BUDGET_PACKED_OVER_KEY="${prefix}/packed-over.parquet" \
    DCH_READ_BUDGET_PACKED_FITS_KEY="${prefix}/packed-fits.parquet" \
    DCH_READ_BUDGET_PACKED_ROWS="$packed_rows" \
    DCH_READ_BUDGET_PACKED_FITS_ROW_BYTES="$packed_fits_row_bytes" \
    DCH_READ_BUDGET_DICT_SKEWED_KEY="${prefix}/dict-skewed.parquet" \
    DCH_READ_BUDGET_DICT_SKEWED_ROWS="$dict_skewed_rows" \
    DCH_READ_BUDGET_DICT_SKEWED_WIDE_ROWS="$dict_skewed_wide_rows" \
    DCH_READ_BUDGET_DICT_SKEWED_WIDE_ROW_BYTES="$dict_skewed_wide_row_bytes" \
    DCH_READ_BUDGET_VIEWS_KEY="${prefix}/views.parquet" \
    DCH_READ_BUDGET_VIEWS_ROWS=$((2 * view_rows_per_group)) \
    DCH_READ_BUDGET_ARROW_DICT_KEY="${prefix}/arrow-dict.parquet" \
    DCH_READ_BUDGET_ARROW_DICT_ROWS="$arrow_dict_rows" \
    DCH_READ_BUDGET_ARROW_DICT_ROW_BYTES="$arrow_dict_row_bytes" \
    DCH_READ_BUDGET_ARROW_DICT_NESTED_BYTES="$arrow_dict_nested_bytes" \
    DCH_READ_BUDGET_PACKED_VIEWS_KEY="${prefix}/packed-views.parquet" \
    DCH_READ_BUDGET_PACKED_VIEW_ROWS="$packed_view_rows" \
    DCH_READ_BUDGET_PACKED_VIEW_ROW_BYTES="$packed_view_row_bytes" \
    DCH_READ_BUDGET_MIXED_VIEWS_KEY="${prefix}/mixed-views.parquet" \
    DCH_READ_BUDGET_MIXED_ROWS="$mixed_rows" \
    DCH_READ_BUDGET_MIXED_WIDE_ROWS="$mixed_wide_rows" \
    DCH_READ_BUDGET_MIXED_WIDE_ROW_BYTES="$mixed_wide_row_bytes" \
    DCH_READ_BUDGET_MIXED_ROW_BYTES="$mixed_row_bytes" \
    DCH_READ_BUDGET_INDEX_KEY="${prefix}/page-per-value.parquet" \
    DCH_READ_BUDGET_INDEX_ROWS="$index_rows" \
    "$CI_REPO_ROOT/e2e/.venv/bin/pytest" "$CI_REPO_ROOT/e2e/scenarios/test_s3_parquet_read_budget.py" -v; then
    dump_flight_logs
    exit 1
fi
