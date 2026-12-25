"""Concurrent S3 Parquet reads stay within the Flight read buffer budget.

Runs after hack/ci/run-read-budget-test.sh lowers the Flight memory limit to
320Mi, which sizes the read buffer budget at 128 MiB, the metadata budget at
32 MiB and the read slots at 12, and seeds Parquet objects against them:

- fits: a single 40 MiB row group.
- multi: four of them, 160 MiB in all.
- over: a single 136 MiB row group without a page index.
- over-indexed: the same with a page index, so it can be read in parts.
- slots: 32 row groups of 1 MiB, for more readers than read slots.
- wide: 64 KiB rows of one repeated string, tiny on disk but not decoded.
- many-groups: 1024 one-row row groups of 64 columns, whose footer exceeds the
  8 MiB one file may hold of the metadata budget before it is parsed.
- huge-page: one 68 MiB page with a page index, which fits the budget under
  the default 2 MiB decoding allowance but not once the page is counted.
- skewed: 512 rows of 64 KiB, then many short rows, with a page index.
- packed-over: one page of repeated values that zstd packs to a few KiB but
  that decodes to more than the budget, without a page index.
- packed-fits: the same with a page that decodes to 47 MiB, within the budget
  but far over the default 2 MiB decoding allowance.
- dict-skewed: 512 rows repeating one 64 KiB value among many short ones,
  dictionary encoded and without a page index.
- views: two uncompressed row groups of string_view values, each within the
  budget but not both, decoded by referring to the fetched bytes.
- arrow-dict: 512 rows of one 64 KiB value in a column that keeps its Arrow
  dictionary type, and of one 4 KiB value in dictionary columns nested in a
  list, list view, map and struct.
- packed-views: one zstd page of 512 string_view values of 32 KiB, 16 MiB
  decoded, which every decoded part refers to.
- mixed-views: wide strings, the first 64 rows of 128 KiB, and a list view
  of one 6000-byte string per row, beside a one-character string_view column.
- page-per-value: one value per page with an offset index of about 3.5 MiB
  parsed, so the metadata budget holds the index for only some readers.

The script checks the generated sizes against the budget, including each
column's decoding allowance.
"""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime

import pyarrow as pa
import pytest

from data_connect_hub import DataConnectClient, DCHQueryError

_BUDGET = int(os.getenv("DCH_READ_BUDGET_BYTES", "0"))
_METADATA_BUDGET = int(os.getenv("DCH_READ_BUDGET_METADATA_BYTES", "0"))
# One file may hold a quarter of the metadata budget.
_METADATA_CAP = _METADATA_BUDGET // 4
_FITS_KEY = os.getenv("DCH_READ_BUDGET_FITS_KEY", "")
_FITS_ROWS = int(os.getenv("DCH_READ_BUDGET_FITS_ROWS", "0"))
_MULTI_KEY = os.getenv("DCH_READ_BUDGET_MULTI_KEY", "")
_MULTI_ROWS = int(os.getenv("DCH_READ_BUDGET_MULTI_ROWS", "0"))
_OVER_KEY = os.getenv("DCH_READ_BUDGET_OVER_KEY", "")
_OVER_ROWS = int(os.getenv("DCH_READ_BUDGET_OVER_ROWS", "0"))
_OVER_INDEXED_KEY = os.getenv("DCH_READ_BUDGET_OVER_INDEXED_KEY", "")
_SLOTS_KEY = os.getenv("DCH_READ_BUDGET_SLOTS_KEY", "")
_SLOTS_ROWS = int(os.getenv("DCH_READ_BUDGET_SLOTS_ROWS", "0"))
_SLOT_READERS = int(os.getenv("DCH_READ_BUDGET_SLOT_READERS", "0"))
_WIDE_KEY = os.getenv("DCH_READ_BUDGET_WIDE_KEY", "")
_WIDE_ROWS = int(os.getenv("DCH_READ_BUDGET_WIDE_ROWS", "0"))
_WIDE_ROW_BYTES = int(os.getenv("DCH_READ_BUDGET_WIDE_ROW_BYTES", "0"))
_MANY_GROUPS_KEY = os.getenv("DCH_READ_BUDGET_MANY_GROUPS_KEY", "")
_HUGE_PAGE_KEY = os.getenv("DCH_READ_BUDGET_HUGE_PAGE_KEY", "")
_SKEWED_KEY = os.getenv("DCH_READ_BUDGET_SKEWED_KEY", "")
_SKEWED_ROWS = int(os.getenv("DCH_READ_BUDGET_SKEWED_ROWS", "0"))
_SKEWED_WIDE_ROWS = int(os.getenv("DCH_READ_BUDGET_SKEWED_WIDE_ROWS", "0"))
_SKEWED_WIDE_ROW_BYTES = int(os.getenv("DCH_READ_BUDGET_SKEWED_WIDE_ROW_BYTES", "0"))
_PACKED_OVER_KEY = os.getenv("DCH_READ_BUDGET_PACKED_OVER_KEY", "")
_PACKED_FITS_KEY = os.getenv("DCH_READ_BUDGET_PACKED_FITS_KEY", "")
_PACKED_ROWS = int(os.getenv("DCH_READ_BUDGET_PACKED_ROWS", "0"))
_PACKED_FITS_ROW_BYTES = int(os.getenv("DCH_READ_BUDGET_PACKED_FITS_ROW_BYTES", "0"))
_DICT_SKEWED_KEY = os.getenv("DCH_READ_BUDGET_DICT_SKEWED_KEY", "")
_DICT_SKEWED_ROWS = int(os.getenv("DCH_READ_BUDGET_DICT_SKEWED_ROWS", "0"))
_DICT_SKEWED_WIDE_ROWS = int(os.getenv("DCH_READ_BUDGET_DICT_SKEWED_WIDE_ROWS", "0"))
_DICT_SKEWED_WIDE_ROW_BYTES = int(os.getenv("DCH_READ_BUDGET_DICT_SKEWED_WIDE_ROW_BYTES", "0"))
_VIEWS_KEY = os.getenv("DCH_READ_BUDGET_VIEWS_KEY", "")
_VIEWS_ROWS = int(os.getenv("DCH_READ_BUDGET_VIEWS_ROWS", "0"))
_ARROW_DICT_KEY = os.getenv("DCH_READ_BUDGET_ARROW_DICT_KEY", "")
_ARROW_DICT_ROWS = int(os.getenv("DCH_READ_BUDGET_ARROW_DICT_ROWS", "0"))
_ARROW_DICT_ROW_BYTES = int(os.getenv("DCH_READ_BUDGET_ARROW_DICT_ROW_BYTES", "0"))
_ARROW_DICT_NESTED_BYTES = int(os.getenv("DCH_READ_BUDGET_ARROW_DICT_NESTED_BYTES", "0"))
_PACKED_VIEWS_KEY = os.getenv("DCH_READ_BUDGET_PACKED_VIEWS_KEY", "")
_PACKED_VIEW_ROWS = int(os.getenv("DCH_READ_BUDGET_PACKED_VIEW_ROWS", "0"))
_PACKED_VIEW_ROW_BYTES = int(os.getenv("DCH_READ_BUDGET_PACKED_VIEW_ROW_BYTES", "0"))
_MIXED_VIEWS_KEY = os.getenv("DCH_READ_BUDGET_MIXED_VIEWS_KEY", "")
_MIXED_ROWS = int(os.getenv("DCH_READ_BUDGET_MIXED_ROWS", "0"))
_MIXED_WIDE_ROWS = int(os.getenv("DCH_READ_BUDGET_MIXED_WIDE_ROWS", "0"))
_MIXED_WIDE_ROW_BYTES = int(os.getenv("DCH_READ_BUDGET_MIXED_WIDE_ROW_BYTES", "0"))
_MIXED_ROW_BYTES = int(os.getenv("DCH_READ_BUDGET_MIXED_ROW_BYTES", "0"))
_INDEX_KEY = os.getenv("DCH_READ_BUDGET_INDEX_KEY", "")
_INDEX_ROWS = int(os.getenv("DCH_READ_BUDGET_INDEX_ROWS", "0"))
_TARGET_BATCH_BYTES = 4 * 2**20
# Batches aim at 4 MiB; one piece decoded beyond that may join a batch.
_BATCH_LIMIT = 2 * _TARGET_BATCH_BYTES
_BATCH_BYTES = "dch_flight_batch_bytes"
# arrow-flight splits each batch into messages of about this size.
_FLIGHT_MESSAGE_BYTES = 2 * 2**20
# Long enough for every slot to fill while the first readers pause, and well
# under the 30s readTimeout that bounds both the slot wait and an idle stream.
_PAUSE_SECONDS = 8
_ACTIVE_STATEMENTS = (
    'dch_flight_requests_active{method="arrow.flight.protocol.FlightService/DoGet",operation="statement"}'
)
_MAX_READS = int(os.getenv("DCH_READ_BUDGET_MAX_READS", "0"))
# 8 readers of a 40 MiB row group ask for about 340 MiB: more than the budget, and
# more than the whole 320Mi limit if every reader buffered at once. They are
# fewer than the read slots, so the byte budget is what makes them wait.
_CONCURRENT_READERS = int(os.getenv("DCH_READ_BUDGET_READERS", "0"))


@pytest.fixture(autouse=True)
def _require_budget_setup() -> None:
    if not (
        _BUDGET
        and _METADATA_BUDGET
        and _MAX_READS
        and _CONCURRENT_READERS
        and _SLOT_READERS
        and _WIDE_ROWS
        and _SKEWED_ROWS
        and _PACKED_ROWS
        and _DICT_SKEWED_ROWS
        and _VIEWS_ROWS
        and _ARROW_DICT_ROWS
        and _ARROW_DICT_NESTED_BYTES
        and _PACKED_VIEW_ROWS
        and _MIXED_ROWS
        and _INDEX_ROWS
    ):
        pytest.fail("Run through hack/ci/run-read-budget-test.sh")


def _flight_containers(service_namespace: str) -> list[dict]:
    result = subprocess.run(
        [
            "kubectl",
            "get",
            "pods",
            "--namespace",
            service_namespace,
            "--selector=app.kubernetes.io/part-of=data-connect-hub",
            "--output=json",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )
    return [
        status
        for pod in json.loads(result.stdout)["items"]
        for status in pod.get("status", {}).get("containerStatuses", [])
        if status["name"] == "flight-server"
    ]


def _flight_restarts(service_namespace: str) -> int:
    containers = _flight_containers(service_namespace)
    assert containers, f"no flight-server container in {service_namespace!r}"
    return sum(status["restartCount"] for status in containers)


@pytest.fixture(scope="module")
def baseline_restarts(service_namespace: str) -> int:
    return _flight_restarts(service_namespace)


def _assert_flight_survived(service_namespace: str, baseline: int) -> None:
    restarts = _flight_restarts(service_namespace)
    reasons = [
        status.get("lastState", {}).get("terminated", {}).get("reason")
        for status in _flight_containers(service_namespace)
    ]
    assert restarts == baseline, f"Flight restarted {restarts - baseline} time(s), last termination {reasons}"


@pytest.fixture
def new_client(gateway_endpoint: str, tenant_id: str, auth_token: str, ca_cert: str | None, insecure: bool):
    clients: list[DataConnectClient] = []

    def _new() -> DataConnectClient:
        client = DataConnectClient(
            gateway_endpoint, token=auth_token, tenant_id=tenant_id, ca_cert=ca_cert, insecure=insecure
        )
        clients.append(client)
        return client

    yield _new
    for client in clients:
        client.close()


def _count_rows(client: DataConnectClient, key: str, connection: str) -> int:
    return sum(batch.num_rows for batch in client.read_batches(key, connection))


def _sample(scrape: Callable[[str], str] | None, metric: str) -> float:
    assert scrape is not None, "The Kind scenario requires in-cluster metrics"
    for line in scrape("flight-service").splitlines():
        if line.startswith(f"{metric} "):
            return float(line.removeprefix(f"{metric} "))
    return 0


def _wait_for_sample(scrape: Callable[[str], str] | None, metric: str, expected: float) -> None:
    deadline = time.monotonic() + 15
    while (value := _sample(scrape, metric)) != expected:
        if time.monotonic() >= deadline:
            pytest.fail(f"{metric} is {value}, expected {expected}")
        time.sleep(0.5)


def _wait_for_release(scrape: Callable[[str], str] | None) -> None:
    _wait_for_sample(scrape, "dch_read_buffer_reserved_bytes", 0)
    _wait_for_sample(scrape, "dch_read_buffer_metadata_reserved_bytes", 0)
    _wait_for_sample(scrape, "dch_read_buffer_active_reads", 0)


_BATCH_SAMPLE = re.compile(r"^dch_flight_batch_bytes_(bucket|count|sum)\{([^}]*)\} (\S+)$")
_LABEL = re.compile(r'(\w+)="([^"]*)"')


@dataclass(frozen=True)
class _Batches:
    count: float
    over_limit: float
    bytes: float

    def __sub__(self, other: _Batches) -> _Batches:
        return _Batches(self.count - other.count, self.over_limit - other.over_limit, self.bytes - other.bytes)


def _statement_batches(scrape: Callable[[str], str] | None) -> _Batches:
    """Batches sent by statement reads, those over _BATCH_LIMIT, and their bytes."""
    assert scrape is not None, "The Kind scenario requires in-cluster metrics"
    count = within = total = 0.0
    for line in scrape("flight-service").splitlines():
        match = _BATCH_SAMPLE.match(line)
        if not match:
            continue
        kind, labels, value = match.group(1), dict(_LABEL.findall(match.group(2))), float(match.group(3))
        if labels.get("operation") != "statement":
            continue
        if kind == "count":
            count = value
        elif kind == "sum":
            total = value
        elif labels.get("le") not in (None, "+Inf") and float(labels["le"]) == _BATCH_LIMIT:
            within = value
    return _Batches(count, count - within, total)


def _assert_bounded_batches(sent: _Batches, decoded_bytes: int) -> None:
    assert sent.bytes >= decoded_bytes, f"{_BATCH_BYTES} did not record the read: {sent}"
    assert sent.count >= decoded_bytes / _BATCH_LIMIT, sent
    assert sent.over_limit == 0, f"{sent.over_limit} of {sent.count} batches exceeded {_BATCH_LIMIT} bytes"


def test_budget_follows_the_memory_limit(pod_logs_since) -> None:
    records = [
        record
        for record in pod_logs_since("flight-service", datetime(2000, 1, 1, tzinfo=UTC))
        if record.get("msg") == "S3 Parquet read buffer budget set"
    ]
    assert records, "Flight did not log its read buffer budget"
    assert records[-1]["budget_bytes"] == _BUDGET
    assert records[-1]["metadata_budget_bytes"] == _METADATA_BUDGET
    assert records[-1]["source"] == "container"
    assert records[-1]["max_reads"] == _MAX_READS


def test_budget_metrics_report_the_limits(metrics_from_pod: Callable[[str], str] | None) -> None:
    assert _sample(metrics_from_pod, "dch_read_buffer_budget_bytes") == _BUDGET
    assert _sample(metrics_from_pod, "dch_read_buffer_metadata_budget_bytes") == _METADATA_BUDGET
    assert _sample(metrics_from_pod, "dch_read_buffer_max_reads") == _MAX_READS


def test_concurrent_reads_take_turns_within_the_budget(
    new_client,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    waits = 'dch_read_buffer_waits_total{resource="bytes"}'
    before = _sample(metrics_from_pod, waits)
    clients = [new_client() for _ in range(_CONCURRENT_READERS)]
    with ThreadPoolExecutor(max_workers=_CONCURRENT_READERS) as pool:
        rows = list(pool.map(lambda client: _count_rows(client, _FITS_KEY, s3_flight_connection), clients))

    assert rows == [_FITS_ROWS] * _CONCURRENT_READERS
    assert _sample(metrics_from_pod, waits) > before, "the reads should have waited for the budget"
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_an_object_larger_than_the_budget_reads_one_row_group_at_a_time(
    dch_client: DataConnectClient, s3_flight_connection: str, service_namespace: str, baseline_restarts: int
) -> None:
    assert _count_rows(dch_client, _MULTI_KEY, s3_flight_connection) == _MULTI_ROWS
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_a_row_group_larger_than_the_budget_is_refused_before_any_row(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    rejections = 'dch_read_buffer_rejections_total{reason="oversized"}'
    before = _sample(metrics_from_pod, rejections)
    received = 0
    with pytest.raises(DCHQueryError) as exc_info:
        for batch in dch_client.read_batches(_OVER_KEY, s3_flight_connection):
            received += batch.num_rows

    message = str(exc_info.value)
    assert f"more than the {_BUDGET // 2**20} MiB read buffer budget" in message, message
    assert "page index" in message, message
    assert received == 0
    assert _sample(metrics_from_pod, rejections) == before + 1
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_a_row_group_larger_than_the_budget_is_read_in_parts_with_a_page_index(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    assert _count_rows(dch_client, _OVER_INDEXED_KEY, s3_flight_connection) == _OVER_ROWS
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_reads_beyond_the_read_slots_wait_for_one(
    new_client,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    waits = 'dch_read_buffer_waits_total{resource="reads"}'
    before = _sample(metrics_from_pod, waits)
    clients = [new_client() for _ in range(_SLOT_READERS)]

    def read_with_a_pause(client: DataConnectClient) -> int:
        rows = 0
        with closing(client.read_batches(_SLOTS_KEY, s3_flight_connection)) as batches:
            for index, batch in enumerate(batches):
                rows += batch.num_rows
                if index == 0:
                    time.sleep(_PAUSE_SECONDS)
        return rows

    with ThreadPoolExecutor(max_workers=_SLOT_READERS) as pool:
        reads = [pool.submit(read_with_a_pause, client) for client in clients]
        # Paused streams keep their slots, and DoGet stays active until its
        # stream ends rather than when the handler returns.
        _wait_for_sample(metrics_from_pod, "dch_read_buffer_active_reads", _MAX_READS)
        assert _sample(metrics_from_pod, _ACTIVE_STATEMENTS) >= _MAX_READS
        rows = [read.result() for read in reads]

    assert rows == [_SLOTS_ROWS] * _SLOT_READERS
    assert _sample(metrics_from_pod, waits) > before, "the readers beyond the slots should have waited"
    _wait_for_sample(metrics_from_pod, "dch_read_buffer_active_reads", 0)
    _wait_for_sample(metrics_from_pod, _ACTIVE_STATEMENTS, 0)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_a_cancelled_read_releases_its_slot_and_budget(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    with closing(dch_client.read_batches(_MULTI_KEY, s3_flight_connection)) as batches:
        assert next(batches).num_rows > 0
        _wait_for_sample(metrics_from_pod, "dch_read_buffer_active_reads", 1)
        assert _sample(metrics_from_pod, _ACTIVE_STATEMENTS) == 1
        # The parsed footer stays reserved for as long as the read streams.
        assert _sample(metrics_from_pod, "dch_read_buffer_metadata_reserved_bytes") > 0

    _wait_for_release(metrics_from_pod)
    _wait_for_sample(metrics_from_pod, _ACTIVE_STATEMENTS, 0)


def test_wide_rows_arrive_in_batches_of_bounded_size(
    dch_client: DataConnectClient, s3_flight_connection: str, metrics_from_pod: Callable[[str], str] | None
) -> None:
    before = _statement_batches(metrics_from_pod)
    batches = list(dch_client.read_batches(_WIDE_KEY, s3_flight_connection))

    assert sum(batch.num_rows for batch in batches) == _WIDE_ROWS
    assert all(batch.column(0)[0].as_py() == "x" * _WIDE_ROW_BYTES for batch in batches)
    # Flight splits a batch into messages of about 2 MiB, so the rows per
    # message the client sees say nothing about the batches Flight decoded.
    _assert_bounded_batches(_statement_batches(metrics_from_pod) - before, _WIDE_ROWS * _WIDE_ROW_BYTES)


def test_a_footer_too_large_for_the_metadata_budget_is_refused_before_it_is_parsed(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    rejections = 'dch_read_buffer_rejections_total{reason="oversized"}'
    before = _sample(metrics_from_pod, rejections)
    received = 0
    with pytest.raises(DCHQueryError) as exc_info:
        for batch in dch_client.read_batches(_MANY_GROUPS_KEY, s3_flight_connection):
            received += batch.num_rows

    message = str(exc_info.value)
    assert "parsing the Parquet footer needs" in message, message
    assert (
        f"more than the {_METADATA_CAP // 2**20} MiB one file may hold "
        f"of the {_METADATA_BUDGET // 2**20} MiB Parquet metadata budget"
    ) in message, message
    assert "raise the Flight memory limit" in message, message
    assert received == 0
    assert _sample(metrics_from_pod, rejections) == before + 1
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_concurrent_reads_of_a_footer_too_large_are_all_refused_unparsed(
    new_client,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    # Parsed, each footer would take about 27 MiB: together far more than the
    # whole 320Mi limit.
    rejections = 'dch_read_buffer_rejections_total{reason="oversized"}'
    before = _sample(metrics_from_pod, rejections)
    clients = [new_client() for _ in range(_SLOT_READERS)]

    def read(client: DataConnectClient) -> str:
        with pytest.raises(DCHQueryError) as exc_info:
            _count_rows(client, _MANY_GROUPS_KEY, s3_flight_connection)
        return str(exc_info.value)

    with ThreadPoolExecutor(max_workers=_SLOT_READERS) as pool:
        messages = list(pool.map(read, clients))

    assert all("parsing the Parquet footer needs" in message for message in messages), messages
    assert _sample(metrics_from_pod, rejections) == before + _SLOT_READERS
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_a_footer_too_large_for_the_metadata_budget_lists_an_empty_schema(
    dch_client: DataConnectClient, s3_flight_connection: str, metrics_from_pod: Callable[[str], str] | None
) -> None:
    pattern = f"{os.path.dirname(_MANY_GROUPS_KEY)}/%.parquet"
    tables = dch_client.get_tables(s3_flight_connection, table_name_filter=pattern, include_schema=True)
    schemas = {
        name: pa.ipc.read_schema(pa.BufferReader(value.as_py())).names
        for name, value in zip(tables.column("table_name").to_pylist(), tables.column("table_schema"), strict=True)
    }

    assert schemas[_MANY_GROUPS_KEY] == []
    assert schemas[_FITS_KEY] == ["id", "payload"]
    assert schemas[_DICT_SKEWED_KEY] == ["id", "payload"]
    _wait_for_release(metrics_from_pod)


def test_a_page_larger_than_the_budget_is_refused_before_any_row(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    rejections = 'dch_read_buffer_rejections_total{reason="oversized"}'
    before = _sample(metrics_from_pod, rejections)
    received = 0
    with pytest.raises(DCHQueryError) as exc_info:
        for batch in dch_client.read_batches(_HUGE_PAGE_KEY, s3_flight_connection):
            received += batch.num_rows

    message = str(exc_info.value)
    assert "one page of every column needs" in message, message
    assert f"more than the {_BUDGET // 2**20} MiB read buffer budget" in message, message
    assert "smaller pages" in message, message
    assert received == 0
    assert _sample(metrics_from_pod, rejections) == before + 1
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_a_page_found_larger_than_the_budget_in_its_header_is_refused(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    rejections = 'dch_read_buffer_rejections_total{reason="oversized"}'
    before = _sample(metrics_from_pod, rejections)
    received = 0
    with pytest.raises(DCHQueryError) as exc_info:
        for batch in dch_client.read_batches(_PACKED_OVER_KEY, s3_flight_connection):
            received += batch.num_rows

    message = str(exc_info.value)
    assert "decoding the pages of a row group needs" in message, message
    assert f"more than the {_BUDGET // 2**20} MiB read buffer budget" in message, message
    assert "smaller pages" in message, message
    assert received == 0
    assert _sample(metrics_from_pod, rejections) == before + 1
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_a_page_larger_than_its_estimate_is_read_within_the_budget(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    before = _statement_batches(metrics_from_pod)
    ids: list[int] = []
    for batch in dch_client.read_batches(_PACKED_FITS_KEY, s3_flight_connection):
        ids.extend(batch.column("id").to_pylist())
        assert all(len(value) == _PACKED_FITS_ROW_BYTES for value in batch.column("payload").to_pylist())

    assert ids == list(range(_PACKED_ROWS))
    _assert_bounded_batches(_statement_batches(metrics_from_pod) - before, _PACKED_ROWS * _PACKED_FITS_ROW_BYTES)
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_view_columns_read_row_group_after_row_group_within_the_budget(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    # A batch still referring to the first row group, held back to be joined
    # with the second, would keep the first row group's reservation while the
    # second waited for it.
    ids: list[int] = []
    for batch in dch_client.read_batches(_VIEWS_KEY, s3_flight_connection):
        ids.extend(batch.column("id").to_pylist())

    assert ids == list(range(_VIEWS_ROWS))
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_arrow_dictionary_columns_are_sent_hydrated_in_bounded_batches(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    nested = "B" * _ARROW_DICT_NESTED_BYTES
    before = _statement_batches(metrics_from_pod)
    batches = list(dch_client.read_batches(_ARROW_DICT_KEY, s3_flight_connection))
    table = pa.Table.from_batches(batches)

    assert table.column("payload").to_pylist() == ["A" * _ARROW_DICT_ROW_BYTES] * _ARROW_DICT_ROWS
    assert table.column("list").to_pylist() == [[nested]] * _ARROW_DICT_ROWS
    assert table.column("list_view").to_pylist() == [[nested]] * _ARROW_DICT_ROWS
    assert table.column("map").to_pylist() == [[(f"k{row}", nested)] for row in range(_ARROW_DICT_ROWS)]
    assert table.column("struct").to_pylist() == [{"inner": nested}] * _ARROW_DICT_ROWS
    assert not any("dictionary" in str(field.type) for field in table.schema)
    # Measured as dictionaries the batches would record a few KiB each.
    _assert_bounded_batches(
        _statement_batches(metrics_from_pod) - before,
        _ARROW_DICT_ROWS * (_ARROW_DICT_ROW_BYTES + 4 * _ARROW_DICT_NESTED_BYTES),
    )
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_arrow_dictionary_columns_list_their_value_types(
    dch_client: DataConnectClient, s3_flight_connection: str
) -> None:
    # Flight refuses batches whose schema differs from the one the read
    # reported, and the batches are sent hydrated.
    tables = dch_client.get_tables(s3_flight_connection, table_name_filter=_ARROW_DICT_KEY, include_schema=True)
    assert tables.column("table_name").to_pylist() == [_ARROW_DICT_KEY]
    schema = pa.ipc.read_schema(pa.BufferReader(tables.column("table_schema")[0].as_py()))
    assert schema.names == ["id", "payload", "list", "list_view", "map", "struct"]
    assert schema.field("payload").type == pa.string()
    assert schema.field("list").type.value_type == pa.string()
    assert schema.field("list_view").type.value_type == pa.string()
    assert schema.field("map").type.item_type == pa.string()
    assert schema.field("struct").type.field("inner").type == pa.string()


def test_view_columns_of_one_compressed_page_are_sent_about_once(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    # Every part decoded from the page refers to the whole 16 MiB page, which
    # Flight would write with each message of each batch.
    logical = _PACKED_VIEW_ROWS * _PACKED_VIEW_ROW_BYTES
    before = _statement_batches(metrics_from_pod)
    values: list[str] = []
    for batch in dch_client.read_batches(_PACKED_VIEWS_KEY, s3_flight_connection):
        values.extend(batch.column("payload").to_pylist())

    assert len(values) == _PACKED_VIEW_ROWS
    assert all(value.startswith(f"{row:05}") for row, value in enumerate(values))
    assert {len(value) for value in values} == {_PACKED_VIEW_ROW_BYTES}
    sent = _statement_batches(metrics_from_pod) - before
    _assert_bounded_batches(sent, logical)
    assert sent.bytes < 2 * logical, f"{sent.bytes} bytes sent for {logical} bytes of values"
    assert sent.count >= logical / _FLIGHT_MESSAGE_BYTES, sent
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_a_short_view_column_beside_wide_values_is_sent_in_few_batches(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    # Batches with a view or list view column are cut to fit one Flight
    # message. A part cut as a slice still reports the whole buffers of the
    # wide columns, so it used to be cut again until each part was one row.
    widths = [_MIXED_WIDE_ROW_BYTES if row < _MIXED_WIDE_ROWS else _MIXED_ROW_BYTES for row in range(_MIXED_ROWS)]
    logical = sum(widths) + _MIXED_ROWS * _MIXED_ROW_BYTES
    before = _statement_batches(metrics_from_pod)
    table = pa.Table.from_batches(list(dch_client.read_batches(_MIXED_VIEWS_KEY, s3_flight_connection)))

    assert table.column("id").to_pylist() == list(range(_MIXED_ROWS))
    payload = table.column("payload").to_pylist()
    assert [len(value) for value in payload] == widths
    assert all(value.startswith(f"{row:05}") for row, value in enumerate(payload))
    items = table.column("items").to_pylist()
    assert all(len(item) == 1 and item[0].startswith(f"{row:05}") for row, item in enumerate(items))
    assert {len(item[0]) for item in items} == {_MIXED_ROW_BYTES}
    assert table.column("flag").to_pylist() == ["f"] * _MIXED_ROWS
    sent = _statement_batches(metrics_from_pod) - before
    _assert_bounded_batches(sent, logical)
    assert sent.bytes < 2 * logical, f"{sent.bytes} bytes sent for {logical} bytes of values"
    assert sent.count <= 4 * math.ceil(logical / _FLIGHT_MESSAGE_BYTES), sent
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_concurrent_reads_skip_an_offset_index_the_metadata_budget_cannot_hold(
    new_client,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    # Each read would hold about 5 MiB of the 32 MiB metadata budget with its
    # index. Those that find no room read without it instead of parsing it
    # and then waiting while they hold it.
    clients = [new_client() for _ in range(_SLOT_READERS)]
    with ThreadPoolExecutor(max_workers=_SLOT_READERS) as pool:
        rows = list(pool.map(lambda client: _count_rows(client, _INDEX_KEY, s3_flight_connection), clients))

    assert rows == [_INDEX_ROWS] * _SLOT_READERS
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_repeated_wide_values_among_short_ones_arrive_in_bounded_batches(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    before = _statement_batches(metrics_from_pod)
    ids: list[int] = []
    wide = 0
    for batch in dch_client.read_batches(_DICT_SKEWED_KEY, s3_flight_connection):
        ids.extend(batch.column("id").to_pylist())
        wide += sum(len(value) == _DICT_SKEWED_WIDE_ROW_BYTES for value in batch.column("payload").to_pylist())

    assert ids == list(range(_DICT_SKEWED_ROWS))
    assert wide == _DICT_SKEWED_WIDE_ROWS
    _assert_bounded_batches(
        _statement_batches(metrics_from_pod) - before, _DICT_SKEWED_WIDE_ROWS * _DICT_SKEWED_WIDE_ROW_BYTES
    )
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_rows_far_wider_than_the_rest_are_read_within_the_budget(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    before = _statement_batches(metrics_from_pod)
    ids: list[int] = []
    wide_lengths: list[int] = []
    wide_messages = 0
    for batch in dch_client.read_batches(_SKEWED_KEY, s3_flight_connection):
        start = len(ids)
        ids.extend(batch.column("id").to_pylist())
        if start < _SKEWED_WIDE_ROWS:
            wide_messages += 1
            wide = batch.column("payload").slice(0, _SKEWED_WIDE_ROWS - start)
            wide_lengths.extend(len(value) for value in wide.to_pylist())

    assert ids == list(range(_SKEWED_ROWS))
    assert wide_lengths == [_SKEWED_WIDE_ROW_BYTES] * _SKEWED_WIDE_ROWS
    # Messages near Flight's size limit. Slicing a batch before encoding made
    # Flight measure each slice as the whole batch and split it again.
    fewest = math.ceil(_SKEWED_WIDE_ROWS * _SKEWED_WIDE_ROW_BYTES / _FLIGHT_MESSAGE_BYTES)
    assert wide_messages <= 2 * fewest, f"{wide_messages} messages carried the wide rows"
    _assert_bounded_batches(_statement_batches(metrics_from_pod) - before, _SKEWED_WIDE_ROWS * _SKEWED_WIDE_ROW_BYTES)
    _wait_for_release(metrics_from_pod)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_concurrent_listings_beyond_the_read_slots_hold_one_slot_each(
    new_client,
    s3_flight_connection: str,
    service_namespace: str,
    baseline_restarts: int,
    metrics_from_pod: Callable[[str], str] | None,
) -> None:
    # Matches slots.parquet and skewed.parquet, so each listing reads two
    # footers. Holding the first footer's slot while waiting for a second
    # would let the listings fill every slot and wait on each other.
    pattern = f"{os.path.dirname(_SLOTS_KEY)}/s%"
    expected = sorted([_SLOTS_KEY, _SKEWED_KEY])
    clients = [new_client() for _ in range(_SLOT_READERS)]

    def list_schemas(client: DataConnectClient) -> list[tuple[str, list[str]]]:
        tables = client.get_tables(s3_flight_connection, table_name_filter=pattern, include_schema=True)
        schemas = [pa.ipc.read_schema(pa.BufferReader(value.as_py())) for value in tables.column("table_schema")]
        return sorted(zip(tables.column("table_name").to_pylist(), [schema.names for schema in schemas], strict=True))

    with ThreadPoolExecutor(max_workers=_SLOT_READERS) as pool:
        listings = list(pool.map(list_schemas, clients))

    assert listings == [[(name, ["id", "payload"]) for name in expected]] * _SLOT_READERS
    _wait_for_sample(metrics_from_pod, "dch_read_buffer_active_reads", 0)
    _assert_flight_survived(service_namespace, baseline_restarts)


def test_an_oversized_object_still_lists_its_schema(dch_client: DataConnectClient, s3_flight_connection: str) -> None:
    tables = dch_client.get_tables(s3_flight_connection, table_name_filter=_OVER_KEY, include_schema=True)
    assert tables.column("table_name").to_pylist() == [_OVER_KEY]
    schema = pa.ipc.read_schema(pa.BufferReader(tables.column("table_schema")[0].as_py()))
    assert schema.names == ["id", "payload"]


def test_reads_still_succeed_after_a_refusal(
    dch_client: DataConnectClient,
    s3_flight_connection: str,
    s3_parquet_query: str | None,
    service_namespace: str,
    baseline_restarts: int,
) -> None:
    assert s3_parquet_query, "DCH_S3_PARQUET_QUERY is seeded by the E2E setup"
    with pytest.raises(DCHQueryError):
        _count_rows(dch_client, _OVER_KEY, s3_flight_connection)

    assert dch_client.read(s3_parquet_query, s3_flight_connection).num_rows == 3
    assert _count_rows(dch_client, _FITS_KEY, s3_flight_connection) == _FITS_ROWS
    _assert_flight_survived(service_namespace, baseline_restarts)
