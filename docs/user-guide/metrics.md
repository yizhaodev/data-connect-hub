# Prometheus Metrics

Data Connect Hub exposes Prometheus metrics for its REST and Flight services. Each service serves an unauthenticated HTTP endpoint at `/metrics` on a dedicated port. Metrics are disabled unless enabled in the service configuration.

## Configuration

Configure metrics in each service's `config.toml`:

```toml
[metrics]
enabled = true
address = "0.0.0.0"
port = 9090
```

| Setting | Description | Default |
| --- | --- | --- |
| `enabled` | Starts the Prometheus metrics endpoint. | `false` |
| `address` | IP address on which the endpoint listens. | `0.0.0.0` |
| `port` | TCP port on which the endpoint listens. | `9090` |

The supplied Kubernetes manifests enable metrics for both services and expose their `metrics` Service ports on `9090`.

## Accessing Metrics

For a cluster deployment, use the service directly from within the cluster or port-forward it locally:

```console
kubectl port-forward -n <namespace> svc/dch-rest-service 19091:9090
kubectl port-forward -n <namespace> svc/dch-flight-service 19090:9090

curl http://127.0.0.1:19091/metrics
curl http://127.0.0.1:19090/metrics
```

The endpoints use plain HTTP and are not protected by the REST service's kube-rbac-proxy. The supplied NetworkPolicies allow port `9090` only from the platform monitoring namespaces: `openshift-monitoring`, `openshift-user-workload-monitoring`, `redhat-ods-monitoring`, and `opendatahub-monitoring`. Other in-cluster pods cannot access the endpoints.

## OpenShift Monitoring

When the OpenShift monitoring APIs are available, the controller deploys the `config/overlays/openshift` overlay. Its `ServiceMonitor` selects DCH-managed Services and scrapes their named `metrics` ports at `/metrics` every 30 seconds. The metrics NetworkPolicies allow the platform monitoring namespaces listed above.

No additional ServiceMonitor is required for the REST or Flight service.

For clusters that do not provide the Prometheus Operator APIs, create an equivalent scrape configuration or ServiceMonitor in the platform's monitoring stack. The target service must use the named `metrics` port and the `/metrics` path.

## REST Service Metrics

The REST service records metrics for every request, including `/health` and requests rejected before an API handler runs.

### `dch_rest_requests_total`

**Type:** Counter. **Labels:** `method`, `route`, `status`. **Description:** Completed REST requests.

### `dch_rest_request_duration_seconds`

**Type:** Histogram. **Labels:** `method`, `route`, `status`. **Description:** Request handler duration in seconds. Streaming response bodies are not included after their initial setup.

### `dch_rest_requests_active`

**Type:** Gauge. **Labels:** `method`, `route`. **Description:** Requests currently executing in a handler.

The `route` label is the matched Actix route pattern, such as `/api/v1alpha1/data/connections/{id}`, rather than the raw request path. This prevents connection IDs and other request values from creating unbounded label cardinality. Requests that do not match a route use `route="unmatched"`. Unknown HTTP methods are reported as `method="OTHER"`.

## Flight Service Metrics

The Flight service records metrics for supported Flight SQL request paths.

### `dch_flight_requests_total`

**Type:** Counter. **Labels:** `method`, `operation`, `status`. **Description:** Completed Flight requests.

### `dch_flight_request_duration_seconds`

**Type:** Histogram. **Labels:** `method`, `operation`, `status`. **Description:** Flight request setup duration in seconds. Streaming response bodies are not included after their initial setup.

### `dch_flight_requests_active`

**Type:** Gauge. **Labels:** `method`, `operation`. **Description:** Flight requests currently executing. A `DoGet` counts until its response stream ends or the client cancels it, not only while its handler runs.

`method` is `arrow.flight.protocol.FlightService/GetFlightInfo` or `arrow.flight.protocol.FlightService/DoGet`. `operation` is one of `sql_info`, `tables`, `statement`, or `binary`. `status` is `OK` for successful requests or the corresponding gRPC status code.

### `dch_flight_batch_bytes`

**Type:** Histogram. **Labels:** `operation`. **Description:** In-memory size of each record batch a `DoGet` sends, before Flight encodes it. `operation` is `statement` or `binary`. Buckets range from 256 KiB to 128 MiB.

### `dch_flight_stream_idle_timeouts_total`

This counter tracks streams closed after the transport stopped requesting messages for the connector's `readTimeout`. The `operation` label is `statement` or `binary`. A stream can time out after the request handler has already reported `OK`.

### S3 Parquet read buffer

These metrics track the limits that bound memory used by concurrent S3 Parquet reads. See [S3 Parquet read memory](connectors.md#6-s3-parquet-read-memory). They stay at zero when the budget is disabled.

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `dch_read_buffer_budget_bytes` | Gauge | | Bytes concurrent reads may reserve for fetched column chunks and their decoding. |
| `dch_read_buffer_reserved_bytes` | Gauge | | Bytes currently reserved. |
| `dch_read_buffer_metadata_budget_bytes` | Gauge | | Bytes concurrent reads may hold for parsed file footers. |
| `dch_read_buffer_metadata_reserved_bytes` | Gauge | | Bytes of the metadata budget currently reserved. |
| `dch_read_buffer_max_reads` | Gauge | | Parquet reads that may stream at once. Absent when the cap is disabled. |
| `dch_read_buffer_active_reads` | Gauge | | Parquet reads currently streaming. |
| `dch_read_buffer_waits_total` | Counter | `resource` | Reads that had to wait, for `bytes`, for `metadata` or for a read slot (`reads`). |
| `dch_read_buffer_rejections_total` | Counter | `reason` | Reads refused: `oversized` when the file can never fit (a row group or page larger than the budget, or a footer larger than one file's share of the metadata budget), `timeout` when the wait exceeded the connector's `readTimeout`. |

## Example Queries

```promql
# REST request rate by route and status.
sum by (route, status) (rate(dch_rest_requests_total[5m]))

# REST 95th percentile handler latency by route.
histogram_quantile(
  0.95,
  sum by (le, route) (rate(dch_rest_request_duration_seconds_bucket[5m]))
)

# REST 5xx error rate by route.
sum by (route) (rate(dch_rest_requests_total{status=~"5.."}[5m]))

# Flight request rate by operation and status.
sum by (operation, status) (rate(dch_flight_requests_total[5m]))

# Flight 95th percentile request setup duration by operation.
histogram_quantile(
  0.95,
  sum by (le, operation) (rate(dch_flight_request_duration_seconds_bucket[5m]))
)

# Share of the S3 Parquet read buffer budget in use.
dch_read_buffer_reserved_bytes / dch_read_buffer_budget_bytes

# Share of S3 Parquet statement batches larger than 8 MiB.
1 - sum(rate(dch_flight_batch_bytes_bucket{operation="statement",le="8388608"}[5m]))
  / sum(rate(dch_flight_batch_bytes_count{operation="statement"}[5m]))

# S3 Parquet reads refused by the read buffer budget, by reason.
sum by (reason) (rate(dch_read_buffer_rejections_total[5m]))
```
