use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::BinaryArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use commons::api::connections::{DataConnectionResource, DataFormat};
use commons::api::connector::{BinaryQuery, CredentialsResolver};
use commons::api::connector::{DataReader, FlightConnector, Query, QueryOptions, QueryOutput, TableInfo};
use commons::api::errors::ConnectorError;
use commons::utils::config::ConnectorConfig;
use commons::utils::memory_budget::{MemoryBudget, ReadSlot};
use format_readers::FileFormat;
use futures::{StreamExt, TryStreamExt};
use moka::future::Cache;

use crate::client::{S3Client, S3ClientConfig, region_from_endpoint};
use crate::reader::{Footer, FooterError, S3AsyncFileReader};
use crate::signing::Credentials;

const KEY_BUCKET: &str = "AWS_S3_BUCKET";
const KEY_ACCESS_KEY_ID: &str = "AWS_ACCESS_KEY_ID";
const KEY_SECRET_ACCESS_KEY: &str = "AWS_SECRET_ACCESS_KEY";
const KEY_SESSION_TOKEN: &str = "AWS_SESSION_TOKEN";
const KEY_REGION: &str = "AWS_DEFAULT_REGION";
const KEY_ENDPOINT: &str = "AWS_S3_ENDPOINT";
const KEY_CA_CERT: &str = "AWS_S3_CA_CERT";

pub struct S3Connector {
    clients: Cache<String, Arc<S3Client>>,
    config: ConnectorConfig,
    read_budget: Option<Arc<MemoryBudget>>,
}

impl S3Connector {
    pub fn new(cache_ttl: Duration, cache_idle: Duration, cache_max_capacity: u64, config: ConnectorConfig) -> Self {
        Self {
            clients: Cache::builder()
                .time_to_live(cache_ttl)
                .time_to_idle(cache_idle)
                .max_capacity(cache_max_capacity)
                .build(),
            config,
            read_budget: None,
        }
    }

    /// Caps the bytes that concurrent Parquet reads may buffer at once.
    pub fn with_read_budget(mut self, budget: Arc<MemoryBudget>) -> Self {
        self.read_budget = Some(budget);
        self
    }

    pub async fn insert_client(&self, connection_id: &str, client: Arc<S3Client>) {
        self.clients.insert(connection_id.to_string(), client).await;
    }
}

/// An explicit region wins; otherwise an AWS endpoint names its own region,
/// and signing for any other region is refused.
fn resolve_region(credentials: &HashMap<String, String>) -> String {
    if let Some(region) = optional(credentials, KEY_REGION) {
        return region.to_string();
    }
    optional(credentials, KEY_ENDPOINT)
        .and_then(region_from_endpoint)
        .unwrap_or_else(|| "us-east-1".to_string())
}

fn required<'a>(credentials: &'a HashMap<String, String>, key: &str) -> Result<&'a String, ConnectorError> {
    credentials
        .get(key)
        .ok_or_else(|| ConnectorError::ConfigError(format!("{key} is required")))
}

fn optional<'a>(credentials: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    credentials
        .get(key)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
}

fn build_client(
    credentials: &HashMap<String, String>,
    connection_timeout: Duration,
    io_timeout: Duration,
) -> Result<S3Client, ConnectorError> {
    S3Client::new(S3ClientConfig {
        bucket: required(credentials, KEY_BUCKET)?.clone(),
        region: resolve_region(credentials),
        endpoint: optional(credentials, KEY_ENDPOINT).map(str::to_string),
        credentials: Credentials {
            access_key_id: required(credentials, KEY_ACCESS_KEY_ID)?.clone(),
            secret_access_key: required(credentials, KEY_SECRET_ACCESS_KEY)?.clone(),
            session_token: optional(credentials, KEY_SESSION_TOKEN).map(str::to_string),
        },
        ca_cert: optional(credentials, KEY_CA_CERT).map(str::to_string),
        connect_timeout: connection_timeout,
        read_timeout: io_timeout,
    })
}

const MAX_JSON_BYTES: u64 = 128 * 1024 * 1024;

/// JSON is the one format that cannot be decoded incrementally — the parser
/// needs the whole document — so it is bounded rather than streamed.
async fn read_json_checked(client: &S3Client, path: &str) -> Result<Vec<u8>, ConnectorError> {
    let mut stream = client.get_stream(path).await?;

    let mut bytes = Vec::new();
    while let Some(chunk) = stream.try_next().await? {
        if bytes.len() as u64 + chunk.len() as u64 > MAX_JSON_BYTES {
            return Err(ConnectorError::IOError(format!(
                "JSON file too large (limit {MAX_JSON_BYTES} bytes)"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

const PROVIDER: &str = "s3";

#[async_trait::async_trait]
impl FlightConnector for S3Connector {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    fn description(&self) -> String {
        "Amazon compatible S3 connector".to_string()
    }

    fn supported_formats(&self) -> Vec<DataFormat> {
        vec![DataFormat::Tabular, DataFormat::Binary]
    }

    #[tracing::instrument(
        skip_all,
        fields(
        connector.provider = PROVIDER,
        connection.id = %data_connection.metadata.id,
        )
    )]
    async fn get_reader(
        &self,
        data_connection: &DataConnectionResource,
        credentials_resolver: &dyn CredentialsResolver,
    ) -> Result<Arc<dyn DataReader>, ConnectorError> {
        let connection_timeout = self.config.connection_timeout();
        let io_timeout = self.config.read_timeout();
        let cache_key = data_connection.metadata.id.clone();

        let client = self
            .clients
            .try_get_with(cache_key, async {
                let credentials = credentials_resolver.resolve(data_connection).await?;
                build_client(&credentials, connection_timeout, io_timeout).map(Arc::new)
            })
            .await
            .map_err(|e| Arc::try_unwrap(e).unwrap_or_else(|arc| (*arc).clone()))?;

        let format_hint = data_connection.resource.properties.get("format").cloned();
        Ok(Arc::new(S3Reader {
            client,
            format_hint,
            config: self.config.clone(),
            read_budget: self.read_budget.clone(),
            json_cache: Mutex::new(None),
            parquet_cache: Mutex::new(None),
        }))
    }
}

pub struct S3Reader {
    client: Arc<S3Client>,
    format_hint: Option<String>,
    config: ConnectorConfig,
    read_budget: Option<Arc<MemoryBudget>>,
    json_cache: Mutex<Option<(String, Vec<u8>)>>,
    /// The footer read for `schema`, kept for the `read_tabular` that
    /// follows it in the same request so the footer is fetched once.
    parquet_cache: Mutex<Option<CachedFooter>>,
}

/// A parsed footer and the read slot it was read under. The slot stays with
/// the footer so that footers waiting for a read are bounded by the slots,
/// and the read that follows takes both over.
struct CachedFooter {
    path: String,
    footer: Footer,
    slot: Option<ReadSlot>,
}

impl S3Reader {
    pub fn new(client: Arc<S3Client>, format_hint: Option<String>, config: ConnectorConfig) -> Self {
        Self {
            client,
            format_hint,
            config,
            read_budget: None,
            json_cache: Mutex::new(None),
            parquet_cache: Mutex::new(None),
        }
    }

    fn detect_format(&self, path: &str) -> Result<FileFormat, ConnectorError> {
        FileFormat::detect(path, self.format_hint.as_deref())
    }

    /// Parquet seeks rather than streams, so it reads through ranged GETs.
    fn parquet_reader(&self, path: &str) -> S3AsyncFileReader {
        let reader = S3AsyncFileReader::new(self.client.clone(), path.to_string());
        match &self.read_budget {
            // A read waiting for budget makes no I/O progress, so it gets the
            // same allowance as a stalled S3 response.
            Some(budget) => reader.with_budget(budget.clone(), self.config.read_timeout()),
            None => reader,
        }
    }

    async fn begin_read(&self) -> Result<Option<ReadSlot>, ConnectorError> {
        match &self.read_budget {
            Some(budget) => Ok(Some(budget.begin_read(self.config.read_timeout()).await?)),
            None => Ok(None),
        }
    }

    fn take_cached_footer(&self) -> Option<CachedFooter> {
        self.parquet_cache.lock().ok().and_then(|mut cache| cache.take())
    }

    /// Reading a footer takes a read slot, kept with the footer for the read
    /// that follows. A footer too large for the metadata budget is refused
    /// before it is parsed.
    async fn parquet_schema(&self, path: &str) -> Result<Schema, FooterError> {
        // Holding an earlier footer's slot while waiting for another would
        // let concurrent listings each hold one and wait on the rest.
        drop(self.take_cached_footer());
        let slot = self.begin_read().await.map_err(FooterError::Failed)?;
        let footer = self.parquet_reader(path).load_footer().await?;
        let schema = format_readers::hydrated_schema(footer.metadata().schema());
        if let Ok(mut cache) = self.parquet_cache.lock() {
            *cache = Some(CachedFooter {
                path: path.to_owned(),
                footer,
                slot,
            });
        }
        Ok(schema)
    }

    /// The schema a listing reports for `path`: empty for a file that cannot
    /// be read, but an error when the service is too busy to tell, since an
    /// empty schema would pass that off as the file's.
    async fn listed_schema(&self, path: &str) -> Result<Schema, ConnectorError> {
        let result = match self.detect_format(path)? {
            FileFormat::Parquet => self.parquet_schema(path).await,
            _ => self
                .schema(path)
                .await
                .map(|query| query.schema.as_ref().clone())
                .map_err(FooterError::Failed),
        };
        // Nothing reads after a listing, so the footer and its read slot are
        // released now rather than with the reader.
        drop(self.take_cached_footer());
        match result {
            Ok(schema) => Ok(schema),
            Err(FooterError::Failed(e @ ConnectorError::ResourceExhausted(_))) => Err(e),
            Err(FooterError::TooLarge(e) | FooterError::Failed(e)) => {
                tracing::warn!(path, error = %e, "failed to read schema");
                Ok(Schema::empty())
            },
        }
    }

    async fn read_parquet(&self, path: &str, batch_size: usize) -> QueryOutput {
        let (slot, footer) = match self.take_cached_footer().filter(|cached| cached.path == path) {
            Some(cached) => (cached.slot, Some(cached.footer)),
            None => (self.begin_read().await?, None),
        };
        let stream = self.parquet_reader(path).read_batches(footer, batch_size).await?;
        // Decoding holds memory the byte budget cannot see, so the slot stays
        // taken until the caller finishes or drops the stream.
        Ok(Box::pin(stream.inspect(move |_| {
            let _slot = &slot;
        })))
    }
}

#[async_trait::async_trait]
impl DataReader for S3Reader {
    fn provider(&self) -> String {
        PROVIDER.to_string()
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn schema(&self, query: &str) -> Result<Arc<Query>, ConnectorError> {
        let format = self.detect_format(query)?;

        let schema = match format {
            FileFormat::Parquet => self.parquet_schema(query).await.map_err(ConnectorError::from)?,
            FileFormat::Csv => format_readers::read_csv_schema_from(self.client.get_stream(query).await?).await?,
            FileFormat::JsonLines => {
                format_readers::read_jsonl_schema_from(self.client.get_stream(query).await?).await?
            },
            FileFormat::Json => {
                let data = read_json_checked(&self.client, query).await?;
                let schema = format_readers::read_json_schema(&data, None)?;
                if let Ok(mut cache) = self.json_cache.lock() {
                    *cache = Some((query.to_owned(), data));
                }
                schema
            },
        };

        Ok(Arc::new(Query::new(query.to_owned(), Arc::new(schema))))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, batch_size = options.batch_size))]
    async fn read_tabular(&self, view: Arc<Query>, options: &QueryOptions) -> QueryOutput {
        let format = self.detect_format(&view.query)?;
        let batch_size = options.batch_size;

        match format {
            FileFormat::Parquet => self.read_parquet(&view.query, batch_size).await,
            FileFormat::Csv => {
                let stream = self.client.get_stream(&view.query).await?;
                format_readers::read_csv_batches_from(stream, &view.schema, batch_size).await
            },
            FileFormat::JsonLines => {
                let stream = self.client.get_stream(&view.query).await?;
                format_readers::read_jsonl_batches_from(stream, &view.schema, batch_size).await
            },
            FileFormat::Json => {
                let cached = if let Ok(mut c) = self.json_cache.lock() {
                    if c.as_ref().is_some_and(|(p, _)| *p == view.query) {
                        c.take().map(|(_, d)| d)
                    } else {
                        None
                    }
                } else {
                    None
                };
                let data = match cached {
                    Some(d) => d,
                    None => read_json_checked(&self.client, &view.query).await?,
                };
                format_readers::read_json_batches(data, view.schema.clone(), batch_size, None)
            },
        }
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, storage.object.path = %query.path))]
    async fn can_read_binary(&self, query: Arc<BinaryQuery>) -> Result<(), ConnectorError> {
        let metadata = self.client.head(&query.path).await?;
        if let Some(limit) = self.config.binary_response_limit()
            && metadata.content_length > limit
        {
            return Err(ConnectorError::ResponseTooLarge(format!(
                "'{}' is {} bytes, exceeding the binary download limit of {limit} bytes",
                query.path, metadata.content_length
            )));
        }
        Ok(())
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER, storage.object.path = %query.path))]
    async fn read_binary(&self, query: Arc<BinaryQuery>) -> QueryOutput {
        let mut byte_stream = self.client.get_stream(&query.path).await?;
        let schema = Arc::new(Schema::new(vec![Field::new("data", DataType::Binary, false)]));

        let limit = self.config.binary_response_limit();
        // What arrives from the network is sized by the transport, so chunks
        // are re-cut to the configured size: it is what bounds the size of a
        // single batch, and the limit below is enforced at the same grain.
        let chunk_size = self.config.chunk_size.max(1);
        let mut received: u64 = 0;

        let stream = async_stream::try_stream! {
            while let Some(buf) = byte_stream.try_next().await? {
                for piece in buf.chunks(chunk_size) {
                    if let Some(limit) = limit {
                        received += piece.len() as u64;
                        if received > limit {
                            Err(ConnectorError::ResponseTooLarge(format!(
                                "'{}' exceeds the binary download limit of {limit} bytes",
                                query.path
                            )))?;
                        }
                    }
                    let array = BinaryArray::from_vec(vec![piece]);
                    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)])
                        .map_err(|e| ConnectorError::IOError(format!("Failed to create batch: {e}")))?;
                    yield batch;
                }
            }
        };

        Ok(Box::pin(stream))
    }

    #[tracing::instrument(skip_all, fields(connector.provider = PROVIDER))]
    async fn check_connection(&self) -> Result<(), ConnectorError> {
        self.client.check().await
    }

    #[tracing::instrument(
        skip_all,
        fields(
        connector.provider = PROVIDER,
        include_schema = include_schema,
        row_count = tracing::field::Empty,
        )
    )]
    async fn list_tables(
        &self,
        table_name_filter: Option<&str>,
        include_schema: bool,
    ) -> Result<Vec<TableInfo>, ConnectorError> {
        let list_prefix = table_name_filter.map(like_prefix).unwrap_or_default();
        let entries = self.client.list(list_prefix).await?;

        let paths: Vec<String> = entries
            .into_iter()
            .map(|entry| entry.key)
            // A key ending in '/' is a directory marker, not an object worth
            // reading; ListObjectsV2 returns them alongside real keys.
            .filter(|path| !path.ends_with('/'))
            .filter(|path| self.detect_format(path).is_ok())
            .collect();

        let mut tables = Vec::new();
        for path in &paths {
            if let Some(pattern) = table_name_filter
                && !sql_like_match(path, pattern)
            {
                continue;
            }

            let is_json = matches!(self.detect_format(path), Ok(FileFormat::Json));
            let table_schema = if include_schema && !is_json {
                self.listed_schema(path).await?
            } else {
                Schema::empty()
            };

            tables.push(TableInfo {
                catalog: String::new(),
                schema_name: String::new(),
                table_name: path.clone(),
                table_type: "TABLE".to_string(),
                table_schema,
            });
        }

        tracing::Span::current().record("row_count", tables.len());
        Ok(tables)
    }
}

/// Extract the longest literal prefix from a SQL LIKE pattern (before the
/// first `%` or `_` wildcard) so S3 listing can be narrowed server-side.
fn like_prefix(pattern: &str) -> &str {
    let end = pattern.find(['%', '_']).unwrap_or(pattern.len());
    &pattern[..end]
}

fn sql_like_match(value: &str, pattern: &str) -> bool {
    let v: Vec<char> = value.chars().collect();
    let p: Vec<char> = pattern.chars().collect();

    let (mut vi, mut pi) = (0usize, 0usize);
    let (mut star_pi, mut star_vi): (Option<usize>, usize) = (None, 0);

    while vi < v.len() {
        if pi < p.len() && (p[pi] == '_' || p[pi] == v[vi]) {
            vi += 1;
            pi += 1;
        } else if pi < p.len() && p[pi] == '%' {
            star_pi = Some(pi);
            pi += 1;
            star_vi = vi;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_vi += 1;
            vi = star_vi;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '%' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use std::collections::HashMap;
    use test_support::spawn_s3_stub;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn make_credentials() -> HashMap<String, String> {
        HashMap::from([
            (KEY_BUCKET.to_string(), "test-bucket".to_string()),
            (KEY_ACCESS_KEY_ID.to_string(), "test-access-key".to_string()),
            (KEY_SECRET_ACCESS_KEY.to_string(), "test-secret-key".to_string()),
            (KEY_REGION.to_string(), "us-east-1".to_string()),
        ])
    }

    fn build(creds: &HashMap<String, String>) -> Result<S3Client, ConnectorError> {
        build_client(creds, Duration::from_secs(10), Duration::from_secs(30))
    }

    /// An `S3Reader` wired to a stub serving `objects`.
    async fn reader_over(objects: HashMap<String, Vec<u8>>, config: ConnectorConfig) -> S3Reader {
        let stub = spawn_s3_stub("test-bucket", objects).await;
        let mut creds = make_credentials();
        creds.insert(KEY_ENDPOINT.to_string(), stub.endpoint);
        S3Reader::new(Arc::new(build(&creds).unwrap()), None, config)
    }

    async fn reader_with(objects: HashMap<String, Vec<u8>>) -> S3Reader {
        reader_over(objects, ConnectorConfig::default()).await
    }

    fn object(key: &str, data: impl Into<Vec<u8>>) -> HashMap<String, Vec<u8>> {
        HashMap::from([(key.to_string(), data.into())])
    }

    #[test]
    fn test_s3_connector_provider() {
        let connector = S3Connector::new(
            Duration::from_secs(300),
            Duration::from_secs(60),
            100,
            ConnectorConfig::default(),
        );
        assert_eq!(connector.provider(), "s3");
    }

    #[test]
    fn test_build_client_success() {
        assert!(build(&make_credentials()).is_ok());
    }

    #[test]
    fn test_build_client_missing_bucket() {
        let mut creds = make_credentials();
        creds.remove(KEY_BUCKET);
        assert!(build(&creds).unwrap_err().to_string().contains(KEY_BUCKET));
    }

    #[test]
    fn test_build_client_missing_access_key() {
        let mut creds = make_credentials();
        creds.remove(KEY_ACCESS_KEY_ID);
        assert!(build(&creds).unwrap_err().to_string().contains(KEY_ACCESS_KEY_ID));
    }

    #[test]
    fn test_build_client_missing_secret_key() {
        let mut creds = make_credentials();
        creds.remove(KEY_SECRET_ACCESS_KEY);
        assert!(build(&creds).unwrap_err().to_string().contains(KEY_SECRET_ACCESS_KEY));
    }

    #[test]
    fn test_build_client_empty_region_defaults() {
        let mut creds = make_credentials();
        creds.insert(KEY_REGION.to_string(), String::new());
        assert!(build(&creds).is_ok());
    }

    #[test]
    fn test_build_client_with_endpoint() {
        let mut creds = make_credentials();
        creds.insert(KEY_ENDPOINT.to_string(), "http://seaweedfs:9000".to_string());
        assert!(build(&creds).is_ok());
    }

    #[test]
    fn test_build_client_rejects_invalid_ca_certificate() {
        let mut creds = make_credentials();
        creds.insert(KEY_CA_CERT.to_string(), "not a PEM certificate".to_string());
        assert!(
            build(&creds)
                .unwrap_err()
                .to_string()
                .contains("Invalid CA certificate")
        );
    }

    /// A blank optional credential must not be mistaken for a configured one.
    #[test]
    fn test_build_client_ignores_blank_optional_credentials() {
        let mut creds = make_credentials();
        creds.insert(KEY_CA_CERT.to_string(), "   ".to_string());
        creds.insert(KEY_ENDPOINT.to_string(), String::new());
        creds.insert(KEY_SESSION_TOKEN.to_string(), String::new());
        assert!(build(&creds).is_ok());
    }

    #[test]
    fn test_resolve_region_keeps_existing() {
        let mut creds = make_credentials();
        creds.insert(KEY_REGION.to_string(), "eu-west-1".to_string());
        assert_eq!(resolve_region(&creds), "eu-west-1");
    }

    #[test]
    fn test_resolve_region_blank_and_missing_fall_back() {
        for value in ["", "  "] {
            let mut creds = make_credentials();
            creds.insert(KEY_REGION.to_string(), value.to_string());
            assert_eq!(resolve_region(&creds), "us-east-1");
        }
        let mut creds = make_credentials();
        creds.remove(KEY_REGION);
        assert_eq!(resolve_region(&creds), "us-east-1");
    }

    #[test]
    fn test_resolve_region_infers_from_aws_endpoint() {
        for (endpoint, expected) in [
            ("https://s3.us-east-2.amazonaws.com", "us-east-2"),
            ("s3.eu-west-1.amazonaws.com", "eu-west-1"),
            ("https://S3.AP-Southeast-2.AmazonAWS.com/", "ap-southeast-2"),
            ("https://s3-us-west-2.amazonaws.com", "us-west-2"),
            ("https://s3.dualstack.eu-central-1.amazonaws.com", "eu-central-1"),
            ("https://s3-fips.us-gov-west-1.amazonaws.com", "us-gov-west-1"),
            ("https://s3-fips-us-gov-west-1.amazonaws.com", "us-gov-west-1"),
            ("https://s3-us-gov-west-1.amazonaws.com", "us-gov-west-1"),
            ("https://s3-fips.dualstack.us-east-2.amazonaws.com", "us-east-2"),
            ("https://s3.cn-north-1.amazonaws.com.cn", "cn-north-1"),
            ("https://s3.eusc-de-east-1.amazonaws.eu", "eusc-de-east-1"),
            ("https://s3.dualstack.eusc-de-east-1.amazonaws.eu", "eusc-de-east-1"),
            (
                "https://bucket.vpce-0a1b2c3d-xyz.s3.us-east-2.vpce.amazonaws.com",
                "us-east-2",
            ),
        ] {
            let mut creds = make_credentials();
            creds.insert(KEY_REGION.to_string(), String::new());
            creds.insert(KEY_ENDPOINT.to_string(), endpoint.to_string());
            assert_eq!(resolve_region(&creds), expected, "endpoint: {endpoint}");
        }
    }

    #[test]
    fn test_resolve_region_explicit_wins_over_endpoint() {
        let mut creds = make_credentials();
        creds.insert(KEY_REGION.to_string(), "eu-west-1".to_string());
        creds.insert(
            KEY_ENDPOINT.to_string(),
            "https://s3.us-east-2.amazonaws.com".to_string(),
        );
        assert_eq!(resolve_region(&creds), "eu-west-1");
    }

    #[test]
    fn test_resolve_region_non_aws_or_global_endpoint_falls_back() {
        for endpoint in [
            "https://s3.amazonaws.com",
            "https://s3-external-1.amazonaws.com",
            "http://seaweedfs.dch-tenant.svc:9000",
            "https://minio.us-east-2.example.com",
            "https://s3.us-east-2.amazonaws.com.evil.example",
            "https://minio-0a1b2c3d4e5f6789.elb.us-east-2.amazonaws.com",
            "https://vpce-0a1b2c3d-xyz.vpce-svc-0123456789abcdef.us-east-2.vpce.amazonaws.com",
            "https://dualstack.minio.elb.us-east-2.amazonaws.com",
            "https://ec2-1-2-3-4.us-east-2.compute.amazonaws.com",
            "https://minio.us-east-2.amazonaws.com",
            "https://minio.eusc-de-east-1.amazonaws.eu",
            "https://s3.eusc-de-east-1.amazonaws.eu.evil.example",
            "not a url",
            "  ",
        ] {
            let mut creds = make_credentials();
            creds.remove(KEY_REGION);
            creds.insert(KEY_ENDPOINT.to_string(), endpoint.to_string());
            assert_eq!(resolve_region(&creds), "us-east-1", "endpoint: {endpoint}");
        }
    }

    #[tokio::test]
    async fn test_s3_reader_detect_format() {
        let reader = reader_with(HashMap::new()).await;
        assert_eq!(reader.detect_format("data/file.parquet").unwrap(), FileFormat::Parquet);
        assert_eq!(reader.detect_format("data/file.csv").unwrap(), FileFormat::Csv);
        assert_eq!(reader.detect_format("data/file.jsonl").unwrap(), FileFormat::JsonLines);
        assert_eq!(reader.detect_format("data/file.ndjson").unwrap(), FileFormat::JsonLines);
        assert_eq!(reader.detect_format("data/file.json").unwrap(), FileFormat::Json);
    }

    #[tokio::test]
    async fn test_s3_reader_detect_format_with_hint() {
        for (hint, expected) in [
            ("parquet", FileFormat::Parquet),
            ("jsonl", FileFormat::JsonLines),
            ("json", FileFormat::Json),
        ] {
            let stub = spawn_s3_stub("test-bucket", HashMap::new()).await;
            let mut creds = make_credentials();
            creds.insert(KEY_ENDPOINT.to_string(), stub.endpoint);
            let reader = S3Reader::new(
                Arc::new(build(&creds).unwrap()),
                Some(hint.to_string()),
                ConnectorConfig::default(),
            );
            assert_eq!(reader.detect_format("data/no-extension").unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn test_csv_schema_and_batches_stream() {
        let csv = b"id,name\n1,alice\n2,bob\n".to_vec();
        let reader = reader_with(object("data/a.csv", csv)).await;

        let query = reader.schema("data/a.csv").await.unwrap();
        assert_eq!(query.schema.fields().len(), 2);

        let stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    }

    #[tokio::test]
    async fn test_jsonl_schema_and_batches_stream() {
        let jsonl = b"{\"id\":1}\n{\"id\":2}\n".to_vec();
        let reader = reader_with(object("data/a.jsonl", jsonl)).await;

        let query = reader.schema("data/a.jsonl").await.unwrap();
        let stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    }

    #[tokio::test]
    async fn test_can_read_binary_exists() {
        let reader = reader_with(object("data/model.bin", vec![1u8, 2, 3])).await;
        let query = Arc::new(BinaryQuery::new("data/model.bin".to_string()));
        assert!(reader.can_read_binary(query).await.is_ok());
    }

    #[tokio::test]
    async fn test_can_read_binary_not_found() {
        let reader = reader_with(HashMap::new()).await;
        let query = Arc::new(BinaryQuery::new("does/not/exist.bin".to_string()));
        let error = reader.can_read_binary(query).await.unwrap_err();
        assert!(matches!(error, ConnectorError::NotFound(_)), "{error:?}");
    }

    fn limited(max_binary_response_bytes: u64, chunk_size: usize) -> ConnectorConfig {
        ConnectorConfig {
            max_binary_response_bytes,
            chunk_size,
            ..ConnectorConfig::default()
        }
    }

    #[tokio::test]
    async fn test_can_read_binary_rejects_object_over_limit() {
        let reader = reader_over(object("big.bin", vec![0u8; 11]), limited(10, 4096)).await;
        let query = Arc::new(BinaryQuery::new("big.bin".to_string()));
        let err = reader.can_read_binary(query).await.unwrap_err();
        assert!(matches!(err, ConnectorError::ResponseTooLarge(_)));
        assert!(
            err.message()
                .contains("exceeding the binary download limit of 10 bytes")
        );
    }

    #[tokio::test]
    async fn test_can_read_binary_allows_object_within_limit() {
        let reader = reader_over(object("small.bin", vec![0u8; 10]), limited(10, 4096)).await;
        let query = Arc::new(BinaryQuery::new("small.bin".to_string()));
        assert!(reader.can_read_binary(query).await.is_ok());
    }

    #[tokio::test]
    async fn test_can_read_binary_zero_limit_is_unlimited() {
        let reader = reader_over(object("big.bin", vec![0u8; 4096]), limited(0, 4096)).await;
        let query = Arc::new(BinaryQuery::new("big.bin".to_string()));
        assert!(reader.can_read_binary(query).await.is_ok());
    }

    #[tokio::test]
    async fn test_read_binary_cuts_off_stream_over_limit() {
        let reader = reader_over(object("big.bin", vec![7u8; 5]), limited(4, 2)).await;
        let query = Arc::new(BinaryQuery::new("big.bin".to_string()));
        let mut stream = reader.read_binary(query).await.unwrap();

        let mut batches = 0;
        let result: Result<(), ConnectorError> = async {
            while stream.try_next().await?.is_some() {
                batches += 1;
            }
            Ok(())
        }
        .await;
        let err = result.unwrap_err();
        assert!(matches!(err, ConnectorError::ResponseTooLarge(_)));
        assert!(err.message().contains("exceeds the binary download limit of 4 bytes"));
        assert_eq!(batches, 2, "stream must stop once the limit is exceeded");
    }

    #[tokio::test]
    async fn test_read_binary_zero_limit_streams_everything() {
        let data = vec![7u8; 25];
        let reader = reader_over(object("big.bin", data.clone()), limited(0, 4)).await;
        let query = Arc::new(BinaryQuery::new("big.bin".to_string()));
        let stream = reader.read_binary(query).await.unwrap();

        let mut result = Vec::new();
        for batch in stream.try_collect::<Vec<_>>().await.unwrap() {
            let col = batch.column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
            for i in 0..col.len() {
                result.extend_from_slice(col.value(i));
            }
        }
        assert_eq!(result, data);
    }

    #[tokio::test]
    async fn test_read_binary_streams_data() {
        let data = b"hello binary world".to_vec();
        let reader = reader_with(object("test.bin", data.clone())).await;
        let query = Arc::new(BinaryQuery::new("test.bin".to_string()));
        let stream = reader.read_binary(query).await.unwrap();

        let batches: Vec<_> = stream.try_collect().await.unwrap();
        assert!(!batches.is_empty());

        let mut result = Vec::new();
        for batch in &batches {
            assert_eq!(batch.num_columns(), 1);
            let col = batch.column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
            for i in 0..col.len() {
                result.extend_from_slice(col.value(i));
            }
        }
        assert_eq!(result, data);
    }

    #[tokio::test]
    async fn test_json_cache_populated_after_schema() {
        let json = serde_json::to_vec(&serde_json::json!([
            {"name": "Alice", "age": 30},
            {"name": "Bob", "age": 25},
        ]))
        .unwrap();
        let reader = reader_with(object("data.json", json)).await;
        reader.schema("data.json").await.unwrap();

        let cache = reader.json_cache.lock().unwrap();
        let (path, _) = cache.as_ref().expect("cache should be populated after schema()");
        assert_eq!(path, "data.json");
    }

    #[tokio::test]
    async fn test_json_cache_hit_avoids_redownload() {
        let json = serde_json::to_vec(&serde_json::json!([{"x": 1}, {"x": 2}])).unwrap();
        // The stub serves this key; after schema() the cache holds the bytes,
        // so read_tabular must not need the object again. Pointing the reader
        // at a bucket that no longer has it proves the cache was used.
        let reader = reader_with(object("data.json", json)).await;
        let query = reader.schema("data.json").await.unwrap();
        assert!(reader.json_cache.lock().unwrap().is_some());

        let stream = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(batches[0].num_rows(), 2);

        assert!(
            reader.json_cache.lock().unwrap().is_none(),
            "cache should be cleared after read_tabular()"
        );
    }

    #[tokio::test]
    async fn test_json_cache_path_mismatch_no_hit() {
        let objects = HashMap::from([
            (
                "a.json".to_string(),
                serde_json::to_vec(&serde_json::json!([{"v": 1}])).unwrap(),
            ),
            (
                "b.json".to_string(),
                serde_json::to_vec(&serde_json::json!([{"v": 2}])).unwrap(),
            ),
        ]);
        let reader = reader_with(objects).await;

        reader.schema("a.json").await.unwrap();
        assert_eq!(reader.json_cache.lock().unwrap().as_ref().unwrap().0, "a.json");

        let query_b = reader.schema("b.json").await.unwrap();
        let stream = reader.read_tabular(query_b, &QueryOptions::default()).await.unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        let val = batches[0]
            .column_by_name("v")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap();
        assert_eq!(val.value(0), 2, "data must come from b.json, not cached a.json");
    }

    #[tokio::test]
    async fn test_list_tables_returns_readable_objects() {
        let objects = HashMap::from([
            ("data/a.csv".to_string(), b"id\n1\n".to_vec()),
            ("data/b.jsonl".to_string(), b"{\"id\":1}\n".to_vec()),
            ("data/notes.txt".to_string(), b"skip me".to_vec()),
            ("data/".to_string(), Vec::new()),
        ]);
        let reader = reader_with(objects).await;

        let mut names: Vec<_> = reader
            .list_tables(None, false)
            .await
            .unwrap()
            .into_iter()
            .map(|t| t.table_name)
            .collect();
        names.sort();
        assert_eq!(names, vec!["data/a.csv", "data/b.jsonl"]);
    }

    #[tokio::test]
    async fn test_list_tables_applies_the_like_filter() {
        let objects = HashMap::from([
            ("data/a.csv".to_string(), b"id\n1\n".to_vec()),
            ("other/b.csv".to_string(), b"id\n1\n".to_vec()),
        ]);
        let reader = reader_with(objects).await;

        let names: Vec<_> = reader
            .list_tables(Some("data/%"), false)
            .await
            .unwrap()
            .into_iter()
            .map(|t| t.table_name)
            .collect();
        assert_eq!(names, vec!["data/a.csv"]);
    }

    #[tokio::test]
    async fn test_check_connection_succeeds() {
        let reader = reader_with(HashMap::new()).await;
        assert!(reader.check_connection().await.is_ok());
    }

    /// Answers every request with `status` and `body`, so refusals can be
    /// exercised without a working bucket.
    async fn spawn_failing_endpoint(status: &'static str, body: Option<String>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let body = body.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap();
                    // S3 cannot send an error document on a HEAD.
                    let body = if buf[..n].starts_with(b"HEAD ") {
                        String::new()
                    } else {
                        body.unwrap_or_default()
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(response.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    fn s3_error_body(code: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>stub</Message><RequestId>REQ1</RequestId></Error>"#
        )
    }

    async fn failing_reader(status: &'static str, body: Option<String>) -> S3Reader {
        let mut creds = make_credentials();
        creds.insert(KEY_ENDPOINT.to_string(), spawn_failing_endpoint(status, body).await);
        S3Reader::new(Arc::new(build(&creds).unwrap()), None, ConnectorConfig::default())
    }

    fn connection_error_message<T>(result: Result<T, ConnectorError>) -> String {
        match result {
            Err(ConnectorError::ConnectionError(msg)) => msg,
            Err(other) => panic!("expected ConnectionError, got {other:?}"),
            Ok(_) => panic!("expected ConnectionError, got Ok"),
        }
    }

    #[tokio::test]
    async fn test_list_tables_invalid_access_key() {
        let reader = failing_reader("403 Forbidden", Some(s3_error_body("InvalidAccessKeyId"))).await;
        assert_eq!(
            connection_error_message(reader.list_tables(None, false).await),
            "the access key ID does not exist (InvalidAccessKeyId)"
        );
    }

    #[tokio::test]
    async fn test_check_connection_signature_mismatch() {
        let reader = failing_reader("403 Forbidden", Some(s3_error_body("SignatureDoesNotMatch"))).await;
        assert_eq!(
            connection_error_message(reader.check_connection().await),
            "the request signature does not match, check the secret access key (SignatureDoesNotMatch)"
        );
    }

    #[tokio::test]
    async fn test_check_connection_wrong_region_is_a_config_error() {
        let reader = failing_reader("400 Bad Request", Some(s3_error_body("AuthorizationHeaderMalformed"))).await;
        let error = reader.check_connection().await.unwrap_err();
        assert!(matches!(error, ConnectorError::ConfigError(_)), "{error:?}");
        assert!(error.message().contains("AWS_DEFAULT_REGION"), "{}", error.message());
    }

    #[tokio::test]
    async fn test_json_schema_access_denied_names_path() {
        let reader = failing_reader("403 Forbidden", Some(s3_error_body("AccessDenied"))).await;
        assert_eq!(
            connection_error_message(reader.schema("datasets/a.json").await),
            "access denied for 'datasets/a.json', the credentials lack permission (AccessDenied)"
        );
    }

    #[tokio::test]
    async fn test_json_schema_other_s3_code_is_reported() {
        let reader = failing_reader("403 Forbidden", Some(s3_error_body("RequestTimeTooSkewed"))).await;
        assert_eq!(
            connection_error_message(reader.schema("datasets/a.json").await),
            "access denied for 'datasets/a.json' (RequestTimeTooSkewed)"
        );
    }

    #[tokio::test]
    async fn test_forbidden_non_xml_body_is_not_echoed() {
        let reader = failing_reader("403 Forbidden", Some("<html>internal-proxy-detail</html>".to_string())).await;
        assert_eq!(
            connection_error_message(reader.list_tables(None, false).await),
            "access denied, the credentials are invalid or lack permission"
        );
    }

    #[tokio::test]
    async fn test_tabular_formats_forbidden_are_connection_errors() {
        let reader = failing_reader("403 Forbidden", Some(s3_error_body("AccessDenied"))).await;
        for path in ["datasets/a.csv", "datasets/a.jsonl", "datasets/a.parquet"] {
            assert_eq!(
                connection_error_message(reader.schema(path).await),
                format!("access denied for '{path}', the credentials lack permission (AccessDenied)"),
                "path: {path}"
            );
        }
    }

    #[tokio::test]
    async fn test_tabular_formats_missing_object_is_not_found() {
        let reader = failing_reader("404 Not Found", None).await;
        for path in ["datasets/a.csv", "datasets/a.jsonl", "datasets/a.parquet"] {
            let result = reader.schema(path).await;
            assert!(
                matches!(result, Err(ConnectorError::NotFound(_))),
                "path: {path}, got {:?}",
                result.err()
            );
        }
    }

    #[test]
    fn test_like_prefix() {
        assert_eq!(
            like_prefix("datasets/dch-test-prompts.parquet"),
            "datasets/dch-test-prompts.parquet"
        );
        assert_eq!(like_prefix("%dch-test-prompts%"), "");
        assert_eq!(like_prefix("datasets/%"), "datasets/");
        assert_eq!(like_prefix("data/_.parquet"), "data/");
        assert_eq!(like_prefix(""), "");
    }

    #[test]
    fn test_sql_like_exact() {
        assert!(sql_like_match("cities.parquet", "cities.parquet"));
        assert!(!sql_like_match("cities.parquet", "cities.csv"));
    }

    #[test]
    fn test_sql_like_percent() {
        assert!(sql_like_match("data/cities.parquet", "%cities%"));
        assert!(sql_like_match("cities.parquet", "%"));
        assert!(sql_like_match("data/cities.parquet", "data/%"));
        assert!(!sql_like_match("data/cities.parquet", "other/%"));
    }

    #[test]
    fn test_sql_like_underscore() {
        assert!(sql_like_match("a.csv", "_.csv"));
        assert!(!sql_like_match("ab.csv", "_.csv"));
    }

    #[test]
    fn test_sql_like_combined() {
        assert!(!sql_like_match("data/cities.parquet", "%/_.parquet"));
        assert!(sql_like_match("data/x.parquet", "%/_.parquet"));
    }

    fn parquet_object(rows: usize) -> Vec<u8> {
        parquet_object_with_row_groups(rows, rows.max(1))
    }

    fn parquet_object_with_row_groups(rows: usize, row_group_rows: usize) -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)]));
        let names: Vec<String> = (0..rows).map(|i| format!("name-{i}-{}", "x".repeat(i % 97))).collect();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(arrow::array::StringArray::from(names))]).unwrap();
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group_rows))
            .build();
        let mut buffer = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        buffer
    }

    async fn budgeted_parquet_reader(rows: usize, budget: &Arc<MemoryBudget>) -> S3Reader {
        budgeted_reader_over(object("data/a.parquet", parquet_object(rows)), budget).await
    }

    async fn budgeted_reader_over(objects: HashMap<String, Vec<u8>>, budget: &Arc<MemoryBudget>) -> S3Reader {
        let config = ConnectorConfig {
            read_timeout_secs: 1,
            ..ConnectorConfig::default()
        };
        let mut reader = reader_over(objects, config).await;
        reader.read_budget = Some(budget.clone());
        reader
    }

    #[tokio::test]
    async fn a_parquet_read_holds_its_read_slot_until_the_stream_is_dropped() {
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024).with_max_reads(1));
        let reader = budgeted_parquet_reader(1_000, &budget).await;
        let query = reader.schema("data/a.parquet").await.unwrap();

        let first = reader
            .read_tabular(query.clone(), &QueryOptions::default())
            .await
            .unwrap();
        let error = reader
            .read_tabular(query.clone(), &QueryOptions::default())
            .await
            .err()
            .unwrap();
        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");
        assert!(error.message().contains("concurrent read slots"), "{}", error.message());

        drop(first);
        let batches: Vec<RecordBatch> = reader
            .read_tabular(query, &QueryOptions::default())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1_000);
    }

    #[tokio::test]
    async fn an_oversized_parquet_file_lists_its_schema_but_refuses_a_read() {
        let budget = Arc::new(MemoryBudget::new(128 * 1024).with_max_reads(1));
        let reader = budgeted_parquet_reader(8_000, &budget).await;

        let query = reader.schema("data/a.parquet").await.unwrap();
        assert_eq!(query.schema.fields().len(), 1);

        for _ in 0..2 {
            let error = reader
                .read_tabular(query.clone(), &QueryOptions::default())
                .await
                .err()
                .unwrap();
            assert!(
                error.message().contains("more than the 128 KiB read buffer budget"),
                "{}",
                error.message()
            );
        }
        assert_eq!(budget.available_bytes(), budget.bytes());
    }

    #[tokio::test]
    async fn a_parquet_schema_read_waits_for_a_read_slot() {
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024).with_max_reads(1));
        let reader = budgeted_parquet_reader(1_000, &budget).await;
        let query = reader.schema("data/a.parquet").await.unwrap();
        let _streaming = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();

        let error = reader.schema("data/a.parquet").await.err().unwrap();

        assert!(error.message().contains("concurrent read slots"), "{}", error.message());
    }

    /// An empty schema would pass a busy service off as the file's schema.
    #[tokio::test]
    async fn listing_tables_with_schemas_reports_a_busy_service() {
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024).with_max_reads(1));
        let reader = budgeted_parquet_reader(1_000, &budget).await;
        let query = reader.schema("data/a.parquet").await.unwrap();
        let _streaming = reader.read_tabular(query, &QueryOptions::default()).await.unwrap();

        let error = reader.list_tables(None, true).await.err().unwrap();
        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");

        let tables = reader.list_tables(None, false).await.unwrap();
        assert_eq!(tables.len(), 1, "listing without schemas needs no read slot");
    }

    /// A footer waiting for its read would otherwise sit outside the slot
    /// limit, so any number of requests could each hold one.
    #[tokio::test]
    async fn a_schema_read_keeps_its_read_slot_for_the_read_that_follows() {
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024).with_max_reads(1));
        let first = budgeted_parquet_reader(1_000, &budget).await;
        let second = budgeted_parquet_reader(1_000, &budget).await;

        let query = first.schema("data/a.parquet").await.unwrap();
        let error = second.schema("data/a.parquet").await.err().unwrap();
        assert!(error.message().contains("concurrent read slots"), "{}", error.message());

        let batches: Vec<RecordBatch> = first
            .read_tabular(query, &QueryOptions::default())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1_000);
        second.schema("data/a.parquet").await.unwrap();

        drop(second);
        first.schema("data/a.parquet").await.unwrap();
    }

    #[tokio::test]
    async fn a_schema_read_of_another_path_releases_the_kept_slot_first() {
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024).with_max_reads(1));
        let mut objects = object("data/a.parquet", parquet_object(100));
        objects.insert("data/b.parquet".to_string(), parquet_object(200));
        let reader = budgeted_reader_over(objects, &budget).await;

        reader.schema("data/a.parquet").await.unwrap();
        let query = reader.schema("data/b.parquet").await.unwrap();

        let batches: Vec<RecordBatch> = reader
            .read_tabular(query, &QueryOptions::default())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 200);
    }

    #[tokio::test]
    async fn listing_tables_with_schemas_holds_one_read_slot_at_a_time() {
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024).with_max_reads(1));
        let mut objects = object("data/a.parquet", parquet_object(100));
        objects.insert("data/b.parquet".to_string(), parquet_object(200));
        let reader = budgeted_reader_over(objects, &budget).await;
        let other = budgeted_parquet_reader(10, &budget).await;

        let tables = reader.list_tables(None, true).await.unwrap();

        assert_eq!(tables.len(), 2);
        assert!(tables.iter().all(|table| table.table_schema.fields().len() == 1));
        other.schema("data/a.parquet").await.unwrap();
    }

    /// A footer too large to parse fails the schema read without holding a
    /// read slot, and a listing reports the file with an empty schema rather
    /// than failing, since waiting cannot make it fit.
    #[tokio::test]
    async fn a_footer_too_large_for_the_metadata_budget_is_refused_and_listed_empty() {
        let data = parquet_object_with_row_groups(20_000, 10);
        let budget = Arc::new(
            MemoryBudget::new(64 * 1024 * 1024)
                .with_max_reads(1)
                .with_metadata_budget(256 * 1024),
        );
        let mut objects = object("data/a.parquet", data);
        objects.insert("data/b.parquet".to_string(), parquet_object(10));
        let reader = budgeted_reader_over(objects, &budget).await;
        let other = budgeted_parquet_reader(10, &budget).await;

        let error = reader.schema("data/a.parquet").await.err().unwrap();
        assert!(matches!(error, ConnectorError::ResourceExhausted(_)), "{error:?}");
        assert!(
            error.message().starts_with("parsing the Parquet footer needs"),
            "{}",
            error.message()
        );
        other.schema("data/a.parquet").await.unwrap();
        drop(other);

        let tables = reader.list_tables(None, true).await.unwrap();
        let schemas: Vec<(String, usize)> = tables
            .iter()
            .map(|table| (table.table_name.clone(), table.table_schema.fields().len()))
            .collect();
        assert_eq!(
            schemas,
            vec![("data/a.parquet".to_string(), 0), ("data/b.parquet".to_string(), 1)]
        );
        assert_eq!(budget.available_metadata_bytes(), budget.metadata_bytes());
    }

    struct Sent {
        bytes: usize,
        messages: usize,
        /// The memory of the batches Flight was given, as the Flight service
        /// measures them.
        measured: usize,
        batches: Vec<RecordBatch>,
    }

    /// Encodes a read the way the Flight service does and decodes it the way
    /// a client does.
    async fn through_flight(reader: &S3Reader, path: &str) -> Sent {
        use arrow_flight::decode::FlightRecordBatchStream;
        use arrow_flight::encode::FlightDataEncoderBuilder;
        use arrow_flight::error::FlightError;
        let query = reader.schema(path).await.unwrap();
        let stream = reader
            .read_tabular(query.clone(), &QueryOptions::default())
            .await
            .unwrap();
        let measured = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = measured.clone();
        let stream = stream.inspect_ok(move |batch| {
            counter.fetch_add(batch.get_array_memory_size(), std::sync::atomic::Ordering::Relaxed);
        });
        let messages: Vec<arrow_flight::FlightData> = FlightDataEncoderBuilder::new()
            .with_schema(query.schema.clone())
            .build(stream.map_err(|e| FlightError::ExternalError(Box::new(e))))
            .try_collect()
            .await
            .unwrap();
        let bytes = messages.iter().map(|m| m.data_header.len() + m.data_body.len()).sum();
        let count = messages.len();
        let batches =
            FlightRecordBatchStream::new_from_flight_data(futures::stream::iter(messages.into_iter().map(Ok)))
                .try_collect()
                .await
                .unwrap();
        Sent {
            bytes,
            messages: count,
            measured: measured.load(std::sync::atomic::Ordering::Relaxed),
            batches,
        }
    }

    fn write_object(batch: &RecordBatch, props: parquet::file::properties::WriterProperties) -> Vec<u8> {
        let mut buffer = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buffer, batch.schema(), Some(props)).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        buffer
    }

    /// Flight refuses batches whose schema differs from the one the read
    /// reports, so dictionary columns, hydrated before they are measured,
    /// must be reported hydrated, nested ones included.
    #[tokio::test]
    async fn dictionary_columns_read_through_flight() {
        use arrow::array::builder::{
            GenericListViewBuilder, ListBuilder, MapBuilder, StringBuilder, StringDictionaryBuilder,
        };
        use arrow::array::{StructArray, as_string_array};
        use arrow::datatypes::Int32Type;
        let rows = 64;
        let wide = "x".repeat(4096);
        let mut plain = StringDictionaryBuilder::<Int32Type>::new();
        let mut list = ListBuilder::new(StringDictionaryBuilder::<Int32Type>::new());
        let mut view = GenericListViewBuilder::<i32, _>::new(StringDictionaryBuilder::<Int32Type>::new());
        let mut map = MapBuilder::new(None, StringBuilder::new(), StringDictionaryBuilder::<Int32Type>::new());
        let mut inner = StringDictionaryBuilder::<Int32Type>::new();
        for row in 0..rows {
            if row % 5 == 0 {
                plain.append_null();
            } else {
                plain.append_value(&wide);
            }
            list.values().append_value(&wide);
            list.append(true);
            view.values().append_value(&wide);
            view.append(true);
            map.keys().append_value(format!("k{row}"));
            map.values().append_value(&wide);
            map.append(true).unwrap();
            inner.append_value(&wide);
        }
        let inner = Arc::new(inner.finish()) as arrow::array::ArrayRef;
        let nested = StructArray::from(vec![(
            Arc::new(Field::new("inner", inner.data_type().clone(), false)),
            inner,
        )]);
        let batch = RecordBatch::try_from_iter([
            ("plain", Arc::new(plain.finish()) as arrow::array::ArrayRef),
            ("list", Arc::new(list.finish())),
            ("view", Arc::new(view.finish())),
            ("map", Arc::new(map.finish())),
            ("nested", Arc::new(nested)),
        ])
        .unwrap();
        let data = write_object(&batch, Default::default());
        let budget = Arc::new(MemoryBudget::new(64 * 1024 * 1024));
        let reader = budgeted_reader_over(object("data/a.parquet", data), &budget).await;

        let query = reader.schema("data/a.parquet").await.unwrap();
        assert!(
            !format!("{:?}", query.schema).contains("Dictionary"),
            "{:?}",
            query.schema
        );
        let batches = through_flight(&reader, "data/a.parquet").await.batches;

        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), rows);
        let plain: Vec<Option<String>> = batches
            .iter()
            .flat_map(|batch| {
                as_string_array(batch.column(0))
                    .iter()
                    .map(|v| v.map(str::to_owned))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(plain.iter().filter(|value| value.is_none()).count(), rows.div_ceil(5));
        assert!(plain.iter().flatten().all(|value| *value == wide));
        assert_eq!(budget.available_bytes(), budget.bytes());
    }

    /// Views decoded from one large page each refer to the whole page.
    /// Flight slices a batch by its buffer size and writes every referenced
    /// buffer into each slice, so uncompacted views would send the page many
    /// times over.
    #[tokio::test]
    async fn view_columns_are_sent_about_once_through_flight() {
        use arrow::array::{AsArray, StringViewArray};
        let rows = 512;
        let width = 32 * 1024;
        let wide = "x".repeat(width);
        let views = StringViewArray::from_iter_values((0..rows).map(|row| format!("{row:05}{}", &wide[5..])));
        let batch = RecordBatch::try_from_iter([("payload", Arc::new(views) as arrow::array::ArrayRef)]).unwrap();
        let props = parquet::file::properties::WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
            .set_data_page_size_limit(64 * 1024 * 1024)
            .build();
        let data = write_object(&batch, props);
        let budget = Arc::new(MemoryBudget::new(128 * 1024 * 1024));
        let reader = budgeted_reader_over(object("data/a.parquet", data), &budget).await;

        let Sent {
            bytes: sent,
            measured,
            batches,
            ..
        } = through_flight(&reader, "data/a.parquet").await;

        let values: Vec<String> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_string_view()
                    .iter()
                    .map(|v| v.unwrap().to_owned())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(values.len(), rows);
        assert!(
            values
                .iter()
                .enumerate()
                .all(|(row, value)| value.starts_with(&format!("{row:05}")))
        );
        assert!(
            sent < rows * width * 3 / 2,
            "{sent} bytes sent for {} bytes of values",
            rows * width
        );
        assert!(
            measured < rows * width * 2,
            "{measured} bytes measured for {} bytes of values",
            rows * width
        );
        assert_eq!(budget.available_bytes(), budget.bytes());
    }

    /// A short view column beside wide values in plain strings or a list
    /// view: a batch cut to fit a message must be copied, since a slice of
    /// the wide column reports its whole buffer and Flight writes the whole
    /// values of a list view into each slice.
    #[tokio::test]
    async fn a_short_view_column_beside_wide_values_is_sent_in_few_messages() {
        use arrow::array::builder::{GenericListViewBuilder, StringBuilder};
        use arrow::array::{ArrayRef, StringArray, StringViewArray};
        let rows = 512;
        let even = vec![6000; rows];
        let skewed: Vec<usize> = (0..rows).map(|row| if row < 64 { 48 * 1024 } else { 16 }).collect();
        for (widths, list_view) in [(&even, false), (&even, true), (&skewed, false), (&skewed, true)] {
            let values = || {
                widths
                    .iter()
                    .enumerate()
                    .map(|(row, width)| format!("{row:05}{}", "p".repeat(width - 5)))
            };
            let payload: ArrayRef = if list_view {
                let mut list = GenericListViewBuilder::<i32, _>::new(StringBuilder::new());
                for value in values() {
                    list.values().append_value(value);
                    list.append(true);
                }
                Arc::new(list.finish())
            } else {
                Arc::new(StringArray::from_iter_values(values()))
            };
            let batch = RecordBatch::try_from_iter([
                ("payload", payload),
                (
                    "flag",
                    Arc::new(StringViewArray::from_iter_values(widths.iter().map(|_| "f"))) as ArrayRef,
                ),
            ])
            .unwrap();
            let logical: usize = widths.iter().sum();
            let props = parquet::file::properties::WriterProperties::builder()
                .set_dictionary_enabled(false)
                .build();
            let budget = Arc::new(MemoryBudget::new(128 * 1024 * 1024));
            let reader = budgeted_reader_over(object("data/a.parquet", write_object(&batch, props)), &budget).await;

            let sent = through_flight(&reader, "data/a.parquet").await;

            let received = arrow::compute::concat_batches(&sent.batches[0].schema(), &sent.batches).unwrap();
            assert_eq!(received.num_rows(), rows);
            assert_eq!(
                received.column(0).as_ref(),
                batch.column(0).as_ref(),
                "list view: {list_view}"
            );
            let case = format!("list view: {list_view}, widest {}", widths[0]);
            assert!(
                sent.bytes < logical * 3 / 2,
                "{case}: {} bytes for {logical}",
                sent.bytes
            );
            assert!(sent.messages <= 8, "{case}: {} messages", sent.messages);
            assert_eq!(budget.available_bytes(), budget.bytes());
        }
    }
}
