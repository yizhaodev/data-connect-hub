use commons::utils::config::{ConnectorConfig, ConnectorConfigOverride, GlobalConnectionTypes};
use pg_meta_store::store::DatabaseConfig;
use serde::Deserialize;
use std::collections::HashMap;

use memory::MemoryLimit;

pub mod memory;

#[derive(Debug, Deserialize)]
pub struct Server {
    pub address: String,
    pub port: u16,
}

#[derive(Debug, Deserialize)]
pub struct IngestionCachePools {
    pub max_capacity: u64,
    pub ttl_secs: u64,
    pub idle_secs: u64,
}

#[derive(Debug, Deserialize)]
pub struct QueryConfig {
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Bytes that concurrent S3 Parquet reads may buffer at once. Absent
    /// sizes it from the memory limit; 0 disables it.
    #[serde(default)]
    pub read_buffer_budget_bytes: Option<u64>,
    /// S3 Parquet reads that may stream at once. Absent sizes it from the
    /// memory left after the budgets; 0 removes the cap.
    #[serde(default)]
    pub max_concurrent_parquet_reads: Option<usize>,
}

fn default_batch_size() -> usize {
    512
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            batch_size: default_batch_size(),
            read_buffer_budget_bytes: None,
            max_concurrent_parquet_reads: None,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct AuthConfig {
    #[serde(default = "default_auth_enabled")]
    pub enabled: bool,
    #[serde(default = "default_cache_ttl_secs")]
    pub cache_ttl_secs: u64,
    #[serde(default = "default_token_review_audiences")]
    pub token_review_audiences: Vec<String>,
    #[serde(default)]
    pub discovery_service_account: String,
}

fn default_auth_enabled() -> bool {
    true
}

fn default_cache_ttl_secs() -> u64 {
    300
}

// Empty means TokenReview validates against the apiserver's own audiences.
fn default_token_review_audiences() -> Vec<String> {
    vec![]
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            enabled: default_auth_enabled(),
            cache_ttl_secs: default_cache_ttl_secs(),
            token_review_audiences: vec![],
            discovery_service_account: String::new(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct MetricsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_metrics_address")]
    pub address: String,
    #[serde(default = "default_metrics_port")]
    pub port: u16,
}

fn default_metrics_address() -> String {
    "0.0.0.0".to_string()
}

fn default_metrics_port() -> u16 {
    9090
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            address: default_metrics_address(),
            port: default_metrics_port(),
        }
    }
}

const MIB: u64 = 1024 * 1024;

/// Memory the service needs before any read: the runtime, connection pools,
/// caches and the gRPC server. A small limit keeps at least half for reads.
const SERVICE_BASELINE: u64 = 64 * MIB;

/// Host memory is shared with everything else on the node, so only a small
/// share of it is assumed to be ours.
const HOST_USABLE_DIVISOR: u64 = 2;
const HOST_USABLE_MAX: u64 = 2048 * MIB;

/// Reads get half of the usable memory for fetched row groups and their
/// decoding, and an eighth for parsed footers, which stay in memory for the
/// whole read and are not counted in the byte budget.
const READ_BUFFER_BUDGET_DIVISOR: u64 = 2;
const METADATA_BUDGET_DIVISOR: u64 = 8;

/// Each streaming read holds memory neither budget sees: decoded batches,
/// about 4 MiB, and their encoded copy while Flight sends them. The default
/// cap allows one read per this much of what the budgets leave over.
const READ_BUFFER_BYTES_PER_READ: u64 = 8 * MIB;
const MIN_DEFAULT_CONCURRENT_READS: u64 = 4;

/// A smaller budget cannot hold the footer prefetch and one modest row
/// group; a larger one exceeds what the budget's semaphore can count.
const MIN_READ_BUFFER_BUDGET: u64 = MIB;
const MAX_READ_BUFFER_BUDGET: u64 = (u32::MAX as u64) * 1024;
const MAX_DEFAULT_CONCURRENT_READS: u64 = 1024;

/// How the memory available to S3 Parquet reads is split.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadMemory {
    pub budget_bytes: u64,
    pub metadata_bytes: u64,
    /// `None` means no cap.
    pub max_reads: Option<usize>,
}

impl QueryConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.batch_size == 0 {
            return Err("query.batch_size must be greater than 0".to_string());
        }
        if let Some(bytes) = self.read_buffer_budget_bytes
            && bytes != 0
            && !(MIN_READ_BUFFER_BUDGET..=MAX_READ_BUFFER_BUDGET).contains(&bytes)
        {
            return Err(format!(
                "query.read_buffer_budget_bytes must be 0 or between {MIN_READ_BUFFER_BUDGET} and {MAX_READ_BUFFER_BUDGET}"
            ));
        }
        Ok(())
    }

    /// The memory split for S3 Parquet reads, or `None` when reads are
    /// unbounded.
    pub fn read_memory(&self, memory_limit: Option<MemoryLimit>) -> Option<ReadMemory> {
        let usable = match (self.read_buffer_budget_bytes, memory_limit) {
            (Some(0), _) | (None, None) => return None,
            (_, Some(MemoryLimit::Container(limit))) => limit.saturating_sub(SERVICE_BASELINE).max(limit / 2),
            (_, Some(MemoryLimit::Host(total))) => (total / HOST_USABLE_DIVISOR).min(HOST_USABLE_MAX),
            (Some(bytes), None) => bytes.saturating_mul(READ_BUFFER_BUDGET_DIVISOR),
        };
        let budget_bytes = self
            .read_buffer_budget_bytes
            .unwrap_or(usable / READ_BUFFER_BUDGET_DIVISOR);
        let metadata_bytes = usable / METADATA_BUDGET_DIVISOR;
        let max_reads = match self.max_concurrent_parquet_reads {
            Some(0) => None,
            Some(reads) => Some(reads),
            None => Some(
                (usable.saturating_sub(budget_bytes + metadata_bytes) / READ_BUFFER_BYTES_PER_READ)
                    .clamp(MIN_DEFAULT_CONCURRENT_READS, MAX_DEFAULT_CONCURRENT_READS) as usize,
            ),
        };
        Some(ReadMemory {
            budget_bytes,
            metadata_bytes,
            max_reads,
        })
    }
}

#[derive(Debug, Deserialize, Default)]
pub struct TlsConfig {
    pub cert_file: Option<String>,
    pub key_file: Option<String>,
    /// Cluster-projected minimum TLS version ("VersionTLS10".."VersionTLS13").
    /// Absent keeps the listener on provider defaults (standalone configs);
    /// the controller always projects it for managed instances.
    pub min_version: Option<String>,
    /// Cluster-projected IANA cipher suite names for TLS <= 1.2 handshakes.
    /// TLS 1.3 suites stay runtime-managed.
    pub ciphers: Option<Vec<String>>,
}

impl TlsConfig {
    pub fn validate(&self) -> Result<(), String> {
        match (&self.cert_file, &self.key_file) {
            (Some(_), None) | (None, Some(_)) => {
                Err("Both tls.cert_file and tls.key_file must be provided to enable TLS".to_string())
            },
            _ => Ok(()),
        }
    }
}

// A map keeps custom connector sections rendered from the CR. Not
// `#[serde(flatten)]`: it buffers values first, which bypasses the `config`
// crate's string-to-number and string-to-bool coercion.
#[derive(Debug, Deserialize, Default, Clone)]
#[serde(from = "HashMap<String, ConnectorConfigOverride>")]
pub struct ConnectorsConfig {
    pub default: ConnectorConfig,
    overrides: HashMap<String, ConnectorConfigOverride>,
}

impl From<HashMap<String, ConnectorConfigOverride>> for ConnectorsConfig {
    fn from(mut overrides: HashMap<String, ConnectorConfigOverride>) -> Self {
        let default = overrides.remove("default").unwrap_or_default();
        Self {
            default: ConnectorConfig::default().merge(default),
            overrides,
        }
    }
}

impl ConnectorsConfig {
    pub fn get(&self, provider: &str) -> ConnectorConfig {
        let overrides = self.overrides.get(provider).cloned().unwrap_or_default();
        self.default.clone().merge(overrides)
    }
    #[cfg(feature = "postgres")]
    pub fn postgres(&self) -> ConnectorConfig {
        self.get("postgres")
    }
    #[cfg(feature = "sqlite")]
    pub fn sqlite(&self) -> ConnectorConfig {
        self.get("sqlite")
    }
    #[cfg(feature = "elasticsearch")]
    pub fn elasticsearch(&self) -> ConnectorConfig {
        self.get("elasticsearch")
    }
    #[cfg(feature = "neo4j")]
    pub fn neo4j(&self) -> ConnectorConfig {
        self.get("neo4j")
    }
    #[cfg(feature = "milvus")]
    pub fn milvus(&self) -> ConnectorConfig {
        self.get("milvus")
    }
    #[cfg(feature = "s3")]
    pub fn s3(&self) -> ConnectorConfig {
        self.get("s3")
    }
    #[cfg(feature = "uri")]
    pub fn uri(&self) -> ConnectorConfig {
        self.get("uri")
    }
}

#[derive(Debug, Deserialize)]
pub struct ServerConfig {
    pub server: Server,
    pub database: DatabaseConfig,
    pub ingestion_cache_pools: IngestionCachePools,
    #[serde(default)]
    pub connectors: ConnectorsConfig,
    #[serde(default)]
    pub query: QueryConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub metrics: MetricsConfig,
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(rename = "global-connection-types")]
    pub global_connection_types: GlobalConnectionTypes,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server_config_toml(auth_section: &str) -> String {
        format!(
            r#"
            [server]
            address = "127.0.0.1"
            port = 8443

            [database]
            url = "postgresql://user-a@localhost:5432/db-a"

            [ingestion_cache_pools]
            max_capacity = 50
            ttl_secs = 30
            idle_secs = 30

            [global-connection-types]
            tenant-ids = ["opendatahub"]

            {auth_section}
            "#
        )
    }

    fn deserialize_server_config(toml_str: &str) -> ServerConfig {
        let config = config::Config::builder()
            .add_source(config::File::from_str(toml_str, config::FileFormat::Toml))
            .build()
            .unwrap();

        config.try_deserialize().unwrap()
    }

    fn split(budget_mib: u64, metadata_mib: u64, max_reads: Option<usize>) -> Option<ReadMemory> {
        Some(ReadMemory {
            budget_bytes: budget_mib * MIB,
            metadata_bytes: metadata_mib * MIB,
            max_reads,
        })
    }

    #[test]
    fn read_memory_is_split_from_the_container_limit_after_the_service_baseline() {
        let query = deserialize_server_config(&server_config_toml("")).query;
        assert_eq!(query.read_buffer_budget_bytes, None);
        assert_eq!(
            query.read_memory(Some(MemoryLimit::Container(512 * MIB))),
            split(224, 56, Some(21))
        );
        assert_eq!(
            query.read_memory(Some(MemoryLimit::Container(320 * MIB))),
            split(128, 32, Some(12))
        );
        assert_eq!(
            query.read_memory(Some(MemoryLimit::Container(96 * MIB))),
            split(24, 6, Some(4)),
            "a small limit keeps half for reads"
        );
        assert_eq!(query.read_memory(None), None, "no known limit leaves reads unbounded");
    }

    #[test]
    fn read_memory_takes_a_capped_share_of_host_memory() {
        let query = QueryConfig::default();
        assert_eq!(
            query.read_memory(Some(MemoryLimit::Host(2048 * MIB))),
            split(512, 128, Some(48))
        );
        assert_eq!(
            query.read_memory(Some(MemoryLimit::Host(64 * 1024 * MIB))),
            split(1024, 256, Some(96))
        );
    }

    #[test]
    fn read_buffer_budget_can_be_set_or_disabled() {
        let set = deserialize_server_config(&server_config_toml(
            r#"
            [query]
            read_buffer_budget_bytes = 104857600
            "#,
        ))
        .query;
        assert_eq!(set.batch_size, 512);
        assert_eq!(
            set.read_memory(Some(MemoryLimit::Container(512 * MIB))),
            split(100, 56, Some(36))
        );
        assert_eq!(
            set.read_memory(Some(MemoryLimit::Host(512 * MIB))),
            split(100, 32, Some(15))
        );
        assert_eq!(
            set.read_memory(None),
            split(100, 25, Some(9)),
            "without a limit the budget is taken as half of the usable memory"
        );

        let disabled = deserialize_server_config(&server_config_toml(
            r#"
            [query]
            read_buffer_budget_bytes = 0
            "#,
        ))
        .query;
        assert_eq!(disabled.read_memory(Some(MemoryLimit::Container(512 * MIB))), None);
    }

    #[test]
    fn read_buffer_budget_must_be_zero_or_in_range() {
        let with_budget = |bytes| QueryConfig {
            read_buffer_budget_bytes: Some(bytes),
            ..QueryConfig::default()
        };
        assert!(with_budget(0).validate().is_ok());
        assert!(with_budget(MIB).validate().is_ok());
        assert!(with_budget(MIB - 1).validate().is_err());
        assert!(with_budget(MAX_READ_BUFFER_BUDGET + 1).validate().is_err());
        assert!(QueryConfig::default().validate().is_ok());
    }

    #[test]
    fn concurrent_parquet_reads_default_to_one_per_8_mib_left_over() {
        let query = QueryConfig::default();
        let reads = |limit| {
            query
                .read_memory(Some(MemoryLimit::Container(limit)))
                .unwrap()
                .max_reads
        };
        assert_eq!(reads(1024 * MIB), Some(45));
        assert_eq!(reads(64 * MIB), Some(4));
        assert_eq!(reads(64 * 1024 * MIB), Some(1024));
    }

    #[test]
    fn concurrent_parquet_reads_can_be_set_or_uncapped() {
        let limit = Some(MemoryLimit::Container(320 * MIB));
        let set = deserialize_server_config(&server_config_toml(
            r#"
            [query]
            max_concurrent_parquet_reads = 3
            "#,
        ))
        .query;
        assert_eq!(set.read_memory(limit), split(128, 32, Some(3)));

        let uncapped = deserialize_server_config(&server_config_toml(
            r#"
            [query]
            max_concurrent_parquet_reads = 0
            "#,
        ))
        .query;
        assert_eq!(uncapped.read_memory(limit), split(128, 32, None));
    }

    #[test]
    fn test_auth_defaults_to_enabled_without_auth_section() {
        let server_config = deserialize_server_config(&server_config_toml(""));
        assert!(server_config.auth.enabled);
        assert_eq!(server_config.auth.cache_ttl_secs, 300);
        assert!(server_config.auth.token_review_audiences.is_empty());
    }

    #[test]
    fn test_auth_defaults_to_enabled_without_enabled_key() {
        let toml_str = server_config_toml(
            r#"
            [auth]
            cache_ttl_secs = 60
            "#,
        );
        let server_config = deserialize_server_config(&toml_str);
        assert!(server_config.auth.enabled);
        assert_eq!(server_config.auth.cache_ttl_secs, 60);
    }

    #[test]
    fn test_auth_can_be_explicitly_disabled() {
        let toml_str = server_config_toml(
            r#"
            [auth]
            enabled = false
            "#,
        );
        let server_config = deserialize_server_config(&toml_str);
        assert!(!server_config.auth.enabled);
    }

    #[test]
    fn connectors_keep_custom_sections_and_merge_them_over_default() {
        let toml_str = server_config_toml(
            r#"
            [connectors.default]
            read_timeout_secs = 45

            [connectors.postgres]
            request_timeout_secs = 0

            [connectors.my-custom]
            enabled = false
            read_timeout_secs = 300
            max_binary_response_bytes = 1024
            allowed_origins = ["https://data.example.com"]
            "#,
        );
        let connectors = deserialize_server_config(&toml_str).connectors;

        let custom = connectors.get("my-custom");
        assert!(!custom.enabled);
        assert_eq!(custom.read_timeout_secs, 300);
        assert_eq!(custom.max_binary_response_bytes, 1024);
        assert_eq!(custom.allowed_origins, ["https://data.example.com"]);
        let postgres = connectors.get("postgres");
        assert_eq!(postgres.request_timeout_secs, 0);
        assert_eq!(postgres.read_timeout_secs, 45);
        assert_eq!(connectors.get("unconfigured").read_timeout_secs, 45);
    }

    #[test]
    fn connectors_coerce_quoted_values_in_every_section() {
        let toml_str = server_config_toml(
            r#"
            [connectors.default]
            read_timeout_secs = "45"
            allow_all_origins = "true"

            [connectors.postgres]
            enabled = "false"
            request_timeout_secs = "0"

            [connectors.my-custom]
            read_timeout_secs = "300"
            max_binary_response_bytes = "1024"
            "#,
        );
        let connectors = deserialize_server_config(&toml_str).connectors;

        assert_eq!(connectors.default.read_timeout_secs, 45);
        assert!(connectors.default.allow_all_origins);
        let postgres = connectors.get("postgres");
        assert!(!postgres.enabled);
        assert_eq!(postgres.request_timeout_secs, 0);
        assert_eq!(postgres.read_timeout_secs, 45);
        let custom = connectors.get("my-custom");
        assert_eq!(custom.read_timeout_secs, 300);
        assert_eq!(custom.max_binary_response_bytes, 1024);
    }

    #[test]
    fn connectors_default_section_falls_back_to_built_in_defaults() {
        let toml_str = server_config_toml(
            r#"
            [connectors.default]
            read_timeout_secs = 0
            request_timeout_secs = 0
            "#,
        );
        let default = deserialize_server_config(&toml_str).connectors.default;

        assert_eq!(default.request_timeout_secs, 0);
        assert_eq!(default.read_timeout(), std::time::Duration::from_secs(30));
        assert_eq!(default.chunk_size, ConnectorConfig::default().chunk_size);
        assert!(default.enabled);
    }

    #[test]
    fn test_auth_config_default_is_enabled() {
        assert!(AuthConfig::default().enabled);
    }
}
