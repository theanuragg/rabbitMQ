use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub rabbitmq: RabbitMQConfig,
    #[serde(default)]
    pub publisher: PublisherConfig,
    #[serde(default)]
    pub consumer: ConsumerConfig,
    #[serde(default)]
    pub dlq: DLQConfig,
    #[serde(default)]
    pub health: HealthConfig,
    #[serde(default)]
    pub rpc: RPCConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RabbitMQConfig {
    #[serde(default = "default_url")]
    pub url: String,
    #[serde(default = "default_vhost")]
    pub virtual_host: String,
    #[serde(default = "default_heartbeat")]
    pub heartbeat: u16,
    #[serde(default = "default_timeout")]
    pub connection_timeout: u64,
    #[serde(default = "default_timeout")]
    pub read_timeout: u64,
    #[serde(default = "default_timeout")]
    pub write_timeout: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublisherConfig {
    #[serde(default = "default_pool_size")]
    pub pool_size: usize,
    #[serde(default = "default_retry_attempts")]
    pub retry_attempts: u32,
    #[serde(default = "default_retry_delay_ms")]
    pub retry_delay_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerConfig {
    #[serde(default = "default_prefetch_count")]
    pub prefetch_count: u16,
    #[serde(default = "default_prefetch_global")]
    pub prefetch_global: bool,
    #[serde(default = "default_auto_ack")]
    pub auto_ack: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DLQConfig {
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default = "default_exchange")]
    pub exchange: String,
    #[serde(default = "default_queue")]
    pub queue: String,
    #[serde(default = "default_routing_key")]
    pub routing_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthConfig {
    #[serde(default = "default_check_interval")]
    pub check_interval_seconds: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RPCConfig {
    #[serde(default = "default_rpc_timeout")]
    pub timeout_seconds: u64,
    #[serde(default = "default_correlation_header")]
    pub correlation_id_header: String,
}

fn default_url() -> String {
    "amqp://guest:guest@localhost:5672/".to_string()
}

fn default_vhost() -> String {
    "/".to_string()
}

fn default_heartbeat() -> u16 {
    10
}

fn default_timeout() -> u64 {
    10
}

fn default_pool_size() -> usize {
    10
}

fn default_retry_attempts() -> u32 {
    3
}

fn default_retry_delay_ms() -> u64 {
    100
}

fn default_prefetch_count() -> u16 {
    10
}

fn default_prefetch_global() -> bool {
    true
}

fn default_auto_ack() -> bool {
    false
}

fn default_enabled() -> bool {
    true
}

fn default_exchange() -> String {
    "dlx".to_string()
}

fn default_queue() -> String {
    "dlq".to_string()
}

fn default_routing_key() -> String {
    "dlq".to_string()
}

fn default_check_interval() -> u64 {
    30
}

fn default_rpc_timeout() -> u64 {
    30
}

fn default_correlation_header() -> String {
    "correlation_id".to_string()
}

impl Default for Config {
    fn default() -> Self {
        Self {
            rabbitmq: RabbitMQConfig::default(),
            publisher: PublisherConfig::default(),
            consumer: ConsumerConfig::default(),
            dlq: DLQConfig::default(),
            health: HealthConfig::default(),
            rpc: RPCConfig::default(),
        }
    }
}

impl Default for RabbitMQConfig {
    fn default() -> Self {
        Self {
            url: default_url(),
            virtual_host: default_vhost(),
            heartbeat: default_heartbeat(),
            connection_timeout: default_timeout(),
            read_timeout: default_timeout(),
            write_timeout: default_timeout(),
        }
    }
}

impl Default for PublisherConfig {
    fn default() -> Self {
        Self {
            pool_size: default_pool_size(),
            retry_attempts: default_retry_attempts(),
            retry_delay_ms: default_retry_delay_ms(),
        }
    }
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        Self {
            prefetch_count: default_prefetch_count(),
            prefetch_global: default_prefetch_global(),
            auto_ack: default_auto_ack(),
        }
    }
}

impl Default for DLQConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            exchange: default_exchange(),
            queue: default_queue(),
            routing_key: default_routing_key(),
        }
    }
}

impl Default for HealthConfig {
    fn default() -> Self {
        Self {
            check_interval_seconds: default_check_interval(),
        }
    }
}

impl Default for RPCConfig {
    fn default() -> Self {
        Self {
            timeout_seconds: default_rpc_timeout(),
            correlation_id_header: default_correlation_header(),
        }
    }
}

impl Config {
    pub fn load(path: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let contents = std::fs::read_to_string(path)?;
        let config: Config = serde_yaml::from_str(&contents)?;
        Ok(config)
    }
}
