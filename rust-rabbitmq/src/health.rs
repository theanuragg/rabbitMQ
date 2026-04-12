use crate::config::Config;
use lapin::{options::*, types::FieldTable, Channel, Connection};
use thiserror::Error;
use tracing::info;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{interval, Duration};

#[derive(Error, Debug)]
pub enum HealthError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),
    #[error("Channel error: {0}")]
    ChannelError(String),
}

pub struct HealthChecker {
    config: Config,
    connection: Arc<RwLock<Option<Connection>>>,
    channel: Arc<RwLock<Option<Channel>>>,
    running: Arc<RwLock<bool>>,
}

impl HealthChecker {
    pub async fn new(config: Config) -> Result<Self, HealthError> {
        let checker = Self {
            config: config.clone(),
            connection: Arc::new(RwLock::new(None)),
            channel: Arc::new(RwLock::new(None)),
            running: Arc::new(RwLock::new(false)),
        };

        checker.connect().await?;

        Ok(checker)
    }

    async fn connect(&self) -> Result<(), HealthError> {
        let conn = Connection::connect(&self.config.rabbitmq.url, lapin::ConnectionProperties::default())
            .await
            .map_err(|e| HealthError::ConnectionFailed(e.to_string()))?;

        let ch = conn.create_channel()
            .await
            .map_err(|e| HealthError::ChannelError(e.to_string()))?;

        *self.connection.write().await = Some(conn);
        *self.channel.write().await = Some(ch);

        info!("Health checker connected");
        Ok(())
    }

    pub async fn is_healthy(&self) -> bool {
        let conn = self.connection.read().await;
        if let Some(ref c) = *conn {
            return c.status().connected();
        }
        false
    }

    pub async fn start(&self) {
        *self.running.write().await = true;

        let connection = self.connection.clone();
        let channel = self.channel.clone();
        let running = self.running.clone();
        let check_interval = self.config.health.check_interval_seconds;

        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(check_interval));

            loop {
                ticker.tick().await;

                if !*running.read().await {
                    break;
                }

                let conn = connection.read().await;
                if !conn.as_ref().map(|c| c.status().connected()).unwrap_or(false) {
                    drop(conn);
                    if let Err(e) = Connection::connect("amqp://guest:guest@localhost:5672/", lapin::ConnectionProperties::default()).await {
                        tracing::error!("Health check reconnection failed: {}", e);
                        continue;
                    }
                }
            }
        });
    }

    pub async fn stop(&self) {
        *self.running.write().await = false;

        if let Some(ch) = self.channel.write().await.take() {
            ch.close(0, "Closing").await.ok();
        }

        if let Some(conn) = self.connection.write().await.take() {
            conn.close(0, "Closing").await.ok();
        }
    }
}