use crate::config::Config;
use lapin::{options::*, types::FieldTable, Channel, Connection};
use thiserror::Error;
use tracing::info;
use tokio::sync::RwLock;
use std::sync::Arc;

#[derive(Error, Debug)]
pub enum PoolError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),
    #[error("Channel error: {0}")]
    ChannelError(String),
}

pub struct Pool {
    config: Config,
    channels: Arc<RwLock<Vec<Channel>>>,
    connection: Option<Connection>,
}

impl Pool {
    pub async fn new(config: Config) -> Result<Self, PoolError> {
        let conn = Connection::connect(&config.rabbitmq.url, lapin::ConnectionProperties::default())
            .await
            .map_err(|e| PoolError::ConnectionFailed(e.to_string()))?;

        let mut channels = Vec::with_capacity(config.publisher.pool_size);
        
        for _ in 0..config.publisher.pool_size {
            let ch = conn.create_channel()
                .await
                .map_err(|e| PoolError::ChannelError(e.to_string()))?;
            channels.push(ch);
        }

        info!("Pool created with {} channels", config.publisher.pool_size);

        Ok(Self {
            config,
            channels: Arc::new(RwLock::new(channels)),
            connection: Some(conn),
        })
    }

    pub async fn get_channel(&self) -> Option<Channel> {
        let channels = self.channels.read().await;
        channels.first().cloned()
    }

    pub async fn close(&self) -> Result<(), PoolError> {
        if let Some(conn) = self.connection.take() {
            conn.close(0, "Closing").await.ok();
        }
        Ok(())
    }
}