use crate::config::Config;
use lapin::{Channel, Connection};
use tokio::sync::RwLock;
use thiserror::Error;
use std::sync::Arc;
use tracing::info;

#[derive(Error, Debug)]
pub enum ConsumerError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),
    #[error("Channel error: {0}")]
    ChannelError(String),
}

pub struct ConsumerClient {
    config: Config,
    connection: Option<Connection>,
    channel: Option<Channel>,
    running: Arc<RwLock<bool>>,
}

impl ConsumerClient {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            connection: None,
            channel: None,
            running: Arc::new(RwLock::new(false)),
        }
    }

    pub async fn connect(&mut self) -> Result<(), ConsumerError> {
        let conn = Connection::connect(&self.config.rabbitmq.url, lapin::ConnectionProperties::default())
            .await
            .map_err(|e| ConsumerError::ConnectionFailed(e.to_string()))?;
        
        let ch = conn.create_channel()
            .await
            .map_err(|e| ConsumerError::ChannelError(e.to_string()))?;
        
        self.connection = Some(conn);
        self.channel = Some(ch);
        
        info!("Consumer connected to RabbitMQ");
        Ok(())
    }

    pub async fn close(&mut self) -> Result<(), ConsumerError> {
        *self.running.write().await = false;
        
        if let Some(channel) = self.channel.take() {
            channel.close(0, "Closing").await.ok();
        }
        
        if let Some(conn) = self.connection.take() {
            conn.close(0, "Closing").await.ok();
        }
        
        info!("Consumer connection closed");
        Ok(())
    }
}