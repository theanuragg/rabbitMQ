use crate::config::Config;
use lapin::{Channel, Connection};
use thiserror::Error;
use tracing::info;

#[derive(Error, Debug)]
pub enum PublisherError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),
    #[error("Channel error: {0}")]
    ChannelError(String),
    #[error("Publish error: {0}")]
    PublishError(String),
}

#[derive(Clone)]
pub struct Publisher {
    config: Config,
    channel: Channel,
}

impl Publisher {
    pub async fn new(config: Config) -> Result<Self, PublisherError> {
        let conn = Connection::connect(&config.rabbitmq.url, lapin::ConnectionProperties::default())
            .await
            .map_err(|e| PublisherError::ConnectionFailed(e.to_string()))?;
        
        let ch = conn.create_channel().await.map_err(|e| PublisherError::ChannelError(e.to_string()))?;

        info!("Publisher connected to RabbitMQ");
        
        Ok(Self {
            config: config.clone(),
            channel: ch,
        })
    }

    pub async fn publish(
        &self,
        exchange: &str,
        routing_key: &str,
        payload: &[u8],
    ) -> Result<(), PublisherError> {
        self.channel.basic_publish(
            exchange,
            routing_key,
            lapin::options::BasicPublishOptions::default(),
            payload,
            lapin::BasicProperties::default(),
        ).await
            .map_err(|e| PublisherError::PublishError(e.to_string()))?;
        
        Ok(())
    }

    pub async fn close(&self) -> Result<(), PublisherError> {
        self.channel.close(0, "Closing").await.ok();
        info!("Publisher channel closed");
        Ok(())
    }
}