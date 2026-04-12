use crate::config::Config;
use lapin::{options::*, types::FieldTable, Channel, Connection};
use thiserror::Error;
use tracing::info;

#[derive(Error, Debug)]
pub enum DLQError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),
    #[error("Channel error: {0}")]
    ChannelError(String),
    #[error("Publish error: {0}")]
    PublishError(String),
}

pub struct DLQHandler {
    config: Config,
    channel: Option<Channel>,
    connection: Option<Connection>,
}

impl DLQHandler {
    pub async fn new(config: Config) -> Result<Self, DLQError> {
        if !config.dlq.enabled {
            return Ok(Self {
                config,
                channel: None,
                connection: None,
            });
        }

        let conn = Connection::connect(&config.rabbitmq.url, lapin::ConnectionProperties::default())
            .await
            .map_err(|e| DLQError::ConnectionFailed(e.to_string()))?;

        let ch = conn.create_channel()
            .await
            .map_err(|e| DLQError::ChannelError(e.to_string()))?;

        ch.exchange_declare(
            ExchangeDeclareOptions {
                passive: false,
                durable: true,
                auto_delete: false,
                internal: false,
                nowait: false,
            },
            &config.dlq.exchange,
            "direct",
            FieldTable::default(),
        )
        .await
        .map_err(|e| DLQError::ChannelError(e.to_string()))?;

        ch.queue_declare(
            QueueDeclareOptions {
                passive: false,
                durable: true,
                exclusive: false,
                auto_delete: false,
                nowait: false,
            },
            FieldTable::default(),
        )
        .await
        .map_err(|e| DLQError::ChannelError(e.to_string()))?;

        ch.queue_bind(
            QueueBindOptions::default(),
            &config.dlq.queue,
            &config.dlq.routing_key,
            &config.dlq.exchange,
            FieldTable::default(),
        )
        .await
        .map_err(|e| DLQError::ChannelError(e.to_string()))?;

        info!("DLQ initialized: exchange={}, queue={}", config.dlq.exchange, config.dlq.queue);

        Ok(Self {
            config,
            channel: Some(ch),
            connection: Some(conn),
        })
    }

    pub async fn publish(&self, body: &[u8], headers: Option<lapin::BasicProperties>) -> Result<(), DLQError> {
        if self.channel.is_none() {
            return Ok(());
        }

        let ch = self.channel.as_ref().unwrap();

        let properties = headers.unwrap_or_else(|| lapin::BasicProperties::default());

        ch.basic_publish(
            BasicPublishOptions {
                exchange: self.config.dlq.exchange.clone(),
                routing_key: self.config.dlq.routing_key.clone(),
                mandatory: false,
                immediate: false,
            },
            body.into(),
            properties,
            FieldTable::default(),
        )
        .await
        .map_err(|e| DLQError::PublishError(e.to_string()))?;

        Ok(())
    }

    pub async fn close(&mut self) -> Result<(), DLQError> {
        if let Some(ch) = self.channel.take() {
            ch.close(0, "Closing").await.ok();
        }

        if let Some(conn) = self.connection.take() {
            conn.close(0, "Closing").await.ok();
        }

        Ok(())
    }
}