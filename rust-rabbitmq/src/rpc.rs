use crate::config::Config;
use lapin::{options::*, types::FieldTable, Channel, Connection, message::Delivery, BasicProperties};
use thiserror::Error;
use tracing::{info, error};
use std::sync::Arc;
use tokio::sync::RwLock;
use uuid::Uuid;

#[derive(Error, Debug)]
pub enum RPCError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),
    #[error("Channel error: {0}")]
    ChannelError(String),
    #[error("Publish error: {0}")]
    PublishError(String),
    #[error("Timeout: {0}")]
    Timeout(String),
}

pub struct RPCClient {
    config: Config,
    connection: Option<Connection>,
    channel: Option<Channel>,
    reply_queue: String,
    pending: Arc<RwLock<std::collections::HashMap<String, tokio::sync::oneshot::Sender<Delivery>>>>,
}

impl RPCClient {
    pub async fn new(config: Config) -> Result<Self, RPCError> {
        let conn = Connection::connect(&config.rabbitmq.url, lapin::ConnectionProperties::default())
            .await
            .map_err(|e| RPCError::ConnectionFailed(e.to_string()))?;

        let ch = conn.create_channel()
            .await
            .map_err(|e| RPCError::ChannelError(e.to_string()))?;

        let reply_queue = ch.queue_declare(
            QueueDeclareOptions {
                passive: false,
                durable: false,
                exclusive: true,
                auto_delete: true,
                nowait: false,
            },
            FieldTable::default(),
        )
        .await
        .map_err(|e| RPCError::ChannelError(e.to_string()))?;

        let queue_name = reply_queue.name().to_string();

        let client = Self {
            config,
            connection: Some(conn),
            channel: Some(ch),
            reply_queue: queue_name.clone(),
            pending: Arc::new(RwLock::new(std::collections::HashMap::new())),
        };

        client.start_listening().await;

        info!("RPC client initialized with reply queue: {}", queue_name);
        Ok(client)
    }

    async fn start_listening(&self) {
        let channel = self.channel.clone().unwrap();
        let pending = self.pending.clone();

        tokio::spawn(async move {
            let mut consumer = channel.basic_consume(
                &"",
                "",
                BasicConsumeOptions {
                    no_local: true,
                    no_ack: true,
                    exclusive: false,
                    nowait: false,
                },
                FieldTable::default(),
            ).await.unwrap();

            while let Some(delivery) = consumer.next().await {
                if let Ok(delivery) = delivery {
                    let corr_id = delivery.properties.correlation_id()
                        .map(|s| s.to_string())
                        .unwrap_or_default();

                    let pending = pending.read().await;
                    if let Some(tx) = pending.get(&corr_id) {
                        let _ = tx.send(delivery);
                    }
                }
            }
        });
    }

    pub async fn call(&self, exchange: &str, routing_key: &str, body: &[u8]) -> Result<Vec<u8>, RPCError> {
        let corr_id = Uuid::new_v4().to_string();

        let (tx, rx) = tokio::sync::oneshot::channel();
        
        {
            let mut pending = self.pending.write().await;
            pending.insert(corr_id.clone(), tx);
        }

        let ch = self.channel.as_ref().ok_or_else(|| RPCError::ChannelError("Not connected".to_string()))?;

        ch.basic_publish(
            BasicPublishOptions {
                exchange: exchange.to_string(),
                routing_key: routing_key.to_string(),
                mandatory: false,
                immediate: false,
            },
            body.into(),
            BasicProperties::default()
                .with_correlation_id(corr_id.clone().into())
                .with_reply_to(self.reply_queue.clone().into())
                .with_content_type("application/octet-stream".into()),
            FieldTable::default(),
        )
        .await
        .map_err(|e| RPCError::PublishError(e.to_string()))?;

        let timeout = tokio::time::Duration::from_secs(self.config.rpc.timeout_seconds);
        
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(delivery)) => {
                let mut pending = self.pending.write().await;
                pending.remove(&corr_id);
                Ok(delivery.body.to_vec())
            }
            Ok(Err(_)) => Err(RPCError::Timeout("Channel closed".to_string())),
            Err(_) => {
                let mut pending = self.pending.write().await;
                pending.remove(&corr_id);
                Err(RPCError::Timeout("Request timed out".to_string()))
            }
        }
    }

    pub async fn close(&mut self) -> Result<(), RPCError> {
        if let Some(ch) = self.channel.take() {
            ch.close(0, "Closing").await.ok();
        }

        if let Some(conn) = self.connection.take() {
            conn.close(0, "Closing").await.ok();
        }

        Ok(())
    }
}