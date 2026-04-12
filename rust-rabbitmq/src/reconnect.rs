use lapin::{options::*, types::FieldTable, Channel, Connection};
use thiserror::Error;
use tracing::info;
use tokio::sync::mpsc;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Error, Debug)]
pub enum ReconnectError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),
    #[error("Channel error: {0}")]
    ChannelError(String),
}

pub struct ReconnectClient {
    url: String,
    connection: Arc<RwLock<Option<Connection>>>,
    channel: Arc<RwLock<Option<Channel>>>,
    on_reconnect: Arc<RwLock<Option<Box<dyn Fn() + Send + Sync>>>,
    on_error: Arc<RwLock<Option<Box<dyn Fn(String) + Send + Sync>>>,
    stop_tx: mpsc::Sender<()>,
}

impl ReconnectClient {
    pub async fn new(url: String) -> Result<Self, ReconnectError> {
        let (stop_tx, stop_rx) = mpsc::channel(1);
        
        let client = Self {
            url: url.clone(),
            connection: Arc::new(RwLock::new(None)),
            channel: Arc::new(RwLock::new(None)),
            on_reconnect: Arc::new(RwLock::new(None)),
            on_error: Arc::new(RwLock::new(None)),
            stop_tx,
        };
        
        client.connect().await?;
        client.start_reconnect_watcher(stop_rx).await;
        
        Ok(client)
    }

    pub async fn connect(&self) -> Result<(), ReconnectError> {
        let conn = Connection::connect(&self.url, lapin::ConnectionProperties::default())
            .await
            .map_err(|e| ReconnectError::ConnectionFailed(e.to_string()))?;
        
        let ch = conn.create_channel()
            .await
            .map_err(|e| ReconnectError::ChannelError(e.to_string()))?;
        
        *self.connection.write().await = Some(conn);
        *self.channel.write().await = Some(ch);
        
        info!("Connected to RabbitMQ");
        
        Ok(())
    }

    async fn start_reconnect_watcher(&self, mut stop_rx: mpsc::Receiver<()>) {
        let connection = self.connection.clone();
        let url = self.url.clone();
        
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop_rx.recv() => {
                        break;
                    }
                    _ = tokio::time::sleep(tokio::time::Duration::from_secs(5)) => {
                        let conn = connection.read().await;
                        if conn.as_ref().map(|c| c.status().connected()).unwrap_or(false) {
                            continue;
                        }
                        drop(conn);
                        
                        for _ in 0..5 {
                            tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                            
                            if let Err(e) = Connection::connect(&url, lapin::ConnectionProperties::default()).await {
                                continue;
                            }
                            break;
                        }
                    }
                }
            }
        });
    }

    pub async fn get_channel(&self) -> Option<Channel> {
        self.channel.read().await.clone()
    }

    pub async fn on_reconnect<F>(&self, handler: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        *self.on_reconnect.write().await = Some(Box::new(handler));
    }

    pub async fn on_error<F>(&self, handler: F)
    where
        F: Fn(String) + Send + Sync + 'static,
    {
        *self.on_error.write().await = Some(Box::new(handler));
    }

    pub async fn close(&self) -> Result<(), ReconnectError> {
        self.stop_tx.send(()).await.ok();
        
        if let Some(ch) = self.channel.write().await.take() {
            ch.close(0, "Closing").await.ok();
        }
        
        if let Some(conn) = self.connection.write().await.take() {
            conn.close(0, "Closing").await.ok();
        }
        
        Ok(())
    }
}