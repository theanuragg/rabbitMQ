use rabbitmq::{Config, Publisher, ConsumerClient};
use tokio::signal;
use std::env;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let config = if let Some(path) = env::args().nth(1) {
        Config::load(&path)?
    } else {
        Config::default()
    };

    let publisher = Publisher::new(config.clone()).await?;
    println!("Publisher connected to RabbitMQ");

    let mut consumer = ConsumerClient::new(config.clone());
    consumer.connect().await?;
    println!("Consumer connected to RabbitMQ");

    let ctrl_c = async {
        signal::ctrl_c().await.expect("Failed to listen for ctrl+c");
    };

    tokio::select! {
        _ = ctrl_c => {},
    }

    publisher.close().await?;
    consumer.close().await?;

    println!("Shutdown complete");
    Ok(())
}