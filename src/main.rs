use std::time::Duration;

use async_trait::async_trait;
use tokio::time::interval;
use crate::{error::KafkaResult, kafka::{consumer::{EventConsumer, MessageHandler}, producer::EventProducer}};

mod config;
mod error;
mod kafka;

struct MessagePrinter {}

impl MessagePrinter {
    fn new() -> Box<Self> {
        Box::new(MessagePrinter {})
    }
}

#[async_trait]
impl MessageHandler for MessagePrinter {
    async fn handle(&self, key: &[u8], payload: &[u8]) -> KafkaResult<()> {
        println!("Key: {}", String::from_utf8_lossy(key));
        println!("Payload: {}", String::from_utf8_lossy(payload));

        Ok(())
    }
}


#[tokio::main]
async fn main() -> KafkaResult<()> {
    tracing_subscriber::fmt::init();

    let config = config::KafkaConfig::default();

    let producer = EventProducer::new(config.clone())?;
    let consumer = EventConsumer::new(config, MessagePrinter::new())?;


    tokio::spawn(async move {
        let mut interval = interval(Duration::from_secs(1));
        loop{
            tokio::select! {
                _ = interval.tick() => {
                    let key = format!("key-{}", chrono::Utc::now().timestamp());
                    let payload = format!("payload-{}", chrono::Utc::now().timestamp());

                    if let Err(e) = producer.send_event(key.as_bytes(), payload.as_bytes()).await {
                        tracing::error!("Failed to send event: {}", e);
                    } else {
                        tracing::info!("Sent event with key: {}", key);
                    }
                }
            }
        }
    });

    consumer.start().await?;

    Ok(())
}
