use thiserror::Error;

#[derive(Error, Debug)]
pub enum KafkaError{
    #[error("Failed to create Kafka client: {0}")]
    ClientCreation(String),
    #[error("Failed to send message: {0}")]
    MessageSend(String),
    #[error("Failed to deliver message: {0}")]
    MessageDelivery(String),
    #[error("Failed to deserialize message: {0}")]
    Deserialization(#[from] serde_json::Error),
    #[error("Connection Timeout: {0}")]
    Timeout(String),
}

pub type KafkaResult<T> = Result<T, KafkaError>;