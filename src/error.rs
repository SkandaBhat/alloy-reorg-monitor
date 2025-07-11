use thiserror::Error;

#[derive(Error, Debug)]
pub enum ReorgError {
    #[error("provider error: {0}")]
    Provider(String),
    
    #[error("channel closed")]
    Channel,
    
    #[error("internal logic error: {0}")]
    Internal(&'static str),
    
    #[error("transport error: {0}")]
    Transport(#[from] alloy_transport::TransportError),
    
    #[error("no provider configured")]
    NoProvider,
}

pub type Result<T> = std::result::Result<T, ReorgError>;