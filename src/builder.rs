use alloy_network::Ethereum;
use alloy_provider::{Provider, ProviderBuilder as AlloyProviderBuilder};
use async_channel::bounded;
use crate::{Config, ReorgMonitor, ReorgMonitorHandle, ReorgError, Result};

/// Builder for constructing a ReorgMonitor
pub struct ReorgMonitorBuilder {
    endpoint: Option<String>,
    provider: Option<Box<dyn Provider<Ethereum>>>,
    cfg: Config,
}

impl Default for ReorgMonitorBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl ReorgMonitorBuilder {
    /// Create a new builder
    pub fn new() -> Self {
        Self {
            endpoint: None,
            provider: None,
            cfg: Config::default(),
        }
    }
    
    /// Set the RPC endpoint URL
    pub fn endpoint(mut self, url: impl Into<String>) -> Self {
        self.endpoint = Some(url.into());
        self
    }
    
    /// Set a pre-configured provider
    pub fn provider<P: Provider<Ethereum> + 'static>(mut self, provider: P) -> Self {
        self.provider = Some(Box::new(provider));
        self
    }
    
    /// Set lookback depth
    pub fn lookback(mut self, n: u64) -> Self {
        self.cfg.lookback = n;
        self
    }
    
    /// Set channel size
    pub fn channel_size(mut self, size: usize) -> Self {
        self.cfg.channel_size = size;
        self
    }
    
    /// Set poll interval in milliseconds
    pub fn poll_interval_ms(mut self, ms: u64) -> Self {
        self.cfg.poll_interval_ms = ms;
        self
    }
    
    /// Set request timeout in milliseconds
    pub fn request_timeout_ms(mut self, ms: u64) -> Self {
        self.cfg.request_timeout_ms = ms;
        self
    }
    
    /// Build the monitor and handle without starting
    pub async fn build(self) -> Result<(ReorgMonitor, ReorgMonitorHandle)> {
        // Get or create provider
        let provider: Box<dyn Provider<Ethereum>> = match (self.provider, self.endpoint) {
            (Some(p), _) => p,
            (None, Some(url)) => {
                let p = AlloyProviderBuilder::new()
                    .connect(&url)
                    .await
                    .map_err(|e| ReorgError::Transport(e))?;
                Box::new(p)
            }
            (None, None) => {
                return Err(ReorgError::NoProvider);
            }
        };
        
        // Create channels
        let (event_tx, event_rx) = bounded(self.cfg.channel_size);
        let (control_tx, control_rx) = bounded(1);
        
        // Create monitor
        let monitor = ReorgMonitor::new(
            provider,
            self.cfg,
            event_tx,
            control_rx,
        ).await?;
        
        let handle = ReorgMonitorHandle {
            event_rx,
            control_tx,
        };
        
        Ok((monitor, handle))
    }
    
    /// Build and spawn the monitor on the current runtime
    pub async fn spawn(self) -> Result<ReorgMonitorHandle> {
        let (monitor, handle) = self.build().await?;
        
        tokio::spawn(async move {
            if let Err(e) = monitor.run().await {
                tracing::error!("Monitor error: {}", e);
            }
        });
        
        Ok(handle)
    }
}