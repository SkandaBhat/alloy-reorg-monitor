#[path = "support/line.rs"]
mod line;

use alloy_network::{Ethereum, TransactionBuilder};
use alloy_primitives::{B256, U256, U64};
use alloy_provider::{Provider, ProviderBuilder, ProviderLayer};
use alloy_reorg_monitor::{ChainEvent, EventReceiver, ReorgLayer};
use alloy_rpc_types::TransactionRequest;
use anyhow::Context;
use std::{
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    time::Duration,
};

const POLL: Duration = Duration::from_millis(50);
const WAIT: Duration = Duration::from_secs(8);
const OBSERVE_BLOCK: Duration = Duration::from_secs(2);

struct Anvil {
    child: Child,
    port: u16,
}

impl Drop for Anvil {
    fn drop(&mut self) {
        stop_child(&mut self.child);
    }
}

fn stop_child(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

struct StopChild(Option<Child>);

impl Drop for StopChild {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            stop_child(child);
        }
    }
}

impl StopChild {
    fn child(&mut self) -> &mut Child {
        self.0.as_mut().expect("anvil child")
    }

    fn release(mut self) -> Child {
        self.0.take().expect("anvil child")
    }
}

fn require_anvil() {
    let found = Command::new("anvil")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if found {
        return;
    }
    eprintln!("anvil is not on PATH. Install it with foundryup, then rerun this example.");
    eprintln!("https://book.getfoundry.sh/getting-started/installation");
    std::process::exit(1);
}

fn spawn_anvil() -> anyhow::Result<Anvil> {
    let child = Command::new("anvil")
        .args(["--host", "127.0.0.1", "--port", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .context("failed to start anvil")?;
    let mut child = StopChild(Some(child));
    let port = listen_port(child.child())?;
    Ok(Anvil {
        child: child.release(),
        port,
    })
}

fn listen_port(child: &mut Child) -> anyhow::Result<u16> {
    let stdout = child.stdout.take().context("anvil stdout was missing")?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let Ok(line) = line else { break };
            let Some(rest) = line.strip_prefix("Listening on 127.0.0.1:") else {
                continue;
            };
            if let Ok(port) = rest.trim().parse::<u16>() {
                let _ = tx.send(port);
            }
        }
    });
    rx.recv_timeout(Duration::from_secs(10))
        .context("anvil did not listen on 127.0.0.1. Check that the anvil binary runs.")
}

async fn mine(provider: &impl Provider<Ethereum>, blocks: u64) -> anyhow::Result<()> {
    provider
        .raw_request::<_, ()>("anvil_mine".into(), (Some(U64::from(blocks)), None::<U64>))
        .await
        .context("anvil_mine")?;
    Ok(())
}

async fn snapshot_id(provider: &impl Provider<Ethereum>) -> anyhow::Result<String> {
    provider
        .raw_request::<_, String>("evm_snapshot".into(), ())
        .await
        .context("evm_snapshot")
}

async fn revert_to(provider: &impl Provider<Ethereum>, id: &str) -> anyhow::Result<()> {
    let reverted: bool = provider
        .raw_request("evm_revert".into(), (id,))
        .await
        .context("evm_revert")?;
    if !reverted {
        anyhow::bail!("evm_revert rejected snapshot {id}");
    }
    Ok(())
}

async fn send_value(provider: &impl Provider<Ethereum>) -> anyhow::Result<()> {
    let accounts = provider.get_accounts().await.context("eth_accounts")?;
    if accounts.len() < 2 {
        anyhow::bail!("anvil returned fewer than 2 accounts");
    }
    let request = TransactionRequest::default()
        .with_from(accounts[0])
        .with_to(accounts[1])
        .with_value(U256::from(1));
    let _: B256 = provider
        .raw_request("eth_sendTransaction".into(), (request,))
        .await
        .context("eth_sendTransaction")?;
    Ok(())
}

fn print_event(event: &ChainEvent) {
    println!("{}", line::chain_event_line(event));
}

async fn wait_new_block(
    provider: &impl Provider<Ethereum>,
    events: &mut EventReceiver,
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            anyhow::bail!("timed out waiting for NewBlock");
        }
        let before = provider
            .get_block_number()
            .await
            .context("eth_blockNumber")?;
        mine(provider, 1).await?;
        let target = before + 1;
        let slice = remaining.min(OBSERVE_BLOCK);
        let started = tokio::time::Instant::now();
        while started.elapsed() < slice {
            let left = slice.saturating_sub(started.elapsed());
            match tokio::time::timeout(left, events.recv()).await {
                Ok(Ok(event)) => {
                    print_event(&event);
                    match event {
                        ChainEvent::NewBlock { number, .. } if number == target => return Ok(()),
                        ChainEvent::NewBlock { .. } => {}
                        other => anyhow::bail!("expected NewBlock, got {other:?}"),
                    }
                }
                Ok(Err(error)) => anyhow::bail!("event channel closed: {error}"),
                Err(_) => break,
            }
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::ERROR)
        .init();

    require_anvil();
    let anvil = spawn_anvil()?;
    let url = format!("http://127.0.0.1:{}", anvil.port);
    let provider = ReorgLayer::new().poll_interval(POLL).layer(
        ProviderBuilder::new()
            .connect(&url)
            .await
            .context("connect to anvil")?,
    );
    let mut events = provider.spawn_reorg_monitor()?;

    wait_new_block(&provider, &mut events).await?;
    let snap = snapshot_id(&provider).await?;
    wait_new_block(&provider, &mut events).await?;

    revert_to(&provider, &snap).await?;
    send_value(&provider).await?;

    let mut saw_reorg = false;
    let deadline = tokio::time::Instant::now() + WAIT;
    while !saw_reorg {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            anyhow::bail!("timed out waiting for Reorg");
        }
        let event = match tokio::time::timeout(remaining, events.recv()).await {
            Ok(Ok(event)) => event,
            Ok(Err(error)) => anyhow::bail!("event channel closed: {error}"),
            Err(_) => anyhow::bail!("timed out waiting for Reorg"),
        };
        print_event(&event);
        match event {
            ChainEvent::Reorg {
                depth, old_chain, ..
            } => {
                if depth == 0 || old_chain.is_empty() {
                    anyhow::bail!("reorg reported no removed blocks");
                }
                saw_reorg = true;
            }
            ChainEvent::NewBlock { .. } => {}
            other => anyhow::bail!("unexpected event before Reorg: {other:?}"),
        }
    }

    let queued = tokio::time::timeout(POLL * 5, events.recv()).await;
    let printed_follow_up = match queued {
        Ok(Ok(event)) => {
            print_event(&event);
            if !matches!(event, ChainEvent::NewBlock { .. }) {
                anyhow::bail!("expected NewBlock after Reorg, got {event:?}");
            }
            true
        }
        Ok(Err(error)) => anyhow::bail!("event channel closed: {error}"),
        Err(_) => false,
    };
    if !printed_follow_up {
        wait_new_block(&provider, &mut events).await?;
    }

    provider.shutdown();
    Ok(())
}
