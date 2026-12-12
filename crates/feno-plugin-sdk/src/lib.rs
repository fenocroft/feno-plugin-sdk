//! Shared stdio MCP server infrastructure for FenoCroft plugins.

use std::{io::Write, sync::Once};

use anyhow::{Result, bail, ensure};
use serde_json::{Value, json};
use tracing_subscriber::EnvFilter;

pub mod chat;
pub mod events;
pub mod redact;
mod server;
pub mod testing;

pub use async_trait::async_trait;
pub use redact::redact_secrets;
pub use rmcp;

use server::Plugins;

#[async_trait]
pub trait ToolPlugin: Send + Sync + 'static {
    fn tools(&self) -> Vec<Value>;
    async fn call(&self, name: &str, arguments: Value) -> Result<Value>;
}

/// Configures stderr logging and a stderr panic hook. Call before initializing
/// other log subscribers or starting plugin workers. `RUST_LOG` controls filtering.
pub fn init_tracing() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
            )
            .with_writer(std::io::stderr)
            .with_ansi(false)
            .try_init();
        std::panic::set_hook(Box::new(|info| {
            let _ = writeln!(
                std::io::stderr().lock(),
                "{}",
                redact_secrets(&info.to_string())
            );
        }));
    });
}

/// Run an upstream rmcp handler on stdio.
pub async fn serve_stdio(handler: impl rmcp::ServerHandler) -> Result<()> {
    use rmcp::ServiceExt;
    handler
        .serve((tokio::io::stdin(), protocol_stdout()?))
        .await?
        .waiting()
        .await?;
    Ok(())
}

pub async fn serve_chat(plugin: impl chat::FenoChatPlugin) -> Result<()> {
    serve(Plugins::chat(plugin)).await
}

pub async fn serve_events(source: impl events::Sep3415EventSource) -> Result<()> {
    serve(Plugins::events(source)).await
}

pub async fn serve_tools(plugin: impl ToolPlugin) -> Result<()> {
    serve(Plugins::tools(plugin)).await
}

pub async fn serve_tools_events(
    plugin: impl ToolPlugin + events::Sep3415EventSource,
) -> Result<()> {
    serve(Plugins::tools_events(plugin)).await
}

async fn serve(plugins: Plugins) -> Result<()> {
    if handle_tools_json(|| plugins.tool_definitions())? {
        return Ok(());
    }
    server::run(plugins, tokio::io::stdin(), protocol_stdout()?).await
}

#[cfg(unix)]
fn protocol_stdout() -> Result<tokio::fs::File> {
    use std::{os::fd::AsFd, sync::Mutex};

    static CLAIMED: Mutex<bool> = Mutex::new(false);
    let mut claimed = CLAIMED.lock().expect("stdio claim lock");
    ensure!(!*claimed, "stdio is already reserved by the SDK");

    // Keep an exclusive handle to the original stdout so println! in a
    // plugin callback (or its children) cannot interleave with MCP frames.
    let stdout = std::io::stdout();
    let lock = stdout.lock();
    let protocol = lock.as_fd().try_clone_to_owned()?;
    rustix::stdio::dup2_stdout(std::io::stderr())?;
    *claimed = true;
    Ok(tokio::fs::File::from_std(std::fs::File::from(protocol)))
}

#[cfg(not(unix))]
fn protocol_stdout() -> Result<tokio::io::Stdout> {
    Ok(tokio::io::stdout())
}

/// Print the raw tool-definition array when `--tools-json` is present.
/// Call before loading credentials if the flag must work without them.
pub fn handle_tools_json(tools: impl FnOnce() -> Vec<Value>) -> Result<bool> {
    if !std::env::args_os().skip(1).any(|arg| arg == "--tools-json") {
        return Ok(false);
    }
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer(&mut stdout, &tools())?;
    writeln!(stdout)?;
    stdout.flush()?;
    Ok(true)
}

/// Build an Official MCP Registry descriptor for a first-party plugin repository.
pub fn server_json(slug: &str, version: &str) -> Result<Value> {
    ensure!(
        !slug.is_empty()
            && slug.len() <= 64
            && slug.split('-').all(|part| {
                !part.is_empty()
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
            }),
        "expected a lowercase, hyphen-separated plugin slug"
    );
    if semver::Version::parse(version).is_err() || version.len() > 255 {
        bail!("expected a specific semantic version");
    }
    Ok(json!({
        "$schema": "https://static.modelcontextprotocol.io/schemas/2025-12-11/server.schema.json",
        "name": format!("dev.fenocroft/{slug}"),
        "description": format!("FenoCroft MCP plugin for {slug}"),
        "version": version,
        "repository": {
            "url": format!("https://github.com/fenocroft/feno-mcp-{slug}"),
            "source": "github"
        }
    }))
}
