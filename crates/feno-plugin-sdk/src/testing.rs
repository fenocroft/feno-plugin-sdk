//! Helpers for exercising the real stdio server and auditing compact tool schemas.

use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream},
    task::JoinHandle,
};

use crate::{
    ToolPlugin,
    chat::FenoChatPlugin,
    events::Sep3415EventSource,
    server::{self, Plugins},
};

pub const DEFAULT_TOKEN_BUDGET: usize = 1_500;

/// Estimate compact `tools/list` tokens at four UTF-8 bytes per token.
/// Strips JSON Schema dialect annotations, preserving properties named `$schema`.
pub fn schema_token_count(tools: &[Value]) -> usize {
    fn strip_dialects(value: &mut Value) {
        match value {
            Value::Object(fields) => {
                fields.remove("$schema");
                for (keyword, child) in fields {
                    match keyword.as_str() {
                        "properties" | "patternProperties" | "$defs" | "definitions"
                        | "dependentSchemas" | "dependencies" => {
                            if let Some(schemas) = child.as_object_mut() {
                                schemas.values_mut().for_each(strip_dialects);
                            }
                        }
                        "allOf"
                        | "anyOf"
                        | "oneOf"
                        | "prefixItems"
                        | "items"
                        | "contains"
                        | "additionalItems"
                        | "additionalProperties"
                        | "propertyNames"
                        | "unevaluatedItems"
                        | "unevaluatedProperties"
                        | "not"
                        | "if"
                        | "then"
                        | "else"
                        | "contentSchema" => strip_dialects(child),
                        _ => {}
                    }
                }
            }
            Value::Array(values) => values.iter_mut().for_each(strip_dialects),
            _ => {}
        }
    }

    let mut tools = tools.to_vec();
    for tool in &mut tools {
        for key in ["inputSchema", "outputSchema"] {
            if let Some(schema) = tool.get_mut(key) {
                strip_dialects(schema);
            }
        }
    }
    json!({"tools": tools}).to_string().len().div_ceil(4)
}

#[track_caller]
pub fn assert_tools_token_budget(tools: &[Value], max_tokens: usize) {
    let tokens = schema_token_count(tools);
    assert!(
        tokens <= max_tokens,
        "tools/list is approximately {tokens} tokens (budget: {max_tokens})"
    );
}

#[track_caller]
pub fn assert_token_budget(plugin: &impl ToolPlugin, max_tokens: usize) {
    assert_tools_token_budget(&plugin.tools(), max_tokens);
}

#[track_caller]
pub fn assert_default_token_budget(plugin: &impl ToolPlugin) {
    assert_token_budget(plugin, DEFAULT_TOKEN_BUDGET);
}

pub struct StdioHarness {
    io: BufReader<DuplexStream>,
    server: JoinHandle<Result<()>>,
}

impl StdioHarness {
    pub async fn send(&mut self, frame: &Value) -> Result<()> {
        let mut line = serde_json::to_vec(frame)?;
        line.push(b'\n');
        self.io.get_mut().write_all(&line).await?;
        Ok(())
    }

    pub async fn recv(&mut self) -> Result<Option<Value>> {
        let mut line = Vec::new();
        if self.io.read_until(b'\n', &mut line).await? == 0 {
            return Ok(None);
        }
        Ok(Some(
            serde_json::from_slice(&line).context("invalid SDK stdout frame")?,
        ))
    }

    pub async fn initialize(&mut self) -> Result<Value> {
        self.send(&json!({
            "jsonrpc": "2.0", "id": 0, "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26", "capabilities": {},
                "clientInfo": {"name": "sdk-test", "version": "0.1.0"}
            }
        }))
        .await?;
        let response = self
            .recv()
            .await?
            .ok_or_else(|| anyhow!("EOF during initialize"))?;
        let result = response
            .get("result")
            .filter(|_| response["id"] == 0)
            .ok_or_else(|| anyhow!("initialize failed: {response}"))?
            .clone();
        self.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
            .await?;
        Ok(result)
    }

    /// Includes buffered input; use `into_inner()` only if you have not started reading.
    pub fn into_parts(self) -> (BufReader<DuplexStream>, JoinHandle<Result<()>>) {
        (self.io, self.server)
    }

    pub async fn shutdown(self) -> Result<()> {
        let (io, server) = self.into_parts();
        drop(io);
        server.await?
    }
}

fn spawn(plugins: Plugins) -> StdioHarness {
    let (client, server) = tokio::io::duplex(16 * 1024);
    let (read, write) = tokio::io::split(server);
    StdioHarness {
        io: BufReader::new(client),
        server: tokio::spawn(server::run(plugins, read, write)),
    }
}

pub fn spawn_chat(plugin: impl FenoChatPlugin) -> StdioHarness {
    spawn(Plugins::chat(plugin))
}

pub fn spawn_tools(plugin: impl ToolPlugin) -> StdioHarness {
    spawn(Plugins::tools(plugin))
}

pub fn spawn_events(source: impl Sep3415EventSource) -> StdioHarness {
    spawn(Plugins::events(source))
}

pub fn spawn_tools_events(plugin: impl ToolPlugin + Sep3415EventSource) -> StdioHarness {
    spawn(Plugins::tools_events(plugin))
}
