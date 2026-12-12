// This test is its own executable fixture so the SDK can own real process stdio.
#[cfg(not(unix))]
fn main() {}

#[cfg(unix)]
fn main() -> anyhow::Result<()> {
    unix::run()
}

#[cfg(unix)]
mod unix {
    use std::process::Stdio;
    use std::time::Duration;

    use anyhow::{Context, Result};
    use feno_plugin_sdk::{ToolPlugin, async_trait, handle_tools_json, init_tracing, serve_tools};
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    struct Plugin;

    fn tools() -> Vec<Value> {
        vec![json!({"name": "check", "inputSchema": {"type": "object"}})]
    }

    #[async_trait]
    impl ToolPlugin for Plugin {
        fn tools(&self) -> Vec<Value> {
            tools()
        }

        async fn call(&self, _name: &str, arguments: Value) -> Result<Value> {
            println!("diagnostic from println");
            tracing::info!("diagnostic from tracing");
            assert_ne!(arguments["panic"], true, "panic with ghp_synthetic");
            Ok(json!({"ok": true}))
        }
    }

    #[tokio::main(flavor = "current_thread")]
    pub async fn run() -> Result<()> {
        init_tracing();
        if handle_tools_json(tools)? {
            return Ok(());
        }
        if std::env::args_os().skip(1).any(|arg| arg == "--fixture") {
            anyhow::ensure!(
                std::env::var_os("SDK_TEST_CREDENTIAL").is_some(),
                "credential missing"
            );
            return serve_tools(Plugin).await;
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            let path = std::env::current_exe()?;
            let dump = tokio::process::Command::new(&path)
                .args(["--tools-json", "--fixture"])
                .env_remove("SDK_TEST_CREDENTIAL")
                .output()
                .await?;
            assert!(dump.status.success());
            assert!(dump.stderr.is_empty());
            assert_eq!(serde_json::from_slice::<Vec<Value>>(&dump.stdout)?, tools());

            let mut child = tokio::process::Command::new(path)
                .arg("--fixture")
                .env("SDK_TEST_CREDENTIAL", "mock")
                .env("RUST_LOG", "info")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true)
                .spawn()?;
            let mut stdin = child.stdin.take().context("stdin pipe")?;
            let mut stdout = BufReader::new(child.stdout.take().context("stdout pipe")?).lines();
            for (id, method, params) in [
                (
                    1,
                    "initialize",
                    json!({
                        "protocolVersion": "2025-03-26",
                        "capabilities": {"extensions": {"io.modelcontextprotocol/events": {}}},
                        "clientInfo": {"name": "fenod", "version": "0.1.0"}
                    }),
                ),
                (2, "tools/list", json!({})),
                (3, "tools/call", json!({"name": "check", "arguments": {}})),
                (
                    4,
                    "tools/call",
                    json!({"name": "check", "arguments": {"panic": true}}),
                ),
            ] {
                let mut frame = serde_json::to_vec(&json!({
                    "jsonrpc": "2.0", "id": id, "method": method, "params": params
                }))?;
                frame.push(b'\n');
                stdin.write_all(&frame).await?;
                let line = stdout
                    .next_line()
                    .await?
                    .context("missing stdout response")?;
                let response: Value = serde_json::from_str(&line)?;
                assert_eq!(response["id"], id);
                match id {
                    1 => {
                        assert_eq!(response["result"]["protocolVersion"], "2025-03-26");
                        stdin
                            .write_all(
                                b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n",
                            )
                            .await?;
                    }
                    2 => assert_eq!(response["result"], json!({"tools": tools()})),
                    3 => assert_eq!(response["result"]["structuredContent"], json!({"ok": true})),
                    4 => assert_eq!(response["error"]["code"], -32603),
                    _ => unreachable!(),
                }
            }
            drop(stdin);
            assert!(stdout.next_line().await?.is_none());
            let result = child.wait_with_output().await?;
            assert!(result.status.success());
            let stderr = String::from_utf8(result.stderr)?;
            assert!(stderr.contains("diagnostic from println"));
            assert!(stderr.contains("diagnostic from tracing"));
            assert!(stderr.contains("panic with [REDACTED]"));
            assert!(!stderr.contains("ghp_synthetic"));
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}
