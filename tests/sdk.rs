use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use feno_plugin_sdk::{ToolPlugin, async_trait, chat::*, events::*, redact_secrets, testing::*};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, split},
    sync::Barrier,
    time::timeout,
};

fn request(id: u64, method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

struct MockChat {
    together: Arc<Barrier>,
    listeners: Arc<AtomicUsize>,
}

#[async_trait]
impl FenoChatPlugin for MockChat {
    async fn start_listener(&self, emitter: ChatInboundEmitter) -> Result<()> {
        self.listeners.fetch_add(1, Ordering::SeqCst);
        let together = self.together.clone();
        tokio::spawn(async move {
            together.wait().await;
            for index in 0..50 {
                emitter
                    .emit(InboundChatParams {
                        platform: None,
                        actor_id: "U01".into(),
                        channel_id: "C01".into(),
                        thread_id: Some("thread".into()),
                        source_msg_id: index.to_string(),
                        reply_to_msg_id: None,
                        action: InboundChatAction::ThreadMessage {
                            text: "text\nwith a newline".repeat(60),
                        },
                    })
                    .await
                    .unwrap();
                tokio::task::yield_now().await;
            }
        });
        Ok(())
    }

    async fn upsert_status(&self, req: UpsertStatusArgs) -> Result<UpsertStatusResult> {
        self.together.wait().await;
        Ok(UpsertStatusResult {
            thread_id: "thread".into(),
            status_msg_id: req.run_id,
        })
    }

    async fn prompt_approval(&self, req: PromptApprovalArgs) -> Result<MessageIdResult> {
        Ok(MessageIdResult::new(req.approval_id))
    }

    async fn finish_run(&self, req: FinishRunArgs) -> Result<MessageIdResult> {
        Ok(MessageIdResult::new(req.run_id))
    }

    async fn ack_input(&self, _req: AckInputArgs) -> Result<AckResult> {
        Ok(AckResult::default())
    }

    fn tools(&self) -> Vec<Value> {
        MockSource::tool_definitions()
    }

    async fn call(&self, name: &str, arguments: Value) -> Result<Value> {
        MockSource::call_tool(name, arguments)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sdk_chat_duplex_framing_test() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let listeners = Arc::new(AtomicUsize::new(0));
        let mut harness = spawn_chat(MockChat {
            together: Arc::new(Barrier::new(51)),
            listeners: listeners.clone(),
        });
        let init = harness.initialize().await?;
        assert_eq!(init["protocolVersion"], "2025-03-26");
        assert!(init["capabilities"]["tools"].is_object());
        harness.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"})).await?;
        harness.send(&request(80, "tools/list", json!({}))).await?;
        let listed = harness.recv().await?.unwrap();
        assert_eq!(listed["result"]["tools"].as_array().unwrap().len(), 5);
        harness.send(&request(81, "tools/call", json!({
            "name": "read_thread", "arguments": {"thread_id": "t1"}
        }))).await?;
        let extra = harness.recv().await?.unwrap();
        assert_eq!(extra["result"]["structuredContent"], json!({"thread_id": "t1"}));

        let (io, server) = harness.into_parts();
        let (read, mut write) = split(io);
        let mut read = BufReader::new(read);
        let write_requests = async {
            for id in 1..=50 {
                let mut frame = serde_json::to_vec(&request(id, "tools/call", json!({
                    "name": TOOL_UPSERT_STATUS,
                    "arguments": {
                        "channel_id": "C01", "run_id": id.to_string(), "short_code": "FENO",
                        "agent_id": "agent", "mode": "readonly", "state": "RUNNING", "goal": "test",
                        "step_current": 1, "step_budget": 10, "cache_hit_pct": 0,
                        "show_cancel_button": true
                    }
                })))?;
                frame.push(b'\n');
                write.write_all(&frame).await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        let read_frames = async {
            let mut responses = HashSet::new();
            let mut notifications = HashSet::new();
            for _ in 0..100 {
                let mut line = String::new();
                assert_ne!(read.read_line(&mut line).await?, 0);
                assert!(line.ends_with('\n'));
                let frame: Value = serde_json::from_str(&line)?;
                assert_eq!(frame["jsonrpc"], "2.0");
                if let Some(id) = frame["id"].as_u64() {
                    assert!((1..=50).contains(&id));
                    assert!(responses.insert(id));
                    assert_eq!(frame["result"]["structuredContent"]["status_msg_id"], id.to_string());
                } else {
                    assert_eq!(frame["method"], METHOD_CHAT_INBOUND_NOTIFICATION);
                    let params: InboundChatParams = serde_json::from_value(frame["params"].clone())?;
                    assert_eq!(params.actor_id, "U01");
                    assert!(notifications.insert(params.source_msg_id.parse::<usize>()?));
                }
            }
            assert_eq!(responses.len(), 50);
            assert_eq!(notifications, (0..50).collect());
            Ok::<_, anyhow::Error>(())
        };
        tokio::try_join!(write_requests, read_frames)?;
        assert_eq!(listeners.load(Ordering::SeqCst), 1);
        drop((read, write));
        server.await?
    }).await?
}

struct MockSource {
    codec: CursorCodec,
    entries: Arc<AtomicUsize>,
    emit_bootstrap_events: bool,
}

impl MockSource {
    fn new() -> Result<Self> {
        Ok(Self {
            codec: CursorCodec::new([7; 32])?,
            entries: Arc::new(AtomicUsize::new(0)),
            emit_bootstrap_events: false,
        })
    }

    fn tool_definitions() -> Vec<Value> {
        vec![json!({
            "name": "read_thread",
            "inputSchema": {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object"
            },
            "annotations": {"readOnlyHint": true}
        })]
    }

    fn call_tool(_name: &str, arguments: Value) -> Result<Value> {
        if arguments["fail"] == true {
            anyhow::bail!(
                "HTTP 403: ghp_fauxsecret glpat-faux-secret xoxb-012-345 xapp-fake-123 Authorization: Bearer k.3/y="
            );
        }
        Ok(arguments)
    }

    fn descriptor() -> EventDescriptor {
        EventDescriptor {
            name: "issue.updated".into(),
            description: "Test event".into(),
            input_schema: json!({"type": "object"}),
            delivery: vec![McpEventDeliveryMode::Poll, McpEventDeliveryMode::Push],
        }
    }
}

#[async_trait]
impl ToolPlugin for MockSource {
    fn tools(&self) -> Vec<Value> {
        Self::tool_definitions()
    }

    async fn call(&self, name: &str, arguments: Value) -> Result<Value> {
        Self::call_tool(name, arguments)
    }
}

#[async_trait]
impl Sep3415EventSource for MockSource {
    fn descriptors(&self) -> Vec<EventDescriptor> {
        vec![Self::descriptor()]
    }

    fn emit_bootstrap_events(&self) -> bool {
        self.emit_bootstrap_events
    }

    async fn poll_events(
        &self,
        name: &str,
        arguments: &Value,
        cursor: Option<&str>,
        _max_age_ms: Option<u64>,
        limit: usize,
    ) -> Result<EventsPollPage, Sep3415Error> {
        let codec = self.codec.scoped(json!([name, arguments]).to_string());
        let count = self.entries.load(Ordering::SeqCst) as u64;
        let (timestamp, since) = match cursor {
            Some(cursor) => {
                let cursor = codec.decode(cursor)?;
                let since = cursor
                    .last_id
                    .parse::<u64>()
                    .map_err(|_| Sep3415Error::InvalidCursor)?;
                (cursor.ts_ms, since)
            }
            None if self.emit_bootstrap_events => (now_ms(), 0),
            None => (now_ms(), count.saturating_sub(limit as u64)),
        };
        let end = count.min(since + limit as u64);
        let mut events = Vec::new();
        for current in since + 1..=end {
            events.push(EventOccurrence {
                event_id: current.to_string(),
                name: name.into(),
                timestamp: "2026-07-28T00:00:00Z".into(),
                data: json!({"sequence": current}),
                cursor: Some(codec.encode(timestamp, &current.to_string())?),
            });
        }
        Ok(EventsPollPage {
            truncated: cursor.is_none() && !events.is_empty(),
            events,
            cursor: Some(codec.encode(timestamp, &end.to_string())?),
            next_poll_ms: Some(1_000),
            has_more: end < count,
        })
    }
}

#[tokio::test]
async fn sdk_sep3415_cursor_contract_test() -> Result<()> {
    let source = MockSource::new()?;
    let entries = source.entries.clone();
    let codec = source.codec.clone();
    entries.store(100, Ordering::SeqCst);
    let mut server = spawn_tools_events(source);
    let init = server.initialize().await?;
    assert!(init["capabilities"]["extensions"][MCP_EVENTS_EXTENSION_ID].is_object());

    server
        .send(&request(
            1,
            METHOD_EVENTS_LIST,
            json!({"_meta": events_extension_meta()}),
        ))
        .await?;
    let listed = server.recv().await?.unwrap();
    assert_eq!(
        listed["result"]["events"][0]["delivery"],
        json!(["poll", "push"])
    );
    assert_eq!(
        listed["result"]["events"][0]["inputSchema"],
        json!({"type": "object"})
    );

    let before = now_ms();
    server
        .send(&request(
            2,
            METHOD_EVENTS_POLL,
            json!({"name": "issue.updated"}),
        ))
        .await?;
    let response = server.recv().await?.unwrap();
    let page: EventsPollPage = serde_json::from_value(response["result"].clone())?;
    let cursor = page.cursor.unwrap();
    assert!(page.events.is_empty());
    assert!(!page.has_more);
    assert!(!page.truncated);
    let watermark = codec.scoped(r#"["issue.updated",{}]"#).decode(&cursor)?;
    assert!(watermark.ts_ms >= before);
    assert_eq!(watermark.last_id, "100");

    entries.store(102, Ordering::SeqCst);
    server
        .send(&request(
            3,
            METHOD_EVENTS_POLL,
            json!({
                "name": "issue.updated", "cursor": cursor, "maxAgeMs": 3000, "limit": 1
            }),
        ))
        .await?;
    let response = server.recv().await?.unwrap();
    assert_eq!(response["result"]["events"][0]["eventId"], "101");
    assert_eq!(response["result"]["hasMore"], true);
    assert_eq!(response["result"]["nextPollMs"], 1_000);
    assert_ne!(response["result"]["cursor"], cursor);

    for (id, bad_cursor, arguments) in [
        (4, format!("{cursor}z"), json!({})),
        (5, cursor, json!({"different": true})),
    ] {
        server
            .send(&request(
                id,
                METHOD_EVENTS_POLL,
                json!({
                    "name": "issue.updated", "cursor": bad_cursor, "arguments": arguments
                }),
            ))
            .await?;
        let response = server.recv().await?.unwrap();
        assert_eq!(response["error"]["code"], JSONRPC_INVALID_CURSOR);
    }
    server.shutdown().await
}

#[tokio::test]
async fn stdio_poll_delivers_opted_in_bootstrap_events() -> Result<()> {
    let mut source = MockSource::new()?;
    source.emit_bootstrap_events = true;
    source.entries.store(2, Ordering::SeqCst);
    let mut server = spawn_events(source);
    server.initialize().await?;

    let mut cursor = Value::Null;
    for id in 1..=2 {
        server
            .send(&request(
                id,
                METHOD_EVENTS_POLL,
                json!({"name": "issue.updated", "limit": 1, "cursor": cursor}),
            ))
            .await?;
        let response = server.recv().await?.unwrap();
        let page = &response["result"];
        assert_eq!(page["events"].as_array().unwrap().len(), 1);
        assert_eq!(page["events"][0]["eventId"], id.to_string());
        assert!(page["cursor"].is_string());
        assert_ne!(page["cursor"], cursor);
        assert_eq!(page["hasMore"], id == 1);
        assert_eq!(page["truncated"], id == 1);
        assert_eq!(page["nextPollMs"], 1_000);
        cursor = page["cursor"].clone();
    }
    server.shutdown().await
}

#[tokio::test(start_paused = true)]
async fn stdio_stream_delivers_opted_in_bootstrap_pages_in_order() -> Result<()> {
    let mut source = MockSource::new()?;
    source.emit_bootstrap_events = true;
    // One more than the default stream poll limit forces a second page.
    source.entries.store(51, Ordering::SeqCst);
    let mut server = spawn_events(source);
    server.initialize().await?;
    server
        .send(&request(
            1,
            METHOD_EVENTS_STREAM,
            json!({"name": "issue.updated"}),
        ))
        .await?;
    let ack = server.recv().await?.unwrap();
    assert_eq!(ack["id"], 1);
    assert!(ack["result"]["subscriptionId"].is_string());

    for id in 1..=51 {
        let event = server.recv().await?.unwrap();
        assert_eq!(event["method"], NOTIFICATION_EVENTS_EVENT);
        assert_eq!(
            event["params"]["subscriptionId"],
            ack["result"]["subscriptionId"]
        );
        assert_eq!(event["params"]["occurrence"]["eventId"], id.to_string());
        assert_eq!(event["params"]["truncated"], id == 1);
        if id == 50 || id == 51 {
            let active = server.recv().await?.unwrap();
            assert_eq!(active["method"], NOTIFICATION_EVENTS_ACTIVE);
            assert_eq!(
                active["params"]["cursor"],
                event["params"]["occurrence"]["cursor"]
            );
        }
    }
    server.shutdown().await
}

#[tokio::test(start_paused = true)]
async fn stdio_stream_ack_events_heartbeat_and_cancel() -> Result<()> {
    let source = MockSource::new()?;
    let entries = source.entries.clone();
    let mut server = spawn_events(source);
    server.initialize().await?;

    server
        .send(&request(
            1,
            METHOD_EVENTS_STREAM,
            json!({"name": "issue.updated", "cursor": "nope"}),
        ))
        .await?;
    assert_eq!(
        server.recv().await?.unwrap()["error"]["code"],
        JSONRPC_INVALID_CURSOR
    );
    server
        .send(&request(
            2,
            METHOD_EVENTS_STREAM,
            json!({"name": "issue.updated"}),
        ))
        .await?;
    let ack = server.recv().await?.unwrap();
    assert_eq!(ack["id"], 2);
    assert!(ack["result"]["subscriptionId"].is_string());
    let active = server.recv().await?.unwrap();
    assert_eq!(active["method"], NOTIFICATION_EVENTS_ACTIVE);
    assert_eq!(
        active["params"]["subscriptionId"],
        ack["result"]["subscriptionId"]
    );
    assert_eq!(active["params"]["name"], "issue.updated");

    entries.store(1, Ordering::SeqCst);
    tokio::time::advance(Duration::from_secs(1)).await;
    let event = server.recv().await?.unwrap();
    assert_eq!(event["method"], NOTIFICATION_EVENTS_EVENT);
    assert_eq!(event["params"]["occurrence"]["eventId"], "1");
    assert_eq!(
        event["params"]["subscriptionId"],
        ack["result"]["subscriptionId"]
    );
    let advanced = server.recv().await?.unwrap();
    assert_eq!(
        advanced["params"]["cursor"],
        event["params"]["occurrence"]["cursor"]
    );
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(server.recv().await?.unwrap(), advanced);

    server.send(&json!({"jsonrpc":"2.0", "method": "notifications/cancelled", "params": {"requestId": 2}})).await?;
    server.send(&request(3, "ping", json!({}))).await?;
    assert_eq!(server.recv().await?.unwrap()["id"], 3);
    assert!(
        timeout(Duration::from_secs(61), server.recv())
            .await
            .is_err()
    );
    server.shutdown().await
}

#[tokio::test]
async fn sdk_schema_budget_and_redaction_test() -> Result<()> {
    let plugin = MockSource::new()?;
    assert_default_token_budget(&plugin);
    assert_tools_token_budget(&tools(), DEFAULT_TOKEN_BUDGET);
    let mut clean = MockSource::tool_definitions();
    clean[0]["inputSchema"]
        .as_object_mut()
        .unwrap()
        .remove("$schema");
    let tokens = schema_token_count(&clean);
    assert_eq!(tokens, schema_token_count(&MockSource::tool_definitions()));
    assert!(std::panic::catch_unwind(|| assert_tools_token_budget(&clean, tokens - 1)).is_err());
    assert_eq!(
        redact_secrets(r#"{"Authorization": "bearer k.3/y="}"#),
        r#"{"Authorization": "bearer [REDACTED]"}"#
    );

    let mut server = spawn_tools_events(plugin);
    let meta = json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientInfo": {"name": "sdk-test", "version": "1.0.0"},
        "io.modelcontextprotocol/clientCapabilities": {}
    });
    server
        .send(&request(1, "server/discover", json!({"_meta": meta})))
        .await?;
    let result = server.recv().await?.unwrap()["result"].clone();
    assert_eq!(result["supportedVersions"][0], "2026-07-28");
    assert!(result["capabilities"]["extensions"][MCP_EVENTS_EXTENSION_ID].is_object());
    assert!(result["capabilities"]["tools"].is_object());

    server
        .send(&request(
            2,
            "tools/call",
            json!({
                "_meta": meta, "name": "read_thread", "arguments": {"fail": true}
            }),
        ))
        .await?;
    let frame = server.recv().await?.unwrap();
    assert_eq!(frame["result"]["isError"], true);
    assert_eq!(frame["result"]["resultType"], "complete");
    assert_eq!(
        frame["result"]["content"][0]["text"],
        "HTTP 403: [REDACTED] [REDACTED] [REDACTED] [REDACTED] Authorization: Bearer [REDACTED]"
    );
    server.shutdown().await
}

struct NativeSource;

#[async_trait]
impl Sep3415EventSource for NativeSource {
    fn descriptors(&self) -> Vec<EventDescriptor> {
        let mut descriptor = MockSource::descriptor();
        descriptor.delivery = vec![McpEventDeliveryMode::Push];
        vec![descriptor]
    }

    async fn poll_events(
        &self,
        _name: &str,
        _arguments: &Value,
        _cursor: Option<&str>,
        _max_age_ms: Option<u64>,
        _limit: usize,
    ) -> Result<EventsPollPage, Sep3415Error> {
        panic!("native push must not poll")
    }

    async fn stream_events(
        &self,
        name: &str,
        _arguments: &Value,
        _cursor: Option<&str>,
        max_age_ms: Option<u64>,
        sink: EventStreamSink,
    ) -> Result<(), Sep3415Error> {
        assert_eq!(max_age_ms, Some(200));
        sink.active("watermark").await?;
        sink.emit(
            EventOccurrence {
                event_id: "occurrence".into(),
                name: name.into(),
                timestamp: "2026-07-28T00:00:00Z".into(),
                data: json!({"extra": "test"}),
                cursor: Some("next".into()),
            },
            true,
        )
        .await
    }
}

#[tokio::test]
async fn native_stream_drains_notifications_before_eof() -> Result<()> {
    timeout(Duration::from_secs(5), async {
        let mut server = spawn_events(NativeSource);
        server.initialize().await?;
        server
            .send(&request(
                1,
                METHOD_EVENTS_STREAM,
                json!({
                    "name": "issue.updated", "maxAgeMs": 200
                }),
            ))
            .await?;
        let ack = server.recv().await?.unwrap();
        let active = server.recv().await?.unwrap();
        let event = server.recv().await?.unwrap();
        let eof = server.recv().await?.unwrap();
        assert_eq!(ack["id"], 1);
        assert_eq!(
            active["params"]["subscriptionId"],
            ack["result"]["subscriptionId"]
        );
        assert_eq!(active["params"]["cursor"], "watermark");
        assert_eq!(event["params"]["occurrence"]["eventId"], "occurrence");
        assert_eq!(event["params"]["truncated"], true);
        assert_eq!(
            eof,
            json!({"jsonrpc": "2.0", "id": 1, "result": {"eof": true}})
        );
        server.shutdown().await
    })
    .await?
}
