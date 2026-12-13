# Feno Plugin SDK API

Depend on `feno-plugin-sdk` at the repository root (e.g. `{ path = "../feno-plugin-sdk" }`). Use `#[feno_plugin_sdk::async_trait]` on trait implementations. DTO fields are public and can be initialized with struct literals.

## Entrypoints

Call `feno_plugin_sdk::init_tracing()` at startup. Use `tracing` for logs; stdout is reserved for newline-delimited JSON-RPC. On Unix, a serving entrypoint takes exclusive ownership of the process's stdout and redirects ordinary stdout writes to stderr for the rest of the process. Before calling it, keep startup and configuration output on stderr as well.

```rust,ignore
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    feno_plugin_sdk::init_tracing();
    let plugin = MyPlugin::from_env()?;
    feno_plugin_sdk::serve_tools_events(plugin).await
}
```

Each entrypoint takes ownership of a concrete implementation and returns `anyhow::Result<()>`:

| Entrypoint | Required trait(s) |
| --- | --- |
| `serve_chat(plugin).await` | `chat::FenoChatPlugin` |
| `serve_events(source).await` | `events::Sep3415EventSource` |
| `serve_tools(plugin).await` | `ToolPlugin` |
| `serve_tools_events(plugin).await` | `ToolPlugin + events::Sep3415EventSource` on the same type |

`serve_stdio(handler).await` also exposes the upstream `rmcp::ServerHandler` path. The crate re-exports `rmcp`.

```rust,ignore
#[feno_plugin_sdk::async_trait]
impl feno_plugin_sdk::ToolPlugin for MyPlugin {
    fn tools(&self) -> Vec<serde_json::Value> {
        vec![serde_json::json!({
            "name": "get_item",
            "description": "Fetch one item",
            "inputSchema": {
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "required": ["id"]
            },
            "annotations": {"readOnlyHint": true}
        })]
    }

    async fn call(&self, name: &str, arguments: serde_json::Value)
        -> anyhow::Result<serde_json::Value>
    {
        // Return application data; the SDK wraps it in a tools/call result.
        Ok(serde_json::json!({"tool": name, "id": arguments["id"]}))
    }
}
```

Each plugin entrypoint recognizes `--tools-json` and prints a raw JSON array of tool definitions (`[{...}]`) without opening a session. If constructing your plugin requires credentials or starts background work, handle this flag **first** with `if feno_plugin_sdk::handle_tools_json(tool_definitions)? { return Ok(()); }`, where `tool_definitions: impl FnOnce() -> Vec<serde_json::Value>` is a credential-free schema function. Chat-only plugins can pass `feno_plugin_sdk::chat::tools`. Event-only plugins can pass `Vec::new` to print `[]`. On the MCP wire, `tools/list` still returns `{"tools":[...]}` in its result.

Run `cargo run -- emit-server-json <slug> <version>` in the SDK checkout to produce MCP Registry metadata for `dev.fenocroft/<slug>`. `feno_plugin_sdk::server_json(slug: &str, version: &str) -> anyhow::Result<Value>` returns the same descriptor for build scripts.

`schemas/` contains JSON Schemas for non-Rust implementations. `feno-chat-tools.schema.json` describes `tools/call` params (result DTOs in `$defs`); `feno-chat-inbound.schema.json` describes the notification's `params`; `sep-3415-events.schema.json` describes stdio request and notification frames (list and poll result DTOs in `$defs`). Regenerate with `cargo run -- emit-wire-schemas schemas`.

## Chat

```rust,ignore
#[feno_plugin_sdk::async_trait]
impl feno_plugin_sdk::chat::FenoChatPlugin for MyPlugin {
    async fn start_listener(&self, emitter: ChatInboundEmitter) -> anyhow::Result<()>;
    async fn upsert_status(&self, req: UpsertStatusArgs) -> anyhow::Result<UpsertStatusResult>;
    async fn prompt_approval(&self, req: PromptApprovalArgs) -> anyhow::Result<MessageIdResult>;
    async fn finish_run(&self, req: FinishRunArgs) -> anyhow::Result<MessageIdResult>;
    async fn ack_input(&self, req: AckInputArgs) -> anyhow::Result<AckResult>;
}
```

Import these types from `feno_plugin_sdk::chat`. `start_listener` runs once when the client completes `initialize`/`notifications/initialized`, or starts a stateless `server/discover` session. Spawn the platform loop from this method. Clone the emitter to share it and call `emitter.emit(params).await?`; `emitter.closed().await` lets the loop stop when the transport closes.

For optional Discord/Slack context tools, override `FenoChatPlugin::tools(&self) -> Vec<Value>` and `FenoChatPlugin::call(&self, name: &str, arguments: Value) -> anyhow::Result<Value>`. Both have defaults, so plugins with only the four reserved tools can omit them. Return only your extra MCP definitions from `tools()`; `serve_chat` appends them to the four built-ins. Use names such as `read_thread`, `annotations.readOnlyHint: true`, and the WP-17 limit of three read-only tools / 600 estimated schema tokens for the extras.

```rust,ignore
fn read_tools() -> Vec<serde_json::Value> {
    // Shared by FenoChatPlugin::tools, the schema budget test, and the release dump.
    vec![serde_json::json!({
        "name": "read_thread",
        "description": "Read the messages in a thread",
        "inputSchema": {
            "type": "object",
            "properties": {"thread_id": {"type": "string"}},
            "required": ["thread_id"]
        },
        "annotations": {"readOnlyHint": true}
    })]
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if feno_plugin_sdk::handle_tools_json(|| {
        let mut tools = feno_plugin_sdk::chat::tools();
        tools.extend(read_tools());
        tools
    })? {
        return Ok(()); // no Discord or Slack credentials needed
    }
    feno_plugin_sdk::init_tracing();
    feno_plugin_sdk::serve_chat(MyPlugin::from_env()?).await
}
```

| Type | Fields |
| --- | --- |
| `UpsertStatusArgs` | `channel_id`, `thread_id?`, `status_msg_id?`, `run_id`, `short_code`, `agent_id`, `mode: RunMode`, `state`, `goal`, `step_current: i64`, `step_budget: usize`, `active_tool?`, `cache_hit_pct: u8`, `show_cancel_button: bool` |
| `UpsertStatusResult` | `thread_id`, `status_msg_id` |
| `PromptApprovalArgs` | `channel_id`, `thread_id?`, `run_id`, `short_code`, `approval_id`, `agent_id`, `tool_name`, `tool_args_preview`, `risk_summary`, `diff_preview?`, `mention_actor_ids: Vec<String>` |
| `FinishRunArgs` | `channel_id`, `thread_id?`, `status_msg_id?`, `run_id`, `short_code`, `agent_id`, `state`, `summary_markdown` |
| `MessageIdResult` (`PromptApprovalResult` alias) | `message_id`; use `MessageIdResult::new(id)` |
| `FinishRunResult` (host wire DTO) | `message_id?`; the SDK trait returns `MessageIdResult` with the actual message ID |
| `AckInputArgs` | `channel_id`, `message_id`, `reaction` |
| `AckResult` (`AckInputResult` alias) | `ok: bool`; use `AckResult::default()` for `true` |
| `InboundChatParams` (`InboundChatNotificationParams` alias) | `platform?`, `actor_id`, `channel_id`, `thread_id?`, `source_msg_id`, `reply_to_msg_id?`, `action: InboundChatAction` |

Unmarked fields are `String`; `?` means `Option<String>`. Chat wire fields use the same snake_case names. `RunMode::{Readonly, Mutating}` serializes as `readonly` / `mutating`. `InboundChatAction` is tagged with `kind` in snake_case:

- `Trigger { agent_id: Option<String>, mode: Option<RunMode>, prompt: String }`
- `ThreadMessage { text: String }`
- `ApprovalDecision { approval_id: String, approved: bool, note: Option<String> }`
- `CancelRun { run_id: String }`

## Events

```rust,ignore
#[feno_plugin_sdk::async_trait]
impl feno_plugin_sdk::events::Sep3415EventSource for MyPlugin {
    fn descriptors(&self) -> Vec<EventDescriptor>;
    // Optional override (defaults to false):
    fn emit_bootstrap_events(&self) -> bool;
    async fn poll_events(
        &self, event_name: &str, arguments: &serde_json::Value,
        cursor: Option<&str>, max_age_ms: Option<u64>, limit: usize,
    ) -> Result<EventsPollPage, Sep3415Error>;
    // Optional override:
    async fn stream_events(
        &self, event_name: &str, arguments: &serde_json::Value,
        cursor: Option<&str>, max_age_ms: Option<u64>, sink: EventStreamSink,
    ) -> Result<(), Sep3415Error>;
}
```

| Type | Rust fields (wire spelling where different) |
| --- | --- |
| `EventDescriptor` | `name: String`, `description: String`, `input_schema: Value` (`inputSchema`), `delivery: Vec<McpEventDeliveryMode>` (`Push`, `Poll`, `Webhook`) |
| `EventOccurrence` | `event_id: String` (`eventId`), `name: String`, `timestamp: String` (RFC 3339), `data: Value`, `cursor: Option<String>` |
| `EventsPollPage` (`EventsPollResult` alias) | `events: Vec<EventOccurrence>`, `cursor: Option<String>`, `has_more: bool` (`hasMore`), `next_poll_ms: Option<u64>` (`nextPollMs`), `truncated: bool`; implements `Default` |
| `EventsListParams`, `EventsListResult` | `cursor: Option<String>, meta: Value` (`_meta`); `events: Vec<EventDescriptor>, next_cursor: Option<String>` (`nextCursor`) |
| `EventsPollParams`, `EventsStreamParams` | `name: String`, `arguments: Value`, `cursor: Option<String>`, `max_age_ms: Option<i64>` (`maxAgeMs`), `meta: Value` (`_meta`); poll also has `limit: Option<u32>` |
| `EventsActiveNotificationParams` | `cursor: String`, `subscription_id: Option<String>` (`subscriptionId`), `name: Option<String>` |
| `EventsOccurrenceNotificationParams` | `occurrence: EventOccurrence`, `truncated: bool`, `subscription_id: Option<String>` (`subscriptionId`) |

Advertise `Poll` and/or `Push` as appropriate. Stdio supports both; `Push` uses adaptive polling unless overridden. By default, on `cursor: None`, obtain the current watermark without replay and return `EventsPollPage::bootstrap(encoded_cursor)` (empty events, `has_more = false`). The SDK discards any occurrences and clears `has_more` and `truncated` on this default bootstrap path.

Sources that need to deliver current state, such as already-active alerts, can override `emit_bootstrap_events()` to return `true`. This preserves occurrences and pagination metadata on the cursorless page for both `events/poll` and the default poll-backed `events/stream`. Include a nonempty page cursor even when there are no events. If `has_more` is true, the cursor must resume immediately after the returned page; the poll-backed stream emits the page's events before announcing that cursor as active and fetching the next page.

On requests with a cursor, decode it before accessing upstream and return deltas with stable event IDs. A page with `has_more` must provide a cursor different from the request cursor. Use `Sep3415Error::InvalidCursor` (code `-32023`); `Sep3415Error::invalid_params(message)` and `Sep3415Error::upstream(message)` are also available. `anyhow::Error` converts to an upstream error.

```rust,ignore
let codec = CursorCodec::new(stable_secret_key)?; // at least 32 bytes; reuse across restarts
let watermark = codec.encode(timestamp_ms, last_id)?; // arguments: u64, &str
let cursor = codec.decode(&watermark)?; // Cursor { v: u8, ts_ms: u64, last_id: String }
let empty_page = EventsPollPage::bootstrap(watermark);
```

Use `CursorCodec::scoped(&self, scope: impl AsRef<[u8]>) -> Self` to bind cursors to a subscription's event name and canonicalized filter arguments. `now_ms() -> u64` is available for sources with wall-clock watermarks. Tampering, wrong key/scope and unsupported versions map to `InvalidCursor`. Cursors are authenticated, not encrypted; keep secrets out of watermarks. For native push, validate any supplied cursor before emitting, call `sink.active(cursor).await?` with the initial watermark, then `sink.emit(occurrence, truncated).await?` for each event. Bootstrap a cursorless stream without historical replay. The SDK repeats the last delivered watermark every 30 seconds. On stdio it sends a `subscriptionId` response before the first notification and `{"eof":true}` when a finite stream ends, matching `fenod`'s stdio host.

## Test helpers

- `testing::assert_token_budget(&plugin, max_tokens)` / `testing::assert_default_token_budget(&plugin)` (`1500`) for `ToolPlugin` implementations; `testing::assert_tools_token_budget(&tool_definitions(), max_tokens)` for a raw `&[Value]`. These assertions return `()` and panic if the budget is exceeded. `testing::schema_token_count(&[Value]) -> usize` estimates one token per four bytes of compact JSON, with `$schema` noise removed.
- `testing::spawn_chat(plugin)`, `spawn_events(source)`, `spawn_tools(plugin)`, `spawn_tools_events(plugin)` each return a `testing::StdioHarness`. They run the same dispatcher as the entrypoints without accessing process stdio or command-line flags. Use `send(&mut self, frame: &Value).await?`, `recv(&mut self).await? -> Option<Value>` (EOF is `None`), `initialize(&mut self).await? -> Value` (legacy handshake), and `shutdown(self).await?`. `into_parts(self)` exposes the raw Tokio duplex endpoint and server join handle for concurrent reads/writes or raw frame assertions.
- `redact::redact_secrets(&str) -> String` (also re-exported at the root) is applied automatically to tool and event error messages.
