//! WP-9 SEP-3415 wire types, authenticated cursor helpers and event source interface.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::sync::mpsc;

pub const MCP_EVENTS_EXTENSION_ID: &str = "io.modelcontextprotocol/events";
pub const METHOD_EVENTS_LIST: &str = "events/list";
pub const METHOD_EVENTS_POLL: &str = "events/poll";
pub const METHOD_EVENTS_STREAM: &str = "events/stream";
pub const NOTIFICATION_EVENTS_ACTIVE: &str = "notifications/events/active";
pub const NOTIFICATION_EVENTS_EVENT: &str = "notifications/events/event";
pub const JSONRPC_INVALID_CURSOR: i32 = -32023;
pub(crate) const DEFAULT_LIMIT: usize = 50;
pub(crate) const HEARTBEAT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum McpEventDeliveryMode {
    Push,
    Poll,
    Webhook,
}

impl McpEventDeliveryMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Push => "push",
            Self::Poll => "poll",
            Self::Webhook => "webhook",
        }
    }
}

fn default_object_schema() -> Value {
    json!({"type": "object"})
}

fn empty_object() -> Value {
    json!({})
}

pub fn events_extension_meta() -> Value {
    json!({"capabilities": {"extensions": {MCP_EVENTS_EXTENSION_ID: {}}}})
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventDescriptor {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(rename = "inputSchema", default = "default_object_schema")]
    pub input_schema: Value,
    #[serde(default)]
    pub delivery: Vec<McpEventDeliveryMode>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventsListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(rename = "_meta", default = "events_extension_meta")]
    pub meta: Value,
}

impl Default for EventsListParams {
    fn default() -> Self {
        Self {
            cursor: None,
            meta: events_extension_meta(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventsListResult {
    #[serde(default)]
    pub events: Vec<EventDescriptor>,
    #[serde(
        rename = "nextCursor",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventOccurrence {
    #[serde(rename = "eventId", alias = "id", alias = "event_id")]
    pub event_id: String,
    pub name: String,
    #[serde(default)]
    pub timestamp: String,
    #[serde(default)]
    pub data: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventsPollParams {
    pub name: String,
    #[serde(default = "empty_object")]
    pub arguments: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(rename = "maxAgeMs", default, skip_serializing_if = "Option::is_none")]
    pub max_age_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(rename = "_meta", default = "events_extension_meta")]
    pub meta: Value,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventsPollPage {
    #[serde(default)]
    pub events: Vec<EventOccurrence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(rename = "hasMore", default)]
    pub has_more: bool,
    #[serde(
        rename = "nextPollMs",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub next_poll_ms: Option<u64>,
    #[serde(default)]
    pub truncated: bool,
}

impl EventsPollPage {
    pub fn bootstrap(cursor: impl Into<String>) -> Self {
        Self {
            cursor: Some(cursor.into()),
            ..Self::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_is_checked_even_when_signature_is_valid() -> anyhow::Result<()> {
        let codec = CursorCodec::new([7; 32])?;
        let payload = br#"{"v":2,"ts_ms":101,"last_id":"candidate"}"#;
        let encoded = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(payload),
            URL_SAFE_NO_PAD.encode(codec.mac(payload).finalize().into_bytes())
        );
        assert!(matches!(
            codec.decode(&encoded),
            Err(Sep3415Error::InvalidCursor)
        ));
        assert!(matches!(
            CursorCodec::new([8; 32])?.decode(&codec.encode(101, "candidate")?),
            Err(Sep3415Error::InvalidCursor)
        ));
        Ok(())
    }

    #[test]
    fn bootstrap_discards_history_and_delta_pagination_must_advance() -> anyhow::Result<()> {
        let page = EventsPollPage {
            events: vec![EventOccurrence {
                event_id: "old".into(),
                name: "test".into(),
                timestamp: "2026-07-28T00:00:00Z".into(),
                data: Value::Null,
                cursor: None,
            }],
            cursor: Some("now".into()),
            truncated: true,
            has_more: true,
            ..Default::default()
        };
        for emit_bootstrap_events in [false, true] {
            assert!(
                page.clone()
                    .checked(Some("now"), emit_bootstrap_events)
                    .is_err()
            );
            assert!(
                EventsPollPage::default()
                    .checked(None, emit_bootstrap_events)
                    .is_err()
            );
            assert!(
                EventsPollPage::bootstrap("")
                    .checked(None, emit_bootstrap_events)
                    .is_err()
            );
        }
        assert_eq!(
            page.clone().checked(None, false)?,
            EventsPollPage::bootstrap("now")
        );
        assert_eq!(page.clone().checked(None, true)?, page);
        Ok(())
    }
}

pub type EventsPollResult = EventsPollPage;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventsStreamParams {
    pub name: String,
    #[serde(default = "empty_object")]
    pub arguments: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(rename = "maxAgeMs", default, skip_serializing_if = "Option::is_none")]
    pub max_age_ms: Option<i64>,
    #[serde(rename = "_meta", default = "events_extension_meta")]
    pub meta: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct EventsActiveNotificationParams {
    pub cursor: String,
    #[serde(
        rename = "subscriptionId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub subscription_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventsOccurrenceNotificationParams {
    pub occurrence: EventOccurrence,
    #[serde(default)]
    pub truncated: bool,
    #[serde(
        rename = "subscriptionId",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub subscription_id: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum Sep3415Error {
    #[error("InvalidCursor")]
    InvalidCursor,
    #[error("{0}")]
    InvalidParams(String),
    #[error("{0}")]
    Upstream(String),
    #[error("event stream closed")]
    Closed,
}

impl Sep3415Error {
    pub fn invalid_params(message: impl Into<String>) -> Self {
        Self::InvalidParams(message.into())
    }

    pub fn upstream(message: impl Into<String>) -> Self {
        Self::Upstream(message.into())
    }

    pub fn code(&self) -> i32 {
        match self {
            Self::InvalidCursor => JSONRPC_INVALID_CURSOR,
            Self::InvalidParams(_) => -32602,
            Self::Upstream(_) | Self::Closed => -32603,
        }
    }
}

impl From<anyhow::Error> for Sep3415Error {
    fn from(error: anyhow::Error) -> Self {
        error
            .downcast::<Self>()
            .unwrap_or_else(|error| Self::upstream(format!("{error:#}")))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub v: u8,
    pub ts_ms: u64,
    pub last_id: String,
}

#[derive(Clone)]
pub struct CursorCodec(Hmac<Sha256>);

const CURSOR_VERSION: u8 = 1;
const MAX_CURSOR_LEN: usize = 16 * 1024;

impl CursorCodec {
    pub fn new(key: impl AsRef<[u8]>) -> anyhow::Result<Self> {
        let key = key.as_ref();
        anyhow::ensure!(
            key.len() >= 32,
            "cursor signing key must be at least 32 bytes"
        );
        // HMAC accepts every key length.
        Ok(Self(
            Hmac::new_from_slice(key).expect("HMAC accepts arbitrary keys"),
        ))
    }

    pub fn scoped(&self, scope: impl AsRef<[u8]>) -> Self {
        let mut mac = self.0.clone();
        mac.update(b"feno.cursor.scope\0");
        mac.update(scope.as_ref());
        Self(Hmac::new_from_slice(&mac.finalize().into_bytes()).expect("valid derived key"))
    }

    /// Encodes `base64url(payload).base64url(HMAC-SHA256)` without padding.
    pub fn encode(&self, ts_ms: u64, last_id: &str) -> Result<String, Sep3415Error> {
        let payload = serde_json::to_vec(&Cursor {
            v: CURSOR_VERSION,
            ts_ms,
            last_id: last_id.to_owned(),
        })
        .map_err(|error| Sep3415Error::upstream(error.to_string()))?;
        let encoded = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(&payload),
            URL_SAFE_NO_PAD.encode(self.mac(&payload).finalize().into_bytes())
        );
        if encoded.len() > MAX_CURSOR_LEN {
            return Err(Sep3415Error::InvalidCursor);
        }
        Ok(encoded)
    }

    pub fn decode(&self, encoded: &str) -> Result<Cursor, Sep3415Error> {
        if encoded.len() > MAX_CURSOR_LEN {
            return Err(Sep3415Error::InvalidCursor);
        }
        let invalid = |_| Sep3415Error::InvalidCursor;
        let (payload, signature) = encoded.split_once('.').ok_or(Sep3415Error::InvalidCursor)?;
        let payload = URL_SAFE_NO_PAD.decode(payload).map_err(invalid)?;
        let signature = URL_SAFE_NO_PAD.decode(signature).map_err(invalid)?;
        self.mac(&payload)
            .verify_slice(&signature)
            .map_err(|_| Sep3415Error::InvalidCursor)?;
        let cursor: Cursor =
            serde_json::from_slice(&payload).map_err(|_| Sep3415Error::InvalidCursor)?;
        if cursor.v != CURSOR_VERSION {
            return Err(Sep3415Error::InvalidCursor);
        }
        Ok(cursor)
    }

    fn mac(&self, payload: &[u8]) -> Hmac<Sha256> {
        let mut mac = self.0.clone();
        mac.update(b"feno.cursor.payload\0");
        mac.update(payload);
        mac
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64
}

pub(crate) enum StreamUpdate {
    Active(String),
    Occurrence(EventOccurrence, bool),
}

#[derive(Clone)]
pub struct EventStreamSink(pub(crate) mpsc::Sender<StreamUpdate>);

impl EventStreamSink {
    pub async fn active(&self, cursor: impl Into<String>) -> Result<(), Sep3415Error> {
        let cursor = cursor.into();
        if cursor.is_empty() {
            return Err(Sep3415Error::upstream("empty stream watermark"));
        }
        self.send(StreamUpdate::Active(cursor)).await
    }

    pub async fn emit(
        &self,
        occurrence: EventOccurrence,
        truncated: bool,
    ) -> Result<(), Sep3415Error> {
        self.send(StreamUpdate::Occurrence(occurrence, truncated))
            .await
    }

    pub async fn closed(&self) {
        self.0.closed().await;
    }

    async fn send(&self, update: StreamUpdate) -> Result<(), Sep3415Error> {
        self.0.send(update).await.map_err(|_| Sep3415Error::Closed)
    }
}

#[async_trait]
pub trait Sep3415EventSource: Send + Sync + 'static {
    fn descriptors(&self) -> Vec<EventDescriptor>;

    /// Retain current occurrences returned by a cursorless poll, including for
    /// the default poll-backed stream. By default, bootstrap only sets a watermark.
    fn emit_bootstrap_events(&self) -> bool {
        false
    }

    /// On bootstrap, return a nonempty watermark. Sources that opt in via
    /// [`Self::emit_bootstrap_events`] may also return current occurrences.
    async fn poll_events(
        &self,
        event_name: &str,
        arguments: &Value,
        cursor: Option<&str>,
        max_age_ms: Option<u64>,
        limit: usize,
    ) -> Result<EventsPollPage, Sep3415Error>;

    /// By default, polls upstream and converts pages to an ordered notification stream.
    async fn stream_events(
        &self,
        event_name: &str,
        arguments: &Value,
        cursor: Option<&str>,
        max_age_ms: Option<u64>,
        sink: EventStreamSink,
    ) -> Result<(), Sep3415Error> {
        let emit_bootstrap_events = self.emit_bootstrap_events();
        let mut cursor = cursor.map(str::to_owned);
        let mut idle_ms = 1_000_u64;
        let mut first = true;
        loop {
            let page = self
                .poll_events(
                    event_name,
                    arguments,
                    cursor.as_deref(),
                    max_age_ms,
                    DEFAULT_LIMIT,
                )
                .await?
                .checked(cursor.as_deref(), emit_bootstrap_events)?;
            if first && let Some(previous) = &cursor {
                sink.active(previous.clone()).await?;
            }
            first = false;
            let idle = page.events.is_empty();
            let mut truncated = page.truncated;
            for occurrence in page.events {
                sink.emit(occurrence, truncated).await?;
                truncated = false;
            }
            if let Some(next) = page.cursor
                && cursor.as_deref() != Some(next.as_str())
            {
                sink.active(next.clone()).await?;
                cursor = Some(next);
            }
            if !page.has_more {
                // Honor upstream pacing, with fallbacks for empty and busy pages.
                let delay = page
                    .next_poll_ms
                    .unwrap_or(if idle { idle_ms } else { 1_000 });
                tokio::time::sleep(Duration::from_millis(delay.clamp(250, 86_400_000))).await;
                idle_ms = if idle {
                    (idle_ms * 2).min(30_000)
                } else {
                    1_000
                };
            }
        }
    }
}

impl EventsPollPage {
    pub(crate) fn checked(
        mut self,
        previous: Option<&str>,
        emit_bootstrap_events: bool,
    ) -> Result<Self, Sep3415Error> {
        let next = self.cursor.as_deref();
        if next == Some("") {
            return Err(Sep3415Error::upstream("empty poll watermark"));
        }
        if previous.is_none() {
            if next.is_none() {
                return Err(Sep3415Error::upstream(
                    "bootstrap did not supply a watermark",
                ));
            }
            if !emit_bootstrap_events {
                self.events.clear();
                self.has_more = false;
                self.truncated = false;
            }
        } else if self.has_more && (next.is_none() || next == previous) {
            return Err(Sep3415Error::upstream(
                "paged poll did not advance its cursor",
            ));
        }
        Ok(self)
    }
}
