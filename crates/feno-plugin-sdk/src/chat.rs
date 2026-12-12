//! WP-8 ChatOps wire types and listener interface.

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use schemars::{JsonSchema, schema_for};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::server::Output;

pub const FENO_CHAT_TOOL_PREFIX: &str = "feno_chat.";
pub const TOOL_UPSERT_STATUS: &str = "feno_chat.upsert_status";
pub const TOOL_PROMPT_APPROVAL: &str = "feno_chat.prompt_approval";
pub const TOOL_FINISH_RUN: &str = "feno_chat.finish_run";
pub const TOOL_ACK_INPUT: &str = "feno_chat.ack_input";
pub const METHOD_CHAT_INBOUND_NOTIFICATION: &str = "notifications/feno.chat.inbound";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunMode {
    Mutating,
    Readonly,
}

impl RunMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Mutating => "mutating",
            Self::Readonly => "readonly",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct UpsertStatusArgs {
    pub channel_id: String,
    pub thread_id: Option<String>,
    pub status_msg_id: Option<String>,
    pub run_id: String,
    pub short_code: String,
    pub agent_id: String,
    pub mode: RunMode,
    pub state: String,
    pub goal: String,
    pub step_current: i64,
    pub step_budget: usize,
    pub active_tool: Option<String>,
    pub cache_hit_pct: u8,
    pub show_cancel_button: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct UpsertStatusResult {
    pub thread_id: String,
    pub status_msg_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PromptApprovalArgs {
    pub channel_id: String,
    pub thread_id: Option<String>,
    pub run_id: String,
    pub short_code: String,
    pub approval_id: String,
    pub agent_id: String,
    pub tool_name: String,
    pub tool_args_preview: String,
    pub risk_summary: String,
    pub diff_preview: Option<String>,
    #[serde(default)]
    pub mention_actor_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MessageIdResult {
    pub message_id: String,
}

impl MessageIdResult {
    pub fn new(message_id: impl Into<String>) -> Self {
        Self {
            message_id: message_id.into(),
        }
    }
}

pub type PromptApprovalResult = MessageIdResult;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FinishRunArgs {
    pub channel_id: String,
    pub thread_id: Option<String>,
    pub status_msg_id: Option<String>,
    pub run_id: String,
    pub short_code: String,
    pub agent_id: String,
    pub state: String,
    pub summary_markdown: String,
}

/// The host also accepts finish responses that omit the message ID.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FinishRunResult {
    #[serde(default)]
    pub message_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AckInputArgs {
    pub channel_id: String,
    pub message_id: String,
    pub reaction: String,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AckResult {
    #[serde(default = "default_true")]
    pub ok: bool,
}

impl Default for AckResult {
    fn default() -> Self {
        Self { ok: true }
    }
}

pub type AckInputResult = AckResult;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InboundChatAction {
    Trigger {
        #[serde(default)]
        agent_id: Option<String>,
        #[serde(default)]
        mode: Option<RunMode>,
        prompt: String,
    },
    ThreadMessage {
        text: String,
    },
    ApprovalDecision {
        approval_id: String,
        approved: bool,
        #[serde(default)]
        note: Option<String>,
    },
    CancelRun {
        run_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct InboundChatParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
    pub actor_id: String,
    pub channel_id: String,
    #[serde(default)]
    pub thread_id: Option<String>,
    pub source_msg_id: String,
    #[serde(default)]
    pub reply_to_msg_id: Option<String>,
    pub action: InboundChatAction,
}

pub type InboundChatNotificationParams = InboundChatParams;

#[derive(Clone)]
pub struct ChatInboundEmitter(pub(crate) Output);

impl ChatInboundEmitter {
    /// Queue one complete inbound notification on the same output as tool responses.
    pub async fn emit(&self, params: InboundChatParams) -> Result<()> {
        self.0
            .notify(METHOD_CHAT_INBOUND_NOTIFICATION, params)
            .await
    }

    pub async fn closed(&self) {
        self.0.closed().await;
    }
}

#[async_trait]
pub trait FenoChatPlugin: Send + Sync + 'static {
    /// Invoked once after negotiation; spawn the platform loop and return.
    async fn start_listener(&self, emitter: ChatInboundEmitter) -> Result<()>;
    async fn upsert_status(&self, req: UpsertStatusArgs) -> Result<UpsertStatusResult>;
    async fn prompt_approval(&self, req: PromptApprovalArgs) -> Result<MessageIdResult>;
    async fn finish_run(&self, req: FinishRunArgs) -> Result<MessageIdResult>;
    async fn ack_input(&self, req: AckInputArgs) -> Result<AckResult>;

    /// Optional MCP tools beyond the four reserved ChatOps tools.
    fn tools(&self) -> Vec<Value> {
        Vec::new()
    }

    async fn call(&self, name: &str, _arguments: Value) -> Result<Value> {
        Err(anyhow!("unknown tool '{name}'"))
    }
}

/// The four reserved tool definitions, usable without constructing a plugin.
pub fn tools() -> Vec<Value> {
    fn definition<T: JsonSchema>(name: &str, description: &str) -> Value {
        let mut schema = schema_for!(T).to_value();
        schema
            .as_object_mut()
            .expect("struct schema")
            .remove("$schema");
        json!({"name": name, "description": description, "inputSchema": schema})
    }
    vec![
        definition::<UpsertStatusArgs>(TOOL_UPSERT_STATUS, "Post or update the run status"),
        definition::<PromptApprovalArgs>(TOOL_PROMPT_APPROVAL, "Prompt for tool approval"),
        definition::<FinishRunArgs>(TOOL_FINISH_RUN, "Post the final run summary"),
        definition::<AckInputArgs>(TOOL_ACK_INPUT, "Acknowledge an inbound message"),
    ]
}
