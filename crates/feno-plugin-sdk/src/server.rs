use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use anyhow::{Context, Result, anyhow, ensure};
use rmcp::{
    model::{
        CallToolResult, ClientJsonRpcMessage, ClientNotification, ClientRequest, ContentBlock,
        CustomNotification, CustomResult, DiscoverResult, ErrorCode, ErrorData, GetMeta,
        Implementation, InitializeResult, ProtocolVersion, RequestId, ServerCapabilities,
        ServerJsonRpcMessage, ServerNotification, ServerResult,
    },
    transport::{Transport, async_rw::AsyncRwTransport},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::mpsc,
    task::{AbortHandle, JoinSet},
    time::{Instant, MissedTickBehavior},
};

use crate::{
    ToolPlugin,
    chat::{self, ChatInboundEmitter, FenoChatPlugin},
    events::{
        DEFAULT_LIMIT, EventDescriptor, EventStreamSink, EventsActiveNotificationParams,
        EventsListParams, EventsListResult, EventsOccurrenceNotificationParams, EventsPollParams,
        EventsStreamParams, HEARTBEAT, MCP_EVENTS_EXTENSION_ID, METHOD_EVENTS_LIST,
        METHOD_EVENTS_POLL, METHOD_EVENTS_STREAM, McpEventDeliveryMode, NOTIFICATION_EVENTS_ACTIVE,
        NOTIFICATION_EVENTS_EVENT, Sep3415Error, Sep3415EventSource, StreamUpdate,
    },
    redact_secrets,
};

const MAX_IN_FLIGHT: usize = 256;
const QUEUE_SIZE: usize = 64;

#[derive(Default)]
pub(crate) struct Plugins {
    chat: Option<Arc<dyn FenoChatPlugin>>,
    tools: Option<Arc<dyn ToolPlugin>>,
    events: Option<Arc<dyn Sep3415EventSource>>,
}

impl Plugins {
    pub(crate) fn chat(plugin: impl FenoChatPlugin) -> Self {
        Self {
            chat: Some(Arc::new(plugin)),
            ..Self::default()
        }
    }

    pub(crate) fn tools(plugin: impl ToolPlugin) -> Self {
        Self {
            tools: Some(Arc::new(plugin)),
            ..Self::default()
        }
    }

    pub(crate) fn events(source: impl Sep3415EventSource) -> Self {
        Self {
            events: Some(Arc::new(source)),
            ..Self::default()
        }
    }

    pub(crate) fn tools_events(plugin: impl ToolPlugin + Sep3415EventSource) -> Self {
        let plugin = Arc::new(plugin);
        Self {
            tools: Some(plugin.clone()),
            events: Some(plugin),
            ..Self::default()
        }
    }

    pub(crate) fn tool_definitions(&self) -> Vec<Value> {
        if let Some(plugin) = &self.chat {
            let mut tools = chat::tools();
            tools.extend(plugin.tools());
            tools
        } else {
            self.tools
                .as_ref()
                .map_or_else(Vec::new, |plugin| plugin.tools())
        }
    }
}

#[derive(Clone)]
pub(crate) struct Output(mpsc::Sender<ServerJsonRpcMessage>);

impl Output {
    async fn send(&self, message: ServerJsonRpcMessage) -> Result<()> {
        self.0
            .send(message)
            .await
            .map_err(|_| anyhow!("stdio closed"))
    }

    pub(crate) async fn notify(&self, method: &str, params: impl Serialize) -> Result<()> {
        let notification = CustomNotification::new(method, Some(serde_json::to_value(params)?));
        self.send(ServerJsonRpcMessage::notification(
            ServerNotification::CustomNotification(notification),
        ))
        .await
    }

    pub(crate) async fn closed(&self) {
        self.0.closed().await;
    }
}

struct Server {
    plugins: Plugins,
    tool_definitions: Vec<Value>,
    tool_names: HashSet<String>,
    descriptors: Vec<EventDescriptor>,
    capabilities: ServerCapabilities,
    identity: Implementation,
}

impl Server {
    fn new(plugins: Plugins) -> Result<Self> {
        let tool_definitions = plugins.tool_definitions();
        let mut tool_names = HashSet::new();
        let mut reserved = if plugins.chat.is_some() { 4 } else { 0 };
        for tool in &tool_definitions {
            let model: rmcp::model::Tool =
                serde_json::from_value(tool.clone()).context("invalid MCP tool definition")?;
            let name = model.name.as_ref();
            ensure!(
                !name.is_empty() && name == name.trim(),
                "invalid MCP tool name"
            );
            if reserved > 0 {
                reserved -= 1;
            } else {
                ensure!(
                    !name.starts_with(chat::FENO_CHAT_TOOL_PREFIX),
                    "reserved tool: {name}"
                );
            }
            ensure!(tool_names.insert(name.to_owned()), "duplicate tool: {name}");
        }
        let descriptors = plugins
            .events
            .as_ref()
            .map_or_else(Vec::new, |source| source.descriptors());
        let mut event_names = HashSet::new();
        for descriptor in &descriptors {
            let name = &descriptor.name;
            ensure!(
                !name.is_empty() && name == name.trim(),
                "invalid event name"
            );
            ensure!(event_names.insert(name), "duplicate event: {name}");
            ensure!(
                !descriptor.delivery.contains(&McpEventDeliveryMode::Webhook),
                "stdio cannot advertise webhook delivery: {name}"
            );
        }
        let mut capabilities = ServerCapabilities::default();
        if plugins.tools.is_some() || plugins.chat.is_some() {
            capabilities.tools = Some(Default::default());
        }
        if plugins.events.is_some() {
            capabilities.extensions = Some(serde_json::from_value(
                json!({MCP_EVENTS_EXTENSION_ID: {}}),
            )?);
        }
        let name = std::env::current_exe().ok().and_then(|path| {
            path.file_name()
                .map(|name| name.to_string_lossy().into_owned())
        });
        Ok(Self {
            plugins,
            tool_definitions,
            tool_names,
            descriptors,
            capabilities,
            identity: Implementation::new(
                name.unwrap_or_else(|| "feno-plugin".into()),
                env!("CARGO_PKG_VERSION"),
            ),
        })
    }

    async fn dispatch(
        &self,
        request: ClientRequest,
        id: &RequestId,
        modern: bool,
        output: &Output,
        stream_id: u64,
    ) -> Result<ServerResult, ErrorData> {
        match request {
            ClientRequest::ListToolsRequest(request) => {
                if request.params.and_then(|params| params.cursor).is_some() {
                    return Err(invalid_params("tools/list does not paginate"));
                }
                let mut value = json!({"tools": self.tool_definitions});
                if modern {
                    value["resultType"] = json!("complete");
                    value["ttlMs"] = json!(0);
                    value["cacheScope"] = json!("private");
                }
                Ok(custom_result(value))
            }
            ClientRequest::CallToolRequest(request) => self.call_tool(request.params, modern).await,
            ClientRequest::CustomRequest(request) => {
                let params = request.params.unwrap_or_else(|| json!({}));
                match request.method.as_str() {
                    METHOD_EVENTS_LIST if self.plugins.events.is_some() => {
                        let params: EventsListParams = decode(params)?;
                        if params.cursor.is_some() {
                            return Err(invalid_params("events/list does not paginate"));
                        }
                        value_result(EventsListResult {
                            events: self.descriptors.clone(),
                            next_cursor: None,
                        })
                    }
                    METHOD_EVENTS_POLL if self.plugins.events.is_some() => {
                        value_result(self.poll(decode(params)?).await?)
                    }
                    METHOD_EVENTS_STREAM if self.plugins.events.is_some() => {
                        self.stream(decode(params)?, id.clone(), output, stream_id)
                            .await?;
                        // fenod uses the final result to remove the open subscription.
                        Ok(custom_result(json!({"eof": true})))
                    }
                    "tools/call" | "tools/list" => Err(invalid_params("malformed tool request")),
                    method => Err(method_not_found(method)),
                }
            }
            other => Err(method_not_found(other.method())),
        }
    }

    async fn call_tool(
        &self,
        params: rmcp::model::CallToolRequestParams,
        modern: bool,
    ) -> Result<ServerResult, ErrorData> {
        let name = params.name.as_ref();
        if !self.tool_names.contains(name) {
            return Err(invalid_params("unknown tool"));
        }
        let arguments = Value::Object(params.arguments.unwrap_or_default());
        let result = if let Some(plugin) = self.plugins.chat.as_deref() {
            match name {
                chat::TOOL_UPSERT_STATUS => {
                    encode_chat(plugin.upsert_status(decode(arguments)?).await)
                }
                chat::TOOL_PROMPT_APPROVAL => {
                    encode_chat(plugin.prompt_approval(decode(arguments)?).await)
                }
                chat::TOOL_FINISH_RUN => encode_chat(plugin.finish_run(decode(arguments)?).await),
                chat::TOOL_ACK_INPUT => encode_chat(plugin.ack_input(decode(arguments)?).await),
                _ => plugin.call(name, arguments).await,
            }
        } else {
            self.plugins
                .tools
                .as_ref()
                .expect("registered tool plugin")
                .call(name, arguments)
                .await
        };
        let mut result = match result {
            Ok(value) => CallToolResult::structured(value),
            Err(error) => CallToolResult::error(vec![ContentBlock::text(redact_secrets(
                &format!("{error:#}"),
            ))]),
        };
        if !modern {
            result.result_type = None;
        }
        Ok(ServerResult::CallToolResult(result))
    }

    fn check_event(
        &self,
        name: &str,
        arguments: &Value,
        mode: McpEventDeliveryMode,
    ) -> Result<(), ErrorData> {
        if !arguments.is_object() {
            return Err(invalid_params("event arguments must be an object"));
        }
        let Some(descriptor) = self
            .descriptors
            .iter()
            .find(|descriptor| descriptor.name == name)
        else {
            return Err(invalid_params("unknown event"));
        };
        if !descriptor.delivery.contains(&mode) {
            return Err(method_not_found(match mode {
                McpEventDeliveryMode::Push => METHOD_EVENTS_STREAM,
                McpEventDeliveryMode::Poll => METHOD_EVENTS_POLL,
                McpEventDeliveryMode::Webhook => "events/subscribe",
            }));
        }
        Ok(())
    }

    async fn poll(
        &self,
        params: EventsPollParams,
    ) -> Result<crate::events::EventsPollPage, ErrorData> {
        self.check_event(&params.name, &params.arguments, McpEventDeliveryMode::Poll)?;
        let limit = params.limit.map_or(DEFAULT_LIMIT, |limit| limit as usize);
        if limit == 0 {
            return Err(invalid_params("limit must be positive"));
        }
        let cursor = params.cursor.as_deref();
        let source = self.plugins.events.as_ref().expect("event source");
        let page = source
            .poll_events(
                &params.name,
                &params.arguments,
                cursor,
                max_age(params.max_age_ms)?,
                limit,
            )
            .await
            .and_then(|page| page.checked(cursor, source.emit_bootstrap_events()))
            .map_err(event_error)?;
        if page.events.len() > limit || page.events.iter().any(|event| event.name != params.name) {
            return Err(event_error(Sep3415Error::upstream(
                "event source returned an invalid page",
            )));
        }
        Ok(page)
    }

    async fn stream(
        &self,
        params: EventsStreamParams,
        id: RequestId,
        output: &Output,
        stream_id: u64,
    ) -> Result<(), ErrorData> {
        self.check_event(&params.name, &params.arguments, McpEventDeliveryMode::Push)?;
        let max_age_ms = max_age(params.max_age_ms)?;
        let subscription_id = format!("stdio-{stream_id}");
        let (tx, mut updates) = mpsc::channel(QUEUE_SIZE);
        let source = self.plugins.events.as_ref().expect("event source");
        let producer = source.stream_events(
            &params.name,
            &params.arguments,
            params.cursor.as_deref(),
            max_age_ms,
            EventStreamSink(tx),
        );
        tokio::pin!(producer);
        let mut heartbeat = tokio::time::interval_at(Instant::now() + HEARTBEAT, HEARTBEAT);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut completion = None;
        let mut updates_done = false;
        let mut cursor = None;
        let mut started = false;
        loop {
            let update = tokio::select! {
                result = &mut producer, if completion.is_none() => {
                    // Drain notifications already emitted by the source before reporting closure.
                    completion = Some(result);
                    updates.close();
                    continue;
                }
                update = updates.recv(), if !updates_done || completion.is_some() => update,
                _ = heartbeat.tick() => {
                    let Some(cursor) = &cursor else { continue };
                    Some(StreamUpdate::Active(String::clone(cursor)))
                }
            };
            let Some(update) = update else {
                if let Some(result) = completion {
                    return result.map_err(event_error);
                }
                // The source dropped its sink but may still have a final error to return.
                updates_done = true;
                continue;
            };
            if !started {
                output
                    .send(ServerJsonRpcMessage::response(
                        custom_result(json!({"subscriptionId": subscription_id})),
                        id.clone(),
                    ))
                    .await
                    .map_err(output_error)?;
                started = true;
            }
            match update {
                StreamUpdate::Active(watermark) => {
                    output
                        .notify(
                            NOTIFICATION_EVENTS_ACTIVE,
                            EventsActiveNotificationParams {
                                cursor: watermark.clone(),
                                subscription_id: Some(subscription_id.clone()),
                                name: Some(params.name.clone()),
                            },
                        )
                        .await
                        .map_err(output_error)?;
                    cursor = Some(watermark);
                    heartbeat.reset();
                }
                StreamUpdate::Occurrence(occurrence, truncated) => {
                    if occurrence.name != params.name {
                        return Err(event_error(Sep3415Error::upstream(
                            "occurrence name does not match stream",
                        )));
                    }
                    if let Some(watermark) = &occurrence.cursor
                        && !watermark.is_empty()
                    {
                        cursor = Some(watermark.clone());
                    }
                    output
                        .notify(
                            NOTIFICATION_EVENTS_EVENT,
                            EventsOccurrenceNotificationParams {
                                occurrence,
                                truncated,
                                subscription_id: Some(subscription_id.clone()),
                            },
                        )
                        .await
                        .map_err(output_error)?;
                }
            }
        }
    }
}

fn encode_chat(result: Result<impl Serialize>) -> Result<Value> {
    Ok(serde_json::to_value(result?)?)
}

fn decode<T: DeserializeOwned>(params: Value) -> Result<T, ErrorData> {
    serde_json::from_value(params)
        .map_err(|error| invalid_params(redact_secrets(&error.to_string())))
}

fn invalid_params(message: impl Into<std::borrow::Cow<'static, str>>) -> ErrorData {
    ErrorData::invalid_params(message, None)
}

fn method_not_found(method: &str) -> ErrorData {
    ErrorData::new(
        ErrorCode::METHOD_NOT_FOUND,
        format!("unsupported method: {}", redact_secrets(method)),
        None,
    )
}

fn output_error(_error: anyhow::Error) -> ErrorData {
    ErrorData::internal_error("stdio closed", None)
}

fn event_error(error: Sep3415Error) -> ErrorData {
    ErrorData::new(
        ErrorCode(error.code()),
        redact_secrets(&error.to_string()),
        None,
    )
}

fn max_age(value: Option<i64>) -> Result<Option<u64>, ErrorData> {
    value
        .map(u64::try_from)
        .transpose()
        .map_err(|_| invalid_params("maxAgeMs cannot be negative"))
}

fn value_result(value: impl Serialize) -> Result<ServerResult, ErrorData> {
    serde_json::to_value(value)
        .map(custom_result)
        .map_err(|_| ErrorData::internal_error("failed to encode result", None))
}

fn custom_result(value: Value) -> ServerResult {
    ServerResult::CustomResult(CustomResult::new(value))
}

pub(crate) async fn run(
    plugins: Plugins,
    read: impl AsyncRead + Send + Unpin,
    write: impl AsyncWrite + Send + Unpin + 'static,
) -> Result<()> {
    let server = Arc::new(Server::new(plugins)?);
    let mut transport = AsyncRwTransport::new_server(read, write);
    let (tx, mut outgoing) = mpsc::channel(QUEUE_SIZE);
    let output = Output(tx);
    let versions = [
        ProtocolVersion::V_2026_07_28,
        ProtocolVersion::V_2025_11_25,
        ProtocolVersion::V_2025_06_18,
        ProtocolVersion::V_2025_03_26,
        ProtocolVersion::V_2024_11_05,
    ];
    let mut initialized = false;
    let mut started_chat = false;
    let mut jobs = JoinSet::new();
    let mut pending: HashMap<RequestId, AbortHandle> = HashMap::new();
    let mut stream_id = 0;
    loop {
        tokio::select! {
            Some(frame) = outgoing.recv() => transport.send(frame).await?,
            Some(job) = jobs.join_next(), if !jobs.is_empty() => {
                match job {
                    Ok(Some(id)) => { pending.remove(&id); }
                    Ok(None) => {}
                    Err(error) => {
                        let id = pending.iter().find(|(_, handle)| handle.id() == error.id())
                            .map(|(id, _)| id.clone());
                        if let Some(id) = id {
                            pending.remove(&id);
                            if error.is_panic() {
                                transport.send(ServerJsonRpcMessage::error(
                                    ErrorData::internal_error("plugin request panicked", None), Some(id),
                                )).await?;
                            }
                        }
                    }
                }
            }
            frame = transport.receive() => {
                let Some(frame) = frame else { break };
                match frame {
                    ClientJsonRpcMessage::Request(frame) => {
                        let id = frame.id;
                        let request = frame.request;
                        if pending.contains_key(&id) {
                            continue;
                        }
                        let requested_version = request.get_meta().protocol_version();
                        if let Some(version) = &requested_version
                            && !versions.contains(version)
                            && !matches!(request, ClientRequest::InitializeRequest(_))
                        {
                            transport.send(ServerJsonRpcMessage::error(
                                ErrorData::unsupported_protocol_version(version.clone(), &versions), Some(id),
                            )).await?;
                            continue;
                        }
                        match request {
                            ClientRequest::InitializeRequest(request) => {
                                let version = request.params.protocol_version;
                                let version = if versions[1..].contains(&version) {
                                    version
                                } else {
                                    // initialize belongs to the pre-stateless MCP lifecycle.
                                    ProtocolVersion::V_2025_11_25
                                };
                                let result = InitializeResult::new(server.capabilities.clone())
                                    .with_protocol_version(version)
                                    .with_server_info(server.identity.clone());
                                transport.send(ServerJsonRpcMessage::response(
                                    ServerResult::InitializeResult(result), id,
                                )).await?;
                                initialized = true;
                            }
                            ClientRequest::DiscoverRequest(_) => {
                                let result = DiscoverResult::new(versions.to_vec(), server.capabilities.clone())
                                    .with_server_info(server.identity.clone());
                                transport.send(ServerJsonRpcMessage::response(
                                    ServerResult::DiscoverResult(result), id,
                                )).await?;
                                start_chat(&server, &output, &mut jobs, &mut started_chat);
                            }
                            ClientRequest::PingRequest(_) => {
                                transport.send(ServerJsonRpcMessage::response(ServerResult::empty(()), id)).await?;
                            }
                            request => {
                                let modern = requested_version.as_ref() == Some(&ProtocolVersion::V_2026_07_28);
                                if !initialized && modern {
                                    start_chat(&server, &output, &mut jobs, &mut started_chat);
                                }
                                if pending.len() >= MAX_IN_FLIGHT {
                                    transport.send(ServerJsonRpcMessage::error(
                                        ErrorData::new(ErrorCode(-32000), "server is busy", None), Some(id),
                                    )).await?;
                                    continue;
                                }
                                stream_id += 1;
                                let sequence = stream_id;
                                let server = server.clone();
                                let output = output.clone();
                                let request_id = id.clone();
                                let handle = jobs.spawn(async move {
                                    let response = match server.dispatch(request, &request_id, modern, &output, sequence).await {
                                        Ok(result) => ServerJsonRpcMessage::response(result, request_id.clone()),
                                        Err(error) => ServerJsonRpcMessage::error(error, Some(request_id.clone())),
                                    };
                                    let _ = output.send(response).await;
                                    Some(request_id)
                                });
                                pending.insert(id, handle);
                            }
                        }
                    }
                    ClientJsonRpcMessage::Notification(frame) => match frame.notification {
                        ClientNotification::InitializedNotification(_) if initialized => {
                            start_chat(&server, &output, &mut jobs, &mut started_chat);
                        }
                        ClientNotification::CancelledNotification(notification) => {
                            if let Some(handle) = notification.params.request_id
                                .as_ref().and_then(|id| pending.get(id))
                            {
                                handle.abort();
                            }
                        }
                        _ => {}
                    },
                    _ => {}
                }
            }
        }
    }
    outgoing.close();
    jobs.shutdown().await;
    transport.close().await?;
    Ok(())
}

fn start_chat(
    server: &Server,
    output: &Output,
    jobs: &mut JoinSet<Option<RequestId>>,
    started: &mut bool,
) {
    if !*started && let Some(plugin) = &server.plugins.chat {
        *started = true;
        let plugin = plugin.clone();
        let emitter = ChatInboundEmitter(output.clone());
        jobs.spawn(async move {
            if let Err(error) = plugin.start_listener(emitter).await {
                tracing::error!(error = %redact_secrets(&format!("{error:#}")), "chat listener failed to start");
            }
            None
        });
    }
}
