//! Localhost HTTP/WebSocket transport for the Matrix bridge adapter.

use std::{
    collections::HashMap,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    extract::Request,
    extract::{
        DefaultBodyLimit, FromRequestParts, Multipart, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode, request::Parts},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use inline_client::{
    AuthStartRequest, AuthVerifyRequest, ChatParticipantsRequest, ClientCommandError,
    ClientErrorCategory, ClientEvent, ClientRequestError, ClientStatus, ConnectRequest,
    CreateDmRequest, CreateReplyThreadRequest, CreateThreadRequest, DeleteMessageRequest,
    DialogsRequest, EditMessageRequest, HistoryRequest, InlineClient, PinMessageRequest,
    ReactRequest, ReadRequest, ReplyThreadAnchorRequest, SearchUsersRequest, SendTextRequest,
    SpaceMembersRequest, TypingRequest, UploadRequest, UsersRequest,
};
use inline_protocol::proto;
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{Mutex as AsyncMutex, broadcast},
    task::JoinHandle,
};

use crate::event_store::{AdapterEventStore, AdapterEventStoreError};
use crate::protocol::{
    AcknowledgeMessageRequest, AutoDeletePeriod, ChatStateRequest, ChatSummariesRequest,
    ClearHistoryRequest, MessageAck, MessageAcksRequest, MessageAcksResult, PROTOCOL_VERSION,
    PressButtonRequest, PressButtonResult, ProtocolInfo, ReplyThread, SidecarCommand, SidecarError,
    SidecarEventEnvelope, SidecarHealth, SidecarRequest, SidecarRequestId, SidecarResponse,
    SidecarResult, SidecarStatus,
};

const SIDECAR_UPLOAD_BODY_LIMIT_BYTES: usize = 101 * 1024 * 1024;
// Matches maxEventBytes in the Go reader. The normal client delivery
// page budget is also 8 MiB, but a single record can exceed it.
const EVENT_MESSAGE_LIMIT: usize = 8 * 1024 * 1024;
const SESSION_NAMESPACE_HEADER: &str = "x-inline-session-namespace";

/// Async factory used by production adapters to lazily create one native
/// client runtime per account namespace.
pub type AdapterClientFactory = Arc<
    dyn Fn(
            String,
        )
            -> Pin<Box<dyn Future<Output = Result<AdapterClientRegistration, String>> + Send>>
        + Send
        + Sync,
>;

/// A lazily constructed account client and whether its durable session should
/// be resumed after the adapter attaches the lossless event collector.
#[derive(Clone, Debug)]
pub struct AdapterClientRegistration {
    /// Isolated native client handle for one account namespace.
    pub client: InlineClient,
    /// Whether a durable session existed when the client was opened.
    pub resume_stored_session: bool,
}

/// Shared HTTP adapter state.
#[derive(Clone)]
pub struct AdapterHttpState {
    clients: Arc<StdMutex<HashMap<String, InlineClient>>>,
    client_creation_lock: Arc<AsyncMutex<()>>,
    client_factory: Option<AdapterClientFactory>,
    default_namespace: Option<String>,
    request_sequence: Arc<AtomicU64>,
    event_store: AdapterEventStore,
    events: broadcast::Sender<SidecarEventEnvelope>,
    event_collectors: Arc<StdMutex<HashMap<String, JoinHandle<()>>>>,
}

impl std::fmt::Debug for AdapterHttpState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AdapterHttpState")
            .field(
                "client_count",
                &self.clients.lock().expect("adapter clients poisoned").len(),
            )
            .field("has_client_factory", &self.client_factory.is_some())
            .field("has_default_namespace", &self.default_namespace.is_some())
            .field("event_store", &self.event_store)
            .finish_non_exhaustive()
    }
}

impl AdapterHttpState {
    /// Creates HTTP adapter state for a client handle.
    pub fn new(client: InlineClient) -> Self {
        let event_store = AdapterEventStore::open_in_memory("test")
            .expect("in-memory adapter event store should open");
        Self::with_event_store(client, event_store)
    }

    /// Creates HTTP adapter state with a durable event replay store.
    pub fn with_event_store(client: InlineClient, event_store: AdapterEventStore) -> Self {
        let (events, _) = broadcast::channel(256);
        let namespace = event_store
            .active_namespace()
            .unwrap_or_else(|_| "test".to_owned());
        let clients = HashMap::from([(namespace.clone(), client.clone())]);
        let state = Self {
            clients: Arc::new(StdMutex::new(clients)),
            client_creation_lock: Arc::new(AsyncMutex::new(())),
            client_factory: None,
            default_namespace: Some(namespace.clone()),
            request_sequence: Arc::new(AtomicU64::new(0)),
            event_store,
            events,
            event_collectors: Arc::new(StdMutex::new(HashMap::new())),
        };
        state.start_event_collector(namespace, client);
        state
    }

    /// Creates shared HTTP state that lazily resolves isolated native clients
    /// by the session namespace request header.
    pub fn with_client_factory(
        event_store: AdapterEventStore,
        client_factory: AdapterClientFactory,
    ) -> Self {
        let (events, _) = broadcast::channel(256);
        Self {
            clients: Arc::new(StdMutex::new(HashMap::new())),
            client_creation_lock: Arc::new(AsyncMutex::new(())),
            client_factory: Some(client_factory),
            default_namespace: None,
            request_sequence: Arc::new(AtomicU64::new(0)),
            event_store,
            events,
            event_collectors: Arc::new(StdMutex::new(HashMap::new())),
        }
    }

    fn start_event_collector(&self, namespace: String, client: InlineClient) {
        let mut lossless_events = client
            .take_lossless_events()
            .expect("adapter must be the sole lossless inline-client event consumer");
        let mut best_effort_events = client.subscribe();
        let event_store = self.event_store.clone();
        let events = self.events.clone();
        let collector_namespace = namespace.clone();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    lossless = lossless_events.recv_delivery() => {
                        let Some(delivery) = lossless else { break };
                        let envelope = loop {
                            match event_store.append_for_namespace_delivery(
                                &collector_namespace,
                                delivery.delivery_id(),
                                delivery.event().clone(),
                            ) {
                                Ok(envelope) => break envelope,
                                Err(error) => {
                                    log::error!(
                                        "failed to persist lossless adapter event; retrying: {error}"
                                    );
                                    tokio::time::sleep(Duration::from_secs(1)).await;
                                }
                            }
                        };
                        loop {
                            match delivery.ack().await {
                                Ok(()) => break,
                                Err(error) => {
                                    log::error!(
                                        "failed to acknowledge durable client event; retrying: {error}"
                                    );
                                    tokio::time::sleep(Duration::from_secs(1)).await;
                                }
                            }
                        }
                        if let Some(delivery_id) = delivery.delivery_id()
                            && let Err(error) = event_store.finalize_client_delivery(
                                &collector_namespace,
                                delivery_id,
                            )
                        {
                            log::warn!(
                                "failed to prune acknowledged client delivery receipt: {error}"
                            );
                        }
                        let _ = events.send(envelope);
                    }
                    best_effort = best_effort_events.recv() => {
                        match best_effort {
                            Ok(event) if event.reliability() == inline_client::EventReliability::BestEffort => {
                                match event_store.append_for_namespace(&collector_namespace, event) {
                                    Ok(envelope) => {
                                        let _ = events.send(envelope);
                                    }
                                    Err(error) => {
                                        log::debug!("dropping failed best-effort adapter event: {error}");
                                    }
                                }
                            }
                            Ok(_) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                                log::debug!(
                                    "adapter best-effort event subscriber lagged; skipped {skipped} transient events"
                                );
                                continue;
                            }
                        }
                    }
                }
            }
        });
        if let Some(previous) = self
            .event_collectors
            .lock()
            .expect("adapter event collectors poisoned")
            .insert(namespace, handle)
        {
            previous.abort();
        }
    }

    async fn client_for_namespace(&self, namespace: &str) -> Result<InlineClient, String> {
        let namespace = validate_session_namespace(namespace)?;
        if let Some(client) = self
            .clients
            .lock()
            .expect("adapter clients poisoned")
            .get(namespace)
            .cloned()
        {
            return Ok(client);
        }

        let _creation = self.client_creation_lock.lock().await;
        if let Some(client) = self
            .clients
            .lock()
            .expect("adapter clients poisoned")
            .get(namespace)
            .cloned()
        {
            return Ok(client);
        }
        let factory = self
            .client_factory
            .as_ref()
            .ok_or_else(|| format!("unknown Inline session namespace {namespace:?}"))?;
        let registration = factory(namespace.to_owned()).await?;
        let client = registration.client;
        self.clients
            .lock()
            .expect("adapter clients poisoned")
            .insert(namespace.to_owned(), client.clone());
        self.start_event_collector(namespace.to_owned(), client.clone());
        if registration.resume_stored_session
            && let Err(error) = client.resume_session().await
        {
            log::warn!("Inline account startup resume failed: {error}");
        }
        Ok(client)
    }

    async fn release_client(&self, namespace: &str, client: InlineClient) {
        if self.client_factory.is_none() {
            return;
        }
        let _creation = self.client_creation_lock.lock().await;
        self.clients
            .lock()
            .expect("adapter clients poisoned")
            .remove(namespace);
        if let Err(error) = client.shutdown().await {
            log::warn!("failed to shut down released Inline account runtime: {error}");
        }
        let collector = self
            .event_collectors
            .lock()
            .expect("adapter event collectors poisoned")
            .remove(namespace);
        if let Some(mut collector) = collector {
            match tokio::time::timeout(Duration::from_secs(5), &mut collector).await {
                Ok(Err(error)) if !error.is_cancelled() => {
                    log::warn!("released Inline account event collector failed: {error}");
                }
                Err(_) => {
                    log::warn!("released Inline account event collector did not stop; aborting");
                    collector.abort();
                    let _ = collector.await;
                }
                _ => {}
            }
        }
        if let Err(error) = self.event_store.remove_namespace(namespace) {
            log::error!("failed to remove released Inline account replay state: {error}");
        }
    }

    /// Returns the durable event replay store.
    pub fn event_store(&self) -> &AdapterEventStore {
        &self.event_store
    }

    /// Returns a live event subscription after durable persistence.
    pub fn subscribe_events(&self) -> broadcast::Receiver<SidecarEventEnvelope> {
        self.events.subscribe()
    }

    fn next_request_id(&self) -> SidecarRequestId {
        let sequence = self.request_sequence.fetch_add(1, Ordering::Relaxed) + 1;
        SidecarRequestId::try_new(format!("http-{sequence}"))
            .expect("generated request ID should be valid")
    }
}

fn validate_session_namespace(namespace: &str) -> Result<&str, String> {
    let namespace = namespace.trim();
    if namespace.is_empty() {
        return Err("Inline session namespace must not be empty".to_owned());
    }
    if namespace.len() > 128 {
        return Err("Inline session namespace is too long".to_owned());
    }
    if !namespace
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err("Inline session namespace contains unsupported characters".to_owned());
    }
    Ok(namespace)
}

#[derive(Clone, Debug)]
struct AdapterRequestClient(InlineClient);

#[derive(Clone, Debug)]
struct AdapterRequestNamespace(String);

fn request_namespace(
    headers: &HeaderMap,
    state: &AdapterHttpState,
) -> Result<String, (StatusCode, String)> {
    let namespace = headers
        .get(SESSION_NAMESPACE_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| state.default_namespace.clone())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "missing x-inline-session-namespace header".to_owned(),
            )
        })?;
    validate_session_namespace(&namespace).map_err(|error| (StatusCode::BAD_REQUEST, error))?;
    Ok(namespace)
}

impl FromRequestParts<AdapterHttpState> for AdapterRequestClient {
    type Rejection = (StatusCode, String);

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AdapterHttpState,
    ) -> Result<Self, Self::Rejection> {
        let namespace = request_namespace(&parts.headers, state)?;
        state
            .client_for_namespace(&namespace)
            .await
            .map(Self)
            .map_err(|error| (StatusCode::BAD_REQUEST, error))
    }
}

impl FromRequestParts<AdapterHttpState> for AdapterRequestNamespace {
    type Rejection = (StatusCode, String);

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AdapterHttpState,
    ) -> Result<Self, Self::Rejection> {
        let namespace = request_namespace(&parts.headers, state)?;
        state
            .client_for_namespace(&namespace)
            .await
            .map_err(|error| (StatusCode::BAD_REQUEST, error))?;
        Ok(Self(namespace))
    }
}

/// Builds the localhost sidecar router consumed by the Go bridge.
pub fn sidecar_router(client: InlineClient) -> Router {
    sidecar_router_with_state(AdapterHttpState::new(client))
}

/// Builds the localhost sidecar router with prestarted shared state.
pub fn sidecar_router_with_state(state: AdapterHttpState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/status", get(status))
        .route("/ws/events", get(events_ws))
        .route("/rpc", post(rpc))
        .route("/rpc/auth/start", post(rpc_auth_start))
        .route("/rpc/auth/verify", post(rpc_auth_verify))
        .route("/rpc/resume", post(rpc_resume))
        .route("/rpc/connect", post(rpc_connect))
        .route("/rpc/logout", post(rpc_logout))
        .route("/rpc/dialogs", post(rpc_dialogs))
        .route("/rpc/state/dialogs", post(rpc_cached_dialogs))
        .route("/rpc/state/account", get(rpc_account_state))
        .route(
            "/rpc/state/account/refresh",
            post(rpc_refresh_account_state),
        )
        .route("/rpc/users", post(rpc_users))
        .route("/rpc/users/search", post(rpc_search_users))
        .route("/rpc/spaces/members", post(rpc_space_members))
        .route("/rpc/chat/pins", post(rpc_chat_pins))
        .route("/rpc/state/chat", post(rpc_chat_state))
        .route("/rpc/state/chat/history", post(rpc_cached_history))
        .route("/rpc/history", post(rpc_history))
        .route("/rpc/chat/participants", post(rpc_chat_participants))
        .route("/rpc/chat/participants/add", post(rpc_add_chat_participant))
        .route(
            "/rpc/chat/participants/groups",
            post(rpc_participant_groups),
        )
        .route(
            "/rpc/chat/participants/remove",
            post(rpc_remove_chat_participant),
        )
        .route("/rpc/chat/info", post(rpc_update_chat_info))
        .route("/rpc/chat/clear-history", post(rpc_clear_history))
        .route("/rpc/chat/delete", post(rpc_delete_chat))
        .route("/rpc/chat/create-dm", post(rpc_create_dm))
        .route("/rpc/chat/create-thread", post(rpc_create_thread))
        .route(
            "/rpc/chat/create-reply-thread",
            post(rpc_create_reply_thread),
        )
        .route("/rpc/chats/summaries", post(rpc_chat_summaries))
        .route("/rpc/message/acks", post(rpc_message_acks))
        .route("/rpc/message/acknowledge", post(rpc_acknowledge_message))
        .route(
            "/rpc/chat/reply-thread-anchor",
            post(rpc_reply_thread_anchor),
        )
        .route("/rpc/send", post(rpc_send_text))
        .route("/rpc/send_text", post(rpc_send_text))
        .route("/rpc/edit", post(rpc_edit_message))
        .route("/rpc/message/press", post(rpc_press_button))
        .route("/rpc/delete", post(rpc_delete_message))
        .route("/rpc/pin", post(rpc_pin))
        .route("/rpc/react", post(rpc_react))
        .route("/rpc/read", post(rpc_read))
        .route("/rpc/marked-unread", post(rpc_set_marked_unread))
        .route(
            "/rpc/dialog/notifications",
            post(rpc_update_dialog_notifications),
        )
        .route("/rpc/dialog/pinned", post(rpc_set_dialog_pinned))
        .route("/rpc/dialog/archived", post(rpc_set_dialog_archived))
        .route("/rpc/typing", post(rpc_typing))
        .route("/rpc/events/ack", post(rpc_events_ack))
        .route("/rpc/upload", post(rpc_upload))
        .layer(DefaultBodyLimit::max(SIDECAR_UPLOAD_BODY_LIMIT_BYTES))
        .layer(middleware::from_fn(require_rpc_protocol))
        .with_state(state)
}

// Bare routes lack the versioned command envelope, so require an explicit
// version before namespace selection, body decoding, or native client work.
async fn require_rpc_protocol(request: Request, next: Next) -> Response {
    if request.uri().path().starts_with("/rpc/") {
        let version = request
            .headers()
            .get("x-inline-protocol-version")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u16>().ok());
        if version != Some(PROTOCOL_VERSION) {
            return (
                StatusCode::UPGRADE_REQUIRED,
                Json(SidecarResponse::error(
                    SidecarRequestId::try_new("http-protocol").expect("static request ID"),
                    SidecarError::new(
                        ClientErrorCategory::ProtocolMismatch,
                        format!("x-inline-protocol-version must be {PROTOCOL_VERSION}"),
                    ),
                )),
            )
                .into_response();
        }
    }
    next.run(request).await
}

/// Serves the localhost adapter router on an existing TCP listener.
pub async fn serve_adapter_http(
    listener: TcpListener,
    client: InlineClient,
) -> std::io::Result<()> {
    let local_addr = listener.local_addr().ok();
    if let Some(addr) = local_addr {
        log::info!("starting Matrix Inline adapter HTTP transport on {addr}");
    } else {
        log::info!("starting Matrix Inline adapter HTTP transport");
    }
    axum::serve(listener, sidecar_router(client)).await
}

/// Serves a prestarted adapter state on an existing TCP listener.
pub async fn serve_adapter_http_state(
    listener: TcpListener,
    state: AdapterHttpState,
) -> std::io::Result<()> {
    if let Ok(addr) = listener.local_addr() {
        log::info!("starting Matrix Inline adapter HTTP transport on {addr}");
    }
    axum::serve(listener, sidecar_router_with_state(state)).await
}

/// Binds and serves the localhost adapter router.
pub async fn bind_adapter_http(bind_addr: SocketAddr, client: InlineClient) -> std::io::Result<()> {
    let listener = TcpListener::bind(bind_addr).await?;
    serve_adapter_http(listener, client).await
}

/// Binds and serves a prestarted adapter HTTP state.
pub async fn bind_adapter_http_state(
    bind_addr: SocketAddr,
    state: AdapterHttpState,
) -> std::io::Result<()> {
    let listener = TcpListener::bind(bind_addr).await?;
    serve_adapter_http_state(listener, state).await
}

async fn health(State(state): State<AdapterHttpState>, headers: HeaderMap) -> Response {
    let requested_namespace = headers
        .get(SESSION_NAMESPACE_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let status = if let Some(namespace) = requested_namespace {
        match state.client_for_namespace(namespace).await {
            Ok(client) => client.status(),
            Err(error) => return (StatusCode::BAD_REQUEST, error).into_response(),
        }
    } else {
        let clients = state.clients.lock().expect("adapter clients poisoned");
        clients
            .values()
            .map(InlineClient::status)
            .find(|status| matches!(status, ClientStatus::Connected | ClientStatus::Reconnecting))
            .or_else(|| clients.values().next().map(InlineClient::status))
            .unwrap_or(ClientStatus::Disconnected)
    };
    let event_namespace = requested_namespace
        .map(ToOwned::to_owned)
        .or_else(|| state.event_store.active_namespace().ok())
        .unwrap_or_else(|| "default".to_owned());
    let event_generation = match state.event_store.generation(&event_namespace) {
        Ok(generation) => generation,
        Err(error) => {
            log::error!("failed to load adapter event generation: {error}");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    Json(SidecarHealth {
        ok: true,
        protocol: ProtocolInfo::current(),
        status,
        event_generation,
    })
    .into_response()
}

async fn status(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::Status).await
}

async fn rpc(
    State(state): State<AdapterHttpState>,
    headers: HeaderMap,
    Json(request): Json<SidecarRequest>,
) -> Response {
    // Resolve the envelope before lazily creating/resuming an account runtime.
    // An unsupported command version must never begin native session work.
    if request.protocol_version != PROTOCOL_VERSION {
        return protocol_mismatch_response(request.id, request.protocol_version);
    }
    let namespace = match request_namespace(&headers, &state) {
        Ok(namespace) => namespace,
        Err(error) => return error.into_response(),
    };
    let client = match state.client_for_namespace(&namespace).await {
        Ok(client) => client,
        Err(error) => return (StatusCode::BAD_REQUEST, error).into_response(),
    };
    dispatch_request(state, client, request).await
}

async fn rpc_auth_start(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<AuthStartRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::AuthStart(request)).await
}

async fn rpc_auth_verify(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<AuthVerifyRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::AuthVerify(request)).await
}

async fn rpc_resume(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::Resume).await
}

async fn rpc_connect(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<ConnectRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::Connect(Box::new(request))).await
}

async fn rpc_logout(
    AdapterRequestNamespace(namespace): AdapterRequestNamespace,
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
) -> Response {
    let request_id = state.next_request_id();
    match client.logout().await {
        Ok(()) => {
            state.release_client(&namespace, client).await;
            Json(SidecarResponse::ok(request_id, SidecarResult::Empty)).into_response()
        }
        Err(error) => request_error_response(request_id, error),
    }
}

async fn rpc_dialogs(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<DialogsRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::Dialogs(request)).await
}

async fn rpc_cached_dialogs(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<DialogsRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::CachedDialogs(request)).await
}

async fn rpc_account_state(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::AccountState).await
}

async fn rpc_refresh_account_state(
    State(state): State<AdapterHttpState>,
    AdapterRequestClient(client): AdapterRequestClient,
) -> Response {
    dispatch_command(state, client, SidecarCommand::RefreshAccountState).await
}

async fn rpc_users(
    State(state): State<AdapterHttpState>,
    AdapterRequestClient(client): AdapterRequestClient,
    Json(request): Json<UsersRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::Users(request)).await
}

async fn rpc_search_users(
    State(state): State<AdapterHttpState>,
    AdapterRequestClient(client): AdapterRequestClient,
    Json(request): Json<SearchUsersRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::SearchUsers(request)).await
}

async fn rpc_space_members(
    State(state): State<AdapterHttpState>,
    AdapterRequestClient(client): AdapterRequestClient,
    Json(request): Json<SpaceMembersRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::SpaceMembers(request)).await
}

async fn rpc_chat_state(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<ChatStateRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::ChatState(request)).await
}

async fn rpc_chat_pins(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<ChatStateRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::ChatPins(request)).await
}

async fn rpc_history(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<HistoryRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::History(request)).await
}

async fn rpc_cached_history(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<HistoryRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::CachedHistory(request)).await
}

async fn rpc_chat_participants(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<ChatParticipantsRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::ChatParticipants(request)).await
}

async fn rpc_add_chat_participant(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<inline_client::AddChatParticipantRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::AddChatParticipant(request)).await
}

async fn rpc_participant_groups(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<inline_client::RemoveChatParticipantRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::ParticipantGroups(request)).await
}

async fn rpc_remove_chat_participant(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<inline_client::RemoveChatParticipantRequest>,
) -> Response {
    dispatch_command(
        state,
        client,
        SidecarCommand::RemoveChatParticipant(request),
    )
    .await
}

async fn rpc_update_chat_info(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<inline_client::UpdateChatInfoRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::UpdateChatInfo(request)).await
}

async fn rpc_clear_history(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<ClearHistoryRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::ClearHistory(request)).await
}

async fn rpc_delete_chat(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<inline_client::DeleteChatRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::DeleteChat(request)).await
}

async fn rpc_create_dm(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<CreateDmRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::CreateDm(request)).await
}

async fn rpc_create_thread(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<CreateThreadRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::CreateThread(request)).await
}

async fn rpc_create_reply_thread(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<CreateReplyThreadRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::CreateReplyThread(request)).await
}

async fn rpc_chat_summaries(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<ChatSummariesRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::ChatSummaries(request)).await
}

async fn rpc_message_acks(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<MessageAcksRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::MessageAcks(request)).await
}

async fn rpc_acknowledge_message(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<AcknowledgeMessageRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::AcknowledgeMessage(request)).await
}

async fn rpc_reply_thread_anchor(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<ReplyThreadAnchorRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::ReplyThreadAnchor(request)).await
}

async fn rpc_send_text(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<SendTextRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::SendText(request)).await
}

async fn rpc_edit_message(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<EditMessageRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::EditMessage(request)).await
}

async fn rpc_press_button(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<PressButtonRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::PressButton(request)).await
}

async fn rpc_delete_message(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<DeleteMessageRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::DeleteMessage(request)).await
}

async fn rpc_pin(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<PinMessageRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::PinMessage(request)).await
}

async fn rpc_react(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<ReactRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::React(request)).await
}

async fn rpc_read(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<ReadRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::Read(request)).await
}

async fn rpc_set_marked_unread(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<inline_client::SetMarkedUnreadRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::SetMarkedUnread(request)).await
}

async fn rpc_set_dialog_pinned(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<inline_client::SetDialogPinnedRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::SetDialogPinned(request)).await
}

async fn rpc_set_dialog_archived(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<inline_client::SetDialogArchivedRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::SetDialogArchived(request)).await
}

async fn rpc_update_dialog_notifications(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<inline_client::UpdateDialogNotificationsRequest>,
) -> Response {
    dispatch_command(
        state,
        client,
        SidecarCommand::UpdateDialogNotifications(request),
    )
    .await
}

async fn rpc_typing(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    Json(request): Json<TypingRequest>,
) -> Response {
    dispatch_command(state, client, SidecarCommand::Typing(request)).await
}

async fn rpc_upload(
    AdapterRequestClient(client): AdapterRequestClient,
    State(state): State<AdapterHttpState>,
    mut multipart: Multipart,
) -> Response {
    let request_id = state.next_request_id();
    let mut metadata: Option<UploadRequest> = None;
    let mut bytes: Option<Vec<u8>> = None;
    let mut multipart_file_name: Option<String> = None;

    loop {
        let field = match multipart.next_field().await {
            Ok(Some(field)) => field,
            Ok(None) => break,
            Err(error) => {
                return upload_error_response(
                    request_id,
                    format!("invalid upload multipart body: {error}"),
                );
            }
        };
        let name = field.name().map(ToOwned::to_owned);
        match name.as_deref() {
            Some("metadata") => {
                let text = match field.text().await {
                    Ok(text) => text,
                    Err(error) => {
                        return upload_error_response(
                            request_id,
                            format!("invalid upload metadata field: {error}"),
                        );
                    }
                };
                match serde_json::from_str::<UploadRequest>(&text) {
                    Ok(request) => metadata = Some(request),
                    Err(error) => {
                        return upload_error_response(
                            request_id,
                            format!("decode upload metadata: {error}"),
                        );
                    }
                }
            }
            Some("file") => {
                multipart_file_name = field.file_name().map(ToOwned::to_owned);
                let data = match field.bytes().await {
                    Ok(data) => data,
                    Err(error) => {
                        return upload_error_response(
                            request_id,
                            format!("invalid upload file field: {error}"),
                        );
                    }
                };
                bytes = Some(data.to_vec());
            }
            Some(_) | None => {}
        }
    }

    let mut request = match metadata {
        Some(request) => request,
        None => return upload_error_response(request_id, "missing upload metadata field"),
    };
    if request.file_name.is_none() {
        request.file_name = multipart_file_name;
    }
    let bytes = match bytes {
        Some(bytes) if !bytes.is_empty() => bytes,
        Some(_) => return upload_error_response(request_id, "upload file field is empty"),
        None => return upload_error_response(request_id, "missing upload file field"),
    };

    match client.send_media(request, bytes).await {
        Ok(mutation) => Json(SidecarResponse::ok(
            request_id,
            SidecarResult::Message(mutation),
        ))
        .into_response(),
        Err(error) => request_error_response(request_id, error),
    }
}

async fn dispatch_command(
    state: AdapterHttpState,
    client: InlineClient,
    command: SidecarCommand,
) -> Response {
    let request = SidecarRequest::current(state.next_request_id(), command);
    dispatch_request(state, client, request).await
}

async fn dispatch_request(
    _state: AdapterHttpState,
    client: InlineClient,
    request: SidecarRequest,
) -> Response {
    let request_id = request.id.clone();
    if request.protocol_version != PROTOCOL_VERSION {
        return protocol_mismatch_response(request_id, request.protocol_version);
    }

    log::debug!("handling adapter command: {}", request.command.kind());
    match handle_command(&client, request.command).await {
        Ok(result) => Json(SidecarResponse::ok(request_id, result)).into_response(),
        Err(error) => request_error_response(request_id, error),
    }
}

fn protocol_mismatch_response(request_id: SidecarRequestId, version: u16) -> Response {
    log::warn!("adapter protocol mismatch: got {version}, expected {PROTOCOL_VERSION}");
    Json(SidecarResponse::error(
        request_id,
        SidecarError::new(
            ClientErrorCategory::ProtocolMismatch,
            format!("unsupported adapter protocol version {version}; expected {PROTOCOL_VERSION}"),
        ),
    ))
    .into_response()
}

fn chat_summaries(page: proto::GetChatsResult) -> SidecarResult {
    let chats = page
        .chats
        .iter()
        .map(|chat| AutoDeletePeriod {
            chat_id: chat.id,
            period: chat.auto_delete_period.unwrap_or_default(),
        })
        .collect();
    let threads = page
        .chats
        .into_iter()
        .filter_map(|chat| {
            Some(ReplyThread {
                anchor: inline_client::ReplyThreadAnchor {
                    chat_id: chat.id.into(),
                    parent_chat_id: chat.parent_chat_id?.into(),
                    parent_message_id: chat.parent_message_id?.into(),
                },
                last_message_id: chat.last_msg_id?,
            })
        })
        .collect();
    SidecarResult::ChatSummaries {
        chats,
        threads,
        next_after_chat_id: page.next_offset.map_or(0, |offset| offset.chat_id),
    }
}

fn ack_peer(chat_id: inline_client::InlineId) -> proto::InputPeer {
    proto::InputPeer {
        r#type: Some(proto::input_peer::Type::Chat(proto::InputPeerChat {
            chat_id: chat_id.get(),
        })),
    }
}

fn request_error(category: ClientErrorCategory, message: &str) -> ClientRequestError {
    ClientRequestError::Backend(inline_client::BackendError::new(category, message))
}

// Ack profiles are minimal and omit bot avatars. Prefer the full name, then the username.
fn display_name(user: &proto::User) -> Option<String> {
    let trimmed = |value: &Option<String>| value.as_deref().unwrap_or_default().trim().to_owned();
    let full = [trimmed(&user.first_name), trimmed(&user.last_name)].join(" ");
    [full.trim(), &trimmed(&user.username)]
        .into_iter()
        .find(|name| !name.is_empty())
        .map(ToOwned::to_owned)
}

async fn message_acks(
    client: &InlineClient,
    request: MessageAcksRequest,
) -> Result<MessageAcksResult, ClientRequestError> {
    let id = request.message_id.get();
    let result = client
        .invoke_rpc(
            proto::Method::GetMessages,
            proto::rpc_call::Input::GetMessages(proto::GetMessagesInput {
                peer_id: Some(ack_peer(request.chat_id)),
                message_ids: vec![id],
            }),
        )
        .await?;
    let proto::rpc_result::Result::GetMessages(result) = result else {
        return Err(request_error(
            ClientErrorCategory::Unsupported,
            "unexpected getMessages result",
        ));
    };
    if !matches!(&result.messages[..], [message] if message.id == id && message.chat_id == request.chat_id.get())
    {
        return Err(request_error(
            ClientErrorCategory::NotFound,
            "message unavailable",
        ));
    }
    let snapshot = result.message_acks.ok_or_else(|| {
        request_error(ClientErrorCategory::Unsupported, "message acks unavailable")
    })?;
    if snapshot
        .acks
        .iter()
        .any(|ack| ack.message_id != id || ack.user_id <= 0 || ack.revision <= 0)
    {
        return Err(request_error(
            ClientErrorCategory::Conflict,
            "inconsistent message acks",
        ));
    }
    let acks = snapshot
        .acks
        .into_iter()
        .map(|ack| MessageAck {
            user_id: inline_client::InlineId::new(ack.user_id),
            revision: ack.revision,
            cleared: ack.cleared,
        })
        .collect();
    let users = snapshot
        .users
        .into_iter()
        .map(|user| inline_client::UserRecord {
            user_id: inline_client::InlineId::new(user.id),
            display_name: display_name(&user),
            username: user.username,
            first_name: user.first_name,
            last_name: user.last_name,
            avatar_url: None,
            is_bot: user.bot,
        })
        .collect();
    Ok(MessageAcksResult { acks, users })
}

// Keep in sync with buttonCode in pkg/connector/press.go. This short
// selector disambiguates labels and changes with edits. It conveys no rights.
fn button_code(chat: i64, message: i64, rev: i64, id: &str, text: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("{chat}/{message}/{rev}/{id}/{text}"));
    format!(
        "{:08x}",
        u32::from_be_bytes(digest[..4].try_into().unwrap())
    )
}

async fn press_button(
    client: &InlineClient,
    request: PressButtonRequest,
) -> Result<PressButtonResult, ClientRequestError> {
    use inline_client::{BackendError, ClientErrorCategory as Category};
    use proto::{rpc_call::Input, rpc_result::Result as Output};
    let peer_id = Some(proto::InputPeer {
        r#type: Some(proto::input_peer::Type::Chat(proto::InputPeerChat {
            chat_id: request.chat_id.get(),
        })),
    });
    let message_id = request.message_id.get();
    let Output::GetMessages(page) = client
        .invoke_rpc(
            proto::Method::GetMessages,
            Input::GetMessages(proto::GetMessagesInput {
                peer_id: peer_id.clone(),
                message_ids: vec![message_id],
            }),
        )
        .await?
    else {
        return Err(BackendError::new(Category::Internal, "unexpected get messages result").into());
    };
    let [message] = page.messages.as_slice() else {
        return Err(request_error(Category::NotFound, "message not found"));
    };
    if message.chat_id != request.chat_id.get() || message.id != message_id {
        return Err(request_error(Category::NotFound, "unexpected message"));
    }
    let buttons = message
        .actions
        .iter()
        .flat_map(|a| &a.rows)
        .flat_map(|r| &r.actions);
    let mut matched = buttons.clone().filter(|b| {
        button_code(
            message.chat_id,
            message.id,
            message.rev.unwrap_or_default(),
            &b.action_id,
            &b.text,
        ) == request.code
    });
    let button = match (matched.next(), matched.next()) {
        (Some(b), None)
            if !b.action_id.trim().is_empty()
                && !b.text.trim().is_empty()
                && matches!(b.action, Some(proto::message_action::Action::Callback(_)))
                && buttons
                    .filter(|other| other.action_id == b.action_id)
                    .count()
                    == 1 =>
        {
            b
        }
        _ => {
            return Err(request_error(
                Category::InvalidInput,
                "expected one current callback",
            ));
        }
    };
    use proto::message_action::Style;
    let result = PressButtonResult {
        label: button.text.clone(),
        requires_confirmation: button.confirm.is_some()
            || !matches!(
                Style::try_from(button.style),
                Ok(Style::Default | Style::Primary)
            ),
    };
    if result.requires_confirmation {
        return Ok(result);
    }
    let response = client
        .invoke_rpc(
            proto::Method::InvokeMessageAction,
            Input::InvokeMessageAction(proto::InvokeMessageActionInput {
                peer_id,
                message_id,
                action_id: button.action_id.clone(),
                ..Default::default()
            }),
        )
        .await;
    match response {
        Ok(Output::InvokeMessageAction(reply)) if reply.interaction_id > 0 => Ok(result),
        // The server returns zero if the bot no longer has access.
        Ok(Output::InvokeMessageAction(_)) => {
            Err(request_error(Category::NotFound, "bot unavailable"))
        }
        Ok(_) => Err(
            BackendError::new(Category::CommitOutcomeUnknown, "unexpected invoke result").into(),
        ),
        Err(ClientRequestError::Command(ClientCommandError::ResponseDropped)) => {
            Err(BackendError::new(Category::CommitOutcomeUnknown, "invoke response dropped").into())
        }
        Err(ClientRequestError::Backend(mut err))
            if err.category == Category::Internal
                && err.server_message.as_deref()
                    == Some("You don't have access to this agent action") =>
        {
            err.category = Category::PermissionDenied;
            Err(err.into())
        }
        Err(ClientRequestError::Backend(mut err))
            if matches!(
                err.category,
                Category::Network | Category::Timeout | Category::Internal
            ) =>
        {
            err.category = Category::CommitOutcomeUnknown;
            Err(err.into())
        }
        Err(err) => Err(err),
    }
}

fn login_error(mut error: ClientRequestError) -> ClientRequestError {
    // The REST backend exposes the API error name only in "api error: NAME: description".
    if let ClientRequestError::Backend(err) = &mut error
        && let Some((name, _)) = err
            .message
            .strip_prefix("api error: ")
            .and_then(|rest| rest.split_once(": "))
        && matches!(
            name,
            "EMAIL_INVALID" | "PHONE_INVALID" | "EMAIL_CODE_INVALID" | "SMS_CODE_INVALID"
        )
    {
        err.category = ClientErrorCategory::InvalidInput;
    }
    error
}

async fn handle_command(
    client: &InlineClient,
    command: SidecarCommand,
) -> Result<SidecarResult, ClientRequestError> {
    match command {
        SidecarCommand::Status => Ok(SidecarResult::Status(SidecarStatus::from_client(
            client.status_snapshot(),
        ))),
        SidecarCommand::AuthStart(auth) => client
            .auth_start(auth)
            .await
            .map_err(login_error)
            .map(SidecarResult::AuthStart),
        SidecarCommand::AuthVerify(auth) => client
            .auth_verify(auth)
            .await
            .map_err(login_error)
            .map(|result| SidecarResult::AuthVerify(result.into())),
        SidecarCommand::Resume => {
            let snapshot = client.status_snapshot();
            if matches!(
                snapshot.status,
                ClientStatus::Connected | ClientStatus::Reconnecting
            ) {
                return Ok(SidecarResult::Status(SidecarStatus::from_client(snapshot)));
            }
            client
                .resume_session()
                .await
                .map(SidecarStatus::from_client)
                .map(SidecarResult::Status)
        }
        SidecarCommand::Connect(connect) => client
            .connect(*connect)
            .await
            .map(SidecarStatus::from_client)
            .map(SidecarResult::Status),
        SidecarCommand::Logout => {
            client.logout().await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::Dialogs(dialogs) => {
            client.dialogs(dialogs).await.map(SidecarResult::Dialogs)
        }
        SidecarCommand::CachedDialogs(dialogs) => client
            .cached_dialogs(dialogs)
            .await
            .map(SidecarResult::Dialogs),
        SidecarCommand::AccountState => client
            .account_state()
            .await
            .map(SidecarResult::AccountState),
        SidecarCommand::RefreshAccountState => client
            .refresh_account_state()
            .await
            .map(SidecarResult::AccountState),
        SidecarCommand::Users(request) => client.users(request).await.map(SidecarResult::Users),
        SidecarCommand::SearchUsers(request) => {
            client.search_users(request).await.map(SidecarResult::Users)
        }
        SidecarCommand::SpaceMembers(request) => client
            .space_members(request)
            .await
            .map(SidecarResult::SpaceMembers),
        SidecarCommand::ChatPins(request) => {
            let input = proto::GetChatInput {
                peer_id: Some(proto::InputPeer {
                    r#type: Some(proto::input_peer::Type::Chat(proto::InputPeerChat {
                        chat_id: request.chat_id.get(),
                    })),
                }),
                include_recent_messages: false,
            };
            match client
                .invoke_rpc(
                    proto::Method::GetChat,
                    proto::rpc_call::Input::GetChat(input),
                )
                .await?
            {
                proto::rpc_result::Result::GetChat(chat)
                    if chat
                        .chat
                        .as_ref()
                        .is_some_and(|c| c.id == request.chat_id.get())
                        && chat.pinned_message_ids.iter().all(|id| *id > 0) =>
                {
                    Ok(SidecarResult::ChatPins(chat.pinned_message_ids))
                }
                _ => Err(ClientRequestError::Backend(
                    inline_client::BackendError::new(
                        ClientErrorCategory::ProtocolMismatch,
                        "unexpected GetChat result",
                    ),
                )),
            }
        }
        SidecarCommand::ChatState(request) => client
            .chat_state(request.chat_id)
            .await
            .map(Box::new)
            .map(SidecarResult::ChatState),
        SidecarCommand::History(history) => {
            client.history(history).await.map(SidecarResult::History)
        }
        SidecarCommand::CachedHistory(history) => client
            .cached_history(history)
            .await
            .map(SidecarResult::History),
        SidecarCommand::ChatParticipants(participants) => client
            .chat_participants(participants)
            .await
            .map(SidecarResult::ChatParticipants),
        SidecarCommand::AddChatParticipant(request) => {
            client.add_chat_participant(request).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::ParticipantGroups(request) => {
            let input = proto::GetChatParticipantsInput {
                chat_id: request.chat_id.get(),
            };
            match client
                .invoke_rpc(
                    proto::Method::GetChatParticipants,
                    proto::rpc_call::Input::GetChatParticipants(input),
                )
                .await?
            {
                proto::rpc_result::Result::GetChatParticipants(chat) => {
                    Ok(SidecarResult::ParticipantGroups(
                        chat.groups
                            .into_iter()
                            .filter(|group| group.user_ids.contains(&request.user_id.get()))
                            .map(|group| group.name)
                            .collect(),
                    ))
                }
                _ => Err(request_error(
                    ClientErrorCategory::ProtocolMismatch,
                    "unexpected GetChatParticipants result",
                )),
            }
        }
        SidecarCommand::RemoveChatParticipant(request) => {
            client.remove_chat_participant(request).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::UpdateChatInfo(request) => {
            client.update_chat_info(request).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::ClearHistory(request) => {
            if request.chat_id.get() <= 0 || !(0..=36500).contains(&request.keep_last_days) {
                return Err(request_error(
                    ClientErrorCategory::InvalidInput,
                    "invalid history clear",
                ));
            }
            // Inline echoes this peer to all the caller's sessions. A DM
            // must use the user peer for their per-peer sync checkpoints.
            let state = client.chat_state(request.chat_id).await?;
            let dialog = state
                .dialog
                .filter(|d| {
                    !state.deleted
                        && state.chat_id == request.chat_id
                        && d.chat_id == request.chat_id
                })
                .ok_or_else(|| request_error(ClientErrorCategory::NotFound, "unknown chat"))?;
            let peer = match (dialog.kind, dialog.peer_user_id) {
                (inline_client::ConversationKind::DirectMessage, Some(user)) if user.get() > 0 => {
                    proto::input_peer::Type::User(proto::InputPeerUser {
                        user_id: user.get(),
                    })
                }
                (inline_client::ConversationKind::Chat, None) => {
                    proto::input_peer::Type::Chat(proto::InputPeerChat {
                        chat_id: request.chat_id.get(),
                    })
                }
                _ => {
                    return Err(request_error(
                        ClientErrorCategory::InvalidInput,
                        "unknown chat identity",
                    ));
                }
            };
            let input = proto::ClearChatHistoryInput {
                target: Some(proto::clear_chat_history_input::Target::PeerId(
                    proto::InputPeer { r#type: Some(peer) },
                )),
                keep_last_days: request.keep_last_days,
                delete_reply_threads: request.delete_reply_threads,
            };
            match client
                .invoke_rpc(
                    proto::Method::ClearChatHistory,
                    proto::rpc_call::Input::ClearChatHistory(input),
                )
                .await?
            {
                proto::rpc_result::Result::ClearChatHistory(_) => Ok(SidecarResult::Empty),
                _ => Err(request_error(
                    ClientErrorCategory::CommitOutcomeUnknown,
                    "unexpected clear history result",
                )),
            }
        }
        SidecarCommand::DeleteChat(request) => {
            client.delete_chat(request).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::CreateDm(request) => client
            .create_dm(request)
            .await
            .map(SidecarResult::CreatedChat),
        SidecarCommand::CreateThread(request) => client
            .create_thread(request)
            .await
            .map(SidecarResult::CreatedChat),
        SidecarCommand::CreateReplyThread(request) => client
            .create_reply_thread(request)
            .await
            .map(SidecarResult::CreatedChat),
        SidecarCommand::ChatSummaries(request) => {
            let input = proto::GetChatsInput {
                limit: Some(100),
                order: proto::ChatListOrder::Id.into(),
                scope: proto::ChatListScope::Accessible.into(),
                offset: (request.after_chat_id > 0).then_some(proto::ChatListOffset {
                    chat_id: request.after_chat_id,
                    date: None,
                }),
                ..Default::default()
            };
            match client
                .invoke_rpc(
                    proto::Method::GetChats,
                    proto::rpc_call::Input::GetChats(input),
                )
                .await?
            {
                proto::rpc_result::Result::GetChats(page) => Ok(chat_summaries(page)),
                _ => Err(inline_client::BackendError::new(
                    ClientErrorCategory::Internal,
                    "Unexpected GetChats result",
                )
                .into()),
            }
        }
        SidecarCommand::ReplyThreadAnchor(request) => client
            .reply_thread_anchor(request)
            .await
            .map(SidecarResult::ReplyThreadAnchor),
        SidecarCommand::MessageAcks(request) => message_acks(client, request)
            .await
            .map(SidecarResult::MessageAcks),
        SidecarCommand::AcknowledgeMessage(request) => {
            let result = client
                .invoke_rpc(
                    proto::Method::AcknowledgeMessages,
                    proto::rpc_call::Input::AcknowledgeMessages(proto::AcknowledgeMessagesInput {
                        peer_id: Some(ack_peer(request.chat_id)),
                        max_id: 0,
                        message_id: Some(request.message_id.get()),
                        clear: request.clear,
                        expected_revision: request.expected_revision,
                    }),
                )
                .await?;
            let proto::rpc_result::Result::AcknowledgeMessages(result) = result else {
                return Err(request_error(
                    ClientErrorCategory::Unsupported,
                    "unexpected acknowledgeMessages result",
                ));
            };
            // Inline can ignore a stale revision and return the current state.
            let confirmed = result.updates.iter().any(|update| {
                let Some(proto::update::Update::Acknowledgement(cursor)) = &update.update else {
                    return false;
                };
                cursor.chat_id == request.chat_id.get()
                    && cursor.user_id == request.actor_id.get()
                    && cursor.message_ack.as_ref().is_some_and(|ack| {
                        ack.message_id == request.message_id.get()
                            && ack.user_id == request.actor_id.get()
                            && ack.revision > request.expected_revision
                            && ack.cleared == request.clear
                    })
            });
            if !confirmed {
                return Err(request_error(
                    ClientErrorCategory::Conflict,
                    "ack not confirmed",
                ));
            }
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::SendText(send) => client.send_text(send).await.map(SidecarResult::Message),
        SidecarCommand::EditMessage(edit) => {
            client.edit_message(edit).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::PressButton(request) => press_button(client, request)
            .await
            .map(SidecarResult::PressButton),
        SidecarCommand::DeleteMessage(delete) => {
            client.delete_message(delete).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::PinMessage(pin) => {
            client.pin_message(pin).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::React(react) => {
            client.react(react).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::Read(read) => {
            client.read(read).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::SetMarkedUnread(request) => {
            client.set_marked_unread(request).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::UpdateDialogNotifications(request) => {
            client.update_dialog_notifications(request).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::SetDialogPinned(request) => {
            client.set_dialog_pinned(request).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::SetDialogArchived(request) => {
            client.set_dialog_archived(request).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::Typing(typing) => {
            client.typing(typing).await?;
            Ok(SidecarResult::Empty)
        }
        SidecarCommand::Upload(_) => Err(ClientRequestError::Backend(
            inline_client::BackendError::new(
                ClientErrorCategory::Unsupported,
                "upload bytes must be sent through the adapter upload transport",
            ),
        )),
    }
}

fn request_error_response(request_id: SidecarRequestId, error: ClientRequestError) -> Response {
    match error {
        ClientRequestError::Backend(error) => {
            Json(SidecarResponse::error(request_id, error.into())).into_response()
        }
        ClientRequestError::Command(error) => command_error_response(request_id, error),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(SidecarResponse::error(
                request_id,
                SidecarError::new(
                    ClientErrorCategory::Internal,
                    "unhandled inline client request error",
                ),
            )),
        )
            .into_response(),
    }
}

fn command_error_response(request_id: SidecarRequestId, error: ClientCommandError) -> Response {
    log::warn!("adapter command dispatch failed: {error}");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(SidecarResponse::error(
            request_id,
            SidecarError::new(ClientErrorCategory::Internal, error.to_string()),
        )),
    )
        .into_response()
}

fn upload_error_response(request_id: SidecarRequestId, message: impl Into<String>) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(SidecarResponse::error(
            request_id,
            SidecarError::new(ClientErrorCategory::InvalidInput, message.into()),
        )),
    )
        .into_response()
}

#[derive(Debug, Default, Deserialize)]
struct EventsQuery {
    #[serde(default)]
    after_sequence: u64,
    session_namespace: Option<String>,
    generation: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
struct EventsAckRequest {
    session_namespace: String,
    #[serde(default)]
    generation: String,
    sequence: u64,
}

#[derive(Debug, Serialize)]
struct EventsAckResponse {
    generation: String,
    acknowledged_sequence: u64,
}

#[derive(Debug, Deserialize, Serialize)]
struct EventsReplayError {
    error: String,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    requested_after_sequence: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    oldest_retained_sequence: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    latest_sequence: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    event_generation: Option<String>,
    #[serde(default)]
    reset_required: bool,
}

async fn rpc_events_ack(
    AdapterRequestNamespace(namespace): AdapterRequestNamespace,
    State(state): State<AdapterHttpState>,
    Json(request): Json<EventsAckRequest>,
) -> Response {
    if request.session_namespace.trim() != namespace {
        return (
            StatusCode::BAD_REQUEST,
            "event acknowledgement namespace does not match session header",
        )
            .into_response();
    }
    match state.event_store.acknowledge_for_generation(
        &namespace,
        Some(&request.generation),
        request.sequence,
    ) {
        Ok(()) => Json(EventsAckResponse {
            generation: request.generation,
            acknowledged_sequence: request.sequence,
        })
        .into_response(),
        Err(AdapterEventStoreError::AckAhead { .. }) => (
            StatusCode::CONFLICT,
            Json(EventsReplayError {
                error: "sidecar_event_ack_ahead".to_owned(),
                message: "acknowledgement is ahead of the latest adapter event".to_owned(),
                requested_after_sequence: None,
                oldest_retained_sequence: None,
                latest_sequence: None,
                event_generation: None,
                reset_required: false,
            }),
        )
            .into_response(),
        Err(AdapterEventStoreError::GenerationChanged {
            generation,
            latest_sequence,
        }) => event_reset_response(generation, latest_sequence),
        Err(error) => {
            log::error!("failed to acknowledge adapter events: {error}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(EventsReplayError {
                    error: "sidecar_event_store_failed".to_owned(),
                    message: "adapter event acknowledgement failed".to_owned(),
                    requested_after_sequence: None,
                    oldest_retained_sequence: None,
                    latest_sequence: None,
                    event_generation: None,
                    reset_required: false,
                }),
            )
                .into_response()
        }
    }
}

async fn events_ws(
    AdapterRequestNamespace(namespace): AdapterRequestNamespace,
    State(state): State<AdapterHttpState>,
    Query(query): Query<EventsQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    if query
        .session_namespace
        .as_deref()
        .map(str::trim)
        .filter(|requested| !requested.is_empty())
        .is_some_and(|requested| requested != namespace)
    {
        return (
            StatusCode::BAD_REQUEST,
            "event replay namespace does not match session header",
        )
            .into_response();
    }
    let live = state.subscribe_events();
    let replay = match state.event_store.replay_for_generation(
        &namespace,
        query.generation.as_deref(),
        query.after_sequence,
    ) {
        Ok(replay) => replay,
        Err(AdapterEventStoreError::ReplayGap {
            after_sequence,
            oldest_sequence,
            latest_sequence,
        }) => {
            let generation = state.event_store.generation(&namespace).ok();
            return replay_gap_response(
                after_sequence,
                oldest_sequence,
                latest_sequence,
                generation,
            );
        }
        Err(AdapterEventStoreError::GenerationChanged {
            generation,
            latest_sequence,
        })
        | Err(AdapterEventStoreError::CursorAheadReset {
            generation,
            latest_sequence,
            ..
        }) => return event_reset_response(generation, latest_sequence),
        Err(error) => {
            log::error!("failed to load adapter event replay: {error}");
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    };
    ws.on_upgrade(move |socket| {
        event_socket(state, socket, namespace, query.after_sequence, replay, live)
    })
    .into_response()
}

fn replay_gap_response(
    after_sequence: u64,
    oldest_sequence: Option<u64>,
    latest_sequence: u64,
    generation: Option<String>,
) -> Response {
    (
        StatusCode::GONE,
        Json(EventsReplayError {
            error: "sidecar_event_replay_unavailable".to_owned(),
            message: "requested adapter event history is no longer retained".to_owned(),
            requested_after_sequence: Some(after_sequence),
            oldest_retained_sequence: oldest_sequence,
            latest_sequence: Some(latest_sequence),
            event_generation: generation,
            reset_required: false,
        }),
    )
        .into_response()
}

fn event_reset_response(generation: String, latest_sequence: u64) -> Response {
    (
        StatusCode::GONE,
        Json(EventsReplayError {
            error: "sidecar_event_generation_reset".to_owned(),
            message: "adapter event log changed; bridge reconciliation is required".to_owned(),
            requested_after_sequence: None,
            oldest_retained_sequence: None,
            latest_sequence: Some(latest_sequence),
            event_generation: Some(generation),
            reset_required: true,
        }),
    )
        .into_response()
}

async fn event_socket(
    state: AdapterHttpState,
    mut socket: WebSocket,
    namespace: String,
    mut last_sent: u64,
    replay: Vec<SidecarEventEnvelope>,
    mut events: broadcast::Receiver<SidecarEventEnvelope>,
) {
    for envelope in replay {
        if send_event_envelope(&mut socket, &envelope).await.is_err() {
            return;
        }
        if let Some(sequence) = envelope.sequence {
            last_sent = last_sent.max(sequence);
        }
    }

    loop {
        let envelope = match events.recv().await {
            Ok(envelope) => envelope,
            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                log::warn!(
                    "adapter websocket lagged by {skipped} live events; replaying after {last_sent}"
                );
                let replay = match state.event_store.replay(&namespace, last_sent) {
                    Ok(replay) => replay,
                    Err(error) => {
                        log::error!("adapter websocket replay failed after lag: {error}");
                        break;
                    }
                };
                for envelope in replay {
                    if send_event_envelope(&mut socket, &envelope).await.is_err() {
                        return;
                    }
                    if let Some(sequence) = envelope.sequence {
                        last_sent = last_sent.max(sequence);
                    }
                }
                continue;
            }
        };
        if envelope.session_namespace != namespace {
            continue;
        }
        if envelope
            .sequence
            .is_some_and(|sequence| sequence <= last_sent)
        {
            continue;
        }
        if send_event_envelope(&mut socket, &envelope).await.is_err() {
            break;
        }
        if let Some(sequence) = envelope.sequence {
            last_sent = sequence;
        }
    }
}

// Bound the transport representation, not the durable event. This runs
// for both new and previously stored events, including lag recovery.
fn event_payload(envelope: &SidecarEventEnvelope) -> serde_json::Result<Option<String>> {
    let payload = serde_json::to_string(envelope)?;
    if payload.len() <= EVENT_MESSAGE_LIMIT {
        return Ok(Some(payload));
    }
    log::warn!(
        "oversized adapter event ({} bytes, sequence {:?}), sending recovery reference",
        payload.len(),
        envelope.sequence
    );
    let event = match &envelope.event {
        // Fetch the current content for this exact message over HTTP. The
        // regular upsert path also handles deletion since the original event.
        ClientEvent::MessageStored { message }
        | ClientEvent::NewMessageNotification { message, .. } => {
            serde_json::json!({"MessageUpserted": {"chat_id": message.chat_id, "message_id": message.message_id}})
        }
        _ if envelope.reliability == inline_client::EventReliability::BestEffort => {
            return Ok(None);
        }
        // Other durable changes require the same reconciliation as a replay gap.
        _ => serde_json::json!({"ReconcileRequired": {"event_bytes": payload.len()}}),
    };
    Ok(Some(
        serde_json::json!({
            "protocol_version": envelope.protocol_version,
            "session_namespace": envelope.session_namespace,
            "generation": envelope.generation,
            "sequence": envelope.sequence,
            "reliability": envelope.reliability,
            "event": event,
        })
        .to_string(),
    ))
}

async fn send_event_envelope(
    socket: &mut WebSocket,
    envelope: &SidecarEventEnvelope,
) -> Result<(), ()> {
    let Some(payload) = event_payload(envelope).map_err(|error| {
        log::error!("failed to serialize adapter event envelope: {error}");
    })?
    else {
        return Ok(());
    };
    socket
        .send(Message::Text(payload.into()))
        .await
        .map_err(|_| ())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use inline_client::{
        AuthCredential, AuthToken, ChatParticipantRecord, InMemoryBackend, InlineId, PeerRef,
    };
    use tower::ServiceExt;

    use crate::protocol::SidecarOutcome;

    use super::*;

    #[tokio::test]
    async fn login_rejections_are_invalid_input() {
        use inline_client::{
            AuthContactKind::{Email, Phone},
            ClientErrorCategory::{Internal, InvalidInput},
            SdkBackend,
        };

        let start = |kind, contact: &str| {
            SidecarCommand::AuthStart(AuthStartRequest {
                kind,
                contact: contact.into(),
                device_name: None,
            })
        };
        let verify = |kind, contact: &str| {
            SidecarCommand::AuthVerify(AuthVerifyRequest {
                kind,
                contact: contact.into(),
                code: "123456".into(),
                challenge_token: None,
                device_name: None,
                account_namespace: None,
            })
        };
        let email = "alice@example.com";
        let phone = "+12025550123";
        for (command, name, description, expected) in [
            (
                verify(Email, email),
                "EMAIL_CODE_INVALID",
                "The email code is invalid",
                InvalidInput,
            ),
            (
                verify(Phone, phone),
                "SMS_CODE_INVALID",
                "The sms code is invalid",
                InvalidInput,
            ),
            (
                start(Email, email),
                "EMAIL_INVALID",
                "The email is invalid",
                InvalidInput,
            ),
            (
                start(Phone, phone),
                "PHONE_INVALID",
                "The phone number is invalid",
                InvalidInput,
            ),
            (
                verify(Email, email),
                "INVITE_CODE_INVALID",
                "Access invite code must be 8 letters or numbers.",
                Internal,
            ),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let app = Router::new().fallback(move || async move {
                (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({
                        "ok": false, "error": name, "errorCode": 400, "description": description
                    })),
                )
            });
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let backend = SdkBackend::builder()
                .api_base_url(format!("http://{addr}/v1"))
                .realtime_url(format!("ws://{addr}"))
                .build()
                .unwrap();
            let client = InlineClient::builder().backend(backend).build().spawn();
            let err = handle_command(&client, command).await.unwrap_err();
            client.shutdown().await.unwrap();
            server.abort();
            let ClientRequestError::Backend(err) = err else {
                panic!("unexpected error for {name}: {err:?}");
            };
            assert_eq!(err.category, expected, "{name}");
        }
    }

    #[test]
    fn large_event_recovery_preserves_generation_sequence_and_target() {
        let message = inline_client::MessageRecord {
            chat_id: InlineId::new(7),
            message_id: InlineId::new(22),
            sender_id: InlineId::new(3),
            timestamp: 100,
            is_outgoing: false,
            content: inline_client::MessageContent::Text {
                text: "🟢".repeat(50_000),
            },
            reply_to_message_id: None,
            metadata: Default::default(),
            transaction: None,
        };
        let mut envelope = SidecarEventEnvelope::current(ClientEvent::MessageStored { message })
            .with_session_namespace("fixture")
            .with_generation("test-generation")
            .with_sequence(12);
        let full = event_payload(&envelope).unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<SidecarEventEnvelope>(&full).unwrap(),
            envelope
        );
        let ClientEvent::MessageStored { message } = &mut envelope.event else {
            unreachable!()
        };
        // Escaping can take the wire encoding over the limit even when
        // the text fits in a smaller byte count.
        message.content = inline_client::MessageContent::Text {
            text: "\u{1}".repeat(EVENT_MESSAGE_LIMIT / 6 + 1),
        };
        let compact = event_payload(&envelope).unwrap().unwrap();
        assert!(compact.len() < 512);
        let restored: SidecarEventEnvelope = serde_json::from_str(&compact).unwrap();
        assert_eq!(
            restored,
            SidecarEventEnvelope {
                event: ClientEvent::MessageUpserted {
                    chat_id: InlineId::new(7),
                    message_id: InlineId::new(22)
                },
                ..envelope
            }
        );
    }

    #[test]
    fn oversized_non_message_reconciles_only_its_own_sequence() {
        let envelope = SidecarEventEnvelope::current(ClientEvent::MessageActionAnswered {
            interaction_id: InlineId::new(1),
            toast: Some("x".repeat(EVENT_MESSAGE_LIMIT)),
        })
        .with_session_namespace("fixture")
        .with_generation("test-generation")
        .with_sequence(43);
        let compact = event_payload(&envelope).unwrap().unwrap();
        assert!(compact.len() < 512);
        let marker: serde_json::Value = serde_json::from_str(&compact).unwrap();
        assert_eq!(marker["generation"], "test-generation");
        assert_eq!(marker["session_namespace"], "fixture");
        assert_eq!(marker["sequence"], 43);
        assert_eq!(marker["reliability"], "Lossless");
        assert!(
            marker["event"]["ReconcileRequired"]["event_bytes"]
                .as_u64()
                .unwrap()
                > EVENT_MESSAGE_LIMIT as u64
        );
    }

    #[test]
    fn reply_threads_preserve_chat_page_offset() {
        let chat = proto::Chat {
            id: 70,
            parent_chat_id: Some(7),
            parent_message_id: Some(11),
            last_msg_id: Some(3),
            ..Default::default()
        };
        let page = proto::GetChatsResult {
            chats: vec![
                chat.clone(),
                proto::Chat {
                    last_msg_id: None,
                    ..chat.clone()
                },
                proto::Chat {
                    parent_message_id: None,
                    ..chat
                },
            ],
            next_offset: Some(proto::ChatListOffset {
                chat_id: 99,
                date: None,
            }),
            ..Default::default()
        };
        assert_eq!(
            chat_summaries(page),
            SidecarResult::ChatSummaries {
                chats: vec![
                    AutoDeletePeriod {
                        chat_id: 70,
                        period: 0
                    };
                    3
                ],
                threads: vec![ReplyThread {
                    anchor: inline_client::ReplyThreadAnchor {
                        chat_id: 70.into(),
                        parent_chat_id: 7.into(),
                        parent_message_id: 11.into()
                    },
                    last_message_id: 3
                }],
                next_after_chat_id: 99
            }
        );
    }

    async fn json_response<T: serde::de::DeserializeOwned>(response: Response) -> T {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn message_acks_use_exact_message_and_revision() {
        use proto::{Method, rpc_call::Input, rpc_result::Result as Output};
        let backend = InMemoryBackend::new();
        let expected_clear = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mock_clear = expected_clear.clone();
        backend.handle_rpc(move |method, input| {
            let clear = mock_clear.load(AtomicOrdering::SeqCst);
            Box::pin(async move {
                let peer_id = Some(proto::InputPeer {
                    r#type: Some(proto::input_peer::Type::Chat(proto::InputPeerChat {
                        chat_id: 70,
                    })),
                });
                match method {
                    Method::GetMessages => {
                        let Input::GetMessages(req) = input else {
                            panic!()
                        };
                        assert_eq!(req.peer_id, peer_id);
                        let [id] = req.message_ids[..] else { panic!() };
                        if id == 13 {
                            return Ok(Output::GetMessages(proto::GetMessagesResult {
                                messages: vec![],
                                message_acks: Some(proto::MessageAcks::default()),
                                seq: None,
                            }));
                        }
                        Ok(Output::GetMessages(proto::GetMessagesResult {
                            messages: vec![proto::Message {
                                id,
                                chat_id: if id == 14 { 71 } else { 70 },
                                ..Default::default()
                            }],
                            message_acks: (id != 12).then(|| proto::MessageAcks {
                                acks: vec![proto::MessageAck {
                                    message_id: 11,
                                    user_id: 42,
                                    revision: 3,
                                    cleared: true,
                                }],
                                users: vec![
                                    proto::User {
                                        id: 42,
                                        first_name: Some("Ana".into()),
                                        last_name: Some("Diaz".into()),
                                        bot: Some(true),
                                        ..Default::default()
                                    },
                                    proto::User {
                                        id: 43,
                                        first_name: Some(" Sam ".into()),
                                        last_name: Some(" Lee ".into()),
                                        username: Some("samlee".into()),
                                        ..Default::default()
                                    },
                                    proto::User {
                                        id: 44,
                                        first_name: Some("  ".into()),
                                        username: Some("river".into()),
                                        ..Default::default()
                                    },
                                ],
                            }),
                            seq: None,
                        }))
                    }
                    Method::AcknowledgeMessages => {
                        let Input::AcknowledgeMessages(ref req) = input else {
                            panic!()
                        };
                        let id = req.message_id.unwrap();
                        assert_eq!(
                            input,
                            Input::AcknowledgeMessages(proto::AcknowledgeMessagesInput {
                                peer_id,
                                message_id: Some(id),
                                max_id: 0,
                                expected_revision: 3,
                                clear
                            })
                        );
                        let mut result = proto::AcknowledgeMessagesResult::default();
                        if id != 14 {
                            let cursor = proto::ChatAcknowledgement {
                                chat_id: if id == 15 { 71 } else { 70 },
                                user_id: 42,
                                message_ack: Some(proto::MessageAck {
                                    // An unrelated update must never confirm this write.
                                    message_id: if id == 13 { 11 } else { id },
                                    cleared: if id == 12 { !clear } else { clear },
                                    user_id: if id == 16 { 43 } else { 42 },
                                    revision: if id == 17 { 3 } else { 4 },
                                }),
                                ..Default::default()
                            };
                            result.updates.push(proto::Update {
                                update: Some(proto::update::Update::Acknowledgement(cursor)),
                                ..Default::default()
                            });
                        }
                        Ok(Output::AcknowledgeMessages(result))
                    }
                    _ => panic!(),
                }
            })
        });
        let client = InlineClient::builder().backend(backend).build().spawn();
        let chat_id = InlineId::new(70);
        let read = |id| {
            SidecarCommand::MessageAcks(MessageAcksRequest {
                chat_id,
                message_id: InlineId::new(id),
            })
        };
        let SidecarResult::MessageAcks(snapshot) = handle_command(&client, read(11)).await.unwrap()
        else {
            panic!()
        };
        assert_eq!(
            snapshot.acks,
            vec![MessageAck {
                user_id: InlineId::new(42),
                revision: 3,
                cleared: true
            }]
        );
        assert_eq!(snapshot.users[0].first_name.as_deref(), Some("Ana"));
        assert_eq!(snapshot.users[0].last_name.as_deref(), Some("Diaz"));
        assert_eq!(
            snapshot
                .users
                .iter()
                .map(|user| user.display_name.as_deref())
                .collect::<Vec<_>>(),
            [Some("Ana Diaz"), Some("Sam Lee"), Some("river")]
        );
        for (id, category) in [
            (12, ClientErrorCategory::Unsupported),
            (13, ClientErrorCategory::NotFound),
            (14, ClientErrorCategory::NotFound),
            (15, ClientErrorCategory::Conflict),
        ] {
            assert!(
                matches!(handle_command(&client,read(id)).await,Err(ClientRequestError::Backend(err)) if err.category==category)
            );
        }
        let write = |id, clear| {
            SidecarCommand::AcknowledgeMessage(AcknowledgeMessageRequest {
                actor_id: InlineId::new(42),
                chat_id,
                message_id: InlineId::new(id),
                clear,
                expected_revision: 3,
            })
        };
        for clear in [false, true] {
            expected_clear.store(clear, AtomicOrdering::SeqCst);
            assert!(matches!(
                handle_command(&client, write(11, clear)).await,
                Ok(SidecarResult::Empty)
            ));
            for id in [12, 13, 14, 15, 16, 17] {
                assert!(matches!(
                    handle_command(&client, write(id, clear)).await,
                    Err(ClientRequestError::Backend(err)) if err.category == ClientErrorCategory::Conflict
                ));
            }
        }
    }

    #[tokio::test]
    async fn press_button_checks_current_callbacks_before_invoking_once() {
        use inline_client::{BackendError, ClientErrorCategory as Category};
        use proto::{message_action::Action, rpc_call::Input, rpc_result::Result as Output};

        let backend = InMemoryBackend::new();
        let calls = Arc::new(AtomicUsize::new(0));
        let invokes = calls.clone();
        backend.handle_rpc(move |method, input| {
            let invokes = invokes.clone();
            Box::pin(async move {
                let peer_id = Some(proto::InputPeer {
                    r#type: Some(proto::input_peer::Type::Chat(proto::InputPeerChat {
                        chat_id: 7,
                    })),
                });
                match input {
                    Input::GetMessages(get) => {
                        assert_eq!(method, proto::Method::GetMessages);
                        assert_eq!(get.peer_id, peer_id);
                        if get.message_ids == [12] {
                            return Err(BackendError::new(Category::Network, "lookup failed"));
                        }
                        assert!(get.message_ids == [11] || get.message_ids == [13]);
                        let callback = |id: &str, name: &str| proto::MessageAction {
                            action_id: id.into(),
                            text: name.into(),
                            action: Some(Action::Callback(Default::default())),
                            ..Default::default()
                        };
                        let rows = vec![
                            proto::MessageActionRow {
                                actions: vec![
                                    proto::MessageAction {
                                        confirm: Some(Default::default()),
                                        ..callback("delete", "Delete")
                                    },
                                    proto::MessageAction {
                                        action: Some(Action::CopyText(Default::default())),
                                        ..callback("copy", "Mixed")
                                    },
                                    proto::MessageAction {
                                        action: Some(Action::CopyText(Default::default())),
                                        ..callback("copy-only", "Copy")
                                    },
                                    callback("first", "Repeat now"),
                                    proto::MessageAction {
                                        style: proto::message_action::Style::Destructive as i32,
                                        ..callback("destroy", "Destroy")
                                    },
                                ],
                            },
                            proto::MessageActionRow {
                                actions: vec![
                                    callback("second", "Repeat now"),
                                    callback("mixed", "Mixed"),
                                    callback("preview", "  Approve\npreview only  "),
                                    callback("approve", "Approve"),
                                ],
                            },
                        ];
                        Ok(Output::GetMessages(proto::GetMessagesResult {
                            messages: vec![proto::Message {
                                id: get.message_ids[0],
                                chat_id: if get.message_ids == [13] { 8 } else { 7 },
                                rev: Some(4),
                                actions: Some(proto::MessageActions { rows }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }))
                    }
                    Input::InvokeMessageAction(press) => {
                        assert_eq!(method, proto::Method::InvokeMessageAction);
                        let index = invokes.fetch_add(1, AtomicOrdering::SeqCst);
                        assert_eq!(
                            press,
                            proto::InvokeMessageActionInput {
                                peer_id,
                                message_id: 11,
                                action_id: if index == 1 { "approve" } else { "second" }.into(),
                                ..Default::default()
                            }
                        );
                        match index {
                            0 | 1 => Ok(Output::InvokeMessageAction(
                                proto::InvokeMessageActionResult { interaction_id: 17 },
                            )),
                            4 => Ok(Output::InvokeMessageAction(Default::default())),
                            2 => Err(BackendError::new(Category::Internal, "denied")
                                .with_server_message("You don't have access to this agent action")),
                            _ => Err(BackendError::new(Category::Internal, "server failed")),
                        }
                    }
                    _ => panic!("unexpected RPC"),
                }
            })
        });
        let client = InlineClient::builder().backend(backend).build().spawn();
        let request = |message_id, code: String| {
            press_button(
                &client,
                PressButtonRequest {
                    chat_id: InlineId::new(7),
                    message_id: InlineId::new(message_id),
                    code,
                },
            )
        };
        let code = |id, label| button_code(7, 11, 4, id, label);
        let approve = code("approve", "Approve");
        assert_eq!(approve, "badbf27b"); // Go/Rust shared fixture
        for (msg, category) in [(12, Category::Network), (13, Category::NotFound)] {
            assert!(
                matches!(request(msg,approve.clone()).await, Err(ClientRequestError::Backend(e)) if e.category==category)
            );
        }
        let press = |code| request(11, code);
        for stale in [
            code("copy-only", "Copy"),
            code("old", "Approve"),
            code("approve", "Deny"),
            button_code(7, 11, 3, "approve", "Approve"),
            button_code(8, 11, 4, "approve", "Approve"),
        ] {
            assert!(
                matches!(press(stale).await, Err(ClientRequestError::Backend(e)) if e.category==Category::InvalidInput)
            );
        }
        for (id, label) in [("delete", "Delete"), ("destroy", "Destroy")] {
            let result = press(code(id, label)).await.unwrap();
            assert!(result.requires_confirmation);
            assert_eq!(result.label, label);
        }
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 0);
        // Same label, different action IDs. Only the selected button is sent.
        let second = code("second", "Repeat now");
        assert!(!press(second.clone()).await.unwrap().requires_confirmation);
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 1);
        assert!(!press(approve).await.unwrap().requires_confirmation);
        for category in [
            Category::PermissionDenied,
            Category::CommitOutcomeUnknown,
            Category::NotFound,
        ] {
            assert!(
                matches!(press(second.clone()).await,Err(ClientRequestError::Backend(e)) if e.category==category)
            );
        }
        assert_eq!(calls.load(AtomicOrdering::SeqCst), 5);
        client.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn bare_rpc_rejects_missing_old_and_future_protocol_before_native_work() {
        let creations = Arc::new(AtomicUsize::new(0));
        let factory_creations = creations.clone();
        let factory: AdapterClientFactory = Arc::new(move |_| {
            factory_creations.fetch_add(1, AtomicOrdering::SeqCst);
            Box::pin(async { Err("unsupported versions must not create a native client".into()) })
        });
        let app = sidecar_router_with_state(AdapterHttpState::with_client_factory(
            AdapterEventStore::open_in_memory("unused").unwrap(),
            factory,
        ));
        let routes = [
            "/rpc/auth/start",
            "/rpc/auth/verify",
            "/rpc/resume",
            "/rpc/connect",
            "/rpc/logout",
            "/rpc/dialogs",
            "/rpc/state/dialogs",
            "/rpc/state/account",
            "/rpc/state/account/refresh",
            "/rpc/users",
            "/rpc/users/search",
            "/rpc/spaces/members",
            "/rpc/state/chat",
            "/rpc/state/chat/history",
            "/rpc/history",
            "/rpc/chat/participants",
            "/rpc/chat/participants/add",
            "/rpc/chat/participants/groups",
            "/rpc/chat/participants/remove",
            "/rpc/chat/info",
            "/rpc/chat/delete",
            "/rpc/chat/create-dm",
            "/rpc/chat/create-thread",
            "/rpc/chat/create-reply-thread",
            "/rpc/chats/summaries",
            "/rpc/message/acks",
            "/rpc/message/acknowledge",
            "/rpc/chat/reply-thread-anchor",
            "/rpc/send",
            "/rpc/send_text",
            "/rpc/edit",
            "/rpc/message/press",
            "/rpc/delete",
            "/rpc/react",
            "/rpc/read",
            "/rpc/marked-unread",
            "/rpc/dialog/notifications",
            "/rpc/dialog/pinned",
            "/rpc/dialog/archived",
            "/rpc/typing",
            "/rpc/events/ack",
            "/rpc/upload",
        ];
        let old_version = (PROTOCOL_VERSION - 1).to_string();
        let future_version = (PROTOCOL_VERSION + 1).to_string();
        for route in routes {
            for version in [
                None,
                Some(old_version.as_str()),
                Some(future_version.as_str()),
                Some("invalid"),
            ] {
                let method = if route == "/rpc/state/account" {
                    "GET"
                } else {
                    "POST"
                };
                let mut request = Request::builder()
                    .method(method)
                    .uri(route)
                    .header(SESSION_NAMESPACE_HEADER, "account-1")
                    .header("content-type", "application/json");
                if let Some(version) = version {
                    request = request.header("x-inline-protocol-version", version);
                }
                let response = app
                    .clone()
                    .oneshot(request.body(Body::from("{}")).unwrap())
                    .await
                    .unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::UPGRADE_REQUIRED,
                    "{route}: {version:?}"
                );
                let response: SidecarResponse = json_response(response).await;
                assert!(
                    matches!(response.outcome, SidecarOutcome::Error(error) if error.category == ClientErrorCategory::ProtocolMismatch)
                );
            }
        }
        assert_eq!(creations.load(AtomicOrdering::SeqCst), 0);
        let health = app
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(health.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn generic_rpc_validates_body_version_before_creating_native_client() {
        let creations = Arc::new(AtomicUsize::new(0));
        let factory_creations = creations.clone();
        let factory: AdapterClientFactory = Arc::new(move |_| {
            factory_creations.fetch_add(1, AtomicOrdering::SeqCst);
            Box::pin(async { Err("current version reached native client creation".into()) })
        });
        let app = sidecar_router_with_state(AdapterHttpState::with_client_factory(
            AdapterEventStore::open_in_memory("unused").unwrap(),
            factory,
        ));
        for version in [PROTOCOL_VERSION - 1, PROTOCOL_VERSION + 1] {
            let request = SidecarRequest {
                protocol_version: version,
                id: SidecarRequestId::try_new("generic-version-test").unwrap(),
                command: SidecarCommand::Status,
            };
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/rpc")
                        .header("content-type", "application/json")
                        .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                        .header(SESSION_NAMESPACE_HEADER, "account-1")
                        .body(Body::from(serde_json::to_vec(&request).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let response: SidecarResponse = json_response(response).await;
            assert!(
                matches!(response.outcome, SidecarOutcome::Error(error) if error.category == ClientErrorCategory::ProtocolMismatch)
            );
        }
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/rpc")
                    .header("content-type", "application/json")
                    .header(SESSION_NAMESPACE_HEADER, "account-1")
                    .body(Body::from(
                        r#"{"id":"missing-version","command":{"type":"status"}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(creations.load(AtomicOrdering::SeqCst), 0);
        let request = SidecarRequest::current(
            SidecarRequestId::try_new("current-version").unwrap(),
            SidecarCommand::Status,
        );
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/rpc")
                    .header("content-type", "application/json")
                    .header(SESSION_NAMESPACE_HEADER, "account-1")
                    .body(Body::from(serde_json::to_vec(&request).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(creations.load(AtomicOrdering::SeqCst), 1);
    }

    #[tokio::test]
    async fn health_endpoint_reports_protocol_and_status() {
        let client = InlineClient::builder()
            .initial_status(inline_client::ClientStatus::Connected)
            .build()
            .spawn();
        let app = sidecar_router(client);

        let response = app
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let health: SidecarHealth = json_response(response).await;
        assert!(health.ok);
        assert_eq!(health.protocol.protocol_version, PROTOCOL_VERSION);
        assert_eq!(health.status, inline_client::ClientStatus::Connected);
    }

    #[tokio::test]
    async fn event_collector_persists_lossless_events_without_a_websocket() {
        let client = InlineClient::builder().build().spawn();
        let state = AdapterHttpState::new(client.clone());

        client
            .set_status(inline_client::ClientStatus::Connected, None)
            .await
            .unwrap();

        let replay = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let events = state.event_store().replay("test", 0).unwrap();
                if events.iter().any(|event| {
                    matches!(
                        &event.event,
                        inline_client::ClientEvent::StatusChanged {
                            status: inline_client::ClientStatus::Connected,
                            ..
                        }
                    )
                }) {
                    return events;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let connected = replay.iter().find(|event| {
            matches!(
                &event.event,
                inline_client::ClientEvent::StatusChanged {
                    status: inline_client::ClientStatus::Connected,
                    ..
                }
            )
        });
        assert!(connected.is_some());
    }

    #[tokio::test]
    async fn event_ack_endpoint_prunes_replay() {
        let client = InlineClient::builder().build().spawn();
        let state = AdapterHttpState::new(client);
        state
            .event_store()
            .append(inline_client::ClientEvent::ChatUpserted {
                chat_id: InlineId::new(7),
            })
            .unwrap();
        let app = sidecar_router_with_state(state.clone());
        let body = serde_json::to_vec(&EventsAckRequest {
            session_namespace: "test".to_owned(),
            generation: String::new(),
            sequence: 1,
        })
        .unwrap();

        let response = app
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .method("POST")
                    .uri("/rpc/events/ack")
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert!(state.event_store().replay("test", 1).unwrap().is_empty());
    }

    #[tokio::test]
    async fn event_ack_rejects_namespace_mismatch() {
        let client = InlineClient::builder().build().spawn();
        let state = AdapterHttpState::new(client);
        state
            .event_store()
            .append(inline_client::ClientEvent::ChatUpserted {
                chat_id: InlineId::new(7),
            })
            .unwrap();
        let app = sidecar_router_with_state(state.clone());
        let body = serde_json::to_vec(&EventsAckRequest {
            session_namespace: "other-account".to_owned(),
            generation: String::new(),
            sequence: 1,
        })
        .unwrap();

        let response = app
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .method("POST")
                    .uri("/rpc/events/ack")
                    .header(SESSION_NAMESPACE_HEADER, "test")
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(state.event_store().replay("test", 0).unwrap().len(), 1);
    }

    #[tokio::test]
    async fn replay_gap_response_includes_reconciliation_cursor() {
        let response = replay_gap_response(0, Some(1), 7, Some("generation-1".to_owned()));

        assert_eq!(response.status(), StatusCode::GONE);
        let error: EventsReplayError = json_response(response).await;
        assert_eq!(error.requested_after_sequence, Some(0));
        assert_eq!(error.oldest_retained_sequence, Some(1));
        assert_eq!(error.latest_sequence, Some(7));
    }

    #[tokio::test]
    async fn status_endpoint_dispatches_through_adapter_protocol() {
        let client = InlineClient::builder()
            .initial_status(inline_client::ClientStatus::Connected)
            .build()
            .spawn();
        let app = sidecar_router(client);

        let response = app
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .uri("/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let response: SidecarResponse = json_response(response).await;
        match response.outcome {
            SidecarOutcome::Ok(SidecarResult::Status(status)) => {
                assert_eq!(status.status, inline_client::ClientStatus::Connected);
                assert_eq!(status.protocol.protocol_version, PROTOCOL_VERSION);
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[tokio::test]
    async fn client_factory_isolates_and_reuses_account_namespaces() {
        let creations = Arc::new(AtomicUsize::new(0));
        let factory_creations = creations.clone();
        let factory: AdapterClientFactory = Arc::new(move |namespace| {
            let factory_creations = factory_creations.clone();
            Box::pin(async move {
                factory_creations.fetch_add(1, AtomicOrdering::SeqCst);
                let initial_status = if namespace == "alpha" {
                    ClientStatus::Connected
                } else {
                    ClientStatus::AuthRequired
                };
                Ok(AdapterClientRegistration {
                    client: InlineClient::builder()
                        .initial_status(initial_status)
                        .build()
                        .spawn(),
                    resume_stored_session: false,
                })
            })
        });
        let state = AdapterHttpState::with_client_factory(
            AdapterEventStore::open_in_memory("unused").unwrap(),
            factory,
        );
        let app = sidecar_router_with_state(state);

        for (namespace, expected) in [
            ("alpha", ClientStatus::Connected),
            ("alpha", ClientStatus::Connected),
            ("beta", ClientStatus::AuthRequired),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                        .uri("/status")
                        .header(SESSION_NAMESPACE_HEADER, namespace)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let response: SidecarResponse = json_response(response).await;
            match response.outcome {
                SidecarOutcome::Ok(SidecarResult::Status(status)) => {
                    assert_eq!(status.status, expected);
                }
                other => panic!("unexpected response: {other:?}"),
            }
        }
        assert_eq!(creations.load(AtomicOrdering::SeqCst), 2);

        let missing = app
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .uri("/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn client_factory_attaches_lossless_collector_before_resume() {
        let factory: AdapterClientFactory = Arc::new(move |_| {
            Box::pin(async move {
                Ok(AdapterClientRegistration {
                    client: InlineClient::builder().build().spawn(),
                    resume_stored_session: true,
                })
            })
        });
        let event_store = AdapterEventStore::open_in_memory("unused").unwrap();
        let state = AdapterHttpState::with_client_factory(event_store.clone(), factory);
        let app = sidecar_router_with_state(state);

        let response = app
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .uri("/status")
                    .header(SESSION_NAMESPACE_HEADER, "account-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let events = event_store.replay("account-1", 0).unwrap();
        assert!(events.iter().any(|event| matches!(
            event.event,
            inline_client::ClientEvent::StatusChanged {
                status: ClientStatus::AuthRequired,
                ..
            }
        )));
    }

    #[tokio::test]
    async fn logout_releases_factory_client_for_clean_recreation() {
        let creations = Arc::new(AtomicUsize::new(0));
        let factory_creations = creations.clone();
        let factory: AdapterClientFactory = Arc::new(move |_| {
            let factory_creations = factory_creations.clone();
            Box::pin(async move {
                factory_creations.fetch_add(1, AtomicOrdering::SeqCst);
                Ok(AdapterClientRegistration {
                    client: InlineClient::builder().build().spawn(),
                    resume_stored_session: false,
                })
            })
        });
        let state = AdapterHttpState::with_client_factory(
            AdapterEventStore::open_in_memory("unused").unwrap(),
            factory,
        );
        let app = sidecar_router_with_state(state);

        let status = app
            .clone()
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .uri("/status")
                    .header(SESSION_NAMESPACE_HEADER, "account-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(status.status(), StatusCode::OK);

        let logout = app
            .clone()
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .method("POST")
                    .uri("/rpc/logout")
                    .header(SESSION_NAMESPACE_HEADER, "account-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(logout.status(), StatusCode::OK);

        let recreated = app
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .uri("/status")
                    .header(SESSION_NAMESPACE_HEADER, "account-1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(recreated.status(), StatusCode::OK);
        assert_eq!(creations.load(AtomicOrdering::SeqCst), 2);
    }

    #[tokio::test]
    async fn resume_endpoint_returns_current_status_when_already_connected() {
        let client = InlineClient::builder()
            .initial_status(inline_client::ClientStatus::Connected)
            .build()
            .spawn();
        let app = sidecar_router(client);

        let response = app
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .method("POST")
                    .uri("/rpc/resume")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let response: SidecarResponse = json_response(response).await;
        match response.outcome {
            SidecarOutcome::Ok(SidecarResult::Status(status)) => {
                assert_eq!(status.status, inline_client::ClientStatus::Connected);
                assert_eq!(status.protocol.protocol_version, PROTOCOL_VERSION);
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[tokio::test]
    async fn send_route_dispatches_to_native_client() {
        let client = InlineClient::builder().build().spawn();
        let app = sidecar_router(client);

        let connect_body = serde_json::to_vec(&ConnectRequest::new(AuthCredential::AccessToken {
            token: AuthToken::try_new("token").unwrap(),
        }))
        .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .method("POST")
                    .uri("/rpc/connect")
                    .header("content-type", "application/json")
                    .body(Body::from(connect_body))
                    .unwrap(),
            )
            .await
            .unwrap();

        let send_body = serde_json::to_vec(&SendTextRequest::new(
            PeerRef::Chat {
                chat_id: InlineId::new(7),
            },
            "hello",
        ))
        .unwrap();
        let response = app
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .method("POST")
                    .uri("/rpc/send")
                    .header("content-type", "application/json")
                    .body(Body::from(send_body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let response: SidecarResponse = json_response(response).await;
        match response.outcome {
            SidecarOutcome::Ok(SidecarResult::Message(message)) => {
                assert_eq!(message.message_id, Some(InlineId::new(1)));
                assert_eq!(
                    message.state,
                    Some(inline_client::TransactionState::Completed)
                );
                assert!(message.failure.is_none());
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[tokio::test]
    async fn http_send_edit_and_multipart_caption_preserve_explicit_utf16_entities() {
        let client = InlineClient::builder().build().spawn();
        client
            .connect(ConnectRequest::new(AuthCredential::AccessToken {
                token: AuthToken::try_new("test-token").unwrap(),
            }))
            .await
            .unwrap();
        let app = sidecar_router(client.clone());
        let entity = inline_client::MessageEntityRecord {
            kind: "TYPE_BOLD".into(),
            offset: 3,
            length: 4,
            user_id: None,
            agent_id: None,
            group_id: None,
            chat_id: None,
            value: None,
        };
        let mut send = SendTextRequest::new(
            PeerRef::Chat {
                chat_id: InlineId::new(7),
            },
            "😀 text",
        );
        send.entities = vec![entity.clone()];
        let edit = EditMessageRequest {
            chat_id: InlineId::new(7),
            message_id: InlineId::new(1),
            text: "😀 edit".into(),
            entities: vec![entity.clone()],
            external_id: None,
            parse_markdown: false,
        };
        for (route, body) in [
            ("/rpc/send", serde_json::to_vec(&send).unwrap()),
            ("/rpc/edit", serde_json::to_vec(&edit).unwrap()),
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(route)
                        .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                        .header("content-type", "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            let response: SidecarResponse = json_response(response).await;
            assert!(
                matches!(response.outcome, SidecarOutcome::Ok(_)),
                "{route}: {:?}",
                response.outcome
            );
        }
        let upload = UploadRequest {
            peer: send.peer,
            kind: inline_client::MediaKind::Document,
            file_name: Some("test.txt".into()),
            mime_type: Some("text/plain".into()),
            size_bytes: Some(4),
            caption: Some("😀 file".into()),
            entities: vec![entity.clone()],
            width: None,
            height: None,
            duration_ms: None,
            external_id: None,
            random_id: None,
            reply_to_message_id: None,
            details: Default::default(),
        };
        let metadata = serde_json::to_string(&upload).unwrap();
        let multipart = format!(
            "--boundary\r\nContent-Disposition: form-data; name=\"metadata\"\r\nContent-Type: application/json\r\n\r\n{metadata}\r\n--boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"test.txt\"\r\nContent-Type: text/plain\r\n\r\nfile\r\n--boundary--\r\n"
        );
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/rpc/upload")
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .header("content-type", "multipart/form-data; boundary=boundary")
                    .body(Body::from(multipart))
                    .unwrap(),
            )
            .await
            .unwrap();
        let response: SidecarResponse = json_response(response).await;
        assert!(
            matches!(
                response.outcome,
                SidecarOutcome::Ok(SidecarResult::Message(_))
            ),
            "{:?}",
            response.outcome
        );
        let history = client
            .history(HistoryRequest {
                chat_id: InlineId::new(7),
                limit: Some(10),
                before_message_id: None,
                after_message_id: None,
            })
            .await
            .unwrap();
        assert_eq!(history.messages.len(), 2);
        assert_eq!(history.messages[0].metadata.entities, vec![entity.clone()]);
        assert_eq!(
            history.messages[0].content,
            inline_client::MessageContent::Text {
                text: "😀 edit".into()
            }
        );
        assert_eq!(history.messages[1].metadata.entities, vec![entity]);
        assert!(
            matches!(&history.messages[1].content, inline_client::MessageContent::Media { caption: Some(caption), .. } if caption == "😀 file")
        );
        let media_before = history.messages[1].content.clone();
        let clear = EditMessageRequest {
            chat_id: InlineId::new(7),
            message_id: InlineId::new(2),
            text: String::new(),
            entities: Vec::new(),
            external_id: None,
            parse_markdown: false,
        };
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/rpc/edit")
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&clear).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let response: SidecarResponse = json_response(response).await;
        assert!(matches!(response.outcome, SidecarOutcome::Ok(_)));
        let history = client
            .history(HistoryRequest {
                chat_id: InlineId::new(7),
                limit: Some(10),
                before_message_id: None,
                after_message_id: None,
            })
            .await
            .unwrap();
        assert!(history.messages[1].metadata.entities.is_empty());
        let mut expected = media_before;
        if let inline_client::MessageContent::Media { caption, .. } = &mut expected {
            *caption = Some(String::new());
        }
        assert_eq!(
            history.messages[1].content, expected,
            "clearing a caption retains the original media identity"
        );
    }

    #[tokio::test]
    async fn invalid_entity_http_requests_fail_before_connection_or_upload_work() {
        let app = sidecar_router(InlineClient::builder().build().spawn());
        let entity = serde_json::json!({"kind":"TYPE_BOLD", "offset":1, "length":1});
        let bodies = [
            (
                "/rpc/send",
                serde_json::json!({"peer":{"type":"chat","chat_id":7},"text":"😀","entities":[entity.clone()]}),
            ),
            (
                "/rpc/edit",
                serde_json::json!({"chat_id":7,"message_id":1,"text":"😀","entities":[entity.clone()]}),
            ),
        ];
        for (route, body) in bodies {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(route)
                        .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                        .header("content-type", "application/json")
                        .body(Body::from(serde_json::to_vec(&body).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let response: SidecarResponse = json_response(response).await;
            assert!(
                matches!(response.outcome, SidecarOutcome::Error(error) if error.category == ClientErrorCategory::InvalidInput),
                "{route}"
            );
        }
        let metadata = serde_json::json!({"peer":{"type":"chat","chat_id":7},"kind":"document","caption":"😀","entities":[entity]});
        let multipart = format!(
            "--boundary\r\nContent-Disposition: form-data; name=\"metadata\"\r\n\r\n{metadata}\r\n--boundary\r\nContent-Disposition: form-data; name=\"file\"; filename=\"test.txt\"\r\n\r\nfile\r\n--boundary--\r\n"
        );
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/rpc/upload")
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .header("content-type", "multipart/form-data; boundary=boundary")
                    .body(Body::from(multipart))
                    .unwrap(),
            )
            .await
            .unwrap();
        let response: SidecarResponse = json_response(response).await;
        assert!(
            matches!(response.outcome, SidecarOutcome::Error(error) if error.category == ClientErrorCategory::InvalidInput)
        );
    }

    #[tokio::test]
    async fn chat_summaries_page_accessible_chats() {
        for after_chat_id in [0, 6] {
            let backend = InMemoryBackend::new();
            backend.handle_rpc(move |method, input| {
                assert_eq!(method, proto::Method::GetChats);
                let proto::rpc_call::Input::GetChats(input) = input else {
                    panic!("expected GetChats");
                };
                assert_eq!(input.limit, Some(100));
                assert_eq!(input.order(), proto::ChatListOrder::Id);
                assert_eq!(input.scope(), proto::ChatListScope::Accessible);
                assert_eq!(
                    input.offset.map(|o| o.chat_id),
                    (after_chat_id > 0).then_some(6)
                );
                Box::pin(async move {
                    Ok(proto::rpc_result::Result::GetChats(proto::GetChatsResult {
                        chats: vec![
                            proto::Chat {
                                id: 7,
                                auto_delete_period: Some(604800),
                                ..Default::default()
                            },
                            proto::Chat {
                                id: 8,
                                ..Default::default()
                            },
                        ],
                        next_offset: (after_chat_id == 0).then_some(proto::ChatListOffset {
                            chat_id: 8,
                            date: None,
                        }),
                        ..Default::default()
                    }))
                })
            });
            let client = InlineClient::builder().backend(backend).build().spawn();
            let command = SidecarCommand::ChatSummaries(ChatSummariesRequest { after_chat_id });
            assert_eq!(
                handle_command(&client, command).await.unwrap(),
                SidecarResult::ChatSummaries {
                    threads: Vec::new(),
                    chats: vec![
                        AutoDeletePeriod {
                            chat_id: 7,
                            period: 604800
                        },
                        AutoDeletePeriod {
                            chat_id: 8,
                            period: 0
                        }
                    ],
                    next_after_chat_id: if after_chat_id == 0 { 8 } else { 0 }
                }
            );
        }
    }

    async fn connected_client(backend: InMemoryBackend) -> InlineClient {
        let client = InlineClient::builder().backend(backend).build().spawn();
        client
            .connect(ConnectRequest::new(AuthCredential::AccessToken {
                token: AuthToken::try_new("token").unwrap(),
            }))
            .await
            .unwrap();
        client
    }

    #[tokio::test]
    async fn participant_groups_filters_by_user_and_rejects_wrong_result() {
        let backend = InMemoryBackend::new();
        backend.handle_rpc(|method, input| {
            Box::pin(async move {
                assert_eq!(method, proto::Method::GetChatParticipants);
                let proto::rpc_call::Input::GetChatParticipants(input) = input else {
                    panic!("expected GetChatParticipants")
                };
                if input.chat_id == 8 {
                    return Ok(proto::rpc_result::Result::SendMessage(Default::default()));
                }
                assert_eq!(input.chat_id, 7);
                let group = |name: &str, user_id| proto::UserGroup {
                    name: name.into(),
                    user_ids: vec![user_id],
                    ..Default::default()
                };
                Ok(proto::rpc_result::Result::GetChatParticipants(
                    proto::GetChatParticipantsResult {
                        participants: vec![
                            proto::ChatParticipant {
                                user_id: 42,
                                date: 0,
                            },
                            proto::ChatParticipant {
                                user_id: 43,
                                date: 0,
                            },
                        ],
                        groups: vec![group("Design", 42), group("Ops", 44), group("Research", 42)],
                        ..Default::default()
                    },
                ))
            })
        });
        let client = connected_client(backend).await;
        let groups = |chat_id, user_id| {
            handle_command(
                &client,
                SidecarCommand::ParticipantGroups(inline_client::RemoveChatParticipantRequest {
                    chat_id: InlineId::new(chat_id),
                    user_id: InlineId::new(user_id),
                }),
            )
        };
        assert!(
            matches!(groups(7, 42).await.unwrap(), SidecarResult::ParticipantGroups(names) if names == ["Design", "Research"])
        );
        assert!(
            matches!(groups(7, 43).await.unwrap(), SidecarResult::ParticipantGroups(names) if names.is_empty())
        );
        assert!(matches!(
            groups(8, 42).await,
            Err(ClientRequestError::Backend(_))
        ));
    }

    #[tokio::test]
    async fn chat_pins_preserves_order_and_rejects_wrong_result() {
        let backend = InMemoryBackend::new();
        backend.handle_rpc(|method, input| {
            Box::pin(async move {
                assert_eq!(method, proto::Method::GetChat);
                let proto::rpc_call::Input::GetChat(input) = input else {
                    panic!("expected GetChat")
                };
                assert!(!input.include_recent_messages);
                let Some(proto::input_peer::Type::Chat(peer)) = input.peer_id.unwrap().r#type
                else {
                    panic!("expected chat peer")
                };
                match peer.chat_id {
                    7 => Ok(proto::rpc_result::Result::GetChat(proto::GetChatResult {
                        chat: Some(proto::Chat {
                            id: 7,
                            ..Default::default()
                        }),
                        pinned_message_ids: vec![12, 11],
                        ..Default::default()
                    })),
                    8 => Ok(proto::rpc_result::Result::SendMessage(Default::default())),
                    9 => Ok(proto::rpc_result::Result::GetChat(proto::GetChatResult {
                        chat: Some(proto::Chat {
                            id: 7,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    _ => panic!("unexpected chat"),
                }
            })
        });
        let client = connected_client(backend).await;
        let pins = |id| {
            handle_command(
                &client,
                SidecarCommand::ChatPins(ChatStateRequest {
                    chat_id: InlineId::new(id),
                }),
            )
        };
        assert!(matches!(pins(7).await.unwrap(), SidecarResult::ChatPins(ids) if ids == [12, 11]));
        assert!(matches!(pins(8).await, Err(ClientRequestError::Backend(_))));
        assert!(matches!(pins(9).await, Err(ClientRequestError::Backend(_))));
    }

    #[tokio::test]
    async fn chat_participants_route_dispatches_to_native_client() {
        let backend = InMemoryBackend::new();
        backend.set_chat_participants(
            InlineId::new(7),
            vec![ChatParticipantRecord {
                user_id: InlineId::new(42),
                date: Some(100),
            }],
        );
        let client = InlineClient::builder().backend(backend).build().spawn();
        let app = sidecar_router(client);

        let connect_body = serde_json::to_vec(&ConnectRequest::new(AuthCredential::AccessToken {
            token: AuthToken::try_new("token").unwrap(),
        }))
        .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .method("POST")
                    .uri("/rpc/connect")
                    .header("content-type", "application/json")
                    .body(Body::from(connect_body))
                    .unwrap(),
            )
            .await
            .unwrap();

        let body = serde_json::to_vec(&ChatParticipantsRequest {
            chat_id: InlineId::new(7),
        })
        .unwrap();
        let response = app
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .method("POST")
                    .uri("/rpc/chat/participants")
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let response: SidecarResponse = json_response(response).await;
        match response.outcome {
            SidecarOutcome::Ok(SidecarResult::ChatParticipants(page)) => {
                assert_eq!(page.participants.len(), 1);
                assert_eq!(page.participants[0].user_id, InlineId::new(42));
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[tokio::test]
    async fn clear_history_uses_the_dialog_peer_and_propagates_refusals() {
        use proto::input_peer::Type;
        let backend = InMemoryBackend::new();
        let mut dm = inline_client::DialogRecord::new(InlineId::new(7));
        dm.kind = inline_client::ConversationKind::DirectMessage;
        dm.peer_user_id = Some(InlineId::new(42));
        backend.upsert_dialog(dm);
        let mut chat = inline_client::DialogRecord::new(InlineId::new(8));
        chat.kind = inline_client::ConversationKind::Chat;
        backend.upsert_dialog(chat);
        backend.upsert_dialog(inline_client::DialogRecord::new(InlineId::new(9)));
        backend.handle_rpc(|method, input| {
            Box::pin(async move {
                assert_eq!(method, proto::Method::ClearChatHistory);
                let proto::rpc_call::Input::ClearChatHistory(input) = input else {
                    panic!("unexpected RPC")
                };
                let Some(proto::clear_chat_history_input::Target::PeerId(peer)) = input.target
                else {
                    panic!("missing peer")
                };
                if input.keep_last_days == 7 {
                    assert!(input.delete_reply_threads);
                    assert_eq!(
                        peer.r#type,
                        Some(Type::User(proto::InputPeerUser { user_id: 42 }))
                    );
                    Ok(proto::rpc_result::Result::ClearChatHistory(
                        Default::default(),
                    ))
                } else {
                    assert_eq!(input.keep_last_days, 0);
                    assert!(!input.delete_reply_threads);
                    assert_eq!(
                        peer.r#type,
                        Some(Type::Chat(proto::InputPeerChat { chat_id: 8 }))
                    );
                    Err(inline_client::BackendError::new(
                        ClientErrorCategory::PermissionDenied,
                        "denied",
                    ))
                }
            })
        });
        let client = connected_client(backend).await;
        let clear = |id, days, threads| {
            SidecarCommand::ClearHistory(ClearHistoryRequest {
                chat_id: InlineId::new(id),
                keep_last_days: days,
                delete_reply_threads: threads,
            })
        };
        assert!(matches!(
            handle_command(&client, clear(7, 7, true)).await,
            Ok(SidecarResult::Empty)
        ));
        for (id, days) in [(7, -1), (7, 36501), (9, 0), (10, 0)] {
            assert!(
                handle_command(&client, clear(id, days, false))
                    .await
                    .is_err()
            );
        }
        let err = handle_command(&client, clear(8, 0, false))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ClientRequestError::Backend(e) if e.category == ClientErrorCategory::PermissionDenied)
        );
    }

    #[tokio::test]
    async fn chat_management_routes_dispatch_to_native_client() {
        let client = InlineClient::builder()
            .backend(InMemoryBackend::new())
            .build()
            .spawn();
        let app = sidecar_router(client);
        let connect_body = serde_json::to_vec(&ConnectRequest::new(AuthCredential::AccessToken {
            token: AuthToken::try_new("token").unwrap(),
        }))
        .unwrap();
        app.clone()
            .oneshot(
                Request::builder()
                    .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                    .method("POST")
                    .uri("/rpc/connect")
                    .header("content-type", "application/json")
                    .body(Body::from(connect_body))
                    .unwrap(),
            )
            .await
            .unwrap();

        let requests = [
            (
                "/rpc/pin",
                serde_json::to_vec(&PinMessageRequest {
                    chat_id: InlineId::new(7),
                    message_id: InlineId::new(11),
                    unpin: false,
                })
                .unwrap(),
            ),
            (
                "/rpc/chat/participants/add",
                serde_json::to_vec(&inline_client::AddChatParticipantRequest {
                    chat_id: InlineId::new(7),
                    user_id: InlineId::new(42),
                })
                .unwrap(),
            ),
            (
                "/rpc/chat/info",
                serde_json::to_vec(&inline_client::UpdateChatInfoRequest {
                    chat_id: InlineId::new(7),
                    title: Some("Renamed".to_owned()),
                    emoji: None,
                })
                .unwrap(),
            ),
            (
                "/rpc/marked-unread",
                serde_json::to_vec(&inline_client::SetMarkedUnreadRequest {
                    chat_id: InlineId::new(7),
                    unread: true,
                })
                .unwrap(),
            ),
            (
                "/rpc/dialog/notifications",
                serde_json::to_vec(&inline_client::UpdateDialogNotificationsRequest {
                    chat_id: InlineId::new(7),
                    mode: Some(inline_client::DialogNotificationMode::None),
                })
                .unwrap(),
            ),
            (
                "/rpc/chat/participants/remove",
                serde_json::to_vec(&inline_client::RemoveChatParticipantRequest {
                    chat_id: InlineId::new(7),
                    user_id: InlineId::new(42),
                })
                .unwrap(),
            ),
            (
                "/rpc/chat/delete",
                serde_json::to_vec(&inline_client::DeleteChatRequest {
                    chat_id: InlineId::new(7),
                })
                .unwrap(),
            ),
        ];

        for (uri, body) in requests {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .header("x-inline-protocol-version", PROTOCOL_VERSION.to_string())
                        .method("POST")
                        .uri(uri)
                        .header("content-type", "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "route {uri}");
            let response: SidecarResponse = json_response(response).await;
            assert!(
                matches!(&response.outcome, SidecarOutcome::Ok(SidecarResult::Empty)),
                "route {uri} returned {:?}",
                response.outcome
            );
        }
    }
}
