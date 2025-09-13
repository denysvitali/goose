use anyhow::Result;
use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::{Html, IntoResponse, Response},
    routing::get,
    Json, Router,
};
use futures::{sink::SinkExt, stream::StreamExt};
use goose::agents::{Agent, AgentEvent};
use goose::conversation::message::Message as GooseMessage;
use goose::conversation::Conversation;
use goose::session;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, net::SocketAddr, path::PathBuf, sync::Arc};
use tokio::sync::{Mutex, RwLock};
use tower_http::cors::{Any, CorsLayer};
use tower_http::services::ServeDir;
use tracing::{debug, error, info, warn};

type SessionStore = Arc<RwLock<HashMap<String, Arc<Mutex<Conversation>>>>>;
type CancellationStore = Arc<RwLock<HashMap<String, tokio::task::AbortHandle>>>;
type ConnectionStore = Arc<RwLock<HashMap<String, Vec<Arc<Mutex<futures::stream::SplitSink<WebSocket, Message>>>>>>>;

#[derive(Clone)]
struct AppState {
    agent: Arc<Agent>,
    sessions: SessionStore,
    cancellations: CancellationStore,
    connections: ConnectionStore,
    config: Arc<ServerConfig>,
}

#[derive(Clone, Debug)]
struct ServerConfig {
    assets_path: Option<PathBuf>,
    port: u16,
    host: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(tag = "type")]
enum WebSocketMessage {
    #[serde(rename = "message")]
    Message {
        content: String,
        session_id: String,
        timestamp: i64,
    },
    #[serde(rename = "cancel")]
    Cancel { session_id: String },
    #[serde(rename = "response")]
    Response {
        content: String,
        role: String,
        timestamp: i64,
    },
    #[serde(rename = "tool_request")]
    ToolRequest {
        id: String,
        tool_name: String,
        arguments: serde_json::Value,
    },
    #[serde(rename = "tool_response")]
    ToolResponse {
        id: String,
        result: serde_json::Value,
        is_error: bool,
    },
    #[serde(rename = "tool_confirmation")]
    ToolConfirmation {
        id: String,
        tool_name: String,
        arguments: serde_json::Value,
        needs_confirmation: bool,
    },
    #[serde(rename = "error")]
    Error { message: String },
    #[serde(rename = "thinking")]
    Thinking { message: String },
    #[serde(rename = "context_exceeded")]
    ContextExceeded { message: String },
    #[serde(rename = "cancelled")]
    Cancelled { message: String },
    #[serde(rename = "complete")]
    Complete { message: String },
    #[serde(rename = "session_list")]
    SessionList { sessions: Vec<SessionInfo> },
    #[serde(rename = "session_created")]
    SessionCreated { session_id: String },
    #[serde(rename = "session_switched")]
    SessionSwitched { session_id: String },
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct SessionInfo {
    id: String,
    name: String,
    message_count: usize,
    last_active: i64,
    is_active: bool,
}

#[derive(Deserialize, Debug)]
struct ConfigUpdate {
    assets_path: Option<String>,
}

pub async fn handle_web(port: u16, host: String, open: bool) -> Result<()> {
    // Setup enhanced logging with file output
    let log_dir = std::env::current_dir()?.join("goose_web_logs");
    std::fs::create_dir_all(&log_dir)?;
    
    // Setup logging without file parameter for now
    crate::logging::setup_logging(Some("goose-web"), None)?;
    
    info!("Starting Goose web server with enhanced logging");
    info!("Log directory: {}", log_dir.display());

    // Load config and create agent just like the CLI does
    let config = goose::config::Config::global();

    let provider_name: String = match config.get_param("GOOSE_PROVIDER") {
        Ok(p) => p,
        Err(_) => {
            eprintln!("No provider configured. Run 'goose configure' first");
            std::process::exit(1);
        }
    };

    let model: String = match config.get_param("GOOSE_MODEL") {
        Ok(m) => m,
        Err(_) => {
            eprintln!("No model configured. Run 'goose configure' first");
            std::process::exit(1);
        }
    };

    let model_config = goose::model::ModelConfig::new(&model)?;

    // Create the agent
    let agent = Agent::new();
    let provider = goose::providers::create(&provider_name, model_config)?;
    agent.update_provider(provider).await?;

    // Load and enable extensions from config
    let extensions = goose::config::ExtensionConfigManager::get_all()?;
    for ext_config in extensions {
        if ext_config.enabled {
            if let Err(e) = agent.add_extension(ext_config.config.clone()).await {
                eprintln!(
                    "Warning: Failed to load extension {}: {}",
                    ext_config.config.name(),
                    e
                );
            }
        }
    }

    let config = Arc::new(ServerConfig {
        assets_path: None,
        port,
        host: host.clone(),
    });
    
    let state = AppState {
        agent: Arc::new(agent),
        sessions: Arc::new(RwLock::new(HashMap::new())),
        cancellations: Arc::new(RwLock::new(HashMap::new())),
        connections: Arc::new(RwLock::new(HashMap::new())),
        config,
    };
    
    info!("Server state initialized with support for multiple concurrent chats");

    // Build enhanced router with state already applied to handlers
    let mut app = Router::new()
        .route("/", get(serve_index))
        .route("/session/{session_name}", get(serve_session))
        .route("/ws", get(websocket_handler))
        .route("/api/health", get(health_check))
        .route("/api/sessions", get(list_sessions))
        .route("/api/sessions/{session_id}", get(get_session))
        .route("/api/config", get(get_config))
        .route("/api/active_connections", get(get_active_connections))
        .route("/static/{*path}", get(serve_static))
        .with_state(state)
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods(Any)
                .allow_headers(Any),
        );
    
    // Add assets directory serving if configured
    if let Ok(assets_env) = std::env::var("GOOSE_WEB_ASSETS_PATH") {
        let assets_path = PathBuf::from(assets_env);
        if assets_path.exists() {
            info!("Serving assets from: {}", assets_path.display());
            app = app.nest_service("/assets", ServeDir::new(assets_path));
        } else {
            warn!("Assets path does not exist: {}", assets_path.display());
        }
    }

    let addr: SocketAddr = format!("{}:{}", host, port).parse()?;

    println!("\n🪿 Starting Enhanced Goose Web Server");
    println!("   Provider: {} | Model: {}", provider_name, model);
    println!(
        "   Working directory: {}",
        std::env::current_dir()?.display()
    );
    println!("   Server: http://{}", addr);
    println!("   Logs: {}", log_dir.display());
    if let Ok(assets) = std::env::var("GOOSE_WEB_ASSETS_PATH") {
        println!("   Assets: {}", assets);
    }
    println!("   Features: Multiple concurrent chats, asset serving, comprehensive logging");
    println!("   Press Ctrl+C to stop\n");
    
    info!("Server starting on http://{}", addr);

    if open {
        // Open browser
        let url = format!("http://{}", addr);
        info!("Opening browser to {}", url);
        if let Err(e) = webbrowser::open(&url) {
            error!("Failed to open browser: {}", e);
            eprintln!("Failed to open browser: {}", e);
        }
    }

    let listener = tokio::net::TcpListener::bind(addr).await?;
    
    // The app already has state baked in from .with_state() call
    // axum 0.8 requires us to use the router directly
    let result = axum::serve(listener, app).await;
    if let Err(e) = result {
        error!("Server error: {}", e);
        eprintln!("Server error: {}", e);
    }

    Ok(())
}

async fn serve_index(State(_state): State<AppState>) -> Html<String> {
    // Check if enhanced UI is requested via environment variable
    let use_enhanced = std::env::var("GOOSE_WEB_ENHANCED").unwrap_or_default() == "true";
    
    if use_enhanced {
        info!("Serving enhanced UI");
        Html(include_str!("../../static/index_enhanced.html").to_string())
    } else {
        Html(include_str!("../../static/index.html").to_string())
    }
}

async fn serve_session(
    axum::extract::Path(session_name): axum::extract::Path<String>,
) -> Html<String> {
    let html = include_str!("../../static/index.html");
    // Inject the session name into the HTML so JavaScript can use it
    let html_with_session = html.replace(
        "<script src=\"/static/script.js\"></script>",
        &format!(
            "<script>window.GOOSE_SESSION_NAME = '{}';</script>\n    <script src=\"/static/script.js\"></script>",
            session_name
        )
    );
    Html(html_with_session)
}

async fn serve_static(axum::extract::Path(path): axum::extract::Path<String>) -> Response {
    let use_enhanced = std::env::var("GOOSE_WEB_ENHANCED").unwrap_or_default() == "true";
    
    match path.as_str() {
        "style.css" => {
            if use_enhanced {
                (
                    [("content-type", "text/css")],
                    include_str!("../../static/style_enhanced.css"),
                )
                    .into_response()
            } else {
                (
                    [("content-type", "text/css")],
                    include_str!("../../static/style.css"),
                )
                    .into_response()
            }
        }
        "script.js" => {
            if use_enhanced {
                (
                    [("content-type", "application/javascript")],
                    include_str!("../../static/script_enhanced.js"),
                )
                    .into_response()
            } else {
                (
                    [("content-type", "application/javascript")],
                    include_str!("../../static/script.js"),
                )
                    .into_response()
            }
        }
        "style_enhanced.css" => (
            [("content-type", "text/css")],
            include_str!("../../static/style_enhanced.css"),
        )
            .into_response(),
        "script_enhanced.js" => (
            [("content-type", "application/javascript")],
            include_str!("../../static/script_enhanced.js"),
        )
            .into_response(),
        "img/logo_dark.png" => (
            [("content-type", "image/png")],
            include_bytes!("../../../../documentation/static/img/logo_dark.png").to_vec(),
        )
            .into_response(),
        "img/logo_light.png" => (
            [("content-type", "image/png")],
            include_bytes!("../../../../documentation/static/img/logo_light.png").to_vec(),
        )
            .into_response(),
        _ => (http::StatusCode::NOT_FOUND, "Not found").into_response(),
    }
}

async fn health_check() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "ok",
        "service": "goose-web"
    }))
}

async fn list_sessions() -> Json<serde_json::Value> {
    match session::list_sessions() {
        Ok(sessions) => {
            let session_info: Vec<serde_json::Value> = sessions
                .into_iter()
                .filter_map(|(name, path)| {
                    session::read_metadata(&path).ok().map(|metadata| {
                        serde_json::json!({
                            "name": name,
                            "path": path,
                            "description": metadata.description,
                            "message_count": metadata.message_count,
                            "working_dir": metadata.working_dir
                        })
                    })
                })
                .collect();

            Json(serde_json::json!({
                "sessions": session_info
            }))
        }
        Err(e) => Json(serde_json::json!({
            "error": e.to_string()
        })),
    }
}
async fn get_session(
    axum::extract::Path(session_id): axum::extract::Path<String>,
) -> Json<serde_json::Value> {
    let session_file = match session::get_path(session::Identifier::Name(session_id)) {
        Ok(path) => path,
        Err(e) => {
            return Json(serde_json::json!({
                "error": format!("Invalid session ID: {}", e)
            }));
        }
    };

    let error_response = |e: Box<dyn std::error::Error>| {
        Json(serde_json::json!({
            "error": e.to_string()
        }))
    };

    match session::read_messages(&session_file) {
        Ok(messages) => match session::read_metadata(&session_file) {
            Ok(metadata) => Json(serde_json::json!({
                "metadata": metadata,
                "messages": messages
            })),
            Err(e) => error_response(e.into()),
        },
        Err(e) => error_response(e.into()),
    }
}

async fn websocket_handler(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_socket(socket, state))
}

async fn handle_socket(socket: WebSocket, state: AppState) {
    let (sender, mut receiver) = socket.split();
    let sender = Arc::new(Mutex::new(sender));
    let connection_id = uuid::Uuid::new_v4().to_string();
    
    info!("New WebSocket connection established: {}", connection_id);

    while let Some(msg) = receiver.next().await {
        if let Ok(msg) = msg {
            match msg {
                Message::Text(text) => {
                    match serde_json::from_str::<WebSocketMessage>(&text.to_string()) {
                        Ok(WebSocketMessage::Message {
                            content,
                            session_id,
                            ..
                        }) => {
                            info!("Received message for session {}: {}", session_id, content.chars().take(100).collect::<String>());
                            // Store connection for this session
                            {
                                let mut connections = state.connections.write().await;
                                connections
                                    .entry(session_id.clone())
                                    .or_insert_with(Vec::new)
                                    .push(sender.clone());
                            }
                            
                            // Get session file path from session_id
                            let session_file = match session::get_path(session::Identifier::Name(
                                session_id.clone(),
                            )) {
                                Ok(path) => path,
                                Err(e) => {
                                    error!("Failed to get session path for {}: {}", session_id, e);
                                    continue;
                                }
                            };

                            // Get or create session in memory (for fast access during processing)
                            let session_messages = {
                                let sessions = state.sessions.read().await;
                                if let Some(session) = sessions.get(&session_id) {
                                    session.clone()
                                } else {
                                    drop(sessions);
                                    let mut sessions = state.sessions.write().await;

                                    // Load existing messages from JSONL file if it exists
                                    let existing_messages =
                                        session::read_messages(&session_file).unwrap_or_default();

                                    let new_session = Arc::new(Mutex::new(existing_messages));
                                    sessions.insert(session_id.clone(), new_session.clone());
                                    new_session
                                }
                            };

                            // Clone sender for async processing
                            let sender_clone = sender.clone();
                            let agent = state.agent.clone();

                            // Process message in a separate task to allow streaming
                            debug!("Spawning task to process message for session {}", session_id);
                            let task_handle = tokio::spawn(async move {
                                let result = process_message_streaming(
                                    &agent,
                                    session_messages,
                                    session_file,
                                    content,
                                    sender_clone,
                                )
                                .await;

                                if let Err(e) = result {
                                    error!("Error processing message: {}", e);
                                }
                            });

                            // Store the abort handle
                            {
                                let mut cancellations = state.cancellations.write().await;
                                cancellations
                                    .insert(session_id.clone(), task_handle.abort_handle());
                            }

                            // Wait for task completion and handle abort
                            let sender_for_abort = sender.clone();
                            let session_id_for_cleanup = session_id.clone();
                            let cancellations_for_cleanup = state.cancellations.clone();

                            tokio::spawn(async move {
                                match task_handle.await {
                                    Ok(_) => {
                                        // Task completed normally
                                    }
                                    Err(e) if e.is_cancelled() => {
                                        // Task was aborted
                                        let mut sender = sender_for_abort.lock().await;
                                        let _ = sender
                                            .send(Message::Text(
                                                serde_json::to_string(
                                                    &WebSocketMessage::Cancelled {
                                                        message: "Operation cancelled by user"
                                                            .to_string(),
                                                    },
                                                )
                                                .unwrap()
                                                .into(),
                                            ))
                                            .await;
                                    }
                                    Err(e) => {
                                        error!("Task error: {}", e);
                                    }
                                }

                                // Clean up cancellation token
                                {
                                    let mut cancellations = cancellations_for_cleanup.write().await;
                                    cancellations.remove(&session_id_for_cleanup);
                                }
                            });
                        }
                        Ok(WebSocketMessage::Cancel { session_id }) => {
                            info!("Cancellation request received for session {}", session_id);
                            // Cancel the active operation for this session
                            let abort_handle = {
                                let mut cancellations = state.cancellations.write().await;
                                cancellations.remove(&session_id)
                            };

                            if let Some(handle) = abort_handle {
                                handle.abort();

                                // Send cancellation confirmation
                                let mut sender = sender.lock().await;
                                let _ = sender
                                    .send(Message::Text(
                                        serde_json::to_string(&WebSocketMessage::Cancelled {
                                            message: "Operation cancelled".to_string(),
                                        })
                                        .unwrap()
                                        .into(),
                                    ))
                                    .await;
                            }
                        }
                        Ok(_) => {
                            // Ignore other message types
                        }
                        Err(e) => {
                            error!("Failed to parse WebSocket message: {}", e);
                            warn!("Raw message that failed to parse: {}", text);
                        }
                    }
                }
                Message::Close(_) => {
                    info!("WebSocket connection {} closing", connection_id);
                    break;
                }
                _ => {}
            }
        } else {
            warn!("WebSocket connection {} received invalid message", connection_id);
            break;
        }
    }
    
    info!("WebSocket connection {} closed", connection_id);
}

async fn process_message_streaming(
    agent: &Agent,
    session_messages: Arc<Mutex<Conversation>>,
    session_file: std::path::PathBuf,
    content: String,
    sender: Arc<Mutex<futures::stream::SplitSink<WebSocket, Message>>>,
) -> Result<()> {
    use futures::StreamExt;
    use goose::agents::SessionConfig;
    use goose::conversation::message::MessageContent;
    use goose::session;

    // Create a user message
    let user_message = GooseMessage::user().with_text(content.clone());

    // Messages will be auto-compacted in agent.reply() if needed
    let messages: Conversation = {
        let mut session_msgs = session_messages.lock().await;
        session_msgs.push(user_message.clone());
        session_msgs.clone()
    };

    // Persist messages to JSONL file with provider for automatic description generation
    let provider = agent.provider().await;
    if provider.is_err() {
        let error_msg = "I'm not properly configured yet. Please configure a provider through the CLI first using `goose configure`.".to_string();
        let mut sender = sender.lock().await;
        let _ = sender
            .send(Message::Text(
                serde_json::to_string(&WebSocketMessage::Response {
                    content: error_msg,
                    role: "assistant".to_string(),
                    timestamp: chrono::Utc::now().timestamp_millis(),
                })
                .unwrap()
                .into(),
            ))
            .await;
        return Ok(());
    }

    let provider = provider.unwrap();
    let working_dir = Some(std::env::current_dir()?);
    session::persist_messages(
        &session_file,
        &messages,
        Some(provider.clone()),
        working_dir.clone(),
    )
    .await?;

    let session_config = SessionConfig {
        id: session::Identifier::Path(session_file.clone()),
        working_dir: std::env::current_dir()?,
        schedule_id: None,
        execution_mode: None,
        max_turns: None,
        retry_config: None,
    };

    match agent
        .reply(messages.clone(), Some(session_config), None)
        .await
    {
        Ok(mut stream) => {
            while let Some(result) = stream.next().await {
                match result {
                    Ok(AgentEvent::Message(message)) => {
                        // Add message to our session
                        {
                            let mut session_msgs = session_messages.lock().await;
                            session_msgs.push(message.clone());
                        }

                        // Persist messages to JSONL file (no provider needed for assistant messages)
                        let current_messages = {
                            let session_msgs = session_messages.lock().await;
                            session_msgs.clone()
                        };
                        session::persist_messages(
                            &session_file,
                            &current_messages,
                            None,
                            working_dir.clone(),
                        )
                        .await?;
                        // Handle different message content types
                        for content in &message.content {
                            match content {
                                MessageContent::Text(text) => {
                                    // Send the text response
                                    let mut sender = sender.lock().await;
                                    let _ = sender
                                        .send(Message::Text(
                                            serde_json::to_string(&WebSocketMessage::Response {
                                                content: text.text.clone(),
                                                role: "assistant".to_string(),
                                                timestamp: chrono::Utc::now().timestamp_millis(),
                                            })
                                            .unwrap()
                                            .into(),
                                        ))
                                        .await;
                                }
                                MessageContent::ToolRequest(req) => {
                                    // Send tool request notification
                                    let mut sender = sender.lock().await;
                                    if let Ok(tool_call) = &req.tool_call {
                                        let _ = sender
                                            .send(Message::Text(
                                                serde_json::to_string(
                                                    &WebSocketMessage::ToolRequest {
                                                        id: req.id.clone(),
                                                        tool_name: tool_call.name.clone(),
                                                        arguments: tool_call.arguments.clone(),
                                                    },
                                                )
                                                .unwrap()
                                                .into(),
                                            ))
                                            .await;
                                    }
                                }
                                MessageContent::ToolResponse(_resp) => {
                                    // Tool responses are already included in the complete message stream
                                    // and will be persisted to session history. No need to send separate
                                    // WebSocket messages as this would cause duplicates.
                                }
                                MessageContent::ToolConfirmationRequest(confirmation) => {
                                    // Send tool confirmation request
                                    let mut sender = sender.lock().await;
                                    let _ = sender
                                        .send(Message::Text(
                                            serde_json::to_string(
                                                &WebSocketMessage::ToolConfirmation {
                                                    id: confirmation.id.clone(),
                                                    tool_name: confirmation.tool_name.clone(),
                                                    arguments: confirmation.arguments.clone(),
                                                    needs_confirmation: true,
                                                },
                                            )
                                            .unwrap()
                                            .into(),
                                        ))
                                        .await;

                                    // For now, auto-approve in web mode
                                    // TODO: Implement proper confirmation UI
                                    agent.handle_confirmation(
                                        confirmation.id.clone(),
                                        goose::permission::PermissionConfirmation {
                                            principal_type: goose::permission::permission_confirmation::PrincipalType::Tool,
                                            permission: goose::permission::Permission::AllowOnce,
                                        }
                                    ).await;
                                }
                                MessageContent::Thinking(thinking) => {
                                    // Send thinking indicator
                                    let mut sender = sender.lock().await;
                                    let _ = sender
                                        .send(Message::Text(
                                            serde_json::to_string(&WebSocketMessage::Thinking {
                                                message: thinking.thinking.clone(),
                                            })
                                            .unwrap()
                                            .into(),
                                        ))
                                        .await;
                                }
                                MessageContent::ContextLengthExceeded(msg) => {
                                    // Send context exceeded notification
                                    let mut sender = sender.lock().await;
                                    let _ = sender
                                        .send(Message::Text(
                                            serde_json::to_string(
                                                &WebSocketMessage::ContextExceeded {
                                                    message: msg.msg.clone(),
                                                },
                                            )
                                            .unwrap()
                                            .into(),
                                        ))
                                        .await;

                                    // For now, auto-summarize in web mode
                                    // TODO: Implement proper UI for context handling
                                    let (summarized_messages, _, _) =
                                        agent.summarize_context(messages.messages()).await?;
                                    {
                                        let mut session_msgs = session_messages.lock().await;
                                        *session_msgs = summarized_messages;
                                    }
                                }
                                _ => {
                                    // Handle other message types as needed
                                }
                            }
                        }
                    }
                    Ok(AgentEvent::HistoryReplaced(new_messages)) => {
                        // Replace the session's message history with the compacted messages
                        {
                            let mut session_msgs = session_messages.lock().await;
                            *session_msgs = Conversation::new_unvalidated(new_messages);
                        }

                        // Persist the updated messages to the JSONL file
                        let current_messages = {
                            let session_msgs = session_messages.lock().await;
                            session_msgs.clone()
                        };

                        if let Err(e) = session::persist_messages(
                            &session_file,
                            &current_messages,
                            None, // No provider needed for persisting
                            working_dir.clone(),
                        )
                        .await
                        {
                            error!("Failed to persist compacted messages: {}", e);
                        }
                    }
                    Ok(AgentEvent::McpNotification(_notification)) => {
                        // Handle MCP notifications if needed
                        // For now, we'll just log them
                        tracing::info!("Received MCP notification in web interface");
                    }
                    Ok(AgentEvent::ModelChange { model, mode }) => {
                        // Log model change
                        tracing::info!("Model changed to {} in {} mode", model, mode);
                    }

                    Err(e) => {
                        error!("Error in message stream: {}", e);
                        let mut sender = sender.lock().await;
                        let _ = sender
                            .send(Message::Text(
                                serde_json::to_string(&WebSocketMessage::Error {
                                    message: format!("Error: {}", e),
                                })
                                .unwrap()
                                .into(),
                            ))
                            .await;
                        break;
                    }
                }
            }
        }
        Err(e) => {
            error!("Error calling agent: {}", e);
            let mut sender = sender.lock().await;
            let _ = sender
                .send(Message::Text(
                    serde_json::to_string(&WebSocketMessage::Error {
                        message: format!("Error: {}", e),
                    })
                    .unwrap()
                    .into(),
                ))
                .await;
        }
    }

    // Send completion message
    let mut sender = sender.lock().await;
    let _ = sender
        .send(Message::Text(
            serde_json::to_string(&WebSocketMessage::Complete {
                message: "Response complete".to_string(),
            })
            .unwrap()
            .into(),
        ))
        .await;

    Ok(())
}

// Add webbrowser dependency for opening browser
use webbrowser;

// New API endpoints for enhanced functionality
async fn create_session(State(state): State<AppState>) -> Json<serde_json::Value> {
    let session_id = generate_session_id();
    info!("Creating new session: {}", session_id);
    
    let _sessions = state.sessions.write().await;
    // Session will be created when first message is sent
    
    Json(serde_json::json!({
        "session_id": session_id,
        "created": true
    }))
}

async fn delete_session(
    axum::extract::Path(session_id): axum::extract::Path<String>,
    State(state): State<AppState>,
) -> Json<serde_json::Value> {
    info!("Deleting session: {}", session_id);
    
    let mut sessions = state.sessions.write().await;
    let removed = sessions.remove(&session_id).is_some();
    
    // Also remove any active connections
    let mut connections = state.connections.write().await;
    connections.remove(&session_id);
    
    // Cancel any ongoing operations
    let mut cancellations = state.cancellations.write().await;
    if let Some(handle) = cancellations.remove(&session_id) {
        handle.abort();
    }
    
    Json(serde_json::json!({
        "deleted": removed,
        "session_id": session_id
    }))
}

async fn get_config(State(state): State<AppState>) -> Json<serde_json::Value> {
    let config = &state.config;
    
    Json(serde_json::json!({
        "assets_path": config.assets_path.as_ref().map(|p| p.display().to_string()),
        "port": config.port,
        "host": config.host
    }))
}

async fn update_config(
    State(_state): State<AppState>,
    Json(update): Json<ConfigUpdate>,
) -> Json<serde_json::Value> {
    info!("Updating configuration: {:?}", update);
    
    // Note: In a real implementation, you'd need to handle config updates more carefully
    // For now, just log the request
    
    Json(serde_json::json!({
        "status": "Configuration update noted",
        "assets_path": update.assets_path
    }))
}

async fn get_active_connections(State(state): State<AppState>) -> Json<serde_json::Value> {
    let connections = state.connections.read().await;
    let sessions = state.sessions.read().await;
    
    let active_sessions: Vec<serde_json::Value> = connections
        .keys()
        .map(|session_id| {
            let message_count = sessions
                .get(session_id)
                .map(|_s| {
                    // We can't directly access the conversation length here
                    // In a real implementation, we'd track this separately
                    0
                })
                .unwrap_or(0);
            
            serde_json::json!({
                "session_id": session_id,
                "connection_count": connections.get(session_id).map(|c| c.len()).unwrap_or(0),
                "message_count": message_count
            })
        })
        .collect();
    
    Json(serde_json::json!({
        "active_sessions": active_sessions,
        "total_connections": connections.values().map(|v| v.len()).sum::<usize>()
    }))
}

// Helper function to generate session IDs
fn generate_session_id() -> String {
    let now = chrono::Utc::now();
    format!(
        "{}_{}",
        now.format("%Y%m%d_%H%M%S"),
        uuid::Uuid::new_v4().to_string().split('-').next().unwrap_or("unknown")
    )
}
