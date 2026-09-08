// lr-bbs — base transport for lr-dos BBS servers.
//
// Serves a BBS state machine over both WebSocket (HTTP) and raw Telnet on
// the same TCP port. Protocol detection peeks at the first bytes with a
// short timeout: HTTP request line → axum (WebSocket + /health + /numbers);
// timeout or non-HTTP bytes → telnet handler (raw TCP, \n → \r\n on output).
//
// The BBS state machine emits \n only; the telnet transport translates
// \n → \r\n on the wire. WebSocket clients get raw \n.
//
// Each BBS crate implements the `Bbs` trait and calls `lr_bbs::main::<B>()`.
//
// Session management: each connection gets a tty name (ttyx01 for telnet,
// ttyW01 for WebSocket). A shared SessionRegistry tracks all active
// sessions so the BBS can implement WHO / "Quienes conectados".

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::response::IntoResponse;
use axum::routing::get;
use bytes::Bytes;
use clap::Parser;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::timeout;

// ---------------------------------------------------------------------------
// Session registry — shared state across all connections
// ---------------------------------------------------------------------------

/// Connection protocol (determines tty prefix).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Telnet,
    WebSocket,
}

impl Protocol {
    fn prefix(&self) -> &'static str {
        match self {
            Protocol::Telnet => "ttyx",
            Protocol::WebSocket => "ttyW",
        }
    }
}

/// A single connected session.
#[derive(Clone)]
pub struct SessionEntry {
    pub tty: String,
    pub user: String,
    pub protocol: Protocol,
}

/// Shared, thread-safe registry of all active sessions.
/// Cloned cheaply (Arc inside) and passed to every Bbs session.
#[derive(Clone)]
pub struct SessionRegistry {
    inner: Arc<Mutex<SessionList>>,
}

struct SessionList {
    sessions: Vec<SessionEntry>,
    next_telnet: u16,
    next_ws: u16,
}

impl SessionRegistry {
    pub fn new() -> Self {
        SessionRegistry {
            inner: Arc::new(Mutex::new(SessionList {
                sessions: Vec::new(),
                next_telnet: 1,
                next_ws: 1,
            })),
        }
    }

    /// Register a new session, returning its assigned tty name.
    pub fn register(&self, protocol: Protocol) -> String {
        let mut list = self.inner.lock().unwrap();
        let n = match protocol {
            Protocol::Telnet => &mut list.next_telnet,
            Protocol::WebSocket => &mut list.next_ws,
        };
        let tty = format!("{}{:02}", protocol.prefix(), *n);
        *n += 1;
        list.sessions.push(SessionEntry {
            tty: tty.clone(),
            user: String::new(),
            protocol,
        });
        tracing::info!("Registered session {} ({:?})", tty, protocol);
        tty
    }

    /// Remove a session by tty name.
    pub fn unregister(&self, tty: &str) {
        let mut list = self.inner.lock().unwrap();
        list.sessions.retain(|s| s.tty != tty);
        tracing::info!("Unregistered session {}", tty);
    }

    /// Set the username for a session (called when login completes).
    pub fn set_user(&self, tty: &str, user: &str) {
        let mut list = self.inner.lock().unwrap();
        if let Some(s) = list.sessions.iter_mut().find(|s| s.tty == tty) {
            s.user = user.to_string();
        }
    }

    /// List all active sessions (for WHO / "Quienes conectados").
    pub fn list(&self) -> Vec<SessionEntry> {
        self.inner.lock().unwrap().sessions.clone()
    }
}

// ---------------------------------------------------------------------------
// Bbs trait — what each BBS state machine implements
// ---------------------------------------------------------------------------

/// Trait a BBS state machine implements. The transport feeds input via
/// `write`, drains output via `read`, and watches `is_active` to close.
pub trait Bbs: Send + 'static {
    /// Phone numbers advertised at `/numbers`.
    const NUMBERS: &'static [&'static str];
    /// Default TCP port if `--port` / `BBS_PORT` is not given.
    const DEFAULT_PORT: u16;
    /// Human-readable name shown in `/numbers`.
    fn name() -> &'static str;
    /// Create a new session with the assigned tty name and shared registry.
    /// Implementations enqueue the banner here (the tty name is available
    /// for display, e.g. "CompuService - ttyx01 - Nodo CS1").
    fn new(tty: String, registry: SessionRegistry) -> Self;
    /// Feed raw client bytes into the state machine. Input is pre-normalized
    /// by the transport: \r\n → \n, bare \r → \n.
    fn write(&mut self, data: &[u8]);
    /// Drain pending output bytes to send to the client.
    fn read(&mut self) -> Vec<u8>;
    /// Whether the session is still active (false → close the connection).
    fn is_active(&self) -> bool;
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Parser)]
struct Cli {
    /// Port to listen on (defaults to the BBS's DEFAULT_PORT).
    #[arg(long, env = "BBS_PORT")]
    port: Option<u16>,

    /// Seconds to wait for HTTP request bytes before classifying the
    /// connection as Telnet. HTTP clients send immediately; telnet clients
    /// either send IAC/keystrokes or wait for the banner.
    #[arg(long, default_value = "1", env = "BBS_PROBE_TIMEOUT_SECS")]
    probe_timeout_secs: u64,
}

// ---------------------------------------------------------------------------
// Entry points
// ---------------------------------------------------------------------------

/// Entry point for a BBS binary. Parses CLI/env, sets up tracing, and runs
/// the server. Each BBS crate's `main()` is just `lr_bbs::main::<MyBbs>()`.
pub fn main<B: Bbs>() {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();
    let port = cli.port.unwrap_or(B::DEFAULT_PORT);
    let probe_timeout = Duration::from_secs(cli.probe_timeout_secs);

    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    runtime.block_on(async move { run::<B>(port, probe_timeout).await });
}

/// Run the BBS server until interrupted.
pub async fn run<B: Bbs>(port: u16, probe_timeout: Duration) {
    let addr = format!("0.0.0.0:{port}");
    let listener = TcpListener::bind(&addr).await.unwrap();
    tracing::info!("{} BBS server listening on {}", B::name(), addr);

    let registry = SessionRegistry::new();

    let app = Router::new()
        .route("/ws", get(ws_handler::<B>))
        .route("/health", get(health_handler))
        .route("/numbers", get(numbers_handler::<B>))
        .with_state(registry.clone());

    // HTTP connections are fed to axum via a custom Listener.
    let (http_tx, http_rx) = mpsc::channel::<(TcpStream, std::net::SocketAddr)>(128);
    let local_addr: std::net::SocketAddr = addr.parse().unwrap();
    tokio::spawn(async move {
        let http_listener = HttpListener {
            rx: http_rx,
            local_addr,
        };
        if let Err(e) = axum::serve(http_listener, app).await {
            tracing::error!("axum serve error: {e}");
        }
    });

    loop {
        let (stream, _peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!("accept error: {e}");
                continue;
            }
        };

        let tx = http_tx.clone();
        let reg = registry.clone();
        tokio::spawn(async move {
            // Peek with a short timeout: HTTP clients send immediately; telnet
            // clients either send IAC/keystrokes or wait for a banner.
            let mut peek_buf = [0u8; 16];
            let is_http = match timeout(probe_timeout, stream.peek(&mut peek_buf)).await {
                Ok(Ok(n)) if n > 0 => looks_like_http(&peek_buf[..n]),
                _ => false, // timeout or error → telnet
            };

            if is_http {
                let _ = tx.send((stream, _peer)).await;
            } else {
                handle_telnet::<B>(stream, reg).await;
            }
        });
    }
}

/// Check if the first bytes look like an HTTP request line.
fn looks_like_http(buf: &[u8]) -> bool {
    const METHODS: &[&[u8]] = &[
        b"GET ",
        b"POST ",
        b"PUT ",
        b"DELETE ",
        b"PATCH ",
        b"HEAD ",
        b"OPTIONS ",
        b"CONNECT ",
    ];
    METHODS.iter().any(|m| buf.starts_with(m))
}

// ---------------------------------------------------------------------------
// Telnet handler — raw TCP, normalizes input, translates \n → \r\n on output
// ---------------------------------------------------------------------------

async fn handle_telnet<B: Bbs>(mut stream: TcpStream, registry: SessionRegistry) {
    let tty = registry.register(Protocol::Telnet);
    tracing::info!("New telnet session: {}", tty);

    let mut bbs = B::new(tty.clone(), registry.clone());

    // Send banner
    let banner = bbs.read();
    if !banner.is_empty() && stream.write_all(&lf_to_crlf(&banner)).await.is_err() {
        registry.unregister(&tty);
        return;
    }

    let mut buf = [0u8; 1024];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => {
                // Normalize \r\n → \n and bare \r → \n so the BBS sees
                // clean line endings regardless of client behavior.
                let normalized = normalize_input(&buf[..n]);
                bbs.write(&normalized);
                let output = bbs.read();
                if !output.is_empty() && stream.write_all(&lf_to_crlf(&output)).await.is_err() {
                    break;
                }
                if !bbs.is_active() {
                    tracing::info!("Telnet session ended: {}", tty);
                    let _ = stream.shutdown().await;
                    break;
                }
            }
            Err(e) => {
                tracing::warn!("telnet read error: {e}");
                break;
            }
        }
    }

    registry.unregister(&tty);
}

/// Normalize line endings: \r\n → \n, bare \r → \n.
/// This prevents double-processing when telnet clients send CRLF.
fn normalize_input(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len());
    let mut prev = 0u8;
    for &b in data {
        if b == b'\n' && prev == b'\r' {
            // \n right after \r: already emitted \n for the \r, skip this \n
        } else if b == b'\r' {
            out.push(b'\n'); // convert \r to \n
        } else {
            out.push(b);
        }
        prev = b;
    }
    out
}

/// Translate \n → \r\n for telnet clients (modems/terminals expect CRLF).
fn lf_to_crlf(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + data.iter().filter(|&&b| b == b'\n').count());
    for &b in data {
        if b == b'\n' {
            out.push(b'\r');
        }
        out.push(b);
    }
    out
}

// ---------------------------------------------------------------------------
// WebSocket handler — \n stays as-is for browser clients
// ---------------------------------------------------------------------------

async fn ws_handler<B: Bbs>(
    axum::extract::State(registry): axum::extract::State<SessionRegistry>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws_session::<B>(socket, registry))
}

async fn handle_ws_session<B: Bbs>(mut socket: WebSocket, registry: SessionRegistry) {
    let tty = registry.register(Protocol::WebSocket);
    tracing::info!("New WS session: {}", tty);

    let mut bbs = B::new(tty.clone(), registry.clone());

    let banner = bbs.read();
    if !banner.is_empty() {
        let _ = socket.send(Message::Binary(Bytes::from(banner))).await;
    }

    loop {
        match socket.recv().await {
            Some(Ok(msg)) => {
                let input = match msg {
                    Message::Binary(data) => data.to_vec(),
                    Message::Text(text) => text.as_bytes().to_vec(),
                    Message::Close(_) => break,
                    _ => continue,
                };

                bbs.write(&input);
                let output = bbs.read();
                if !output.is_empty() {
                    if socket
                        .send(Message::Binary(Bytes::from(output)))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }

                if !bbs.is_active() {
                    tracing::info!("WS session ended: {}", tty);
                    let _ = socket.send(Message::Close(None)).await;
                    break;
                }
            }
            Some(Err(e)) => {
                tracing::warn!("WS error: {e}");
                break;
            }
            None => break,
        }
    }

    registry.unregister(&tty);
    tracing::info!("WS session closed: {}", tty);
}

// ---------------------------------------------------------------------------
// HTTP routes
// ---------------------------------------------------------------------------

async fn health_handler() -> &'static str {
    "ok"
}

async fn numbers_handler<B: Bbs>() -> impl IntoResponse {
    axum::Json(serde_json::json!({
        "bbs": B::name(),
        "numbers": B::NUMBERS,
    }))
}

// ---------------------------------------------------------------------------
// Custom Listener that feeds pre-accepted HTTP connections to axum::serve
// ---------------------------------------------------------------------------

struct HttpListener {
    rx: mpsc::Receiver<(TcpStream, std::net::SocketAddr)>,
    local_addr: std::net::SocketAddr,
}

impl axum::serve::Listener for HttpListener {
    type Io = TcpStream;
    type Addr = std::net::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.rx.recv().await {
            Some((stream, addr)) => (stream, addr),
            // Channel closed: park forever (axum never sees a connection).
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}
