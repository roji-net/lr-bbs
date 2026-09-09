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
//
// Teleconferences: TeleconfRegistry provides an in-memory ring buffer per
// channel for instant delivery, plus an append-only file log per channel
// for persistence and future P2P sync between nodes.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Write;
use std::path::PathBuf;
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

/// Poll interval for async events (teleconf messages from other sessions).
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Max messages kept in the in-memory ring per channel.
const RING_SIZE: usize = 200;

// ===========================================================================
// Telnet IAC constants (RFC 854)
// ===========================================================================

const IAC: u8 = 0xFF;
const WILL: u8 = 0xFB;
const WONT: u8 = 0xFC;
const DO: u8 = 0xFD;
const DONT: u8 = 0xFE;
const ECHO_OPT: u8 = 0x01;
const SGA: u8 = 0x03;

/// IAC negotiation bytes sent at the start of each Telnet connection to
/// switch the client to character mode (server-side echo, no local line
/// buffering).
fn telnet_iac_negotiation() -> &'static [u8] {
    &[
        IAC, WILL, ECHO_OPT, // Server will echo
        IAC, WILL, SGA,      // Server will suppress go-ahead
        IAC, DO, SGA,        // Client should suppress go-ahead
    ]
}

/// Strip IAC commands from client input. IAC IAC → literal 0xFF.
fn filter_iac(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len());
    let mut i = 0;
    while i < data.len() {
        if data[i] == IAC {
            if i + 2 > data.len() {
                break; // incomplete, skip
            }
            match data[i + 1] {
                IAC => {
                    out.push(IAC);
                    i += 2;
                }
                WILL | WONT | DO | DONT => {
                    if i + 3 <= data.len() {
                        i += 3;
                    } else {
                        break;
                    }
                }
                0xFA => {
                    // subnegotiation: skip until IAC SE (0xF0)
                    i += 2;
                    while i + 1 < data.len() {
                        if data[i] == IAC && data[i + 1] == 0xF0 {
                            i += 2;
                            break;
                        }
                        i += 1;
                    }
                    if i > data.len() {
                        i = data.len();
                    }
                }
                _ => {
                    i += 2; // other 2-byte command
                }
            }
        } else {
            out.push(data[i]);
            i += 1;
        }
    }
    out
}

// ===========================================================================
// Session registry — shared state across all connections
// ===========================================================================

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
    pub in_teleconf: bool,
}

/// Shared, thread-safe registry of all active sessions.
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
            in_teleconf: false,
        });
        tracing::info!("Registered session {} ({:?})", tty, protocol);
        tty
    }

    pub fn unregister(&self, tty: &str) {
        let mut list = self.inner.lock().unwrap();
        list.sessions.retain(|s| s.tty != tty);
        tracing::info!("Unregistered session {}", tty);
    }

    pub fn set_user(&self, tty: &str, user: &str) {
        let mut list = self.inner.lock().unwrap();
        if let Some(s) = list.sessions.iter_mut().find(|s| s.tty == tty) {
            s.user = user.to_string();
        }
    }

    pub fn set_teleconf(&self, tty: &str, in_teleconf: bool) {
        let mut list = self.inner.lock().unwrap();
        if let Some(s) = list.sessions.iter_mut().find(|s| s.tty == tty) {
            s.in_teleconf = in_teleconf;
        }
    }

    pub fn list(&self) -> Vec<SessionEntry> {
        self.inner.lock().unwrap().sessions.clone()
    }
}

// ===========================================================================
// Teleconf registry — in-memory ring + file log per channel
// ===========================================================================

/// A teleconf message in the ring buffer.
#[derive(Clone)]
pub struct TeleconfMessage {
    pub seq: u64,
    pub user: String,
    pub text: String,
}

/// Shared, thread-safe teleconf state. Cloned cheaply (Arc inside).
#[derive(Clone)]
pub struct TeleconfRegistry {
    inner: Arc<Mutex<TeleconfState>>,
    data_dir: PathBuf,
}

struct TeleconfState {
    channels: HashMap<String, TeleconfChannel>,
}

struct TeleconfChannel {
    messages: VecDeque<TeleconfMessage>,
    next_seq: u64,
    participants: HashSet<String>,
}

impl TeleconfChannel {
    fn new() -> Self {
        TeleconfChannel {
            messages: VecDeque::with_capacity(RING_SIZE),
            next_seq: 0,
            participants: HashSet::new(),
        }
    }
}

impl TeleconfRegistry {
    pub fn new(data_dir: PathBuf) -> Self {
        TeleconfRegistry {
            inner: Arc::new(Mutex::new(TeleconfState {
                channels: HashMap::new(),
            })),
            data_dir,
        }
    }

    /// Join a channel. Returns the seq to start reading from
    /// (only messages with seq >= this will be seen by the caller).
    pub fn join(&self, channel: &str, user: &str) -> u64 {
        let mut state = self.inner.lock().unwrap();
        let ch = state
            .channels
            .entry(channel.to_string())
            .or_insert_with(TeleconfChannel::new);
        ch.participants.insert(user.to_string());
        let start_seq = ch.next_seq;
        tracing::info!("Teleconf: {} joined channel '{}'", user, channel);
        start_seq
    }

    /// Leave a channel.
    pub fn leave(&self, channel: &str, user: &str) {
        let mut state = self.inner.lock().unwrap();
        if let Some(ch) = state.channels.get_mut(channel) {
            ch.participants.remove(user);
        }
        tracing::info!("Teleconf: {} left channel '{}'", user, channel);
    }

    /// Send a message to a channel. Appends to in-memory ring and file log.
    pub fn send(&self, channel: &str, user: &str, text: &str) {
        let mut state = self.inner.lock().unwrap();
        let ch = state
            .channels
            .entry(channel.to_string())
            .or_insert_with(TeleconfChannel::new);
        let msg = TeleconfMessage {
            seq: ch.next_seq,
            user: user.to_string(),
            text: text.to_string(),
        };
        ch.messages.push_back(msg);
        if ch.messages.len() > RING_SIZE {
            ch.messages.pop_front();
        }
        ch.next_seq += 1;

        // Best-effort append to file log (for persistence / future P2P sync)
        let log_path = self.data_dir.join("teleconf").join(format!("{channel}.log"));
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let log_line = format!("{ts}\t{user}\t{text}\n");
        let _ = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&log_path)
            .and_then(|mut f| f.write_all(log_line.as_bytes()));
    }

    /// Poll for new messages since last_seq.
    pub fn poll(&self, channel: &str, last_seq: u64) -> Vec<TeleconfMessage> {
        let state = self.inner.lock().unwrap();
        match state.channels.get(channel) {
            Some(ch) => ch
                .messages
                .iter()
                .filter(|m| m.seq >= last_seq)
                .cloned()
                .collect(),
            None => Vec::new(),
        }
    }

    /// List users currently in a channel.
    pub fn who(&self, channel: &str) -> Vec<String> {
        let state = self.inner.lock().unwrap();
        match state.channels.get(channel) {
            Some(ch) => ch.participants.iter().cloned().collect(),
            None => Vec::new(),
        }
    }
}

// ===========================================================================
// BbsContext — everything passed to a Bbs session on creation
// ===========================================================================

/// Context passed to `Bbs::new()`. Contains shared registries and config
/// that the BBS state machine needs.
pub struct BbsContext {
    pub tty: String,
    pub registry: SessionRegistry,
    pub teleconf: TeleconfRegistry,
    pub data_dir: PathBuf,
}

// ===========================================================================
// Bbs trait — what each BBS state machine implements
// ===========================================================================

/// Trait a BBS state machine implements. The transport feeds input via
/// `write`, drains output via `read`, and watches `is_active` to close.
/// `poll` is called periodically (~100ms) for async events like teleconf.
pub trait Bbs: Send + 'static {
    const NUMBERS: &'static [&'static str];
    const DEFAULT_PORT: u16;
    fn name() -> &'static str;
    fn new(ctx: BbsContext) -> Self;
    fn write(&mut self, data: &[u8]);
    fn read(&mut self) -> Vec<u8>;
    fn is_active(&self) -> bool;
    /// Called periodically for async events (teleconf messages, etc.).
    /// Default: do nothing.
    fn poll(&mut self) {}

    /// Called when the connection is closing. Use to clean up shared state
    /// (e.g. leave teleconf channels). Default: do nothing.
    fn on_disconnect(&mut self) {}
}

// ===========================================================================
// CLI
// ===========================================================================

#[derive(Parser)]
struct Cli {
    #[arg(long, env = "BBS_PORT")]
    port: Option<u16>,

    #[arg(long, default_value = "1", env = "BBS_PROBE_TIMEOUT_SECS")]
    probe_timeout_secs: u64,

    /// Data directory for persistent storage (teleconf logs, mail, etc.)
    #[arg(long, default_value = "/data", env = "BBS_DATA_DIR")]
    data_dir: String,
}

// ===========================================================================
// Entry points
// ===========================================================================

pub fn main<B: Bbs>() {
    tracing_subscriber::fmt::init();
    let cli = Cli::parse();
    let port = cli.port.unwrap_or(B::DEFAULT_PORT);
    let probe_timeout = Duration::from_secs(cli.probe_timeout_secs);
    let data_dir = PathBuf::from(cli.data_dir);

    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    runtime.block_on(async move { run::<B>(port, probe_timeout, data_dir).await });
}

pub async fn run<B: Bbs>(port: u16, probe_timeout: Duration, data_dir: PathBuf) {
    let addr = format!("0.0.0.0:{port}");
    let listener = TcpListener::bind(&addr).await.unwrap();
    tracing::info!("{} BBS server listening on {}", B::name(), addr);

    // Create data directories
    let _ = std::fs::create_dir_all(&data_dir);
    let _ = std::fs::create_dir_all(data_dir.join("teleconf"));

    let registry = SessionRegistry::new();
    let teleconf = TeleconfRegistry::new(data_dir.clone());

    let ws_state = WsState {
        registry: registry.clone(),
        teleconf: teleconf.clone(),
        data_dir: data_dir.clone(),
    };

    let app = Router::new()
        .route("/ws", get(ws_handler::<B>))
        .route("/health", get(health_handler))
        .route("/numbers", get(numbers_handler::<B>))
        .with_state(ws_state);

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
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!("accept error: {e}");
                continue;
            }
        };

        let tx = http_tx.clone();
        let reg = registry.clone();
        let tel = teleconf.clone();
        let dd = data_dir.clone();
        tokio::spawn(async move {
            let mut peek_buf = [0u8; 16];
            let is_http = match timeout(probe_timeout, stream.peek(&mut peek_buf)).await {
                Ok(Ok(n)) if n > 0 => looks_like_http(&peek_buf[..n]),
                _ => false,
            };

            if is_http {
                let _ = tx.send((stream, peer)).await;
            } else {
                handle_telnet::<B>(stream, reg, tel, dd).await;
            }
        });
    }
}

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

// ===========================================================================
// Telnet handler — raw TCP, normalizes input, translates \n → \r\n on output
// Uses select! to simultaneously wait for user input and poll for async events
// ===========================================================================

async fn handle_telnet<B: Bbs>(
    mut stream: TcpStream,
    registry: SessionRegistry,
    teleconf: TeleconfRegistry,
    data_dir: PathBuf,
) {
    let tty = registry.register(Protocol::Telnet);
    tracing::info!("New telnet session: {}", tty);

    // Send IAC negotiation: switch client to character mode
    let _ = stream.write_all(telnet_iac_negotiation()).await;

    let ctx = BbsContext {
        tty: tty.clone(),
        registry: registry.clone(),
        teleconf: teleconf.clone(),
        data_dir: data_dir.clone(),
    };
    let mut bbs = B::new(ctx);

    let banner = bbs.read();
    if !banner.is_empty() && stream.write_all(&lf_to_crlf(&banner)).await.is_err() {
        registry.unregister(&tty);
        return;
    }

    let mut buf = [0u8; 1024];
    loop {
        tokio::select! {
            result = stream.read(&mut buf) => {
                match result {
                    Ok(0) => break,
                    Ok(n) => {
                        let filtered = filter_iac(&buf[..n]);
                        let normalized = normalize_input(&filtered);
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
            _ = tokio::time::sleep(POLL_INTERVAL) => {
                bbs.poll();
                let output = bbs.read();
                if !output.is_empty() && stream.write_all(&lf_to_crlf(&output)).await.is_err() {
                    break;
                }
                if !bbs.is_active() {
                    let _ = stream.shutdown().await;
                    break;
                }
            }
        }
    }

    bbs.on_disconnect();
    registry.unregister(&tty);
}

fn normalize_input(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len());
    let mut prev = 0u8;
    for &b in data {
        if b == b'\n' && prev == b'\r' {
            // \n right after \r: already emitted \n for the \r, skip
        } else if b == b'\r' {
            out.push(b'\n');
        } else {
            out.push(b);
        }
        prev = b;
    }
    out
}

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

// ===========================================================================
// WebSocket handler — \n stays as-is for browser clients
// ===========================================================================

#[derive(Clone)]
struct WsState {
    registry: SessionRegistry,
    teleconf: TeleconfRegistry,
    data_dir: PathBuf,
}

async fn ws_handler<B: Bbs>(
    axum::extract::State(state): axum::extract::State<WsState>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    ws.on_upgrade(move |socket| handle_ws_session::<B>(socket, state))
}

async fn handle_ws_session<B: Bbs>(mut socket: WebSocket, state: WsState) {
    let tty = state.registry.register(Protocol::WebSocket);
    tracing::info!("New WS session: {}", tty);

    let ctx = BbsContext {
        tty: tty.clone(),
        registry: state.registry.clone(),
        teleconf: state.teleconf.clone(),
        data_dir: state.data_dir.clone(),
    };
    let mut bbs = B::new(ctx);

    let banner = bbs.read();
    if !banner.is_empty() {
        let _ = socket.send(Message::Binary(Bytes::from(banner))).await;
    }

    loop {
        tokio::select! {
            msg = socket.recv() => {
                match msg {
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
                            if socket.send(Message::Binary(Bytes::from(output))).await.is_err() {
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
            _ = tokio::time::sleep(POLL_INTERVAL) => {
                bbs.poll();
                let output = bbs.read();
                if !output.is_empty() {
                    if socket.send(Message::Binary(Bytes::from(output))).await.is_err() {
                        break;
                    }
                }
                if !bbs.is_active() {
                    let _ = socket.send(Message::Close(None)).await;
                    break;
                }
            }
        }
    }

    bbs.on_disconnect();
    state.registry.unregister(&tty);
    tracing::info!("WS session closed: {}", tty);
}

// ===========================================================================
// HTTP routes
// ===========================================================================

async fn health_handler() -> &'static str {
    "ok"
}

async fn numbers_handler<B: Bbs>() -> impl IntoResponse {
    axum::Json(serde_json::json!({
        "bbs": B::name(),
        "numbers": B::NUMBERS,
    }))
}

// ===========================================================================
// Custom Listener that feeds pre-accepted HTTP connections to axum::serve
// ===========================================================================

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
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}
