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

/// Trait a BBS state machine implements. The transport feeds input via
/// `write`, drains output via `read`, and watches `is_active` to close.
pub trait Bbs: Send + 'static {
    /// Phone numbers advertised at `/numbers`.
    const NUMBERS: &'static [&'static str];
    /// Default TCP port if `--port` / `BBS_PORT` is not given.
    const DEFAULT_PORT: u16;
    /// Human-readable name shown in `/numbers`.
    fn name() -> &'static str;
    /// Create a new session. Implementations enqueue the banner here.
    fn new() -> Self;
    /// Feed raw client bytes into the state machine.
    fn write(&mut self, data: &[u8]);
    /// Drain pending output bytes to send to the client.
    fn read(&mut self) -> Vec<u8>;
    /// Whether the session is still active (false → close the connection).
    fn is_active(&self) -> bool;
}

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

    let app = Router::new()
        .route("/ws", get(ws_handler::<B>))
        .route("/health", get(health_handler))
        .route("/numbers", get(numbers_handler::<B>));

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
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!("accept error: {e}");
                continue;
            }
        };

        let tx = http_tx.clone();
        tokio::spawn(async move {
            // Peek with a short timeout: HTTP clients send immediately; telnet
            // clients either send IAC/keystrokes or wait for a banner.
            let mut peek_buf = [0u8; 16];
            let is_http = match timeout(probe_timeout, stream.peek(&mut peek_buf)).await {
                Ok(Ok(n)) if n > 0 => looks_like_http(&peek_buf[..n]),
                _ => false, // timeout or error → telnet
            };

            if is_http {
                let _ = tx.send((stream, peer)).await;
            } else {
                handle_telnet::<B>(stream).await;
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
// Telnet handler — raw TCP, translates \n → \r\n on output
// ---------------------------------------------------------------------------
async fn handle_telnet<B: Bbs>(mut stream: TcpStream) {
    tracing::info!("New telnet session");

    let mut bbs = B::new();

    // Send banner
    let banner = bbs.read();
    if !banner.is_empty() && stream.write_all(&lf_to_crlf(&banner)).await.is_err() {
        return;
    }

    let mut buf = [0u8; 1024];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => {
                bbs.write(&buf[..n]);
                let output = bbs.read();
                if !output.is_empty() && stream.write_all(&lf_to_crlf(&output)).await.is_err() {
                    break;
                }
                if !bbs.is_active() {
                    tracing::info!("Telnet session ended");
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
async fn ws_handler<B: Bbs>(ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(handle_ws_session::<B>)
}

async fn handle_ws_session<B: Bbs>(mut socket: WebSocket) {
    tracing::info!("New WS session");

    let mut bbs = B::new();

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
                    tracing::info!("WS session ended");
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

    tracing::info!("WS session closed");
}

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
