// lr-bbs — base transport for lr-dos BBS servers.
//
// Serves a BBS state machine over both WebSocket (HTTP) and raw Telnet on
// the same TCP port. Protocol detection peeks at the first bytes with a
// short timeout: HTTP request line → axum (WebSocket + /health + /numbers);
// timeout or non-HTTP bytes → telnet handler (raw TCP, \n → \r\n on output).
//
// The BBS state machine emits \n only; Telnet and WebSocket transports
// translate \n → \r\n on the wire, except in raw_mode().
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
use std::io::{Seek, Write};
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

/// Default time a session may live without sending a single byte.
/// Health checks (HAProxy/Nomad TCP probes) open connections without
/// sending data; this prevents them from accumulating as zombie sessions.
/// Override with BBS_NO_INPUT_TIMEOUT_SECS.
const DEFAULT_NO_INPUT_TIMEOUT_SECS: u64 = 60;

/// Default idle timeout once the user has sent at least one byte: real
/// sessions get a generous limit so reading long messages doesn't drop
/// them. Override with BBS_IDLE_TIMEOUT_SECS.
const DEFAULT_IDLE_TIMEOUT_SECS: u64 = 15 * 60;

/// Per-session timeouts shared by the Telnet and WebSocket loops.
#[derive(Clone, Copy)]
pub struct SessionTimeouts {
    no_input: Duration,
    idle: Duration,
}

/// Max messages kept in the in-memory ring per channel.
const RING_SIZE: usize = 200;

/// Longest username, conference area, or teleconf channel accepted as a file stem.
const MAX_NAME_LEN: usize = 64;

/// True if `name` can be used as a single path component.
///
/// Usernames, conference areas, and teleconf channels become filenames
/// (`USERS/NAME.usr`, `conf/area.cnf`, `teleconf/channel.log`). Only ASCII
/// letters, digits, `_`, and `-` are accepted, so a name cannot contain
/// `/`, `\`, or `..`.
fn valid_file_stem(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// True if `name` is a safe username for on-disk records.
pub fn valid_username(name: &str) -> bool {
    valid_file_stem(name)
}

/// True if `name` is a safe conference area name for on-disk files.
pub fn valid_area_name(name: &str) -> bool {
    valid_file_stem(name)
}

/// True if `name` is a safe teleconference channel name for the on-disk log.
pub fn valid_channel_name(name: &str) -> bool {
    valid_file_stem(name)
}

fn invalid_name(kind: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("invalid {kind}"))
}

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
        IAC, WILL, SGA, // Server will suppress go-ahead
        IAC, DO, SGA, // Client should suppress go-ahead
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

/// An async notification queued for a connected user (e.g. "new mail").
#[derive(Clone)]
pub struct UserNotification {
    pub user: String,
    pub text: String,
}

/// Shared, thread-safe registry of all active sessions.
#[derive(Clone)]
pub struct SessionRegistry {
    inner: Arc<Mutex<SessionList>>,
}

struct SessionList {
    sessions: Vec<SessionEntry>,
    notifications: Vec<UserNotification>,
}

impl SessionRegistry {
    pub fn new() -> Self {
        SessionRegistry {
            inner: Arc::new(Mutex::new(SessionList {
                sessions: Vec::new(),
                notifications: Vec::new(),
            })),
        }
    }

    pub fn register(&self, protocol: Protocol) -> String {
        let mut list = self.inner.lock().unwrap();
        // Find the lowest available number for this protocol (1..=99)
        let prefix = protocol.prefix();
        let used: std::collections::HashSet<u16> = list
            .sessions
            .iter()
            .filter(|s| s.protocol == protocol)
            .filter_map(|s| {
                s.tty
                    .strip_prefix(prefix)
                    .and_then(|n| n.parse::<u16>().ok())
            })
            .collect();
        let n = (1..=99).find(|n| !used.contains(n)).unwrap_or(1);
        let tty = format!("{}{:02}", prefix, n);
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
        let mut sessions = self.inner.lock().unwrap().sessions.clone();
        sessions.sort_by(|a, b| a.tty.cmp(&b.tty));
        sessions
    }

    /// Check if a user is currently connected (and not busy in teleconf).
    pub fn is_online(&self, user: &str) -> bool {
        let list = self.inner.lock().unwrap();
        list.sessions
            .iter()
            .any(|s| s.user.eq_ignore_ascii_case(user) && !s.in_teleconf)
    }

    /// Queue an async notification for a connected user.
    /// The notification will be drained by the recipient's poll() loop.
    pub fn notify(&self, user: &str, text: &str) {
        let mut list = self.inner.lock().unwrap();
        list.notifications.push(UserNotification {
            user: user.to_uppercase(),
            text: text.to_string(),
        });
    }

    /// Drain pending notifications for the given user.
    pub fn drain_notifications(&self, user: &str) -> Vec<String> {
        let mut list = self.inner.lock().unwrap();
        let upper = user.to_uppercase();
        let mut result = Vec::new();
        list.notifications.retain(|n| {
            if n.user == upper {
                result.push(n.text.clone());
                false
            } else {
                true
            }
        });
        result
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
        if !valid_channel_name(channel) {
            return;
        }
        let log_path = self
            .data_dir
            .join("teleconf")
            .join(format!("{channel}.log"));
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
// Conference registry — persistent message areas (like CS/1 conferences)
// ===========================================================================

/// A conference message header (no body — used for listings).
#[derive(Clone)]
pub struct ConfMessageHeader {
    pub msgno: u64,
    pub from: String,
    pub date: String,
    pub time: String,
    pub subject: String,
    /// Link count: how many mails reference this message.
    /// Needed for CS/2's inclink/declink and "Links:" display.
    pub links: u32,
}

/// A full conference message (header + body).
#[derive(Clone)]
pub struct ConfMessage {
    pub msgno: u64,
    pub from: String,
    pub date: String,
    pub time: String,
    pub subject: String,
    pub body: String,
    /// Link count: how many mails reference this message.
    /// Needed for CS/2's inclink/declink and "Links:" display.
    pub links: u32,
}

/// Per-user state for a conference area.
#[derive(Clone)]
pub struct ConfUserState {
    pub confname: String,
    pub lastmsg: u64,
}

/// Shared, thread-safe conference registry. Cloned cheaply (Arc inside).
///
/// Persistence model (mirrors CS/1):
///   {data_dir}/conf/{area}.cnf  — append-only text, messages with headers
///   {data_dir}/conf/{area}.idx  — one byte-offset per line (text)
///   {data_dir}/cinfo/{user}.cinfo — "confname lastmsg" per line
///
/// Message numbers are 1-based and stable. Deleted messages keep their
/// number but have offset -1 in the index.
#[derive(Clone)]
pub struct ConfRegistry {
    inner: Arc<Mutex<ConfState>>,
    data_dir: PathBuf,
}

struct ConfState {
    /// Cache of (area → max message number) loaded from disk.
    area_cache: HashMap<String, u64>,
}

impl ConfRegistry {
    pub fn new(data_dir: PathBuf) -> Self {
        let conf_dir = data_dir.join("conf");
        let cinfo_dir = data_dir.join("cinfo");
        let _ = std::fs::create_dir_all(&conf_dir);
        let _ = std::fs::create_dir_all(&cinfo_dir);

        ConfRegistry {
            inner: Arc::new(Mutex::new(ConfState {
                area_cache: HashMap::new(),
            })),
            data_dir,
        }
    }

    fn conf_dir(&self) -> PathBuf {
        self.data_dir.join("conf")
    }

    fn cinfo_dir(&self) -> PathBuf {
        self.data_dir.join("cinfo")
    }

    fn cnf_path(&self, area: &str) -> PathBuf {
        self.conf_dir().join(format!("{area}.cnf"))
    }

    fn idx_path(&self, area: &str) -> PathBuf {
        self.conf_dir().join(format!("{area}.idx"))
    }

    /// Link count file: one u32 per line, indexed by msgno-1.
    /// Needed for CS/2's inclink/declink. Absent file = all zeros.
    fn lnk_path(&self, area: &str) -> PathBuf {
        self.conf_dir().join(format!("{area}.lnk"))
    }

    fn cinfo_path(&self, user: &str) -> PathBuf {
        self.cinfo_dir().join(format!("{user}.cinfo"))
    }

    /// Check if a conference area exists (has a .cnf file).
    pub fn area_exists(&self, area: &str) -> bool {
        valid_area_name(area) && self.cnf_path(area).exists()
    }

    /// Create a new conference area. Returns Ok if created or already exists.
    pub fn create_area(&self, area: &str) -> std::io::Result<()> {
        if !valid_area_name(area) {
            return Err(invalid_name("area name"));
        }
        let cnf = self.cnf_path(area);
        if !cnf.exists() {
            std::fs::File::create(&cnf)?;
            std::fs::File::create(self.idx_path(area))?;
        }
        Ok(())
    }

    /// List all conference areas (by scanning the conf dir for .cnf files).
    pub fn list_areas(&self) -> Vec<String> {
        let mut areas = Vec::new();
        if let Ok(entries) = std::fs::read_dir(self.conf_dir()) {
            for entry in entries.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if let Some(base) = name.strip_suffix(".cnf") {
                        if valid_area_name(base) {
                            areas.push(base.to_string());
                        }
                    }
                }
            }
        }
        areas.sort();
        areas
    }

    /// Count total messages in an area (including deleted ones, like CS/1's maxmsg).
    pub fn count_msgs(&self, area: &str) -> u64 {
        if !valid_area_name(area) {
            return 0;
        }
        let idx = self.idx_path(area);
        match std::fs::read_to_string(&idx) {
            Ok(content) => content.lines().filter(|l| !l.is_empty()).count() as u64,
            Err(_) => 0,
        }
    }

    /// Add a message to an area. Returns the assigned message number.
    pub fn add_msg(
        &self,
        area: &str,
        from: &str,
        subject: &str,
        body: &str,
    ) -> std::io::Result<u64> {
        // Ensure area exists
        self.create_area(area)?;

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let (date_str, time_str) = format_datetime(now);

        // Append message text to .cnf
        let cnf = self.cnf_path(area);
        let offset = std::fs::metadata(&cnf).map(|m| m.len()).unwrap_or(0);
        let mut file = std::fs::OpenOptions::new().append(true).open(&cnf)?;
        let msgno = self.count_msgs(area) + 1;

        writeln!(file, "Msg:    {}", msgno)?;
        writeln!(file, "De:     {}", from)?;
        writeln!(file, "Fecha:  {}", date_str)?;
        writeln!(file, "Hora:   {}", time_str)?;
        writeln!(file, "Tema:   {}", subject)?;
        writeln!(file)?;
        for line in body.lines() {
            writeln!(file, "{}", line)?;
        }
        // Blank line separator between messages
        writeln!(file)?;

        // Append offset to .idx
        let idx = self.idx_path(area);
        let mut idx_file = std::fs::OpenOptions::new().append(true).open(&idx)?;
        writeln!(idx_file, "{}", offset)?;

        // Update cache
        let mut state = self.inner.lock().unwrap();
        state.area_cache.insert(area.to_string(), msgno);

        Ok(msgno)
    }

    /// Read the offset for a message number from the index.
    /// Returns None if the message doesn't exist or is deleted (offset -1).
    fn read_offset(&self, area: &str, msgno: u64) -> Option<u64> {
        if !valid_area_name(area) {
            return None;
        }
        let idx = self.idx_path(area);
        let content = std::fs::read_to_string(&idx).ok()?;
        let line = content.lines().nth((msgno - 1) as usize)?;
        let offset: i64 = line.trim().parse().ok()?;
        if offset < 0 {
            None // deleted
        } else {
            Some(offset as u64)
        }
    }

    /// Get a full message by number.
    pub fn get_msg(&self, area: &str, msgno: u64) -> Option<ConfMessage> {
        if !valid_area_name(area) {
            return None;
        }
        let offset = self.read_offset(area, msgno)?;
        let cnf = self.cnf_path(area);
        let mut file = std::fs::File::open(&cnf).ok()?;
        use std::io::{Read, Seek, SeekFrom};
        file.seek(SeekFrom::Start(offset)).ok()?;

        // Read until we hit the next "Msg:" delimiter or EOF
        let mut content = String::new();
        file.read_to_string(&mut content).ok()?;

        let mut lines = content.lines();
        let mut header_from = String::new();
        let mut header_date = String::new();
        let mut header_time = String::new();
        let mut header_subject = String::new();
        let mut body_lines = Vec::new();
        let mut in_body = false;

        for line in lines.by_ref() {
            if in_body {
                // Stop at next message delimiter
                if line.starts_with("Msg:") {
                    break;
                }
                body_lines.push(line.to_string());
            } else if let Some(rest) = line.strip_prefix("De:     ") {
                header_from = rest.to_string();
            } else if let Some(rest) = line.strip_prefix("Fecha:  ") {
                header_date = rest.to_string();
            } else if let Some(rest) = line.strip_prefix("Hora:   ") {
                header_time = rest.to_string();
            } else if let Some(rest) = line.strip_prefix("Tema:   ") {
                header_subject = rest.to_string();
            } else if line.is_empty() && !header_from.is_empty() {
                in_body = true;
            }
        }

        // Trim trailing empty lines from body
        while body_lines.last().map_or(false, |l| l.is_empty()) {
            body_lines.pop();
        }

        Some(ConfMessage {
            msgno,
            from: header_from,
            date: header_date,
            time: header_time,
            subject: header_subject,
            body: body_lines.join("\n"),
            links: self.read_links(area, msgno),
        })
    }

    /// List message headers in a range (inclusive). Like CS/1's showconf.
    /// If `to` is 0, lists up to the last message.
    pub fn list_headers(&self, area: &str, from: u64, to: u64) -> Vec<ConfMessageHeader> {
        let max = self.count_msgs(area);
        let to = if to == 0 { max } else { to.min(max) };
        let from = from.max(1);

        let mut result = Vec::new();
        for msgno in from..=to {
            if let Some(offset) = self.read_offset(area, msgno) {
                if let Some(hdr) = self.read_header(area, offset, msgno) {
                    result.push(hdr);
                }
            }
        }
        result
    }

    /// Read only the header portion of a message at a given offset.
    fn read_header(&self, area: &str, offset: u64, msgno: u64) -> Option<ConfMessageHeader> {
        let cnf = self.cnf_path(area);
        let mut file = std::fs::File::open(&cnf).ok()?;
        use std::io::{Read, SeekFrom};
        file.seek(SeekFrom::Start(offset)).ok()?;

        // Read enough for the header (headers are small)
        let mut buf = [0u8; 512];
        let n = file.read(&mut buf).ok()?;
        let content = String::from_utf8_lossy(&buf[..n]).to_string();

        let mut header_from = String::new();
        let mut header_date = String::new();
        let mut header_time = String::new();
        let mut header_subject = String::new();

        for line in content.lines() {
            if let Some(rest) = line.strip_prefix("De:     ") {
                header_from = rest.to_string();
            } else if let Some(rest) = line.strip_prefix("Fecha:  ") {
                header_date = rest.to_string();
            } else if let Some(rest) = line.strip_prefix("Hora:   ") {
                header_time = rest.to_string();
            } else if let Some(rest) = line.strip_prefix("Tema:   ") {
                header_subject = rest.to_string();
            } else if line.is_empty() && !header_from.is_empty() {
                break; // header ends at blank line
            }
        }

        if header_from.is_empty() {
            return None;
        }

        Some(ConfMessageHeader {
            msgno,
            from: header_from,
            date: header_date,
            time: header_time,
            subject: header_subject,
            links: self.read_links(area, msgno),
        })
    }

    /// Delete a message (moderator operation). Marks offset as -1 in index.
    pub fn delete_msg(&self, area: &str, msgno: u64) -> std::io::Result<()> {
        if !valid_area_name(area) {
            return Err(invalid_name("area name"));
        }
        let idx = self.idx_path(area);
        let content = std::fs::read_to_string(&idx)?;
        let mut lines: Vec<String> = content.lines().map(|l| l.to_string()).collect();
        let pos = (msgno - 1) as usize;
        if pos < lines.len() {
            lines[pos] = "-1".to_string();
            std::fs::write(&idx, lines.join("\n") + "\n")?;
        }
        Ok(())
    }

    // -- Link tracking (needed for CS/2) --

    /// Read the link count for a message. Returns 0 if no .lnk file or
    /// the message has no entry.
    fn read_links(&self, area: &str, msgno: u64) -> u32 {
        let path = self.lnk_path(area);
        let content = match std::fs::read_to_string(&path) {
            Ok(c) => c,
            Err(_) => return 0,
        };
        content
            .lines()
            .nth((msgno - 1) as usize)
            .and_then(|l| l.trim().parse::<u32>().ok())
            .unwrap_or(0)
    }

    /// Write the full link-count vector for an area (one u32 per line).
    fn write_links(&self, area: &str, counts: &[u32]) -> std::io::Result<()> {
        let path = self.lnk_path(area);
        let mut content = String::new();
        for c in counts {
            content.push_str(&c.to_string());
            content.push('\n');
        }
        std::fs::write(&path, content)
    }

    /// Increment the link count for a message (a mail now references it).
    /// Needed for CS/2's $m_inclink. Returns the new count, or error
    /// if the message doesn't exist.
    pub fn inc_link(&self, area: &str, msgno: u64) -> std::io::Result<u32> {
        if !valid_area_name(area) {
            return Err(invalid_name("area name"));
        }
        if self.read_offset(area, msgno).is_none() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "message not found",
            ));
        }
        let path = self.lnk_path(area);
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        let mut counts: Vec<u32> = content
            .lines()
            .map(|l| l.trim().parse::<u32>().unwrap_or(0))
            .collect();
        let pos = (msgno - 1) as usize;
        while counts.len() <= pos {
            counts.push(0);
        }
        counts[pos] += 1;
        self.write_links(area, &counts)?;
        Ok(counts[pos])
    }

    /// Decrement the link count for a message (a mail referencing it was
    /// deleted). Needed for CS/2's $m_declink. Count never goes below 0.
    /// Returns the new count, or error if the message doesn't exist.
    pub fn dec_link(&self, area: &str, msgno: u64) -> std::io::Result<u32> {
        if !valid_area_name(area) {
            return Err(invalid_name("area name"));
        }
        if self.read_offset(area, msgno).is_none() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "message not found",
            ));
        }
        let path = self.lnk_path(area);
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        let mut counts: Vec<u32> = content
            .lines()
            .map(|l| l.trim().parse::<u32>().unwrap_or(0))
            .collect();
        let pos = (msgno - 1) as usize;
        while counts.len() <= pos {
            counts.push(0);
        }
        if counts[pos] > 0 {
            counts[pos] -= 1;
        }
        self.write_links(area, &counts)?;
        Ok(counts[pos])
    }

    // -- Per-user tracking --

    /// Read all conference state for a user.
    fn load_user_state(&self, user: &str) -> Vec<ConfUserState> {
        if !valid_username(user) {
            return Vec::new();
        }
        let path = self.cinfo_path(user);
        match std::fs::read_to_string(&path) {
            Ok(content) => content
                .lines()
                .filter_map(|line| {
                    let mut parts = line.split_whitespace();
                    let confname = parts.next()?;
                    let lastmsg: u64 = parts.next()?.parse().ok()?;
                    Some(ConfUserState {
                        confname: confname.to_string(),
                        lastmsg,
                    })
                })
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    /// Save all conference state for a user.
    fn save_user_state(&self, user: &str, states: &[ConfUserState]) -> std::io::Result<()> {
        if !valid_username(user) {
            return Err(invalid_name("username"));
        }
        let path = self.cinfo_path(user);
        let mut content = String::new();
        for s in states {
            content.push_str(&format!("{} {}\n", s.confname, s.lastmsg));
        }
        std::fs::write(&path, content)
    }

    /// Get the last message read by a user in a conference area.
    pub fn get_last_read(&self, user: &str, area: &str) -> u64 {
        let states = self.load_user_state(user);
        states
            .iter()
            .find(|s| s.confname.eq_ignore_ascii_case(area))
            .map(|s| s.lastmsg)
            .unwrap_or(0)
    }

    /// Set the last message read by a user in a conference area.
    pub fn set_last_read(&self, user: &str, area: &str, msgno: u64) {
        if !valid_username(user) || !valid_area_name(area) {
            return;
        }
        let mut states = self.load_user_state(user);
        if let Some(s) = states
            .iter_mut()
            .find(|s| s.confname.eq_ignore_ascii_case(area))
        {
            s.lastmsg = msgno;
        } else {
            states.push(ConfUserState {
                confname: area.to_string(),
                lastmsg: msgno,
            });
        }
        let _ = self.save_user_state(user, &states);
    }

    /// Count new (unread) messages for a user in an area.
    pub fn count_new(&self, user: &str, area: &str) -> u64 {
        let total = self.count_msgs(area);
        let last = self.get_last_read(user, area);
        total.saturating_sub(last)
    }

    /// List all conferences a user has joined (has state for).
    pub fn list_user_areas(&self, user: &str) -> Vec<ConfUserState> {
        self.load_user_state(user)
    }

    /// List new messages across all areas for a user (like CS/1's shownew).
    pub fn list_new(&self, user: &str) -> Vec<(String, u64)> {
        let states = self.load_user_state(user);
        let mut result = Vec::new();
        for s in &states {
            let total = self.count_msgs(&s.confname);
            let new = total.saturating_sub(s.lastmsg);
            if new > 0 {
                result.push((s.confname.clone(), new));
            }
        }
        result
    }
}

/// Format a Unix timestamp as (date, time) in dd/mm/yy hh:mm:ss format
/// (matching CS/1's convention).
pub fn format_datetime(ts: u64) -> (String, String) {
    // Simple civil time calculation (no external chrono dep)
    let secs = ts as i64;
    let days = secs / 86400;
    let secs_of_day = secs % 86400;
    if secs_of_day < 0 {
        // shouldn't happen for post-epoch timestamps
    }
    let h = (secs_of_day / 3600) as u32;
    let m = ((secs_of_day % 3600) / 60) as u32;
    let s = (secs_of_day % 60) as u32;

    // Days since 1970-01-01 → civil date
    let (year, month, day) = days_to_ymd(days);

    let date = format!("{:02}/{:02}/{:02}", day, month, year % 100);
    let time = format!("{:02}:{:02}:{:02}", h, m, s);
    (date, time)
}

/// Convert days since 1970-01-01 to (year, month, day).
/// Algorithm from Howard Hinnant's date library (public domain).
fn days_to_ymd(days: i64) -> (i32, u32, u32) {
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u32; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365; // [0, 399]
    let y = yoe as i32 + era as i32 * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = doy - (153 * mp + 2) / 5 + 1; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 }; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

// ===========================================================================
// UserRegistry — persistent user database (shared by all BBS apps)
// ===========================================================================

/// User category. 15 = sysop (full privileges), matching CS/2's 4-bit field.
pub const CAT_SYSOP: u8 = 15;

#[derive(Clone, Debug, Default)]
pub struct UserRecord {
    pub username: String,
    pub password: String,
    pub usernumber: u64,
    pub nombre: String,
    pub categoria: u8,
    pub last_login: u64,
    pub login_count: u64,
    pub masculino: bool,
    pub show_in_list: bool,
    pub show_in_who: bool,
    pub receive_mail: bool,
    /// Command to execute on login (CS/2's "Login cmd"). Default empty.
    pub login_cmd: String,
    /// Outgoing mail sequence counter (CS/2's fromseq). Default 0.
    pub fromseq: u64,
    /// Folder 1 (newmail) sequence counter (CS/2's folder1seq). Default 0.
    pub folder1seq: u64,
    /// Folder 2 (chrono) sequence counter (CS/2's folder2seq). Default 0.
    pub folder2seq: u64,
}

impl UserRecord {
    pub fn is_sysop(&self) -> bool {
        self.categoria == CAT_SYSOP
    }
}

#[derive(Clone)]
pub struct UserRegistry {
    inner: Arc<Mutex<UserState>>,
    data_dir: PathBuf,
}

struct UserState {
    /// Cache of username → usernumber for quick lookups.
    name_index: HashMap<String, u64>,
    /// Next usernumber to assign.
    next_number: u64,
}

impl UserRegistry {
    pub fn new(data_dir: PathBuf) -> Self {
        let users_dir = data_dir.join("users");
        let _ = std::fs::create_dir_all(&users_dir);

        let mut name_index = HashMap::new();
        let mut max_number = 0u64;

        // Scan existing user files to build the index
        let mut count = 0;
        if let Ok(entries) = std::fs::read_dir(&users_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|e| e.to_str()) != Some("usr") {
                    continue;
                }
                if let Some(record) = Self::read_record(&path) {
                    if !valid_username(&record.username) {
                        continue;
                    }
                    name_index.insert(record.username.to_uppercase(), record.usernumber);
                    if record.usernumber > max_number {
                        max_number = record.usernumber;
                    }
                    count += 1;
                }
            }
        }
        tracing::info!(
            "UserRegistry: loaded {} user(s) from {}",
            count,
            users_dir.display()
        );

        Self {
            inner: Arc::new(Mutex::new(UserState {
                name_index,
                next_number: max_number + 1,
            })),
            data_dir,
        }
    }

    fn users_dir(&self) -> PathBuf {
        self.data_dir.join("users")
    }

    fn user_path(&self, username: &str) -> PathBuf {
        self.users_dir()
            .join(format!("{}.usr", username.to_uppercase()))
    }

    fn read_record(path: &PathBuf) -> Option<UserRecord> {
        let content = match std::fs::read_to_string(path) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("read_record: failed to read {}: {}", path.display(), e);
                return None;
            }
        };
        let mut rec = UserRecord::default();
        for line in content.lines() {
            if let Some((key, val)) = line.split_once('=') {
                match key {
                    "username" => rec.username = val.to_string(),
                    "password" => rec.password = val.to_string(),
                    "usernumber" => rec.usernumber = val.parse().unwrap_or(0),
                    "nombre" => rec.nombre = val.to_string(),
                    "categoria" => rec.categoria = val.parse().unwrap_or(0),
                    "last_login" => rec.last_login = val.parse().unwrap_or(0),
                    "login_count" => rec.login_count = val.parse().unwrap_or(0),
                    "masculino" => rec.masculino = val == "1",
                    "show_in_list" => rec.show_in_list = val == "1",
                    "show_in_who" => rec.show_in_who = val == "1",
                    "receive_mail" => rec.receive_mail = val == "1",
                    "login_cmd" => rec.login_cmd = val.to_string(),
                    "fromseq" => rec.fromseq = val.parse().unwrap_or(0),
                    "folder1seq" => rec.folder1seq = val.parse().unwrap_or(0),
                    "folder2seq" => rec.folder2seq = val.parse().unwrap_or(0),
                    _ => {}
                }
            }
        }
        Some(rec)
    }

    fn write_record(&self, rec: &UserRecord) -> std::io::Result<()> {
        let path = self.user_path(&rec.username);
        let mut content = String::new();
        content.push_str(&format!("username={}\n", rec.username));
        content.push_str(&format!("password={}\n", rec.password));
        content.push_str(&format!("usernumber={}\n", rec.usernumber));
        content.push_str(&format!("nombre={}\n", rec.nombre));
        content.push_str(&format!("categoria={}\n", rec.categoria));
        content.push_str(&format!("last_login={}\n", rec.last_login));
        content.push_str(&format!("login_count={}\n", rec.login_count));
        content.push_str(&format!(
            "masculino={}\n",
            if rec.masculino { 1 } else { 0 }
        ));
        content.push_str(&format!(
            "show_in_list={}\n",
            if rec.show_in_list { 1 } else { 0 }
        ));
        content.push_str(&format!(
            "show_in_who={}\n",
            if rec.show_in_who { 1 } else { 0 }
        ));
        content.push_str(&format!(
            "receive_mail={}\n",
            if rec.receive_mail { 1 } else { 0 }
        ));
        content.push_str(&format!("login_cmd={}\n", rec.login_cmd));
        content.push_str(&format!("fromseq={}\n", rec.fromseq));
        content.push_str(&format!("folder1seq={}\n", rec.folder1seq));
        content.push_str(&format!("folder2seq={}\n", rec.folder2seq));
        std::fs::write(&path, content)
    }

    /// Create a new user. Returns the assigned usernumber.
    /// Fails if the user already exists.
    pub fn create(&self, username: &str, password: &str) -> std::io::Result<u64> {
        if !valid_username(username) {
            return Err(invalid_name("username"));
        }
        let upper = username.to_uppercase();
        let mut state = self.inner.lock().unwrap();
        if state.name_index.contains_key(&upper) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "user already exists",
            ));
        }
        let number = state.next_number;
        state.next_number += 1;
        state.name_index.insert(upper.clone(), number);
        drop(state);

        let rec = UserRecord {
            username: upper,
            password: password.to_uppercase(),
            usernumber: number,
            nombre: String::new(),
            categoria: 0,
            last_login: 0,
            login_count: 0,
            masculino: true,
            show_in_list: true,
            show_in_who: true,
            receive_mail: true,
            login_cmd: String::new(),
            fromseq: 0,
            folder1seq: 0,
            folder2seq: 0,
        };
        self.write_record(&rec)?;
        Ok(number)
    }

    /// Verify a username/password combination.
    pub fn verify(&self, username: &str, password: &str) -> bool {
        if !valid_username(username) {
            return false;
        }
        let upper_user = username.to_uppercase();
        let upper_pass = password.to_uppercase();
        match self.get(username) {
            Some(rec) => {
                let ok = rec.password == upper_pass;
                if !ok {
                    tracing::debug!(
                        "verify: user '{}' password mismatch (expected len={}, got len={})",
                        upper_user,
                        rec.password.len(),
                        upper_pass.len()
                    );
                }
                ok
            }
            None => {
                tracing::debug!("verify: user '{}' not found", upper_user);
                false
            }
        }
    }

    /// Check if a user exists (case-insensitive).
    pub fn exists(&self, username: &str) -> bool {
        if !valid_username(username) {
            return false;
        }
        let upper = username.to_uppercase();
        let state = self.inner.lock().unwrap();
        let exists = state.name_index.contains_key(&upper);
        if !exists {
            tracing::debug!("exists: user '{}' not in index", upper);
        }
        exists
    }

    /// Get a user record by username (case-insensitive).
    pub fn get(&self, username: &str) -> Option<UserRecord> {
        if !valid_username(username) {
            return None;
        }
        let upper = username.to_uppercase();
        let state = self.inner.lock().unwrap();
        let number = match state.name_index.get(&upper) {
            Some(n) => *n,
            None => {
                tracing::debug!("get: user '{}' not in index", upper);
                return None;
            }
        };
        drop(state);
        let path = self.user_path(&upper);
        match Self::read_record(&path) {
            Some(rec) => Some(rec),
            None => {
                tracing::warn!(
                    "get: user '{}' found in index (#{}) but file unreadable: {}",
                    upper,
                    number,
                    path.display()
                );
                None
            }
        }
    }

    /// Get a user record by usernumber.
    pub fn get_by_number(&self, usernumber: u64) -> Option<UserRecord> {
        let state = self.inner.lock().unwrap();
        let username = state
            .name_index
            .iter()
            .find(|&(_, &n)| n == usernumber)
            .map(|(k, _)| k.clone())?;
        drop(state);
        let path = self.user_path(&username);
        Self::read_record(&path)
    }

    /// Update a user record (e.g. password change, profile edit).
    pub fn update(&self, rec: &UserRecord) -> std::io::Result<()> {
        if !valid_username(&rec.username) {
            return Err(invalid_name("username"));
        }
        self.write_record(rec)
    }

    /// Change a user's password.
    pub fn set_password(&self, username: &str, password: &str) -> std::io::Result<()> {
        let mut rec = self
            .get(username)
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "user not found"))?;
        rec.password = password.to_uppercase();
        self.update(&rec)
    }

    /// Update last_login timestamp and increment login_count.
    pub fn touch_login(&self, username: &str) {
        if let Some(mut rec) = self.get(username) {
            rec.last_login = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            rec.login_count += 1;
            let _ = self.update(&rec);
        }
    }

    /// Check if a user is a sysop (categoria == 15).
    pub fn is_sysop(&self, username: &str) -> bool {
        self.get(username).map(|r| r.is_sysop()).unwrap_or(false)
    }

    /// List all users.
    pub fn list_all(&self) -> Vec<UserRecord> {
        let state = self.inner.lock().unwrap();
        let names: Vec<String> = state.name_index.keys().cloned().collect();
        drop(state);
        let mut records = Vec::new();
        for name in &names {
            if let Some(rec) = self.get(name) {
                records.push(rec);
            }
        }
        records.sort_by_key(|r| r.usernumber);
        records
    }

    /// Total user count.
    pub fn count(&self) -> u64 {
        let state = self.inner.lock().unwrap();
        state.name_index.len() as u64
    }

    // -- Profile --

    fn profile_path(&self, username: &str) -> PathBuf {
        self.users_dir()
            .join(format!("{}.per", username.to_uppercase()))
    }

    /// Get a user's profile. Returns default (empty) if not set.
    pub fn get_profile(&self, username: &str) -> Option<UserProfile> {
        if !valid_username(username) || !self.exists(username) {
            return None;
        }
        let path = self.profile_path(username);
        let content = std::fs::read_to_string(&path).ok()?;
        let mut prof = UserProfile::default();
        let mut in_notes = false;
        let mut notes_lines = Vec::new();
        for line in content.lines() {
            if in_notes {
                notes_lines.push(line.to_string());
                continue;
            }
            if let Some((key, val)) = line.split_once('=') {
                match key {
                    "nombre" => prof.nombre = val.to_string(),
                    "profesion" => prof.profesion = val.to_string(),
                    "ocupacion" => prof.ocupacion = val.to_string(),
                    "nacimiento" => prof.nacimiento = val.to_string(),
                    "computador" => prof.computador = val.to_string(),
                    "intereses" => prof.intereses = val.to_string(),
                    "notas" => {
                        if !val.is_empty() {
                            notes_lines.push(val.to_string());
                        }
                        in_notes = true;
                    }
                    _ => {}
                }
            }
        }
        prof.notas = notes_lines.join("\n");
        Some(prof)
    }

    /// Save a user's profile.
    pub fn set_profile(&self, username: &str, prof: &UserProfile) -> std::io::Result<()> {
        if !valid_username(username) {
            return Err(invalid_name("username"));
        }
        let path = self.profile_path(username);
        let mut content = String::new();
        content.push_str(&format!("nombre={}\n", prof.nombre));
        content.push_str(&format!("profesion={}\n", prof.profesion));
        content.push_str(&format!("ocupacion={}\n", prof.ocupacion));
        content.push_str(&format!("nacimiento={}\n", prof.nacimiento));
        content.push_str(&format!("computador={}\n", prof.computador));
        content.push_str(&format!("intereses={}\n", prof.intereses));
        content.push_str(&format!("notas={}\n", prof.notas));
        std::fs::write(&path, content)
    }

    /// Check if a user has a profile set.
    pub fn has_profile(&self, username: &str) -> bool {
        valid_username(username) && self.profile_path(username).exists()
    }
}

/// User profile data (matching CS/1's PERFIL.C fields).
#[derive(Clone, Debug, Default)]
pub struct UserProfile {
    pub nombre: String,
    pub profesion: String,
    pub ocupacion: String,
    pub nacimiento: String,
    pub computador: String,
    pub intereses: String,
    pub notas: String,
}

// ===========================================================================
// MailRegistry — persistent inter-user mail (shared by all BBS apps)
// ===========================================================================

#[derive(Clone, Debug)]
pub struct MailMessage {
    pub msgno: u64,
    pub from: String,
    pub date: String,
    pub time: String,
    pub subject: String,
    pub body: String,
    /// Folder: 1 = newmail, 2 = chrono (CS/2). Default 1.
    pub folder: u8,
    /// Reference to a ConfRegistry message containing the body (CS/2).
    /// 0 = body is inline (CS/1 style).
    pub msgno_ref: u64,
    /// Binary attachment number (CS/2's binno). 0 = none.
    pub binno: u64,
    /// Mail flags (CS/2).
    pub confirm: bool,
    pub reply: bool,
    pub isforward: bool,
    pub isreply: bool,
}

#[derive(Clone, Debug)]
pub struct MailHeader {
    pub msgno: u64,
    pub from: String,
    pub date: String,
    pub time: String,
    pub subject: String,
    /// Folder: 1 = newmail, 2 = chrono (CS/2). Default 1.
    pub folder: u8,
    /// Reference to a ConfRegistry message containing the body (CS/2).
    /// 0 = body is inline (CS/1 style).
    pub msgno_ref: u64,
    /// Mail flags (CS/2).
    pub confirm: bool,
    pub reply: bool,
    pub isforward: bool,
    pub isreply: bool,
}

#[derive(Clone)]
pub struct MailRegistry {
    inner: Arc<Mutex<MailState>>,
    data_dir: PathBuf,
}

struct MailState {
    /// Cache: username → next message number
    seq_cache: HashMap<String, u64>,
}

impl MailRegistry {
    pub fn new(data_dir: PathBuf) -> Self {
        let mail_dir = data_dir.join("mail");
        let _ = std::fs::create_dir_all(&mail_dir);

        let mut seq_cache = HashMap::new();
        // Scan existing .seq files to rebuild sequence cache
        // .seq stores the last used msgno; next is +1
        if let Ok(entries) = std::fs::read_dir(&mail_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().and_then(|e| e.to_str()) != Some("seq") {
                    continue;
                }
                if let Some(name) = path.file_stem().and_then(|s| s.to_str()) {
                    if !valid_username(name) {
                        continue;
                    }
                    if let Ok(content) = std::fs::read_to_string(&path) {
                        if let Ok(n) = content.trim().parse::<u64>() {
                            seq_cache.insert(name.to_uppercase(), n + 1);
                        }
                    }
                }
            }
        }

        Self {
            inner: Arc::new(Mutex::new(MailState { seq_cache })),
            data_dir,
        }
    }

    fn mail_dir(&self) -> PathBuf {
        self.data_dir.join("mail")
    }

    fn mailbox_path(&self, username: &str) -> PathBuf {
        self.mail_dir()
            .join(format!("{}.mai", username.to_uppercase()))
    }

    fn seq_path(&self, username: &str) -> PathBuf {
        self.mail_dir()
            .join(format!("{}.seq", username.to_uppercase()))
    }

    /// Get the next message number for a user's mailbox.
    fn next_msgno(&self, username: &str) -> u64 {
        let mut state = self.inner.lock().unwrap();
        let upper = username.to_uppercase();
        let n = state.seq_cache.entry(upper.clone()).or_insert(1);
        let msgno = *n;
        *n += 1;
        // Persist the sequence
        let _ = std::fs::write(self.seq_path(&upper), msgno.to_string());
        msgno
    }

    /// Send mail from one user to another.
    /// Returns the message number assigned, or error if recipient doesn't exist.
    /// This is the simple (CS/1-compatible) form: body is inline, folder=1.
    pub fn send(&self, from: &str, to: &str, subject: &str, body: &str) -> std::io::Result<u64> {
        self.send_full(from, to, subject, body, 1, 0, 0, false, false, false, false)
    }

    /// Send mail with all CS/2 fields. The body is stored inline unless
    /// `msgno_ref` is non-zero (in which case the body references a
    /// ConfRegistry message and the caller should inc_link separately).
    /// Returns the message number assigned.
    #[allow(clippy::too_many_arguments)]
    pub fn send_full(
        &self,
        from: &str,
        to: &str,
        subject: &str,
        body: &str,
        folder: u8,
        msgno_ref: u64,
        binno: u64,
        confirm: bool,
        reply: bool,
        isforward: bool,
        isreply: bool,
    ) -> std::io::Result<u64> {
        if !valid_username(from) {
            return Err(invalid_name("username"));
        }
        if !valid_username(to) {
            return Err(invalid_name("username"));
        }
        let upper_to = to.to_uppercase();
        let msgno = self.next_msgno(&upper_to);

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let (date_str, time_str) = format_datetime(now);

        let path = self.mailbox_path(&upper_to);
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&path)?;
        writeln!(file, "Msg:    {}", msgno)?;
        writeln!(file, "De:     {}", from.to_uppercase())?;
        writeln!(file, "Fecha:  {}", date_str)?;
        writeln!(file, "Hora:   {}", time_str)?;
        writeln!(file, "Tema:   {}", subject)?;
        writeln!(file, "Folder: {}", folder)?;
        writeln!(file, "Ref:    {}", msgno_ref)?;
        writeln!(file, "Binno:  {}", binno)?;
        writeln!(file, "Confirm: {}", if confirm { 1 } else { 0 })?;
        writeln!(file, "Reply:  {}", if reply { 1 } else { 0 })?;
        writeln!(file, "Fwd:    {}", if isforward { 1 } else { 0 })?;
        writeln!(file, "IsReply: {}", if isreply { 1 } else { 0 })?;
        writeln!(file)?;
        writeln!(file, "{}", body)?;
        writeln!(file, "---")?;
        Ok(msgno)
    }

    /// List all mail headers for a user.
    pub fn list_headers(&self, username: &str) -> Vec<MailHeader> {
        if !valid_username(username) {
            return Vec::new();
        }
        let path = self.mailbox_path(username);
        let content = match std::fs::read_to_string(&path) {
            Ok(c) => c,
            Err(_) => return Vec::new(),
        };
        let mut headers = Vec::new();
        let mut current = MailHeader {
            msgno: 0,
            from: String::new(),
            date: String::new(),
            time: String::new(),
            subject: String::new(),
            folder: 1,
            msgno_ref: 0,
            confirm: false,
            reply: false,
            isforward: false,
            isreply: false,
        };
        let mut in_msg = false;
        for line in content.lines() {
            if line.starts_with("Msg:") {
                if in_msg && current.msgno > 0 {
                    headers.push(current.clone());
                }
                current = MailHeader {
                    msgno: line[4..].trim().parse().unwrap_or(0),
                    from: String::new(),
                    date: String::new(),
                    time: String::new(),
                    subject: String::new(),
                    folder: 1,
                    msgno_ref: 0,
                    confirm: false,
                    reply: false,
                    isforward: false,
                    isreply: false,
                };
                in_msg = true;
            } else if in_msg {
                if let Some(val) = line.strip_prefix("De:") {
                    current.from = val.trim().to_string();
                } else if let Some(val) = line.strip_prefix("Fecha:") {
                    current.date = val.trim().to_string();
                } else if let Some(val) = line.strip_prefix("Hora:") {
                    current.time = val.trim().to_string();
                } else if let Some(val) = line.strip_prefix("Tema:") {
                    current.subject = val.trim().to_string();
                } else if let Some(val) = line.strip_prefix("Folder:") {
                    current.folder = val.trim().parse().unwrap_or(1);
                } else if let Some(val) = line.strip_prefix("Ref:") {
                    current.msgno_ref = val.trim().parse().unwrap_or(0);
                } else if let Some(val) = line.strip_prefix("Confirm:") {
                    current.confirm = val.trim() == "1";
                } else if let Some(val) = line.strip_prefix("Reply:") {
                    current.reply = val.trim() == "1";
                } else if let Some(val) = line.strip_prefix("Fwd:") {
                    current.isforward = val.trim() == "1";
                } else if let Some(val) = line.strip_prefix("IsReply:") {
                    current.isreply = val.trim() == "1";
                } else if line == "---" {
                    if current.msgno > 0 {
                        headers.push(current.clone());
                    }
                    in_msg = false;
                }
            }
        }
        headers
    }

    /// Read a specific mail message by number.
    pub fn get_msg(&self, username: &str, msgno: u64) -> Option<MailMessage> {
        if !valid_username(username) {
            return None;
        }
        let path = self.mailbox_path(username);
        let content = std::fs::read_to_string(&path).ok()?;
        let mut in_target = false;
        let mut msg = MailMessage {
            msgno,
            from: String::new(),
            date: String::new(),
            time: String::new(),
            subject: String::new(),
            body: String::new(),
            folder: 1,
            msgno_ref: 0,
            binno: 0,
            confirm: false,
            reply: false,
            isforward: false,
            isreply: false,
        };
        let mut body_lines = Vec::new();
        let mut in_body = false;
        for line in content.lines() {
            if line.starts_with("Msg:") {
                let n: u64 = line[4..].trim().parse().unwrap_or(0);
                if n == msgno {
                    in_target = true;
                    in_body = false;
                    body_lines.clear();
                } else if in_target {
                    // Next message, we're done
                    break;
                }
                continue;
            }
            if in_target {
                if in_body {
                    if line == "---" {
                        break;
                    }
                    body_lines.push(line.to_string());
                } else {
                    if let Some(val) = line.strip_prefix("De:") {
                        msg.from = val.trim().to_string();
                    } else if let Some(val) = line.strip_prefix("Fecha:") {
                        msg.date = val.trim().to_string();
                    } else if let Some(val) = line.strip_prefix("Hora:") {
                        msg.time = val.trim().to_string();
                    } else if let Some(val) = line.strip_prefix("Tema:") {
                        msg.subject = val.trim().to_string();
                    } else if let Some(val) = line.strip_prefix("Folder:") {
                        msg.folder = val.trim().parse().unwrap_or(1);
                    } else if let Some(val) = line.strip_prefix("Ref:") {
                        msg.msgno_ref = val.trim().parse().unwrap_or(0);
                    } else if let Some(val) = line.strip_prefix("Binno:") {
                        msg.binno = val.trim().parse().unwrap_or(0);
                    } else if let Some(val) = line.strip_prefix("Confirm:") {
                        msg.confirm = val.trim() == "1";
                    } else if let Some(val) = line.strip_prefix("Reply:") {
                        msg.reply = val.trim() == "1";
                    } else if let Some(val) = line.strip_prefix("Fwd:") {
                        msg.isforward = val.trim() == "1";
                    } else if let Some(val) = line.strip_prefix("IsReply:") {
                        msg.isreply = val.trim() == "1";
                    } else if line.is_empty() {
                        in_body = true;
                    }
                }
            }
        }
        if in_target {
            msg.body = body_lines.join("\n");
            Some(msg)
        } else {
            None
        }
    }

    /// Delete a mail message by number (rewrites mailbox without it).
    pub fn delete_msg(&self, username: &str, msgno: u64) -> std::io::Result<()> {
        if !valid_username(username) {
            return Err(invalid_name("username"));
        }
        let path = self.mailbox_path(username);
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        let mut output = String::new();
        let mut skip = false;
        for line in content.lines() {
            if line.starts_with("Msg:") {
                let n: u64 = line[4..].trim().parse().unwrap_or(0);
                skip = n == msgno;
            }
            if !skip {
                output.push_str(line);
                output.push('\n');
            }
            if line == "---" {
                skip = false;
            }
        }
        std::fs::write(&path, output)
    }

    /// Count messages in a user's mailbox.
    pub fn count(&self, username: &str) -> u64 {
        self.list_headers(username).len() as u64
    }

    /// Check if user has any mail.
    pub fn has_mail(&self, username: &str) -> bool {
        valid_username(username) && self.mailbox_path(username).exists()
    }
}

// ===========================================================================
// Editor — shared inline line editor with char-mode, echo/filter/mode
// ===========================================================================

/// Input mode controls echo behavior and character filtering.
/// Shared by all BBS implementations (CS/1, CS/2, etc.).
#[derive(Clone, Copy, PartialEq)]
pub enum InputMode {
    /// Normal prompt: echo visible ASCII as-is.
    Normal,
    /// Username/login: echo uppercase, accept only [A-Za-z0-9_-].
    Username,
    /// Password: no echo at all, accept any printable ASCII.
    Password,
}

impl InputMode {
    /// Whether a byte is accepted in this mode.
    fn allows(self, b: u8) -> bool {
        match self {
            InputMode::Normal | InputMode::Password => (0x20..=0x7E).contains(&b),
            InputMode::Username => b.is_ascii_alphanumeric() || b == b'-' || b == b'_',
        }
    }

    /// Whether typed characters should be echoed.
    fn echoes(self) -> bool {
        self != InputMode::Password
    }

    /// Whether typed characters should be uppercased (for both echo and storage).
    fn uppercases(self) -> bool {
        self != InputMode::Normal
    }
}

/// Inline line editor with cursor movement and ANSI escape parsing.
///
/// The editor owns the input buffer and a cursor position. It is fed raw
/// bytes (already stripped of Telnet IAC by the transport) and emits the
/// terminal control bytes needed to reflect edits back to the user.
///
/// Supported keys:
///   - printable ASCII (0x20..0x7E)  -> insert at cursor
///   - BS (0x08) / DEL (0x7F)         -> delete char left of cursor
///   - CR (0x0D) / LF (0x0A)          -> submit (handled by caller)
///   - ESC [ C / ESC O C sequences   -> arrows / home / end / delete
///
/// The editor is intentionally minimal: no history, no kill ring, no
/// word movement. Just enough for a character-mode BBS prompt.
pub struct Editor {
    /// Input bytes (visible ASCII only).
    buf: Vec<u8>,
    /// Cursor position (byte index into `buf`).
    cursor: usize,
    /// Partial escape-sequence accumulator.
    esc: Vec<u8>,
    /// Current input mode (echo/filter behavior).
    mode: InputMode,
    /// Maximum input length (0 = unlimited). Extra chars are silently
    /// dropped; backspace still works to delete within the limit.
    max_len: usize,
}

impl Editor {
    pub fn new() -> Self {
        Self {
            buf: Vec::new(),
            cursor: 0,
            esc: Vec::new(),
            mode: InputMode::Normal,
            max_len: 0,
        }
    }

    pub fn set_mode(&mut self, mode: InputMode) {
        self.mode = mode;
        self.max_len = match mode {
            InputMode::Normal => 0,
            InputMode::Username | InputMode::Password => 15,
        };
    }

    /// Override the maximum input length (0 = unlimited).
    pub fn set_max_len(&mut self, max_len: usize) {
        self.max_len = max_len;
    }

    /// Pre-fill the buffer with text and position cursor at end.
    /// The caller is responsible for also echoing the text to the
    /// terminal if needed (e.g., as part of a prompt).
    pub fn set_text(&mut self, text: &[u8]) {
        self.buf.clear();
        let limit = if self.max_len > 0 {
            self.max_len
        } else {
            text.len()
        };
        self.buf.extend_from_slice(&text[..text.len().min(limit)]);
        self.cursor = self.buf.len();
        self.esc.clear();
    }

    pub fn take(&mut self) -> Vec<u8> {
        self.cursor = 0;
        self.esc.clear();
        std::mem::take(&mut self.buf)
    }

    /// Feed one byte. Returns bytes to send to the terminal to reflect the
    /// edit (echo, cursor moves, redraws). A returned `true` in the
    /// second element of the tuple signals that Enter was pressed and the
    /// caller should process the line; the line is also left in `buf` so
    /// the caller can `take()` it.
    pub fn feed(&mut self, b: u8) -> (Vec<u8>, bool) {
        let mut out = Vec::new();

        // If we are mid-escape, accumulate.
        if !self.esc.is_empty() {
            self.esc.push(b);
            // After ESC, the second byte selects the sequence type:
            //   ESC [  -> CSI:  accumulate params (0x30..=0x3F) until
            //                       a final byte (0x40..=0x7E).
            //   ESC O  -> SS3:  next byte is the final.
            //   ESC <x> -> 2-byte escape: handled immediately.
            if self.esc.len() == 2 {
                match b {
                    b'[' => return (out, false), // CSI introducer, keep accumulating
                    b'O' => return (out, false), // SS3 introducer, keep accumulating
                    _ => {
                        // 2-byte escape (e.g. ESC c reset). We don't handle
                        // any of these specially, so just discard.
                        self.esc.clear();
                        return (out, false);
                    }
                }
            }
            // esc.len() >= 3
            if self.esc.len() == 3 && self.esc[1] == b'O' {
                // SS3: ESC O <final> — complete now.
                self.handle_escape(&self.esc.clone(), &mut out);
                self.esc.clear();
                return (out, false);
            }
            // CSI: ESC [ <params...> <final>
            // Final byte range: 0x40..=0x7E. Parameter bytes: 0x30..=0x3F.
            let is_final = (0x40..=0x7E).contains(&b);
            if is_final {
                self.handle_escape(&self.esc.clone(), &mut out);
                self.esc.clear();
                return (out, false);
            }
            // Keep accumulating parameters.
            if self.esc.len() > 8 {
                self.esc.clear();
            }
            return (out, false);
        }

        match b {
            0x1B => {
                // ESC — start of a possible escape sequence.
                self.esc.push(b);
            }
            0x0A | 0x0D => {
                // Enter: move to end of line, then newline.
                if self.cursor < self.buf.len() {
                    let steps = self.buf.len() - self.cursor;
                    out.extend_from_slice(format!("\x1B[{}C", steps).as_bytes());
                    self.cursor = self.buf.len();
                }
                out.push(b'\n');
                return (out, true);
            }
            0x08 | 0x7F => {
                self.backspace(&mut out);
            }
            0x15 => {
                // ^U — kill to start (nice-to-have, common in line editors)
                self.kill_to_start(&mut out);
            }
            0x17 => {
                // ^W — delete previous word
                self.delete_word_back(&mut out);
            }
            0x01 => {
                // ^A — home
                self.move_cursor_home(&mut out);
            }
            0x05 => {
                // ^E — end
                self.move_cursor_end(&mut out);
            }
            0x02 => {
                // ^B — left
                self.move_cursor_left(&mut out);
            }
            0x06 => {
                // ^F — right
                self.move_cursor_right(&mut out);
            }
            0x04 => {
                // ^D — delete right (EOF when empty is ignored here)
                self.delete_right(&mut out);
            }
            0x0B => {
                // ^K — kill to end
                self.kill_to_end(&mut out);
            }
            c if (0x20..=0x7E).contains(&c) => {
                self.insert_char(c, &mut out);
            }
            _ => {
                // Drop other control bytes.
            }
        }
        // In Password mode, suppress all echo (including cursor moves,
        // backspaces, etc.) so the user sees nothing while typing.
        if !self.mode.echoes() {
            out.clear();
        }
        (out, false)
    }

    /// Dispatch a complete escape sequence (including the leading ESC).
    fn handle_escape(&mut self, seq: &[u8], out: &mut Vec<u8>) {
        if seq.len() < 3 {
            return;
        }
        match seq[1] {
            b'[' => {
                // CSI: ESC [ <params> <final>
                let final_byte = seq[seq.len() - 1];
                // Extract the parameter string (bytes between [ and final).
                let params = &seq[2..seq.len() - 1];
                let param_str = std::str::from_utf8(params).unwrap_or("");
                match final_byte {
                    b'A' => {} // up (ignored)
                    b'B' => {} // down (ignored)
                    b'C' => self.move_cursor_right(out),
                    b'D' => self.move_cursor_left(out),
                    b'H' => self.move_cursor_home(out),
                    b'F' => self.move_cursor_end(out),
                    b'~' => {
                        // Numeric parameter selects the key.
                        let n: u32 = param_str
                            .split(';')
                            .next()
                            .unwrap_or("")
                            .parse()
                            .unwrap_or(0);
                        match n {
                            1 | 7 => self.move_cursor_home(out),
                            4 | 8 => self.move_cursor_end(out),
                            3 => self.delete_right(out),
                            _ => {}
                        }
                    }
                    _ => {}
                }
            }
            b'O' => {
                // SS3: ESC O <final>
                if seq.len() >= 3 {
                    match seq[2] {
                        b'C' => self.move_cursor_right(out),
                        b'D' => self.move_cursor_left(out),
                        b'H' => self.move_cursor_home(out),
                        b'F' => self.move_cursor_end(out),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    fn insert_char(&mut self, c: u8, out: &mut Vec<u8>) {
        // Filter based on input mode.
        if !self.mode.allows(c) {
            return;
        }
        // Enforce maximum length: silently drop extra chars.
        if self.max_len > 0 && self.buf.len() >= self.max_len {
            return;
        }
        // Uppercase for Username/Password modes (stored and echoed).
        let stored = if self.mode.uppercases() {
            c.to_ascii_uppercase()
        } else {
            c
        };
        self.buf.insert(self.cursor, stored);
        self.cursor += 1;
        // Echo: print the char, then redraw the tail and move back.
        out.push(stored);
        let tail = &self.buf[self.cursor..];
        if !tail.is_empty() {
            out.extend_from_slice(tail);
            // Move cursor back to the inserted position.
            out.extend_from_slice(format!("\x1B[{}D", tail.len()).as_bytes());
        }
    }

    fn backspace(&mut self, out: &mut Vec<u8>) {
        if self.cursor == 0 {
            return;
        }
        self.cursor -= 1;
        self.buf.remove(self.cursor);
        // BS, space, BS to erase the glyph, then redraw tail and reposition.
        out.extend_from_slice(b"\x08");
        let tail = &self.buf[self.cursor..];
        out.extend_from_slice(tail);
        out.push(b' ');
        // Now cursor is at len+1; move back to self.cursor.
        let back = tail.len() + 1;
        out.extend_from_slice(format!("\x1B[{}D", back).as_bytes());
    }

    fn delete_right(&mut self, out: &mut Vec<u8>) {
        if self.cursor >= self.buf.len() {
            return;
        }
        self.buf.remove(self.cursor);
        let tail = &self.buf[self.cursor..];
        out.extend_from_slice(tail);
        out.push(b' ');
        let back = tail.len() + 1;
        out.extend_from_slice(format!("\x1B[{}D", back).as_bytes());
    }

    fn move_cursor_left(&mut self, out: &mut Vec<u8>) {
        if self.cursor == 0 {
            return;
        }
        self.cursor -= 1;
        out.extend_from_slice(b"\x1B[D");
    }

    fn move_cursor_right(&mut self, out: &mut Vec<u8>) {
        if self.cursor >= self.buf.len() {
            return;
        }
        self.cursor += 1;
        out.extend_from_slice(b"\x1B[C");
    }

    fn move_cursor_home(&mut self, out: &mut Vec<u8>) {
        if self.cursor == 0 {
            return;
        }
        let steps = self.cursor;
        out.extend_from_slice(format!("\x1B[{}D", steps).as_bytes());
        self.cursor = 0;
    }

    fn move_cursor_end(&mut self, out: &mut Vec<u8>) {
        if self.cursor >= self.buf.len() {
            return;
        }
        let steps = self.buf.len() - self.cursor;
        out.extend_from_slice(format!("\x1B[{}C", steps).as_bytes());
        self.cursor = self.buf.len();
    }

    fn kill_to_start(&mut self, out: &mut Vec<u8>) {
        if self.cursor == 0 {
            return;
        }
        let killed = self.cursor;
        self.buf.drain(0..killed);
        self.cursor = 0;
        // Move home, clear to end of line.
        out.extend_from_slice(b"\r\x1B[2K");
    }

    fn kill_to_end(&mut self, out: &mut Vec<u8>) {
        if self.cursor >= self.buf.len() {
            return;
        }
        self.buf.truncate(self.cursor);
        out.extend_from_slice(b"\x1B[K");
    }

    fn delete_word_back(&mut self, out: &mut Vec<u8>) {
        if self.cursor == 0 {
            return;
        }
        let mut start = self.cursor;
        while start > 0 && self.buf[start - 1].is_ascii_whitespace() {
            start -= 1;
        }
        while start > 0 && !self.buf[start - 1].is_ascii_whitespace() {
            start -= 1;
        }
        let removed = self.cursor - start;
        self.buf.drain(start..self.cursor);
        self.cursor = start;
        // Move back `removed`, redraw tail, clear rest.
        out.extend_from_slice(format!("\x1B[{}D", removed).as_bytes());
        let tail = &self.buf[self.cursor..];
        out.extend_from_slice(tail);
        out.extend_from_slice(b"\x1B[K");
        let back = tail.len();
        if back > 0 {
            out.extend_from_slice(format!("\x1B[{}D", back).as_bytes());
        }
    }

    /// Render the prompt + current buffer, leaving the cursor at its logical
    /// position. Used after an asynchronous interrupt clears the line.
    pub fn render_with_prompt(&self, prompt: &[u8], out: &mut Vec<u8>) {
        out.extend_from_slice(prompt);
        out.extend_from_slice(&self.buf);
        if self.cursor < self.buf.len() {
            let back = self.buf.len() - self.cursor;
            out.extend_from_slice(format!("\x1B[{}D", back).as_bytes());
        }
    }
}

impl Default for Editor {
    fn default() -> Self {
        Self::new()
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
    pub conf: ConfRegistry,
    pub users: UserRegistry,
    pub mail: MailRegistry,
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

    /// Returns true when the BBS is in raw binary transfer mode (XMODEM).
    /// When true, the transport passes bytes through without text processing
    /// (no IAC stripping, no normalization, no CRLF conversion).
    /// For WebSocket, binary frames are used.
    fn raw_mode(&self) -> bool {
        false
    }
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

    /// Disconnect sessions that never send a single byte after N seconds.
    #[arg(long, default_value_t = DEFAULT_NO_INPUT_TIMEOUT_SECS, env = "BBS_NO_INPUT_TIMEOUT_SECS")]
    no_input_timeout_secs: u64,

    /// Disconnect sessions idle for N seconds once the user sent data.
    #[arg(long, default_value_t = DEFAULT_IDLE_TIMEOUT_SECS, env = "BBS_IDLE_TIMEOUT_SECS")]
    idle_timeout_secs: u64,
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
    let timeouts = SessionTimeouts {
        no_input: Duration::from_secs(cli.no_input_timeout_secs),
        idle: Duration::from_secs(cli.idle_timeout_secs),
    };

    let runtime = tokio::runtime::Runtime::new().expect("tokio runtime");
    runtime.block_on(async move { run::<B>(port, probe_timeout, data_dir, timeouts).await });
}

pub async fn run<B: Bbs>(
    port: u16,
    probe_timeout: Duration,
    data_dir: PathBuf,
    timeouts: SessionTimeouts,
) {
    // Bind to IPv4 only for maximum compatibility with classic Telnet clients.
    let addr = format!("0.0.0.0:{port}");
    let listener = TcpListener::bind(&addr).await.unwrap();
    tracing::info!("{} BBS server listening on {}", B::name(), addr);

    // Create data directories
    let _ = std::fs::create_dir_all(&data_dir);
    let _ = std::fs::create_dir_all(data_dir.join("teleconf"));

    let registry = SessionRegistry::new();
    let teleconf = TeleconfRegistry::new(data_dir.clone());
    let conf = ConfRegistry::new(data_dir.clone());
    let users = UserRegistry::new(data_dir.clone());
    let mail = MailRegistry::new(data_dir.clone());

    let ws_state = WsState {
        registry: registry.clone(),
        teleconf: teleconf.clone(),
        conf: conf.clone(),
        users: users.clone(),
        mail: mail.clone(),
        data_dir: data_dir.clone(),
        timeouts,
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
        let cnf = conf.clone();
        let usr = users.clone();
        let ml = mail.clone();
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
                handle_telnet::<B>(stream, reg, tel, cnf, usr, ml, dd, timeouts).await;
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
    conf: ConfRegistry,
    users: UserRegistry,
    mail: MailRegistry,
    data_dir: PathBuf,
    timeouts: SessionTimeouts,
) {
    let tty = registry.register(Protocol::Telnet);
    tracing::info!("New telnet session: {}", tty);

    // Send IAC negotiation: switch client to character mode
    let _ = stream.write_all(telnet_iac_negotiation()).await;

    let ctx = BbsContext {
        tty: tty.clone(),
        registry: registry.clone(),
        teleconf: teleconf.clone(),
        conf: conf.clone(),
        users: users.clone(),
        mail: mail.clone(),
        data_dir: data_dir.clone(),
    };
    let mut bbs = B::new(ctx);

    let banner = bbs.read();
    if !banner.is_empty() && stream.write_all(&lf_to_crlf(&banner)).await.is_err() {
        registry.unregister(&tty);
        return;
    }

    let mut buf = [0u8; 1024];
    let mut last_input = tokio::time::Instant::now();
    let mut got_input = false;
    loop {
        tokio::select! {
            result = stream.read(&mut buf) => {
                match result {
                    Ok(0) => break,
                    Ok(n) => {
                        last_input = tokio::time::Instant::now();
                        got_input = true;
                        if bbs.raw_mode() {
                            bbs.write(&buf[..n]);
                        } else {
                            let filtered = filter_iac(&buf[..n]);
                            let normalized = normalize_input(&filtered);
                            bbs.write(&normalized);
                        }
                        let output = bbs.read();
                        if !output.is_empty() {
                            let data = if bbs.raw_mode() { output } else { lf_to_crlf(&output) };
                            if stream.write_all(&data).await.is_err() {
                                break;
                            }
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
                if !output.is_empty() {
                    let data = if bbs.raw_mode() { output } else { lf_to_crlf(&output) };
                    if stream.write_all(&data).await.is_err() {
                        break;
                    }
                }
                if !bbs.is_active() {
                    let _ = stream.shutdown().await;
                    break;
                }
            }
            _ = tokio::time::sleep_until(last_input + if got_input { timeouts.idle } else { timeouts.no_input }) => {
                tracing::info!("Idle timeout for session {}", tty);
                let _ = stream.shutdown().await;
                break;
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
    let mut prev = 0u8;
    for &b in data {
        if b == b'\n' && prev != b'\r' {
            out.push(b'\r');
        }
        out.push(b);
        prev = b;
    }
    out
}

// ===========================================================================
// WebSocket handler — same CRLF output as Telnet, normalized input
// ===========================================================================

#[derive(Clone)]
struct WsState {
    registry: SessionRegistry,
    teleconf: TeleconfRegistry,
    conf: ConfRegistry,
    users: UserRegistry,
    mail: MailRegistry,
    data_dir: PathBuf,
    timeouts: SessionTimeouts,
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
        conf: state.conf.clone(),
        users: state.users.clone(),
        mail: state.mail.clone(),
        data_dir: state.data_dir.clone(),
    };
    let mut bbs = B::new(ctx);

    let banner = bbs.read();
    if !banner.is_empty() {
        let _ = socket
            .send(Message::Binary(Bytes::from(lf_to_crlf(&banner))))
            .await;
    }

    let mut last_input = tokio::time::Instant::now();
    let mut got_input = false;
    loop {
        tokio::select! {
            msg = socket.recv() => {
                match msg {
                    Some(Ok(msg)) => {
                        let raw = match msg {
                            Message::Binary(data) => data.to_vec(),
                            Message::Text(text) => text.as_bytes().to_vec(),
                            Message::Close(_) => break,
                            _ => continue,
                        };
                        last_input = tokio::time::Instant::now();
                        got_input = true;
                        if bbs.raw_mode() {
                            bbs.write(&raw);
                        } else {
                            let input = normalize_input(&raw);
                            bbs.write(&input);
                        }
                        let output = bbs.read();
                        if !output.is_empty() {
                            let data = if bbs.raw_mode() { output } else { lf_to_crlf(&output) };
                            if socket.send(Message::Binary(Bytes::from(data))).await.is_err() {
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
                    let data = if bbs.raw_mode() { output } else { lf_to_crlf(&output) };
                    if socket.send(Message::Binary(Bytes::from(data))).await.is_err() {
                        break;
                    }
                }
                if !bbs.is_active() {
                    let _ = socket.send(Message::Close(None)).await;
                    break;
                }
            }
            _ = tokio::time::sleep_until(last_input + if got_input { state.timeouts.idle } else { state.timeouts.no_input }) => {
                tracing::info!("Idle timeout for WS session {}", tty);
                let _ = socket.send(Message::Close(None)).await;
                break;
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
