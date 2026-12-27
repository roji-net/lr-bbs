# lr-bbs

Base transport and persistence library for **lr-dos** BBS servers.

Serves a BBS state machine over **Telnet** and **WebSocket** on the **same TCP port**. Protocol detection peeks at the first bytes: HTTP-looking traffic → axum (`/ws`, `/health`, `/numbers`); otherwise → Telnet session.

## Usage

Each BBS implements the `Bbs` trait and starts with `lr_bbs::main::<MyBbs>()`:

```rust
use lr_bbs::{Bbs, BbsContext};

struct MyBbs { /* ... */ }

impl Bbs for MyBbs {
    const NUMBERS: &'static [&'static str] = &[];
    const DEFAULT_PORT: u16 = 2323;
    fn name() -> &'static str { "my-bbs" }
    fn new(ctx: BbsContext) -> Self { /* ... */ }
    fn write(&mut self, data: &[u8]) { /* client input */ }
    fn read(&mut self) -> Vec<u8> { /* pending output */ }
    fn is_active(&self) -> bool { true }
}

fn main() {
    lr_bbs::main::<MyBbs>();
}
```

The BBS emits `\n` only; the Telnet/WS transport translates to `\r\n` on the wire. In binary mode (`raw_mode()`), bytes pass through unnormalized (e.g. XMODEM).

### CLI / environment

| Flag | Env | Default | Description |
|------|-----|---------|-------------|
| `--port` | `BBS_PORT` | `Bbs::DEFAULT_PORT` | TCP port |
| `--probe-timeout-secs` | `BBS_PROBE_TIMEOUT_SECS` | `1` | Peek timeout for HTTP vs Telnet |
| `--data-dir` | `BBS_DATA_DIR` | `/data` | Persistence (users, mail, conf, teleconf) |
| `--no-input-timeout-secs` | `BBS_NO_INPUT_TIMEOUT_SECS` | `60` | Close connections that never send a byte (health checks) |
| `--idle-timeout-secs` | `BBS_IDLE_TIMEOUT_SECS` | `900` | Idle timeout after the first byte |

### HTTP endpoints

- `GET /ws` — BBS WebSocket
- `GET /health` — `"ok"`
- `GET /numbers` — JSON with BBS name and `NUMBERS`

### What this crate provides

- **SessionRegistry** — active sessions (`ttyxNN` Telnet, `ttyWNN` WebSocket), WHO, and notifications
- **TeleconfRegistry** — live chat (in-memory ring + on-disk log)
- **ConfRegistry** — message areas in the CS/1–CS/2 style
- **UserRegistry** / **MailRegistry** — users and mail
- **Editor** + **InputMode** — character-mode line editor (echo, password, etc.)

Usernames, conference areas, and teleconf channels are stored as filenames.
They may contain only ASCII letters, digits, `_`, and `-` (at most 64 bytes).

## License

MIT. See [LICENSE](LICENSE).

## Development

```bash
cargo fmt --check
cargo test
cargo build --release
```

Requires Rust with edition 2024.
