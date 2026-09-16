# AGENTS.md — lr-bbs

Guidance for agents working in this repository.

## What this is

A Rust crate (`src/lib.rs`) that provides dual Telnet+WebSocket transport and shared registries for lr-dos BBS apps (CS/1, CS/2, etc.). It is **not** a full BBS: consumers implement `Bbs` and call `lr_bbs::main::<B>()`.

All production code lives in one file: `src/lib.rs`. Integration tests are under `tests/`.

## Architecture (do not break)

1. **One port, two protocols.** `run()` peeks the stream; HTTP → channel to axum; otherwise → `handle_telnet`. Do not split ports or change detection unless explicitly requested.
2. **The BBS uses `\n` only.** Telnet/WS apply `lf_to_crlf` / `normalize_input`. Do not emit `\r\n` from the state machine except in `raw_mode()`.
3. **Telnet is character mode.** IAC WILL ECHO / SGA are sent on connect; `filter_iac` strips client IACs. `Editor` assumes that.
4. **IPv4 bind** (`0.0.0.0`). Do not restore IPv6 dual-stack without being asked — it was deliberately reverted for the deployment environment.
5. **Two-phase timeouts.** No input → `no_input` (default 60s, for probes); after input → `idle` (default 15 min). Keep that distinction.

## Conventions

- Persistence is plain text under `BBS_DATA_DIR` (`users/`, `mail/`, `conf/`, `cinfo/`, `teleconf/`). Layouts target CS/1–CS/2 compatibility; do not change on-disk formats without a migration.
- Usernames and passwords are normalized to **uppercase** in the registries.
- Sysop = `categoria == 15` (`CAT_SYSOP`).
- New public APIs: short comments in the existing style; prefer `tracing` over `println!`.
- Avoid heavy deps (e.g. do not add `chrono` if `format_datetime` is enough).

## What to touch / what not

| Area | Notes |
|------|--------|
| Trait `Bbs`, `BbsContext`, `main`/`run` | Contract with BBS apps; breaking changes only if consumers are updated |
| Registries (`User`, `Mail`, `Conf`, `Teleconf`, `Session`) | Extend carefully; tests in `tests/*_registry.rs` |
| `Editor` / `InputMode` | Shared by all BBSes; do not specialize for one product |
| HTTP `/health`, `/numbers`, `/ws` | Used by load balancers / frontends |

## Tests

```bash
cargo test
```

When changing registries, extend or add integration tests under `tests/`. No example binary is required in this crate.

## Commits

English messages, matching history style: short imperative sentence focused on *why* (e.g. `Make session timeouts configurable; default no-input timeout to 60s.`).
