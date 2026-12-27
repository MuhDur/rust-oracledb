# oraclemcp-driver-cx

`oraclemcp-driver-cx` is the maintained primary driver for
[oraclemcp](https://github.com/MuhDur/oraclemcp). The independently developed
driver continues under this crate name. Oracle maintains the official
[`oracledb` crate](https://crates.io/crates/oracledb).

**An async Oracle Database driver in pure Rust.** It follows the thin mode of
python-oracledb 4.0.1 and needs no Oracle Instant Client, no OCI and no C library at
runtime.

[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](https://github.com/MuhDur/rust-oracledb#license)
[![Rust: stable](https://img.shields.io/badge/rust-stable-success.svg)](https://www.rust-lang.org)
[![unsafe: forbidden](https://img.shields.io/badge/unsafe-forbidden-success.svg)](https://github.com/MuhDur/rust-oracledb)

When building this driver as a dependency with `curve25519-dalek 4.1.3`,
set `--cfg curve25519_dalek_backend="serial"` in the consuming workspace's
Rust flags. Cargo reads this setting from the build's workspace. The driver
workspace and oraclemcp both set it. See [RUSTSEC-2026-0620](https://rustsec.org/advisories/RUSTSEC-2026-0620.html).

`Cx` means **context**: operations carry `asupersync::Cx` for structured
cancellation, deadlines, budgets, and scoped runtime capabilities.

`oraclemcp-driver-cx` speaks Oracle's network protocol (TNS/TTC) directly over TCP or
TLS. Its original version ran python-oracledb's own thin-mode tests against Oracle
23ai: 2,462 passed and 116 were skipped.

It builds with stable Rust on Linux and macOS.

> This is an independent project and is not affiliated with Oracle. "Oracle" and
> "python-oracledb" are referenced here only to describe what this driver is
> compatible with.

## Highlights

- **Typed rows** — `#[derive(FromRow)]` with compile-checked field types.
- **Structured errors and binds** — `Error::ora_code()` / `is_retryable()`,
  `FromSql` / `ToSql`, the `params!` macro, and compiler-style caret diagnostics
  for parse errors (`Error::caret`). Connect errors also expose their furthest
  handshake phase through `Error::connect_phase()`.
- **Beyond basic queries** — REF CURSOR / implicit result sets
  (`fetch_cursor`), structured ADT object & collection decode
  (`describe_object_type` / `decode_object`), `DBMS_OUTPUT` capture
  (`enable_dbms_output` / `read_dbms_output`), edition selection
  (`with_edition`), per-call timeouts on positional *and* named binds
  (`query_named_with_timeout`), and OCI IAM / OAuth2 token auth
  (`with_access_token`).
- **Tunable connection** — configurable statement-cache size
  (`ConnectOptions::with_statement_cache_size`, `0` disables caching).
- **Small deployment** — a program built for musl is one static file and runs in an
  empty (`FROM scratch`) container image.
- **`#![forbid(unsafe_code)]`** in the driver and protocol crates.

## Quick example

```rust
use oraclemcp_driver_cx::{BlockingConnection, ConnectOptions, FromRow};
use oraclemcp_driver_cx::protocol::ClientIdentity;

#[derive(FromRow)]
struct Emp {
    id: i64,
    name: String,
    manager_id: Option<i64>, // nullable column -> Option
}

fn main() -> Result<(), oraclemcp_driver_cx::Error> {
    let identity = ClientIdentity::new(
        "billing-worker", // program
        "edge-pod-7",     // machine
        "tenant-42",      // osuser
        "shard-a",        // terminal
        "rust-oracledb",  // driver name
    )?;

    let options = ConnectOptions::new(
        "dbhost:1521/FREEPDB1", // EasyConnect string
        "app_user",
        "app_password",
        identity,
    );

    let mut conn = BlockingConnection::connect(options)?;

    let emps: Vec<Emp> = BlockingConnection::query(
        &mut conn,
        "select id, name, manager_id from emp where dept = :1",
        (40,),
    )?
    .into_typed()?;

    for e in &emps {
        println!("{}: {} (mgr {:?})", e.id, e.name, e.manager_id);
    }

    BlockingConnection::close(conn)?;
    Ok(())
}
```

The synchronous `BlockingConnection` facade is an ordinary `main()` with no
visible runtime. The async API is identical minus the blocking wrapper.

## Feature flags

| feature | default | what it adds |
|---|---|---|
| `derive` | yes | `#[derive(FromRow)]` (the `oraclemcp-driver-cx-derive` proc-macro) |
| `arrow` | no | Apache Arrow row ingest |
| `chrono` / `uuid` / `serde_json` / `rust_decimal` | no | typed `FromSql` / `ToSql` bridges |
| `soda` | no | experimental thin-mode SODA |
| `tracing` | no | OpenTelemetry-style operation spans; safe connect phase events are always available to tracing subscribers |
| `cassette` | no | `.tns-cassette` record / replay transport seam |
| `experimental` | no | legacy compatibility no-op; wallet readers are always available |

## Documentation and source

### Connect tracing

Connect attempts emit structured `oracledb::connect` tracing events to installed
subscribers. Set `ORACLEDB_TRACE_CONNECT=1` to also write a redacted stderr
mirror through session establishment. Events carry the phase, step, message
type, payload length, and protocol flags. Descriptor, identity, server text, and
payload bytes are omitted. Every error returned by `Connection::connect` carries
its furthest phase; inspect it with `error.connect_phase()`.

`ORACLEDB_TRACE_CONNECT=raw` additionally hex-dumps AUTH payloads and responses
after printing a warning that the trace contains credential-derived material.
Keep raw output in gitignored quarantine and do not share it.

More documentation and the changelog are in the repository:

<https://github.com/MuhDur/rust-oracledb>

## License

Licensed under either of

- Apache License, Version 2.0 (<http://www.apache.org/licenses/LICENSE-2.0>)
- MIT license (<http://opensource.org/licenses/MIT>)

at your option.
