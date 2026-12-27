# Changelog

All notable changes to `oraclemcp-driver-cx` (called `oracledb` until 0.9.1) are
documented here. The format
is loosely based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project follows the SemVer contract described in
[`docs/adr/0002-semver-contract.md`](docs/adr/0002-semver-contract.md).

The entries start with 0.3.0. Those for 0.7.4 to 0.8.2 were written afterwards from
the git tags and GitHub releases.

## Version Timeline

| Version | Released | Release role |
| --- | --- | --- |
| [0.10.0](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.10.0) | 2026-12-27 | Fixes wrong rows on 21c, local time zones and lost or stuck sessions; builds with stable Rust |
| [0.9.3](https://crates.io/crates/oraclemcp-driver-cx/0.9.3) | 2026-08-06 | README only, no code change; crates.io only |
| [0.9.2](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.9.2) | 2026-07-30 | Renamed from `oracledb` to `oraclemcp-driver-cx` |
| [0.9.1](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.9.1) | 2026-07-22 | Untrusted certificates fail at once; no silent change of time zone offsets |
| [0.9.0](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.9.0) | 2026-07-21 | Proxy user names in brackets, access tokens with a signing key, stricter TLS setup |
| [0.8.4](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.8.4) | 2026-07-17 | Autonomous Database / IAM release with TCPS, wallet, and cancellation hardening |
| [0.8.3](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.8.3) | 2026-07-14 | Arrow interoperability, endpoint APIs, and recovery hardening |
| [0.8.2](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.8.2) | 2026-07-08 | K10 owned-row stream, timer correction, and quality campaigns |
| [0.8.1](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.8.1) | 2026-07-08 | Wallet/session accessors and opt-in support capture |
| [0.8.0](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.8.0) | 2026-07-07 | Breaking single-path consolidation plus additive routine/telemetry work |
| [0.7.4](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.7.4) | 2026-07-07 | Clean security/provenance patch superseding 0.7.3 |

## Representative commits

- [0.8.0 single-path consolidation](https://github.com/MuhDur/rust-oracledb/commit/7627a1e50241f29523069cf47288f9ac651ff7bc)
- [0.8.1 additive introspection APIs](https://github.com/MuhDur/rust-oracledb/commit/e3c4b69333ae790cf12f6ea6f4df70633bf17f9f)
- [0.8.1 support capture](https://github.com/MuhDur/rust-oracledb/commit/899123075b7ae21eb779e19ab0a5be765b82ecfd)
- [0.8.2 runtime timer correction](https://github.com/MuhDur/rust-oracledb/commit/9059165a34b43921f44d56c6a2c12009f2fb23db)
- [0.8.2 K10 owning row stream](https://github.com/MuhDur/rust-oracledb/commit/06244bfa4c8aab2efb62bfdbd8793dc1e089bd02)

## [0.10.0] - 2026-12-27

- The driver, protocol and derive crates share version `0.10.0`.

### Before you upgrade

- **Check your `TIMESTAMP WITH LOCAL TIME ZONE` data** if the database time zone
  (`SELECT DBTIMEZONE FROM dual`) is not UTC. All versions up to 0.9.3 read and wrote
  these values wrong by that offset. The new version reads them correctly, so values
  that an old version wrote now look shifted.
- **Hand back every cursor from `execute_raw`** with `release_cursor` or
  `close_cursor`. Otherwise you get ORA-01000 after a while. The query, execute,
  stream and Arrow functions do this themselves.
- **Connect strings with `SOURCE_ROUTE=ON` or `HTTPS_PROXY` are refused.** Ignoring them
  would connect somewhere else.
- **A server addressed by its IP needs that IP in its certificate.** A DNS name in the
  certificate is no longer enough.
- If you use the protocol crate directly, several functions and structs have changed.
  See "Changed".

The driver now also builds with stable Rust on Linux and macOS.

### Added

- `Connection::cancel_and_close(cx)` and
  `BlockingConnection::cancel_and_close(connection)` cancel an abandoned call
  and permanently close its transport. They never wait for a cancel response
  or issue SQL behind the abandoned call, and they still send EOF and shut the
  socket down when the cancel write fails.
- `Error::connect_phase()` returns the furthest `ConnectPhase` a failed
  `Connection::connect` reached (DNS, TCP, TLS, wallet, CONNECT, ACCEPT,
  negotiation, data types, the two authentication phases, session). Connect
  phases are also emitted as tracing events in every build; no event carries
  the password.
- Named-region `TIMESTAMP WITH TIME ZONE` values decode as an exact UTC
  instant plus a region identity (`QueryValue::TimestampTzRegion`,
  `OracleTimeZoneRegion`) instead of failing with `UnsupportedFeature`.
  Unknown region IDs fail closed, and a named-region OSON timestamp that
  would need local-time rules is refused. Region IDs and names come from
  Oracle timezone file version 45.
- `Connection::db_time_zone()` returns the database time zone as a
  `DbTimeZone`, and `decode_timestamp_ltz_value` decodes a raw
  `TIMESTAMP WITH LOCAL TIME ZONE` value with it. `DbTimeZone::from_dbtimezone`
  reads the text of the SQL function `DBTIMEZONE`. `QueryResult`,
  `BorrowedFetchResult` and `ServerErrorDetails` have a new field
  `container_db_id` for the container the server reports after a move.
- `Connection::try_into_row_stream` starts an owned row stream like
  `into_row_stream`, but its error (`RowStreamStartError`) also gives the
  connection back. A statement the server refuses, or a value the driver
  refuses on the first page, no longer costs the session.
- `Error::CursorFailed` for a cursor used again after a server error, and
  `RecordBatchFetch::close` to end a batch fetch early.
- The protocol crate's O5LOGON code takes its primitives from a
  `crypto::Provider` (`generate_verifier_with`, `verify_server_response_with`,
  `encrypt_change_password_pair_with`), so a caller can supply them, for
  example from a FIPS 140-3 validated module. The RustCrypto dependencies, the
  `RustCryptoProvider` and the encrypted-wallet readers move behind a new
  default-on `rustcrypto` feature; with `default-features = false` the crate
  links no cryptographic implementation. Default builds are unchanged.

### Changed

- The driver builds and tests on current stable Rust on Linux and macOS.
  `asupersync` is used with its default features off, so the nightly-only
  `nightly-outcome-try` feature is no longer enabled. Release builds keep the
  pinned nightly toolchain.
- Each DESCRIPTION in a `DESCRIPTION_LIST` gets its own connect plan, so an
  endpoint reached by failover uses that DESCRIPTION's transport timeout,
  `EXPIRE_TIME` / `ENABLE=BROKEN` keepalive, `RETRY_COUNT` / `RETRY_DELAY`,
  TLS wallet, DN match, pinned DN, SNI, SDU and `CONNECT_DATA`. Before, every
  endpoint used the first DESCRIPTION's settings. Redirects and TLS
  renegotiation keep the selected plan, and a TCPS endpoint never falls back
  to plaintext.
- `Error::UnsupportedConnectSetting` is raised only for `SOURCE_ROUTE` and
  `HTTPS_PROXY`, whose omission would change where the driver connects. Other
  descriptor hints it does not act on (`RECV_BUF_SIZE`, `SEND_BUF_SIZE`,
  `ENABLE` values other than `BROKEN`, `USE_TCP_FAST_OPEN`,
  `CONNECTION_ID_PREFIX`, the DRCP `POOL_*` fields) are accepted and logged
  at debug level.
- In the protocol crate, `ClientCapabilities`, `ObjectValue` and `AuthResponse`
  have a new public field `db_time_zone`, `encode_direct_path_rows` and
  `pack_bindvalue_into_image` take a `DbTimeZone`, and `ExecuteOptions` has
  `with_db_time_zone`. Code that decodes the raw payloads of `run_pipeline`
  must pass `Connection::db_time_zone()` in its `ClientCapabilities`.
  `build_data_types_payload` takes whether to ask for the time zone; ask only
  if `AuthResponse::announces_db_time_zone` is set. It also takes whether the
  server has the end-of-response protocol (`AcceptInfo`). For a fast-auth
  payload, `clear_end_of_response_capability` does the same.
  `TtcReader::read_bytes_with_length` no longer accepts the direct form, a value
  that follows its first length at once. The value must bring its own length, as
  Oracle servers send it.
- **A cursor from `execute_raw` must be handed back** with `release_cursor` or
  `close_cursor`, also after an error. The driver no longer closes it while
  the caller can still use its number. Code that never did so could run any
  number of different statements, because the statement cache closed old
  cursors; it now gets ORA-01000 at the server's `OPEN_CURSORS` limit, as it
  already did when repeating one statement. The same goes for each result of
  `run_pipeline_decoded` and each `cursor_id` in the payloads of
  `run_pipeline`. The query, execute, stream and Arrow functions hand their
  cursors back themselves.

  ```rust
  let rows = conn.execute_raw(cx, sql, 100, &[], options, None).await?.rows; // before
  let result = conn.execute_raw(cx, sql, 100, &[], options, None).await?; // now
  conn.release_cursor(result.cursor_id); // after the last fetch
  ```
- Dependency updates for upstream security fixes: `rustls` 0.23.46,
  `rustls-webpki` 0.103.16 and `ctutils` 0.4.4.
- PEM wallets, OS root bundles and the IAM token key are parsed with the
  `rustls-pki-types` PEM reader instead of the unmaintained `rustls-pemfile`
  (RUSTSEC-2025-0134). Parsing behaviour is unchanged; `rustls-pemfile` is no
  longer a direct dependency and its `deny.toml` ignore entry is removed.

### Fixed

- **On Oracle 21c a statement could return the rows of the one before it.** No
  error is raised, and the connection stays shifted by one answer until it is
  closed. **Versions 0.6.0 to 0.9.x are affected; please upgrade.** The driver
  told every server that it understands the end-of-response protocol of 23ai.
  21c then ends each answer with an extra byte, which the driver did not expect.
  When an answer filled its packets exactly, that byte came in a packet of its
  own and was taken as the next answer. You can recognise it by a query that
  returns no rows although it must, after which each statement returns what the
  previous one should have. It depends on the length of an answer only, so the
  same statement with the same data always triggers it. Oracle 18c and 23ai do not send that byte;
  19c was not tested. The driver now claims the protocol only to servers that
  announce it, as python-oracledb does. If a server sends anything else that no
  request asked for, the connection is closed with `Error::ConnectionClosed`
  instead of using it as an answer. Notices of the server are not an answer and
  are skipped, see below.
- **On Oracle 23ai a statement after a given-up pipeline could get an answer of
  that pipeline**, without an error. It happened when an operation of the
  pipeline failed and the pipeline was cut off by a timeout, a cancellation or
  by dropping its future. **Versions up to 0.9.x are affected.** The server's sign
  that an operation failed looks like its reply to the driver's break. A pipeline
  that is given up before its end now closes the session: a read timeout or a
  cancellation returns `Error::ConnectionClosed` instead of `CallTimeout` or
  `Cancelled`, and so does every later request. Reconnect after it.
- A notice of the server (a CONTROL packet), which it sends for example when a
  service is drained for maintenance, failed the running call with an
  "unexpected packet" error. Such notices are now skipped, as python-oracledb
  does. Versions up to 0.9.x are affected.
- On Oracle 23ai an array DML with batch errors failed with "TTC decode failed"
  and lost the session for certain numbers of failing rows, for example 864,
  874, 1120 or 1376. The driver took a byte in the middle of the answer for its
  end. Versions up to 0.9.x are affected.
- On servers before 23ai, LOB, queue, distributed and sessionless transaction,
  direct path and subscription calls took an answer for complete when its first
  packet ended between two messages. A LOB read then returned no data and the
  length of the read before it. All response parsers now share one check.
- On Oracle 18c, a statement that changed 19 rows, or 275, 531 and so on, hung
  until its timeout and lost the connection. The driver mistook the row count
  for a request of the server.
- An Oracle error in the middle of a large answer, such as ORA-01476 in a later
  row, was reported as "TTC decode failed" or "unknown TTC message type".
  Before 23ai the connection was lost as well. The error is now returned and the
  connection stays usable.
- A user whose password expires soon (ORA-28002, ORA-28098) can log in. The
  driver did not know the warning in the server's answer and failed with
  "unknown TTC message type 15". It does not report the warning yet.
- A `COMMIT` in a pipeline that the server refuses, for example because of a
  deferred constraint, now gives an error in `run_pipeline_decoded`. It used to
  look successful.
- `TIMESTAMP WITH LOCAL TIME ZONE` values were wrong whenever the database
  time zone (`DBTIMEZONE`) is not UTC. **All releases up to and including
  0.9.3 are affected**: a value read was off by the database offset, and a
  value bound or direct-path loaded as this type was stored off by the same
  amount. In a database at `+05:00`, 12:00 UTC was read as 17:00, and writing
  12:00 stored 07:00 UTC. A value written and read back by the driver looked
  right, so data written this way by an older version needs checking. The
  driver now asks the server for the database time zone when it connects and
  returns and accepts UTC everywhere: columns, OUT and RETURNING binds,
  cursors, object attributes and collection elements, pipelines, Arrow, binds
  and direct path loads. Databases at UTC behave as before.
- If the database time zone is a named region such as `Europe/Vienna`, reading
  or writing such a value now fails with `ProtocolError::NamedDbTimeZone`
  instead of returning a wrong time. The server does not send the region's
  daylight saving rules, and one hour each autumn cannot be told apart. Read
  the value with `CAST(... AS TIMESTAMP WITH TIME ZONE)` and bind a
  `BindValue::TimestampTz` to write it. Connecting, NULLs and all other types
  work.
- Such values fail with `ProtocolError::UnknownDbTimeZone` when the server
  does not report its time zone, and after PL/SQL or a function in a query
  moved the session to another container: that container can have another time
  zone. After a direct `ALTER SESSION SET CONTAINER` the driver asks for the
  new time zone itself, with one more round trip. `run_pipeline` and
  `run_pipeline_decoded` cannot do that.
- `TIMESTAMP WITH LOCAL TIME ZONE` values near the ends of Oracle's year range
  and near year 1 can be in another year in the database time zone. In a
  database east of UTC, `9999-12-31 23:59:59` UTC is stored in the year 10000.
  Such values are now read and written correctly. In a database west of UTC the
  UTC year can be 10000.
- On servers without the end-of-response marker (before 23ai), a value the
  driver could not decode made the call wait forever. Ordinary data was enough:
  a short row ID of an index-organized table, or a `RETURNING` value larger
  than its buffer. The same was true of `NUMBER`, `BINARY_FLOAT`,
  `BINARY_DOUBLE`, `DATE`, `TIMESTAMP` and `INTERVAL` values the driver cannot
  read. The call now returns the error, and the session stays usable. A response
  that cannot be read for another reason ends the call and the session.
- Short row IDs of index-organized tables are read. They used to fail with
  "encoded UROWID too short".
- When a `RETURNING` value does not fit into its buffer, or a returned value
  cannot be decoded, the statement is done nevertheless.
  `transaction_in_progress()` now says so.
- **A cursor could return the rows of another statement.** After a server error
  on a later page, such as ORA-01476, the driver closed the cursor, and the
  server gave its number to the next statement. A further fetch with the old
  number returned that statement's rows, which were then missing there. The
  same happened when the statement cache dropped a cursor that was still being
  read, and when a statement run with `cache_statement` off shared a cached
  cursor. **Released versions are affected**, including the Python shim. A
  cursor now stays open until its owner hands it back, and one that failed
  returns `Error::CursorFailed`.
- Cursors of statements run with `cache_statement` off, of
  `describe_object_type`, of Arrow batch fetches, also those dropped early, and
  of pipeline operations handed back with `release_cursor` are closed. They used
  to add up to ORA-01000.
- An execute that runs into its timeout or is cancelled no longer leaves its
  cursor open. A session that was used on ended in ORA-01000 after 300 of them.
  Cursors still stay open in these cases, until the session ends:
  REF CURSORs returned through array binds; a timeout in a
  request that the driver sends after the execute itself, to fetch LOB columns
  or to ask for the time zone; and a timeout in the middle of an answer when the
  server's last error does not name the cursor.
- The documentation of `fetch_cursor` said that it takes care of the cursor. A
  REF CURSOR from PL/SQL, an OUT value or an implicit result, stays open until
  its `cursor_id` is passed to `close_cursor`.
- An execute or scroll request that cannot be built, for example because of
  a bind value or a limit, no longer loses the cursors waiting to be closed
  or a pending sessionless transaction start or suspend. Repeated often
  enough, that ended in ORA-01000.
- A pipeline is built completely before its first packet is sent. An
  operation that could not be built used to leave the server in the middle
  of the pipeline.
- `fetch_all_record_batch`, its columnar variant and `RecordBatchFetch` close
  the cursor when a later page fails. `RecordBatchFetch::next_batch` then
  returns `None`.
- TCPS through a listener that hands the session to a dedicated server: when
  the server answers CONNECT with RESEND carrying the TLS-renegotiation flag
  (`0x08`), the driver runs a fresh TLS handshake on the socket. It used to
  resend CONNECT inside the old TLS session, and the next read failed at
  ACCEPT with "cannot decrypt peer's message".
- An IP-literal host is verified only against IP SANs. DNS SANs, common names
  and wildcards no longer authenticate an IP address.
- A classic DATA packet that ends between rows is no longer taken as the end
  of the query response; the reader waits for the response boundary.
- An unknown TTC message before a classic response boundary quarantines the
  session instead of leaving it reusable.
- LONG and LONG RAW status trailers are consumed when a cached EXECUTE
  prefetches the values inline, so the following column stays aligned. A
  LONG value without its status trailer is refused.
- A server cursor allocated by a failed parse is retired instead of leaked;
  `ServerErrorDetails::cursor_id` carries it.
- BC `DATE` years (-4712 to -1) decode and bind. Year zero is rejected.
- `ConnectOptions::with_use_sni` overrides the descriptor's `USE_SNI` in both
  directions. An explicit `false` used to be ignored when the descriptor said
  `USE_SNI=ON`.
- Operation tracing spans are entered only while their future is being
  polled.
- Wallet reads now refuse anything but regular files before reading, and open
  FIFOs without blocking. Symlinks are followed, because Kubernetes and Docker
  mount secrets that way.

### Known issues

- `Query::scrollable()` with `Rows::scroll` fails with ORA-24389.
- Nested cursors stay open as long as their parent statement is in the statement
  cache.
- On Oracle 21c and 23ai a call timeout while waiting for a row lock closes the
  session instead of keeping it usable.

## [0.9.3] - 2026-08-06

Published to crates.io for `oraclemcp-driver-cx` only. There is no `v0.9.3`
git tag. `oraclemcp-driver-cx-protocol` and `oraclemcp-driver-cx-derive` stay
at 0.9.2. No code changed.

### Changed

- The crate README replaces its note about the legacy `oracledb` package
  family with a project-history note: `oraclemcp-driver-cx` continues the
  independently developed `oracledb` codebase through its rename at 0.9.2,
  and the original `oracledb`, `oracledb-protocol` and `oracledb-derive`
  crates.io names are being handed to Oracle.

## [0.9.2] - 2026-07-30

### Changed

- The maintained crate family is now published as `oraclemcp-driver-cx`,
  `oraclemcp-driver-cx-protocol`, and `oraclemcp-driver-cx-derive`. `Cx` names
  the driver's `asupersync::Cx` structured-concurrency contract. Version 0.9.2
  preserves the lineage of the independently developed `oracledb` codebase at
  the rename point; the legacy `oracledb` crate family is being handed to
  Oracle.
- Consumer imports use `oraclemcp_driver_cx`; the derive helper attribute is
  `#[driver_cx(...)]`. Internal dependency aliases retain their historical
  short names and resolve to the renamed public packages.

### Fixed

- Required CI now treats a missing crates.io SemVer baseline as the expected
  first-publication case for a renamed crate, while preserving failures for
  actual SemVer regressions and all other `cargo-semver-checks` errors.

## [0.9.1] - 2026-07-22

Consumer-driven patch release: every change here was surfaced by `oraclemcp`
exercising the driver, which is why they are narrow and behavioural rather than
API-shaped. No public API changes.

### Fixed

- **TCPS now fails fast on an untrusted certificate instead of waiting for the
  connect timeout.** An unknown issuer previously left the caller unable to
  distinguish a certificate-verification failure from a transport timeout or a
  failover, because the error only surfaced once the connect deadline elapsed.
  The handshake is now rejected at verification time and the rendered error text
  names the TLS cause.
- **`DateTime<FixedOffset>` binds with a sub-minute offset are rejected instead
  of silently truncated.** Oracle's TSTZ encoding has minute precision, so an
  offset such as `+00:00:30` was previously encoded as `+00:00`, changing the
  represented instant with no error. Offsets whose seconds are not divisible by
  60 now return a typed `ConversionError`; exact minute offsets such as `+05:45`
  and `-03:30` round-trip unchanged.

### Changed

- **Release-qualification rejects an unusable `candidate_sha` up front.** An
  abbreviated SHA is not a resolvable ref, so `actions/checkout` failed in every
  matrix job and the whole run looked broken twelve jobs deep. The input is now
  validated before the matrix fans out.
- **Quality workflow split into a parallel job matrix** with fail-fast disabled
  across all four callers, the fuzz lane sharded four ways, and preinstalled
  runner toolchains purged before the workspace test so the linker no longer
  dies with "No space left on device".
- Swarm charter rules 13-18 and `scripts/swarm_discipline.sh` mirrored into this
  repository, with the unbounded-wait lint's file set and entry-trace
  registration adapted rather than copied.

### Internal

- The TCPS unknown-issuer acceptance test discriminated "failed fast" from
  "waited for the connect timeout" with a one-second margin against a two-second
  transport timeout, which a loaded shared runner could not honour. The ratio is
  widened; the rendered-text assertion, which is the durable discriminator,
  is unchanged.

## [0.9.0] - 2026-07-21

### Added

- **Bracket proxy usernames and proxy-only token authentication.**
  `ConnectOptions::new` accepts the reference forms `base[proxy]` and
  `[proxy]`; token authentication sends `PROXY_CLIENT_NAME` before
  `AUTH_TOKEN`, including the empty-base proxy-only form. `full_user()` exposes
  the display form without revealing credentials.
- **Refreshable IAM proof-of-possession token sources.**
  `ConnectOptions::with_token_source_and_key` pairs a refreshable `TokenSource`
  with its bound PKCS#8 IAM signing key, a combination the separate
  `with_access_token_and_key` and `with_token_source` APIs could not express.
- **Offline Oracle 19c capability coverage.** A conservative,
  reference-derived synthetic 19c capability profile exercises the decoder and
  version gates, including their protocol gates. It proves offline branch
  selection, not live 19c session behavior.

### Changed

- **`ConnectOptions::new` now desugars bracketed usernames.** Existing 0.8.x
  callers that pass `foo[bar]` no longer retain that literal as the base user:
  it becomes base user `foo` plus proxy user `bar` (and `[bar]` becomes the
  proxy-only form). A later `with_proxy_user(...)` still overrides it.
- **Out-of-range Oracle session serials are rejected.** `AUTH_SERIAL_NUM`
  values outside the `u16` range no longer wrap to their low 16 bits; they
  return the existing session-field error.
- **TCPS trust anchors are a union.** Platform roots (or explicit
  `SSL_CERT_FILE` / `SSL_CERT_DIR` roots) are loaded through
  `rustls-native-certs` and wallet CA certificates are added to them. A wallet
  no longer narrows platform trust; explicit environment roots replace platform
  discovery before the wallet union.
- **Required-quality evidence is more deterministic.** Quality fan-out and
  release-qualification preparation preserve exact command evidence, fuzz
  target coverage, and non-mutating baseline checks.

### Fixed

- **TCPS setup and shutdown hardening.** Configuration errors fail before a
  transport attempt; DSN-only `SSL_SERVER_CERT_DN` reaches the verifier and
  DSN `SSL_SERVER_DN_MATCH=OFF` is honored explicitly while chain validation
  remains mandatory; configured TLS handshake budgets are honored; the OCI ADB
  SNI carve-out recognizes the supported endpoint forms; and a terminal TLS
  close without `close_notify` no longer causes a follow-on EOF write.
- **Connection and pool recovery.** A final pool handle is tracked without a
  race, `TIMEDWAIT` acquisition no longer creates one OS thread per waiter, and
  retries refuse `SELECT` statements hidden behind leading comments.
- **Value/parity correctness.** Arrow TSTZ values apply their display offset,
  and Arrow NUMBER sentinels can no longer collapse into `-1`; chrono preserves
  sub-minute `FixedOffset` instants; the Python harness classifies `NUMBER`
  values by declared scale, binds `Decimal` through exact text, and hardens
  conversion and cancellation behavior.
- **Malformed bind-name robustness.** A lone double quote no longer panics the
  public bind-name formatter.
- **Required-check stability.** Parallel `tnsnames.ora` tests now use a unique
  temporary-directory counter instead of colliding at coarse clock resolution.

## [0.8.4]

> Published to crates.io and tagged as `v0.8.4` on 2026-07-17.

### Added

- **OCI Autonomous Database (TCPS) connectivity.** Thin-mode connections to
  Oracle Autonomous Database over TCPS: SNI from the service descriptor,
  downloaded-wallet TLS material, and strict server-certificate-DN / host
  matching for Autonomous Database service endpoints.
- **OCI IAM database-token authentication with proof-of-possession.** An OCI IAM
  database token (`oci iam db-token get`) is a proof-of-possession credential:
  the driver now signs the auth header (RSA-PKCS1v15 + SHA-256) with the token's
  bound private key and sends `AUTH_HEADER` / `AUTH_SIGNATURE` (setting
  `TNS_AUTH_MODE_IAM_TOKEN`), so the database authenticates the token instead of
  rejecting it with `ORA-01017`. Set the pair with
  `ConnectOptions::with_access_token_and_key`; a plain OAuth2 bearer token still
  uses `ConnectOptions::with_access_token`. Validated live against a real
  Autonomous Database.

### Fixed

- **23ai TSTZ object metadata.** `TIMESTAMP WITH TIME ZONE` and `TIMESTAMP
  WITH LOCAL TIME ZONE` DbObject descriptors now retain their real
  precision/scale through the thin wire decoder, with a captured 23ai fixture
  and live regression gate.
- **Connection timeouts / keepalive (GH#14).** The thin connect path now honors
  the parsed `EXPIRE_TIME` TCP keepalive and `TRANSPORT`/`TCP_CONNECT_TIMEOUT`,
  and applies a read-inactivity timeout that resets on read progress, so a
  half-open or idle connection can no longer hang forever.
- **Deterministic in-flight cancellation typing.** Cancelling a pending read no
  longer races: a cancellation is always surfaced as the typed `Error::Cancelled`
  (`ORA-01013`) instead of occasionally leaking a raw `Io(Interrupted)` when the
  cancel flag had not yet propagated to a later checkpoint on the reading thread.
- **Hostile-input bounds.** Wallet readers and `tnsnames.ora` `IFILE` graphs are
  bounded against malformed/adversarial input, returning structured errors
  rather than unbounded work.
- **Exact-SHA tag qualification.** A release tag must consume immutable,
  exact-SHA Required and live-matrix evidence from the qualification workflow;
  a parent artifact is never substituted for the tagged candidate.

### Changed

- **Runtime update.** The async runtime is now pinned to `asupersync` 0.3.9.

## [0.8.3](https://github.com/MuhDur/rust-oracledb/compare/v0.8.2...v0.8.3) - 2026-07-14

### Added

- **Arrow interval support.** `INTERVAL DAY TO SECOND` and `INTERVAL YEAR TO
  MONTH` columns now map to the Arrow `MonthDayNano` interval on both the row and
  columnar `fetch_df` paths (previously an unsupported-type error), matching
  python-oracledb's DataFrame conversion. See
  [e0be7e8](https://github.com/MuhDur/rust-oracledb/commit/e0be7e8).
- **Columnar VECTOR fast path.** Dense, fixed-dimension `VECTOR` columns decode
  directly into a contiguous Arrow `FixedSizeList` child buffer on the columnar
  path — no per-row `QueryValue` materialisation — the 23ai/RAG bulk-embedding
  path where python-oracledb returns one GIL-bound list per row. See
  [238dc27](https://github.com/MuhDur/rust-oracledb/commit/238dc27).
- **Connection endpoint accessors.** `Connection::host()`, `port()`, and
  `protocol()` expose the connected endpoint, and `db_unique_name()` returns
  `SYS_CONTEXT('USERENV','DB_UNIQUE_NAME')` (parsed from the AUTH phase-two
  `AUTH_SC_REAL_DBUNIQUE_NAME` field). Additive.

### Fixed

- **TIMESTAMP WITH TIME ZONE Arrow values are wall-clock.** A TSTZ column
  fetched into a tz-naive Arrow `Timestamp` is now emitted at its wall-clock time
  instead of being UTC-normalised, matching python-oracledb (an Arrow
  `Timestamp(_, None)` carries no zone). See
  [eee7599](https://github.com/MuhDur/rust-oracledb/commit/eee7599).
- **DbObject TIMESTAMP/INTERVAL attribute precision and scale.** Object-type
  attribute describe now reports the data-dictionary precision/scale for
  TIMESTAMP / TSTZ / TSLTZ / INTERVAL types instead of `(0, 0)`. See
  [66750d2](https://github.com/MuhDur/rust-oracledb/commit/66750d2).
- **Pool double-release is a typed error.** Releasing a connection that is not
  checked out returns `PoolError::ConnectionNotAcquired` (surfaced as DPY-1001
  through the Python shim) instead of a silent `Ok`. See
  [e29a611](https://github.com/MuhDur/rust-oracledb/commit/e29a611).

- **One logical deadline for owning row streams.** Continuation pages now reuse
  the deadline captured for the initial query instead of receiving a fresh
  timeout budget per page. See [0708550](https://github.com/MuhDur/rust-oracledb/commit/0708550).
- **No idle BREAK for work that never started.** Deadline handling now
  distinguishes expiry before the database future is polled from an in-flight
  timeout, preserving a reusable idle connection and structured cancellation.
  See [b16d42d](https://github.com/MuhDur/rust-oracledb/commit/b16d42d).
- **Fail-closed support-capture redaction.** Stateful scrubbing covers auth
  markers and secret values split across transport frames, including long
  suffixes, before a cassette can be written. See
  [6ad3631](https://github.com/MuhDur/rust-oracledb/commit/6ad3631).
- **LOB reads advance by Oracle-reported progress.** `LobReader` validates and
  adopts the returned amount and locator rather than skipping units after a
  short read or retaining a stale locator. See
  [6a9f669](https://github.com/MuhDur/rust-oracledb/commit/6a9f669).
- **Failed query cursors are retired before connection reuse.** Continuation,
  scroll, and define/fetch error paths now evict stale cache and registry state,
  deduplicate close piggybacks, and preserve normal release only when an
  operation is proven not to have started. See
  [02eef5e](https://github.com/MuhDur/rust-oracledb/commit/02eef5e).
- **Abandoned borrowed streams cannot poison a reused connection.** Dropping a
  borrowed query stream now retires its cursor ownership instead of leaving a
  live server cursor behind. See
  [2bff86b](https://github.com/MuhDur/rust-oracledb/commit/2bff86b).
- **SODA query ownership and pagination are complete and fail closed.**
  One-shot operations release their query ownership, failed SODA queries retire
  their cursors, collection-name discovery fetches every page, terminal empty
  define fetches are not decoded as rows, raw identifiers are validated, and
  requested document-version predicates are preserved. See
  [7ce1124](https://github.com/MuhDur/rust-oracledb/commit/7ce1124),
  [9deb2f8](https://github.com/MuhDur/rust-oracledb/commit/9deb2f8),
  [e05057b](https://github.com/MuhDur/rust-oracledb/commit/e05057b),
  [cd31646](https://github.com/MuhDur/rust-oracledb/commit/cd31646),
  [f2cf86e](https://github.com/MuhDur/rust-oracledb/commit/f2cf86e), and
  [e2e5b40](https://github.com/MuhDur/rust-oracledb/commit/e2e5b40).
- **Cancellation drains every abandoned server response before reuse.** Define
  fetches, plain functions, LOB, AQ, password-change, CQN, TPC, and Direct Path
  operations now use the same recovery discipline, preventing a late response
  from being mistaken for the next operation's reply. See
  [f0938d0](https://github.com/MuhDur/rust-oracledb/commit/f0938d0),
  [99c24e4](https://github.com/MuhDur/rust-oracledb/commit/99c24e4),
  [ac8668d](https://github.com/MuhDur/rust-oracledb/commit/ac8668d),
  [24db0a4](https://github.com/MuhDur/rust-oracledb/commit/24db0a4),
  [cef60b0](https://github.com/MuhDur/rust-oracledb/commit/cef60b0),
  [cfd30d8](https://github.com/MuhDur/rust-oracledb/commit/cfd30d8),
  [92c45e3](https://github.com/MuhDur/rust-oracledb/commit/92c45e3), and
  [105fb65](https://github.com/MuhDur/rust-oracledb/commit/105fb65).
- **Retry loops stop immediately after cancellation.** A cancelled operation is
  no longer eligible for another attempt or backoff cycle. See
  [2cd419e](https://github.com/MuhDur/rust-oracledb/commit/2cd419e).
- **Bind shape and type errors fail before the first round trip.** Execute now
  preflights declared bind counts and rejects inconsistent first-execute batch
  column types without touching Oracle. See
  [0fc86a3](https://github.com/MuhDur/rust-oracledb/commit/0fc86a3).

## [0.8.2](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.8.2) - 2026-07-08

### Added

- **K10 owning row stream.** `OwnedRowStream` implements
  `futures_core::Stream<Item = Result<Vec<Option<QueryValue>>>>`, consumes a
  `Connection`, and returns it after draining or through `into_connection`.
  `Connection::into_row_stream` and `into_query_stream` provide row-by-row pull
  without holding `&mut Connection` across yields. The implementation preserves
  duplicate-column continuation state, define-fetch behavior, successful
  drain/early-stop cursor release, and eager-query result parity. See the
  [implementation commit](https://github.com/MuhDur/rust-oracledb/commit/06244bfa4c8aab2efb62bfdbd8793dc1e089bd02)
  and the updated [design record](docs/design/k10-row-stream.md).
- **Decode and concurrency quality campaigns.** A typed-decode fuzz target,
  metamorphic tests for the differentiator paths, mutation-focused decoder
  tests, a deterministic performance-regression gate, and a nightly
  ThreadSanitizer lane were added. The documented decode mutation score reached
  90.8% (376 caught, 38 missed, excluding 17 unviable mutants).

### Changed

- **Accurate sub-250 ms runtime timers.** The pinned `asupersync` runtime moved
  from 0.3.4 to 0.3.5, removing the timer floor that stretched short deadlines,
  sleeps, and retry backoffs toward 250 ms. Workspace pins, provenance, and the
  SBOM were regenerated in the
  [0.8.2 release commit](https://github.com/MuhDur/rust-oracledb/commit/9059165a34b43921f44d56c6a2c12009f2fb23db).

### Fixed

- **K10 builds under the tracing feature.** The internal continuation-fetch
  future no longer requires `Send`; tracing holds a non-`Send` entered-span
  guard across an await, while the stream is intentionally driven on one
  asupersync lane. Default, tracing, and all-feature builds were verified before
  the release tag. See the
  [fix](https://github.com/MuhDur/rust-oracledb/commit/07f12efdea8f4b056efdf0a404a8d2db4e9fe959).

## [0.8.1](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.8.1) - 2026-07-08

### Added

- **Wallet and negotiated-session introspection.** New additive APIs expose
  certificate validity metadata, the selected wallet file/resolution,
  negotiated TNS protocol version, and whether fast authentication was used.
  Wallet reporting and actual wallet loading share one resolver so their
  decisions cannot drift. See the
  [accessor implementation](https://github.com/MuhDur/rust-oracledb/commit/e3c4b69333ae790cf12f6ea6f4df70633bf17f9f).
- **Opt-in support capture.** With the `cassette` feature,
  `ORACLEDB_CAPTURE=<path>` records a session for offline replay. Authentication
  material is scrubbed and a final secret scan refuses the artifact rather than
  writing a known-secret capture. See the
  [K6 capture implementation](https://github.com/MuhDur/rust-oracledb/commit/899123075b7ae21eb779e19ab0a5be765b82ecfd).

## [0.8.0](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.8.0) - 2026-07-07

### Changed

- **Single canonical public paths (breaking).** The redundant
  `oracledb::shape_cache::*` and `oracledb::lob_stream::*` module paths were
  removed. Their crate-root exports (`StatementShapeCache`, `ColumnShape`,
  `ShapeObservation`, `LobReader`, `LobWriter`, and `ClobReader`) remain the
  supported paths. This completed the consolidation deferred from 0.7.4. See
  the [0.8.0 consolidation](https://github.com/MuhDur/rust-oracledb/commit/7627a1e50241f29523069cf47288f9ac651ff7bc).

### Added

- **Real routine `IN OUT` binds.** `BindValue::InOut` and
  `RoutineCall::arg_in_out` preserve the input value, size the output buffer,
  and decode the server-returned value through the existing IO-vector path.
- **Operator-facing differentiator telemetry.** Feature-gated spans report only
  counts, booleans, and enum-like outcomes for row streaming, batch errors,
  statement-shape cache events, and LOB streaming; adversarial tests pin the
  no-SQL/no-bind/no-row/no-secret contract.
- **Stronger release evidence.** Native single-resource-manager TPC coverage and
  decoded-assert cassette replay for AQ and direct-path operations were added.

## [0.7.4](https://github.com/MuhDur/rust-oracledb/releases/tag/v0.7.4) - 2026-07-07

### Fixed

- **Clean patch superseding 0.7.3.** The lockfile and SBOM moved to
  `crossbeam-epoch` 0.9.20 for RUSTSEC-2026-0204, and the public-API baselines,
  API ledger, and provenance artifacts were regenerated. The 0.7.3 public API
  remained unchanged; its temporary dual-path exception was documented for the
  subsequent 0.8.0 removal. See the
  [release commit](https://github.com/MuhDur/rust-oracledb/commit/f3e218527290676c5b55b1db0106502b151cea41).

## [0.7.3] - 2026-07-07

### Added

- **OCI wallet + TCPS transport (`A2.1` / `A2.2` / `C1` / `C2`).** The driver
  can now connect over TCPS (TLS) using an Oracle wallet: it decrypts the
  legacy-3DES PKCS#12 client identity (`ewallet.p12`, bead `A2.1`) and falls
  through to `cwallet.sso` when the primary wallet is unusable (bead `A2.2`).
  The TCPS handshake is driven over rustls with the Oracle server-cert chain
  validation and DN / CN name match (positive plus the fail-closed negatives:
  host mismatch, cert-DN mismatch, wrong trust anchor). Exercised offline by a
  local rustls TCPS lane over synthetic wallet fixtures whose identifiers are
  fictional (`CN=oracle-test.invalid`), so no live wallet or secret is required
  to test it (`C1` fixtures + `gen_test_wallets.sh`, `C2` handshake lane).
- **OCI IAM token authentication seam (`A3` / `C3`).** A `TokenSource` trait lets
  a caller supply an OCI IAM database token; the driver sends the `AUTH_TOKEN`
  fast-auth frame over a TCPS descriptor and fail-closed refuses a token over a
  plaintext descriptor. Validated with a mock token source over the local TCPS
  lane (`C3`); no OCI account needed for the offline suite.
- **Pipelining: N operations in a single round trip (`A8`, 23ai).** Independent
  operations are buffered per-op and collapsed into one server round trip
  (N+1 responses), decoded and verified individually. Gated to 23ai, which
  negotiates the framing.
- **`executemany` per-row error continuation (`a4-j1w`).** A batch DML that hits
  a row-level error (e.g. `ORA-00001`) now reports a per-row `BatchError` at the
  correct index and continues applying the remaining rows, rather than aborting
  the whole batch.
- **VECTOR → Arrow `FixedSizeList` columnar fast path (`a4-0mk`, opt-in).**
  Fixed-dimension `VECTOR` columns can be fetched into a single Arrow
  `FixedSizeList` array (opt-in) for a columnar zero-copy-friendly read path.
- **Cross-connection statement-shape cache + DDL self-heal (`a4-8pp`).** The
  describe/bind shape of a statement is cached across connections and
  automatically invalidated and re-derived when DDL changes the underlying
  object, so a shape change never yields a stale decode.
- **Lazy LOB streaming reader/writer (`a4-bbx`).** CLOB/BLOB values can be read
  and written as streams rather than materialized whole, with a UTF-16-aware
  CLOB boundary so multi-byte characters are never split across chunks.
- **Idempotency-gated retry executor (`a4-r9a`).** A retry executor classifies
  failures against the ORA error taxonomy and retries only idempotent
  operations up to a budget; a non-idempotent failure (e.g. `ORA-00054`) is
  surfaced rather than retried.
- **Cancel-safe async row streaming and out-of-band cancel (`a4-x3s` /
  `a4-cn4`).** Async row streams are cancel-safe, and an out-of-band cancel
  (break/marker) leaves the session cleanly recovered and reusable.
- **Driver-native `RoutineCall` API (`a4-plsql-routine`).** Call stored
  procedures and functions directly with `IN`, `OUT`, and `RETURN` binds without
  hand-writing the anonymous PL/SQL block.
- **Thin-mode SODA breadth (`a4-h74`, gated < 21c).** Thin-mode SODA gains
  cursor / skip / limit / keys / version support and `insertManyAndGet` /
  QBE-operator breadth; version-gated below 21c (proof-of-gate test
  `a4-soda-pre21c`).
- **`oracledb::VERSION` constant (`A6`).** The crate version is exported as a
  `pub const` for callers that report it.
- **Deterministic cassette-replay CI (`a4-nnnz` / `a4-1s2`).** Post-auth LOB
  (create/write/read) exchanges are recorded and replayed byte-for-byte offline,
  with an orphan guard and a binary secret-scan hardening the CI capture.
- **Reference conformance + version matrix.** Behavior is checked against
  python-oracledb (field-by-field ground-truth differential), and the release
  gate runs the full live suite across Oracle 18c / 21c / 23ai plus the local
  OCI TCPS lane (the 11g lane asserts the below-floor structured version
  refusal).

### Fixed

- **Cold VECTOR fetch desync for define-requiring columns (bead `a4-0mk`).** A
  `VECTOR` (or other define-requiring) column fetched on a cold cursor could
  desync the row decode because no client-side define was established first. The
  driver now establishes the client-side define up front, so the first fetch of
  such a column decodes correctly.

## [0.7.2] - 2026-07-06

### Fixed

- **Direct-path load worked only on 23ai (bead `dpl23`).** The direct-path
  prepare / op / load-stream TTC messages wrote the ub8 pipeline token
  unconditionally; a pre-23ai server misparses the stray token and reads a
  later mandatory field past the end (`ORA-03147: missing mandatory TTC
  field`). New `*_with_version` builders gate the token via
  `write_function_header` on the negotiated `ttc_field_version`; the original
  builders are retained as byte-identical wrappers (semver-additive). Found by
  running the live suites across the version matrix; `live_dpl_arrow` now green
  on Oracle 18c, 21c, and 23ai.

- **Recovery drain now respects classic (pre-23ai) framing (bead `99xu`).**
  The break/cancel recovery drain read the trailing-error boundary assuming
  23ai `END_OF_RESPONSE` framing; on a pre-23ai server (which never negotiates
  it) the drain could misframe the trailing error. The session's negotiated
  framing is now threaded into the recovery path so break/cancel recovery is
  correct on Oracle 18c/21c as well as 23ai.
- **TPC (two-phase commit) payloads gate the ub8 token by negotiated version
  (bead `hkwd`).** `build_tpc_switch_payload_with_seq` /
  `build_tpc_change_state_payload_with_seq` unconditionally emitted the ub8 TTC
  token (23.1+ framing); a pre-23ai server misparses the stray token and fails
  the call (`ORA-03120`) — the same class as the earlier function-header gating.
  New version-aware `*_and_version` builders emit the token only when
  `ttc_field_version >= TNS_CCAP_FIELD_VERSION_23_1_EXT_1`; the original
  builders are retained as byte-identical wrappers (API-stable, semver-additive).

### Added

- **L2 version cassettes: per-version connect-negotiation wire, replayed
  offline per-PR (bead `so3w.3`).** The live version matrix records the real
  TTC wire exchange across the Oracle 11g/18c/21c/23ai Docker fleet, but it is
  slow and needs containers, so it only runs nightly. L2 records the
  connect-negotiation handshake (`CONNECT` + any `RESEND` + the server `ACCEPT`)
  **once per version** into a committed `.tns-cassette`
  (`crates/oracledb/tests/fixtures/cassettes/<lane>-connect.tns-cassette` +
  manifest) and **replays it offline** in ordinary `cargo test --features
  cassette` (`crates/oracledb/src/version_cassettes.rs`). The replay
  reconstructs each version's `CONNECT` request and asserts it byte-matches the
  recording (`ReplayWriteMode::Check` + `ReplayAudit`), then decodes the REAL
  server `ACCEPT` and asserts the version-gated outcome: xe11 → structured
  `UnsupportedVersion` refusal (protocol 314 < floor 315); xe18 → 317;
  xe21 → 318; free23 → 319 with `fast_auth` + `END_OF_RESPONSE`. So a
  cross-version wire regression (a version gate that flips the emitted request
  bytes or mis-decodes a real server response) now fails on **every PR** in
  seconds with no database and no network — pinning the negotiation decoder
  against ground-truth wire, not a hand-crafted fixture. The cassettes carry no
  secrets and no client randomness (the auth phase, with its `OsRng` session
  key and verifier/session-key/salt material, is captured *and* committed
  **never** — capture stops at `ACCEPT`) and use a fixed synthetic connect
  descriptor so the recorded `CONNECT` bytes leak no local identity and are
  byte-reproducible. A sanitization gate refuses to write any cassette that
  contains a known auth field name, and the offline replay re-checks the
  manifest checksum and re-scans for leaks. Test-only and behind the `cassette`
  feature (off by default) — no public API or default-build change. Broader
  per-version op coverage (a post-auth typed query and LOB/AQ/DPL/CQN
  round-trips) is tracked as a follow-up (`rust-oracledb-cwsr`).

- **L2 cassettes reach a post-auth typed query (bead `cwsr`).** The connect
  cassettes stop at `ACCEPT` because the auth phase is non-deterministic (the
  client `OsRng` session key makes its `C->S` bytes unrepeatable) and carries
  secrets. Post-auth coverage uses a **slice + seeded-loopback** approach: a
  full `connect + auth + execute` session is captured, the connect+auth prefix
  (and the trailing logoff) are sliced off, and only the deterministic,
  secret-free execute request/response frames are committed
  (`crates/oracledb/tests/fixtures/cassettes/<lane>-postauth.tns-cassette` +
  manifest). Offline replay (`replay_postauth_query_cassettes_offline`, in
  ordinary `cargo test --features cassette`) rebuilds a loopback `Connection`
  *seeded* from the manifest with the negotiated capabilities and the post-auth
  `ttc_seq_num` — both of which shape the execute request bytes — and replays a
  recorded `select cast(7 + 5 as number(6))` under `ReplayWriteMode::Check`, so
  a post-auth request-byte regression fails per-PR with no database. The seeding
  is what makes the replay byte-exact across generations, which a fresh
  connection cannot be: xe18 (`ttc_field_version=11`), xe21 (`16`) and free23
  (`24`) each negotiate a different field version and are pinned independently.
  Because the committed frames begin *after* authentication they carry no
  verifier / session-key / token material; a secret-field scan gates both
  capture and offline replay. Test-only, behind the `cassette` feature — no
  public API or default-build change.

- **Shared live-test connection helper (bead `8eew`).** The ~24 live
  (`#[ignore]`d) integration suites each repeated the same `PYO_TEST_*`
  environment resolution and free23 fallbacks. That resolution now lives in one
  place (`crates/oracledb/tests/common/mod.rs`): `live_creds_opt` (skip-if-unset
  idiom), `live_creds_required` (panic-if-unset idiom), and the
  `live_{conn_string,user,password}_or` fallback helpers. Behavior is byte-for-
  byte unchanged (same variable names, same per-lane defaults); test-only, no
  driver or public API change.

- **Discoverable connect/handshake trace (bead `vdr0`).** The connect path's
  packet-level trace (steps + hex dumps to stderr, python-oracledb
  `PYO_DEBUG_PACKETS` parity) is now documented under README →
  *Troubleshooting → Capturing a connect/handshake trace*: enable it with
  `ORACLEDB_TRACE_CONNECT=1` (and `ORACLEDB_TRACE_QUERY=1` for statement
  bytes), what a healthy handshake vs. a `RESEND` vs. a missing/failed
  fast-auth exchange looks like, and how to diff a working against a failing
  capture. The trace is gated on that env var and is deliberately **not**
  controlled by `RUST_LOG` — a field-triage session running `RUST_LOG=trace`
  saw zero protocol detail. Three additive milestones were added so the trace
  reads end to end: the negotiated `ACCEPT` capabilities line (`fast_auth=…`,
  the fork point between fast and classic auth), a `REFUSE received` step, and
  a final `session established sid=… serial=…`. The secret-exclusion invariant
  (passwords are O5LOGON-encrypted before tracing; the fast-auth access-token
  payload is never dumped) is now pinned by a live regression test
  (`tests/connect_trace_secret.rs`, `#[ignore]`) and a deterministic CI source
  lint (`scripts/check_trace_secret_exclusion.sh`). Docs / test / lint only —
  no public API change.

- Version-portable live-test fixtures: `live_object_decode` resolves the
  fixture owner from the connecting session's own schema (portable across the
  matrix lanes) rather than a hard-coded owner, and `pipeline_live`
  version-gates with an explicit, evidence-based reason (pipelining requires
  the 23ai `END_OF_RESPONSE` capability; documented, never a silent skip).

- **HA / multi-address connect-string support (bead `clvm`).** A
  `DESCRIPTION` with an `ADDRESS_LIST` / multiple `ADDRESS` entries now fails
  over: each address is tried in order (honoring `LOAD_BALANCE` shuffle,
  `FAILOVER=OFF`, `RETRY_COUNT` / `RETRY_DELAY`) until one dials; only transport
  errors fail over (config/auth aborts immediately), and an all-fail is
  aggregated into the new `Error::AllAddressesFailed`. DSN transport parameters
  that were previously parsed and silently dropped are now applied: the
  `CONNECT_TIMEOUT` connect deadline (added as an alias of
  `transport_connect_timeout`), the DSN `(SDU=)` value (resolved: explicit
  builder wins, else DSN, else 8192), and DSN wallet / `USE_SNI` settings.
  `use_sni=true` that cannot be honored now fails closed with
  `Error::UnsupportedSni` instead of silently degrading to no-SNI.
- **Listener REDIRECT handling.** A CONNECT answered with a REDIRECT packet
  (shared-server / RAC configurations, routine on many listeners) now follows
  the redirect: the driver reconnects the transport to the redirected address
  and resends CONNECT with the `TNS_PACKET_FLAG_REDIRECT` flag, bounded against
  redirect loops. New public constant `TNS_PACKET_FLAG_REDIRECT`; new errors
  `Error::InvalidRedirectData` and `Error::ConnectRedirectLoop`. A redirect that
  demands a transport-protocol downgrade (e.g. `tcps` → `tcp`) is refused.

### Fixed

- **Statement cache no longer reuses stale bind metadata when a rebind changes
  the bind type** — a rebind that changed a parameter's type against a cached
  statement previously surfaced `ORA-01722`. The cache now re-describes when
  bind types diverge from the cached shape. Live-verified on Oracle XE 18 and
  FREE 23ai.
- **Diagnostics: every remaining site that mislabeled a network-layer TNS
  packet-type byte as a TTC message type** (the flag-framed boundary reader and
  the pipeline decoder sites) now reports `Error::UnexpectedPacket` naming the
  packet type, not `unknown TTC message type … at position 4`.

## [0.7.1] - 2026-07-04

### Added

- **Encrypted `ewallet.pem` private keys decrypt with `wallet_password`**
  (bead `rust-oracledb-encrypted-pem-p12-wallets-1u8f`, GH #6 follow-up): a
  PKCS#8 `ENCRYPTED PRIVATE KEY` block (PBES2 / PBKDF2-HMAC-SHA1/SHA256 /
  AES-128/192/256-CBC — the scheme ADB wallet downloads and
  `openssl pkcs8 -topk8` emit) is now decrypted when a wallet password is
  supplied. RustCrypto only; `#![forbid(unsafe_code)]` holds. Fail-closed
  typed errors: `WalletError::PasswordRequired` (no password),
  `WalletError::KeyDecrypt` (wrong password / unsupported scheme, incl.
  scrypt and legacy `Proc-Type: 4,ENCRYPTED` PEM encryption) — never a
  silent verify-only downgrade.
- **Standalone `ewallet.p12` wallets** are a first-class format:
  `tls::wallet::parse_ewallet_p12` / `read_ewallet_p12` /
  `p12_wallet_path` / `P12_WALLET_FILE_NAME` reuse the internal PKCS#12
  (PFX) reader. Requires `wallet_password` (typed `PasswordRequired`
  otherwise); legacy 3DES/RC2 wallets fail closed with a typed
  `WalletError::Pkcs12` naming the unsupported OID. An untouched ADB wallet
  zip (`cwallet.sso` + `ewallet.p12`) now connects directly.
- **`cwallet.sso` promoted from `--features experimental` to always-on**
  after the reader was verified against a REAL `orapki` 23.26-generated
  wallet fixture (`crates/oracledb/tests/fixtures/tls/cwallet_orapki.sso`)
  whose extracted certs/keys are byte-identical to its paired
  `ewallet.p12`. The `experimental` cargo feature remains as an empty no-op.
  Unsupported outer sub-types (`5`, `0x35`) still fail closed with typed
  errors.
- New `WalletError` variants (additive, `#[non_exhaustive]`): `Pkcs12`,
  `KeyDecrypt`, `PasswordRequired`. All wallet diagnostics keep redacting
  wallet paths and never echo passwords.
- Wallet loader precedence (`load_wallet`): `ewallet.pem` (reference
  parity) → `ewallet.p12` with password → `cwallet.sso` → passwordless
  `ewallet.p12` fails closed with `PasswordRequired`.
- Lab-only synthetic wallet fixtures: a genuine `oraclepki` 23.26 wallet
  (`ewallet_orapki.p12` + `cwallet_orapki.sso`) and openssl-generated
  encrypted-PEM variants (SHA-256/SHA-1 PRFs, scrypt and legacy negatives);
  generation commands documented in `docs/TLS_SETUP.md` §5. Honesty note:
  offline parsing/decryption is proven; live ADB acceptance still pending
  (see `docs/SUPPORT.md`).

## [0.7.0] - 2026-07-04

### Added

- **Below-floor server refusal (Oracle 11g and older).** The ACCEPT parser now
  enforces the reference's protocol floor (`TNS_VERSION_MIN_ACCEPTED` = 315,
  the 12.1 wire format; python-oracledb `ERR_SERVER_VERSION_NOT_SUPPORTED`,
  DPY-3010): a server negotiating below it — Oracle 11g answers with 314 — is
  refused with a structured, self-explanatory error naming both the offered
  version and the floor. Previously the 11g ACCEPT (an older, shorter payload
  layout) surfaced a misleading `truncated TTC payload` decode error.
- **Standing multi-version live matrix as a release gate**
  (`scripts/version_matrix.sh`): new `full` subcommand runs a deep
  value-asserting suite (`examples/matrix_full.rs`) per lane — session
  identity, 600-row multi-packet fetch verified value-by-value, wide rows
  above one SDU, bind DML with `rows_affected` checks, rollback semantics +
  cross-connection commit visibility, CLOB/BLOB write+readback above one
  chunk, describe/metadata (names, types, precision/scale), NULL handling,
  NUMBER/VARCHAR2/DATE/TIMESTAMP round-trips, and deliberate error paths (bad
  SQL, unknown table, wrong password → clean ORA-01017). New `xe11` lane
  (gvenzl/oracle-xe:11-slim, port 1511) asserts the structured below-floor
  refusal. `scripts/release_matrix_gate.sh` records a per-SHA verdict file,
  and `scripts/release_preflight.sh` now REFUSES any release tag without a
  committed all-green matrix artifact for the exact release SHA.
  `.github/workflows/version-matrix.yml` runs the full matrix (gvenzl service
  containers, one runner per lane) on pushes to `main` touching `crates/**`
  and nightly.
- Sans-I/O golden regression tests for the pre-23ai handshake
  (`oracledb-protocol/tests/pre23ai_handshake_golden.rs`), from lab captures
  only: the 8-byte RESEND packet, below-floor 11g ACCEPT (structured refusal,
  refusal-precedes-decode), XE 18 classic ACCEPT (no fast-auth flags), FREE
  23ai contrast ACCEPT, and classic protocol-negotiation / data-types / auth
  phase one + two responses proven complete ONLY at their terminal message —
  the terminate-without-END_OF_RESPONSE loop contract, including the
  incomplete-prefix "read more packets" behavior.

### Fixed

- **Classic (pre-23ai) connect-phase reads now handle break MARKERs.** A
  pre-23ai server answers a failed classic login (wrong password) with a
  MARKER packet before the ERROR response; the connect-phase reader now runs
  the same marker/reset dance as the post-connect readers, so the real
  ORA-01017 is surfaced instead of `unexpected TNS packet type 12 (MARKER)`.

### Changed

- `ProtocolError::UnsupportedVersion` now carries `{ version, minimum }` (was
  `{ version }`) and its message names the floor and the reference error it
  mirrors; `TnsVersion::negotiate` refuses below 315 (the reference's accepted
  floor) instead of 300 (the advertised CONNECT minimum).

## [0.6.0] - 2026-07-04

Minor release: the thin driver now connects to and queries **pre-23ai Oracle
servers** (18c/19c/21c generation). Previously every pre-23ai connect failed
during the TNS handshake; a field test against a 19c fleet surfaced the gap,
and the fixes were live-verified against Oracle XE 18, XE 21, and FREE 23ai
(`scripts/version_matrix.sh`). Breaking protocol-crate builder signature
changes force the minor bump per ADR-0002; the 23ai wire behavior is
byte-identical (goldens and cassettes unchanged).

### Added

- Pre-23ai session establishment: the connect path now handles the TNS
  `RESEND` packet (resending CONNECT plus the split connect-data packet for
  descriptors above `TNS_MAX_CONNECT_DATA`), and runs the classic
  protocol-negotiation / data-types / two-phase-auth handshake when the
  server does not advertise fast authentication. New protocol builders:
  `build_protocol_negotiation_payload`, `build_data_types_payload`,
  `build_auth_phase_one_payload`, `connect_data_fits_inline`, and the
  classic completion checker `classic_connect_response_is_complete`.
- Classic response framing: servers that never negotiated `END_OF_RESPONSE`
  framing (protocol version below 319) complete responses at their terminal
  TTC message. Execute, fetch (owned and borrowed), commit/rollback/ping/
  logoff, LOB operations, scroll, and change-password now finish on such
  servers instead of hanging until the call timeout.
- `TtcWriter::write_function_header` / `write_piggyback_header`: function
  and piggyback headers with the ub8 pipeline-token written only when the
  negotiated ttc field version is at least 23.1 ext 1.
- Errors: `Error::UnexpectedPacket` (names the TNS packet type, replacing a
  misleading "unknown TTC message type ... at position 4" report for
  packet-layer bytes) and `Error::ConnectResendLoop`.
- `TNS_PACKET_TYPE_RESEND`, `TNS_MSG_TYPE_FAST_AUTH`, and
  `TNS_MAX_CONNECT_DATA` protocol constants.

### Fixed

- Fetch continuation across pages: `Rows` now tracks the previous page's
  last row for bit-vector duplicate-column decompression. Previously
  `Rows::collect()` drained the batch before the next fetch, so a page whose
  first row was duplicate-compressed against the prior page failed to decode
  (also affected 23ai).
- Field-version negotiation takes the minimum of the server-reported and
  client-supported ttc field versions (was: maximum), matching the reference
  `capabilities.pyx` and preventing 23ai-era field formats from being used
  against older servers.

### Changed

- **Breaking (oracledb-protocol, re-exported via `oracledb::protocol`):**
  execute/fetch/LOB/AQ/subscription payload builders,
  `build_function_payload*`, `build_auth_phase_two_payload_with_proxy_with_seq`,
  and `build_change_password_payload_with_seq` take the negotiated
  `ttc_field_version` so the ub8 token is version-gated. Pass
  `ClientCapabilities::default().ttc_field_version` to keep the previous
  23ai-era bytes.
- Pipelining fails closed with a structured unsupported-feature error on
  connections without `END_OF_RESPONSE` framing (pre-23ai servers) instead
  of hanging on the first boundary read.
- Token (IAM/OAuth) authentication explicitly requires a fast-auth-capable
  (23ai-generation) server; password auth uses the classic flow on older
  servers.

## [0.5.1] - 2026-06-29

Patch release focused on downstream capability honesty for `oraclemcp` doctor
checks and release-documentation truth. No breaking changes.

### Added

- Added a typed authentication capability surface: `AuthMode`,
  `AuthModeKind`, `AuthModeSupport`, `AuthCapabilities`, and
  `Error::UnsupportedAuthMode`. Password, proxy, and IAM/OAuth token auth remain
  the supported thin modes; external/passwordless, Kerberos, and RADIUS/native
  MFA are now expressible and fail before network I/O with a machine-classifiable
  unsupported-mode error instead of requiring dummy credentials.
- Added passwordless/unsupported auth constructors and builders on
  `ConnectOptions`: `external_auth`, `kerberos_auth`, `radius_auth`,
  `with_external_auth`, `with_kerberos_auth`, and `with_radius_auth`.
- Added a typed wallet-format diagnostic for unsupported standalone
  `ewallet.p12` wallets (`WalletError::UnsupportedFormat`), leaving encrypted
  PEM and p12 backend implementation deferred.
- Added offset-preserving `TIMESTAMP WITH TIME ZONE` surfaces:
  `QueryValue::TimestampTz`, `BindValue::TimestampTz`, and chrono
  `DateTime<FixedOffset>` / `DateTime<Utc>` `FromSql` and `ToSql`
  conversions.

### Fixed

- IAM/OAuth token connections now preserve TCPS in the listener/auth connect
  descriptors, forward non-wallet `SECURITY` pass-through fields, and inject
  `(TOKEN_AUTH=OCI_TOKEN)` for token-auth listeners.
- `transport_connect_timeout` / `connect_timeout` in DSN descriptors now bound
  the full connect handshake, including post-dial listener ACCEPT and AUTH
  reads, instead of only relying on a fixed TCP dial timeout.
- Fixed-offset `TIMESTAMP WITH TIME ZONE` fetch and bind no longer drop the
  numeric offset. Legacy `NaiveDateTime` conversion remains available, while
  offset-aware chrono types preserve the zone offset.
- Redacted wallet paths, wallet passwords, server certificate DN material,
  Kerberos principals/keytabs, RADIUS challenge hints, and access tokens from
  formatted debug/error surfaces covered by the new release scope.
- Updated public documentation to match current release evidence: 20 fuzz
  targets and the current python-oracledb thin differential count
  (2578 collected, 2462 passed, 116 skipped, 0 regressions).
- Cleaned rustdoc/public-api warning sites so release public-API snapshots do
  not emit avoidable broken/private/redundant link warnings.

## [0.5.0] - 2026-06-23

Brings the workspace to the intended 1.x public-API contract and ships it as a
published `0.x` release for real-world validation ahead of `1.0`. The pre-1.0
deprecation shims are removed and the remaining accidental internals are made
crate-private, so the surface is exactly the intended 1.0 contract. This is the
code that was internally frozen and exhaustively qualified as `1.0.0-rc.1`
(release-qualification suite green; python-oracledb thin differential 2578 = 2578,
0 regressions) plus three further driver-correctness fixes found afterward
(below); it is released as `0.5.0` rather than `1.0.0` so the 1.0 stability
promise is made only after downstream production validation. See
[`docs/MIGRATING-0.3.md`](docs/MIGRATING-0.3.md) for the upgrade path.

### Removed (BREAKING)

- The pre-1.0 `#[deprecated(since = "0.3.0")]` query/execute shims are removed
  (each existed on both `Connection` and `BlockingConnection`): `execute_query`,
  `execute_query_collect`, `execute_query_with_timeout`, `execute_query_with_binds`,
  `execute_query_with_binds_and_timeout`, `query_named`, `query_named_with_timeout`,
  `execute_query_with_bind_rows`, `execute_query_with_bind_rows_and_options`,
  `execute_query_with_bind_rows_and_timeout`,
  `execute_query_with_bind_rows_options_and_timeout`, and
  `execute_query_for_registration`. Use the operation-family API instead —
  `query` / `query_with` (rows), `execute` / `execute_with` (DML/PLSQL),
  `execute_many` / `execute_many_with` (array DML), `register_query` (CQN), with
  `Query::timeout` / `Execute::timeout` / `Batch::timeout` for deadlines and
  `params!{}` for named binds — or `execute_raw` for the byte-identical raw
  `QueryResult`. Every removed name and its replacement is documented in
  `docs/MIGRATING-0.3.md`.
- Accidental public internals are now crate-private (never part of the intended
  API): the SODA query-by-example SQL helpers (`soda::qbe`), the driver-side TLS
  handoff type (`tls::TlsParams`), the direct-path encoder buffer
  (`DirectPathPieceBuffer`), and the raw `DirectPathStream` fields
  (`pieces` / `total_piece_length`). The frozen 1.x public surface is now
  exactly the API ledger's `keep` set.

### Changed (BREAKING)

- **`Rows::into_typed` (async) now takes `&Cx` and is `async`**, and drains the
  full result set before typing. Previously it typed only the first fetch batch
  and silently discarded every later batch on a multi-batch result (data loss).
  Call it as `rows.into_typed::<T>(&cx).await`. The blocking
  `BlockingRows::into_typed` is unchanged (it already collected all batches).

### Fixed

- **Borrowed LOB-prefetch request/response pairing** (`for_each_row_ref` over
  CLOB/NCLOB/BLOB): the borrowed paging loop registered the cursor for LOB
  prefetch but then sent a plain FETCH while parsing the response as a
  define-fetch (or vice versa), so a multi-batch borrowed fetch over a LOB column
  could drop the `size` / `chunk_size` fields and desynchronize. The request and
  the response decode are now paired on the same per-cursor LOB-prefetch state
  (bead rust-oracledb-bur7).
- **CLOB/BLOB refetched as LONG/LONG RAW** (`unknown TTC message type 129`): a
  cached query cursor re-executed after a column's type changed from
  CHAR/VARCHAR/RAW to CLOB/BLOB is streamed by the server in LONG/LONG RAW form
  (`adjust_refetch_metadata`), which carries the LONG status trailer
  (null-indicator + return code) after each value. The execute parse path did not
  consume that trailer, so the next message byte was mis-framed and the connection
  desynchronized. The parser now consumes the trailer whenever a column is folded
  to LONG/LONG RAW (bead rust-oracledb-f0ad).
- **Stranded speculative fetch no longer wedges the connection**: issuing a
  low-level `fetch_rows_request` and then abandoning it (without consuming the
  paired response) left the connection in an unrecoverable in-flight state where
  every subsequent operation errored. The next operation now breaks + drains the
  stranded page and reclaims the wire, exactly as it already did for a dropped
  fetch future (bead rust-oracledb-004o).
- **Pool close race**: a `force`-close racing an in-flight connection open
  failure or an unhealthy ping no longer requeues the associated waiter after
  the pool has begun closing. Previously this could leave a closed pool with a
  stale waiter in its queue, blocking clean close finalization. The in-flight
  failure paths now suppress waiter requeue while closing; the close drain owns
  waiter resolution (the awaiting caller is woken with the pool-closed error).
  Found by exhaustive depth-7 model-checking of the pool lifecycle
  (road-to-1.0 W3-E4).
- **`query_one` / `query_opt` cardinality on single-row LONG results**: these no
  longer raise `Error::TooManyRows` for a query that returns exactly one row
  whose column is `LONG` / `LONG RAW`. The per-row LONG define-fetch ignores the
  requested arraysize and returns one row with `more_rows` still set; the
  cardinality check misread that "end not yet confirmed" flag as a second row.
  `query_one` / `query_opt` now fetch ahead (at most one extra round trip, only
  when a single row is in hand with `more_rows` set) to confirm whether a real
  second row follows. Found by the W3-E1.2 live typed round-trip matrix.
- **`execute_many` RETURNING aggregation**: `BatchOutcome::returning().rows_for(bind)`
  now returns one value per affected input row, instead of only the first
  iteration's value. Array DML decodes `RETURNING` once per iteration, so a single
  RETURNING bind arrives as one group per iteration; the curated `BatchOutcome`
  now coalesces groups that share a bind index (single-statement `RETURNING` is
  unaffected — it already arrives as one group per bind). Found by the W3-E7.4
  live e2e suite.
- **`Query::stream_lobs()` over CLOB/NCLOB**: streamed (locator-only) LOB fetches no
  longer fail with `Protocol(TtcDecode("invalid ub8 length"))`. The LOB column decoder
  unconditionally read the `size` (ub8) and `chunk_size` (ub4) fields, but those are
  present only in LOB-prefetch (define-fetch) responses — a plain streamed locator fetch
  omits them, so the decoder misaligned onto the locator's length prefix. The decoder now
  tracks per-cursor LOB-prefetch state and selects the locator-only vs prefetch decode
  shape accordingly (BFILE always uses the locator-only shape). Default LOB
  materialization is unchanged. Found by the W3-E7.4 live e2e suite (rust-oracledb-jbh9).
- **`f32` conversion overflow** (`FromSql for f32`): a finite NUMBER / BINARY_DOUBLE that
  exceeds the `f32` range now returns `ConversionError::OutOfRange` instead of silently
  yielding `inf` (the `f64` path already rejected non-finite). Found by W3-E8.
- **INTERVAL DAY TO SECOND sub-microsecond precision**: interval encoding is now
  nanosecond-native, so a fractional-seconds value with more than 6 significant digits no
  longer truncates on round-trip (notably OSON/JSON `IntervalDS`). `encode_interval_ds`
  became symmetric with the nanosecond-returning decoder. Found by W3-E8.
- **Borrowed-fetch cancel recovery** (`fetch_rows_ref`): a borrowed (zero-copy) fetch
  future dropped mid-read now arms BREAK → drain recovery like the owned fetch path, so the
  next operation on the connection is not desynchronized by a stranded response. Found by
  W3-E8.
- **Borrowed vs owned NUMBER canonicalization**: the borrowed (zero-copy) and owned fetch
  paths now produce identical canonical text for trailing-zero `NUMBER` values. Found by
  W3-E8.
- **DbObject long attribute values**: a DbObject/collection attribute value longer than 252
  bytes is now decoded correctly. The encoder emits the long form as chunked `ub4` segments
  (matching python-oracledb), but the decoder read a single fixed `u32` length, mis-decoding
  such values on fetch; the decoder now consumes the chunked form. Found by W3-E8.
- **Sparse VECTOR validation**: encoding a sparse VECTOR now validates that the index and
  value counts match and that the dimension count fits the `u16` wire field (fail-closed
  instead of silently wrapping at 65 536). Found by W3-E8.
- **AQ dequeue truncation**: a RAW/JSON AQ dequeue whose declared payload-image length
  exceeds the bytes actually present now returns a decode error instead of silently
  returning truncated data. Found by W3-E8.
- **SODA mixed-case columns**: generated SODA SQL now quotes every descriptor column name
  (not only the media-type column), so collections mapped onto case-sensitive mixed-case
  columns work. (SODA is an experimental feature.) Found by W3-E8.
- **Long-bind ordering on STANDARD databases** (data integrity): the threshold that decides
  whether a bind is written in the trailing "long" section now uses the **negotiated**
  `max_string_size` (4000 on a default `MAX_STRING_SIZE=STANDARD` database) instead of a
  hard-coded 32767. Previously, on a STANDARD database a bind between 4001 and 32767 bytes
  was mis-ordered and its value could land in the wrong column. Found by W3-E8.
- **Connection wire-state after a dropped cancellable operation**: `read_lob`, `commit`,
  `rollback`, `ping`, the AQ enqueue/dequeue calls, LOB write/trim/free, direct-path load,
  `change_password`, CQN (un)subscribe, sessionless/TPC transaction control, `scroll_cursor`,
  and pipeline run now break-and-drain a stranded server call before issuing their request —
  matching the fetch/execute paths — so dropping a cancellable query/fetch future no longer
  desynchronizes the next operation on the connection. Found by W3-E8.
- **Pool growth under concurrent waiters**: with a growable pool (`min < max`,
  `increment >= 1`), multiple concurrent `acquire()` calls on an empty pool now all grow the
  pool toward `max` and are served, instead of only the first acquirer being served while the
  rest wait forever. Found by W3-E8.
- **DbObject image value format** (corrects a 0.3.x-unreleased fix): DbObject/collection
  attribute values longer than 245 bytes are encoded and decoded as a single big-endian
  `u32` length (no chunking), matching python-oracledb's `DbObjectPickleBuffer`. An earlier
  unreleased change had matched the wrong (chunked) form on both sides. Found by W3-E8.
- **NULL native BOOLEAN OUT/RETURNING binds**: a PL/SQL `OUT`/`IN OUT`/`RETURNING` native
  `BOOLEAN` that comes back SQL NULL now decodes as NULL instead of raising a spurious
  "truncated OUT bind value" error (the negative actual-length NULL signalling that some
  server versions use is now special-cased, as in python-oracledb). Found by W3-E8.
- **Borrowed (zero-copy) CLOB/BLOB fetch on multi-page results**: the borrowed fetch path
  (`Connection::for_each_row_ref`, Arrow columnar streaming) now selects the LOB decode mode
  from the cursor's LOB-prefetch state, exactly like the owned fetch path, so a multi-page
  query selecting a CLOB/BLOB column no longer desynchronizes (or errors) on the second and
  later pages. This is the borrowed-path counterpart of the earlier `stream_lobs()` CLOB fix.
  Found by W3-E8.
- **`ConnectOptions` Debug no longer leaks secrets** (security): `ConnectOptions`'s `Debug`
  output now redacts `password` and `wallet_password` (the access token was already redacted),
  so logging or formatting an options value with `{:?}` cannot expose credentials. Found by
  W3-E8.
- **UROWID fetch on describe-size-0 columns**: a `UROWID` column whose describe buffer size
  is 0 is no longer wrongly nulled (which also desynced the rest of the row). The
  `buffer_size == 0` short-circuit now exempts `UROWID` in addition to `LONG`/`LONG RAW`, as
  python-oracledb does, on both the owned and borrowed decode paths. Found by W3-E8.
- **NUMBER -> JSON precision**: converting a high-precision `NUMBER` to a `serde_json` value
  no longer silently rounds through `f64`; values that do not fit `f64` losslessly are kept
  as their exact text, honoring the no-loss intent. Small/exact values are unchanged. Found
  by W3-E8.
- **High session serial numbers**: a server `AUTH_SERIAL_NUM` greater than 65535 no longer
  aborts connect; it is read with `ub2` (16-bit) semantics like python-oracledb. Found by
  W3-E8.
- **Pool disposal of returned-dead connections**: a connection returned to the pool while
  already dead is now routed through the backend's close path (`PoolBackend::close_connection`
  runs), instead of being dropped without the backend's lifecycle hook. Found by W3-E8.

### Added

- **Deterministic concurrency model-checking** (road-to-1.0 Wave-3 qualification):
  DPOR / exhaustive-enumeration test harnesses over the wire cancel/timeout
  recovery path (W3-E3: cancel maps to `Error::Cancelled`, timeout to
  `Error::CallTimeout`, exactly one BREAK + one RESET, recovery ends at a clean
  `Ready` boundary) and the async pool lifecycle (W3-E4: no missed wakeup, FIFO
  fairness, no double-hand-out, force-close drains all waiters). Test-only; no
  public API change.

### Performance

- Borrowed `for_each_row_ref` paging snapshots only the last row of each page as
  the next page's duplicate-column seed, instead of materializing every row to
  owned values — preserving the zero-copy fast path across page boundaries.
- Removed a per-cell allocation on the text-bind encode path and a per-page deep
  clone of column metadata.

### Internal

- The driver crate was de-monolithized (`lib.rs` and the arrow/pool modules split
  into focused submodules: recovery state machine, connect-string parser, pool
  acquire/engine, arrow builders/schema/direct-path, request builders, row
  facades). API-preserving: the public surface is byte-identical to the API
  ledger's frozen `keep` set (verified by the cargo-public-api baseline).
- `asupersync` is pinned to `=0.3.4`; GitHub Actions are SHA-pinned and emit build
  provenance attestations.

## [0.3.0] — 2026-06-21

The migration release: it ships the permanent 1.0 query/execute API (the four
operation families) and deprecates the 0.2.x execute/query names, giving
downstream code one minor release to move before the names are removed ahead of
`1.0.0-rc.1`.

See [`docs/MIGRATING-0.3.md`](docs/MIGRATING-0.3.md) for a method-by-method
old → new map with before/after snippets.

### Added

- **Four operation families** as the permanent 1.0 contract, on both
  `Connection` (async) and `BlockingConnection` (blocking):
  - `query` / `query_with` returning a lazy `Rows` (`BlockingRows`) facade, plus
    the cardinality helpers `query_one`, `query_opt`, and `query_all`.
  - `execute` / `execute_with` returning a structured `ExecuteOutcome`
    (`rows_affected`, `last_rowid`, OUT/IN-OUT binds, RETURNING, implicit result
    sets, compilation warning).
  - `execute_many` / `execute_many_with` returning a `BatchOutcome`
    (`rows_affected`, per-row counts, collected batch errors, RETURNING).
  - `register_query` (CQN) returning a `RegistrationOutcome`.
- **Builders**: `Query`, `Execute`, `Batch`, and `Registration`, with
  `bind`, `timeout`, `prefetch`/`arraysize`, `stream_lobs`, `scrollable`,
  `parse_only`, `collect_errors`, `row_counts`, and `raw_options` as applicable.
- **Structured error classification** on `Error`: `kind() -> ErrorKind`,
  `ora_code()` / `oracle_code()`, `is_connection_lost()`, `is_transient()`,
  `retry_hint() -> RetryHint`, `is_retryable()`, and `resource_limit()`.
- **`execute_raw`** on `Connection` and `BlockingConnection`: a low-level raw
  execute primitive returning the unprojected `QueryResult`, the execute-side
  counterpart to the retained `fetch_rows*` / `define_and_fetch_rows_with_columns`
  / `scroll_cursor` / `fetch_cursor` primitives. For statement-type-agnostic
  dispatch, parse-only describe, or per-bind-row OUT/RETURNING aggregation; the
  four families remain the ergonomic surface for ordinary code.

### Changed

- **Single operation deadline for timeouts.** The new `timeout(Duration)`
  builders translate the duration **once** into a single absolute deadline that
  spans the initial call and every `Rows::next_batch` / `Rows::collect`
  continuation and LOB chunk of the one logical operation, instead of re-arming a
  per-round-trip `timeout_ms`. An N-batch fetch is now bounded by the budget you
  set rather than up to N× it. On expiry the driver still performs
  BREAK → drain → `Error::CallTimeout` and leaves the session `Ready`.
- Several error and value enums (e.g. `ErrorKind`, `BindValue`, `QueryValue`)
  are `#[non_exhaustive]`; match them with a wildcard arm.

### Deprecated

All of the following are `#[deprecated(since = "0.3.0")]` on **both**
`Connection` and `BlockingConnection`, and are scheduled for removal before
`1.0.0-rc.1` (road-to-1.0 W4-T1). Each delegates to the same private operation
core as its replacement, so behavior is unchanged in 0.3.0.

- `execute_query` → `query` / `query_with` (rows) or `execute` / `execute_with`
  (DML/DDL/PL/SQL).
- `execute_query_collect` → `query` / `query_with` (LOB/JSON/vector cells are
  materialized by default; opt out with `Query::stream_lobs()`).
- `execute_query_with_timeout` → `Query::timeout` / `Execute::timeout`.
- `execute_query_with_binds` → `query` / `execute` with a `Params` argument.
- `execute_query_with_binds_and_timeout` → `Query`/`Execute` `bind(..).timeout(..)`.
- `query_named` → `query(cx, sql, params!{ ... })`.
- `query_named_with_timeout` → `Query::new(sql).bind(params!{ ... }).timeout(..)`.
- `execute_query_with_bind_rows` → `execute_many` / `Batch::new`.
- `execute_query_with_bind_rows_and_options` → `Batch::raw_options` (or
  `Execute::raw_options` / `Query` builders, per family).
- `execute_query_with_bind_rows_and_timeout` → `Batch::timeout` (or
  `Query::timeout`).
- `execute_query_with_bind_rows_options_and_timeout` →
  `Batch::raw_options(..).timeout(..)` (or `Execute::raw_options(..).timeout(..)`).
- `execute_query_for_registration` → `register_query` with
  `Registration::new(sql, registration_id)`.

The low-level fetch/paging primitives (`fetch_rows*`,
`define_and_fetch_rows_with_columns`, `scroll_cursor`, `fetch_cursor`, …) and the
LOB/AQ/objects/transactions/pooling/pipeline/SODA/Arrow/direct-path/CQN surfaces
are **retained** — only the execute/query sprawl is consolidated. See
[`docs/API_DESIGN.md` §8](docs/API_DESIGN.md) for the full "nothing lost" map.

### Fixed

Closed all 103 differential-conformance gaps against python-oracledb's own
thin-mode suite — the full suite now diffs to **0 regressions** vs the live
python-oracledb baseline (2578/2578). Three root causes, all pre-existing on
`main` and surfaced by the first clean full conformance run:

- **Bind-shape validation** (66 tests): the raw `execute` path no longer
  enforces SQL placeholder *occurrence* count (it cannot know whether binds were
  supplied by name or by position). A repeated named bind (`:v` used N times) is
  satisfied by a single value — matching python-oracledb — and `parse()` (which
  supplies no binds) is no longer rejected. Positional-count validation is kept
  in the style-aware `Params::Positional` path, and the ragged-batch-row check is
  preserved.
- **Direct path load** (36 tests): the default `batch_size` sentinel
  (`2**32 - 1`, "all rows in one batch") is no longer misread as a row count and
  no longer trips the protocol `max_batch_rows` limit. `batch_size` is a chunking
  upper bound (clamped to the data length), exactly as in python-oracledb.
- **Pool timed-wait acquire** (1 test): a `POOL_GETMODE_TIMEDWAIT` acquire now
  reliably honors its `wait_timeout` and raises `DPY-4005`, via an explicit
  deadline that does not depend on the async runtime's timer wheel; and pool
  teardown no longer risks a deadlock when a finalizer drops the pool while
  holding the embedder's VM lock (e.g. the Python GIL).
