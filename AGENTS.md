# AGENTS.md — rust-oracledb

Operating rules for agents working in this repository.

**oraclemcp-driver-cx** is a pure-Rust, async, **thin-mode** Oracle Database driver: it
speaks the Oracle TNS/TTC wire protocol directly over TCP, so it needs **no
Oracle Instant Client, no OCI, no ODPI-C, no `libclntsh`, and no C toolchain** to
talk to a database. It is a faithful clean-room port of python-oracledb v4.0.1
thin mode and tracks that reference's behaviour. The maintained crate family is
`oraclemcp-driver-cx`; `Cx` identifies its `asupersync::Cx` structured-concurrency
contract. The legacy `oracledb` namespace is being handed to Oracle. Independent open-source project;
**not affiliated with Oracle** — "Oracle" and "python-oracledb" are named only to
describe what this driver is compatible with.

## RULE 1 — ABSOLUTE

Do not delete any file or directory unless the operator gives the exact command
in-session. This includes files you just created (tests, scratch scripts, tmp
files). You do not get to decide something is "safe" to remove. If something
should go, stop and ask first.

## Irreversible / outward-facing actions

Never run `git reset --hard`, `git clean -fd`, `git push --force`, branch
deletion, or `rm -rf` on tracked paths without explicit in-session approval.
Never force-push `main`. **Do not commit or push on the operator's behalf without
a clear in-session go-ahead.** crates.io publishes are **permanent** — a version
is immutable once uploaded and crate names are claimed forever — so treat
publishing as a gated, deliberate, operator-authorized step, never an incidental one.

## Swarm operating constitution

Eighteen rules. Rules 1-12 were mined from the 2026-07 multi-repo swarm
retrospective (see the sibling `oraclemcp` checkout's
`docs/plan/RETRO_SWARM_CAMPAIGN_2026-07.md` §3G and
`docs/plan/PLAN_ENGINEERING_PROGRAM.md` §27.3 — this repo has no local copy);
rules 13-17 were mined from the 2026-07-21 five-agent session, one per incident
it produced (rule 18 from an incident during the session that encoded the
others). Binding on every agent in this repo, solo or swarmed — most are new; a
few name-and-link existing rules above so the constitution stays the one place
to check:

1. Never defer planned work on your own initiative — deferral is the
   operator's call, not an agent's judgment call.
2. Green means *honestly* green; surface red before the operator finds it.
3. Claims must be evidence-backed — never assert what you haven't just run
   and checked.
4. Reread this file (and `README.md`) until understood, every session,
   before acting.
5. Think before acting ("ultrathink"): verify, then execute — don't patch on
   a hunch.
6. Be resource-disciplined: don't trash the host, the disk, or the
   token/session budget — see "Build-resource discipline" below
   (`/tmp/cargo-target` is off-limits, scoped `-p` builds, the four-job cap,
   the two-slot Agent Mail build gate).
7. Keep driving autonomously, but follow explicit operator choices — model,
   agent freshness, scope — *exactly*; deviation is the fastest path to anger.
8. The fail-closed invariant is sacred and tighten-only — see "Thin-mode
   invariants" below (fail-closed decode); this rule doesn't restate it, it
   just makes the constitution complete.
9. Confidentiality is absolute: field-test/live-customer identifiers never
   leave quarantine or enter a committed artifact.
10. No surprise costs — cloud resources (OCI, etc.) stay free-tier; a hard
    rule, not a target.
11. Land complete, not sliced across version bumps or half-shipped across
    sessions.
12. Escalate blockers to the operator; delegate unforeseen work to the
    tracker (`br create`), don't quietly derail the authoritative prompt's
    scope.
13. **A modified file that is not yours is another agent mid-edit, not a
    defect.** Check `git status` on a file before declaring it broken, and
    judge the committed truth (`git show HEAD:<path>`) before filing a build
    blocker or going idle on one.
14. **Close evidence comes from a tree verified clean of other agents' work.**
    Derive the evidence `source` block from git rather than asserting it;
    commit your in-scope work first, and generate a whole-tree reproducibility
    proof from a dedicated clean worktree at HEAD.
15. **Read the gate verdict yourself; never infer a pass from a successful
    push.** `git push` reports what the remote accepted, not what the gate
    decided. A gate that printed a failure is a failure no matter how the push
    went.
16. **Never block a turn on an unbounded wait.** Check once, report, move on.
    Every wait carries a deadline, and reaching the deadline is a result to
    report — not a reason to wait again. A blocked turn queues every dispatch
    behind it.
17. **A struct field and its initializers are ONE logical change, landed in ONE
    commit by ONE agent.** The same holds for any edit whose halves do not
    compile apart: a `git mv` and its references, a trait method and its impls,
    an enum variant and its exhaustive matches. Split it across panes and you
    break the build for everyone in the shared checkout.
18. **Commit explicit paths, then verify what landed.** `git commit -- <path>...`
    and `git show --stat HEAD`; never `-a`/`git add -A` in a shared checkout.
    A deletion of a path that still exists in the worktree is a stale index
    snapshot committed over someone else's landed work, not a delete.

Rules 13-18 are mechanized, one subcommand per rule, so the question each one
answers is settled by git or an exit status rather than by a buffer or a hope:

```bash
scripts/swarm_discipline.sh foreign-edit <path>...          # 13
scripts/swarm_discipline.sh evidence-source --kind close --from <evidence.json>  # 14
scripts/swarm_discipline.sh evidence-source --kind proof --scope <path>...       # 14
scripts/swarm_discipline.sh verified-push \
  --gate-cmd 'cargo fmt --all -- --check && scripts/check_resource_budget.sh --profile release-qualification && cargo test -p oraclemcp-driver-cx --features cassette && cargo deny check' \
  -- origin main                                            # 15
scripts/swarm_discipline.sh bounded-run --timeout 120 -- <cmd>                   # 16
scripts/swarm_discipline.sh unbounded-wait-lint                                  # 16
scripts/swarm_discipline.sh struct-atomicity --staged                            # 17
scripts/swarm_discipline.sh stale-delete-check --staged                           # 18
```

Exit 65 from any of them is a refusal, not advice. `--selftest` proves each
refusal and each acceptance; CI can run it with your required local proofs.

## Rust toolchain & gates

- Cargo workspace, `resolver = "2"`, workspace version **0.10.0**,
  `edition = "2021"`.
- The default and release toolchain remains **`nightly-2026-05-11`** in
  `rust-toolchain.toml` (components `rustfmt`, `clippy`). Linux and macOS also
  check, test and package on stable. The exact asupersync `=0.3.9` dependency
  disables defaults and explicitly enables `tls` and `proc-macros`; its optional
  `nightly-outcome-try` feature must remain absent from the whole feature graph.
  Windows server consumers still need nightly for `windows_by_handle` in both
  `oraclemcp-core` and `oraclemcp-audit`; release builds retain the nightly pin.
- The whole workspace forbids `unsafe`: `unsafe_code = "forbid"` in
  `[workspace.lints.rust]`, and the driver/protocol crates are each
  `#![forbid(unsafe_code)]`. The **only** `unsafe` is one audited Arrow C-Data
  FFI module (`crates/oracledb-pyshim/src/arrow_capsule.rs`), quarantined to the
  **non-published** PyO3 test harness. Do not introduce `unsafe` anywhere else.
- **Before committing code**, run the same gates CI enforces
  (`.github/workflows/ci.yml`), using the pinned toolchain:
  ```bash
  cargo fmt --all -- --check
  cargo clippy --workspace --exclude oracledb-pyshim --no-deps -- -D warnings
  cargo test --workspace --exclude oracledb-pyshim
  cargo test -p oraclemcp-driver-cx --all-features
  cargo deny check
  ```
  **Regenerate the public API snapshot in the same commit.** After adding,
  removing or moving a public item, a crate feature or a dependency pin, run
  `scripts/gen_baseline.sh` and commit the `docs/baseline/` change with the
  source change; CI fails on drift. Adding tests needs no regeneration.
  To verify without modifying the checkout, run
  `ORACLEDB_BASELINE_DIR=<outside-checkout> scripts/gen_baseline.sh --check`.
  `scripts/install_git_hooks.sh` installs a pre-push hook with the same check;
  it runs only when `crates/` or a Cargo file changed.
  `oracledb-pyshim` is excluded from the local gates because it needs a Python
  toolchain and a live database; it is exercised by the conformance harness, not
  plain `cargo test`.

### Build-resource discipline

- **Do not touch `/tmp/cargo-target`.** It is a managed target directory backed
  by the root disk after the 2026-07-16 tmpfs exhaustion incident; never delete,
  recreate, replace, or redirect it.
- Iterate with scoped commands only: `cargo check -p <crate>` and
  `cargo test -p <crate> [testname]`. Do not compile the whole workspace merely
  to validate a single crate.
- `~/.cargo/config.toml` caps Cargo at four jobs. Never override that cap with
  `-j` or `--jobs`.
- Before every workspace-wide compile (`cargo build`, `cargo test`, or
  `cargo clippy --workspace`) and before a full commit gate, acquire an MCP
  Agent Mail build slot for this repository. At most two slots may be active;
  wait and retry when unavailable, and release the slot immediately when the
  build finishes.

## Thin-mode invariants (do not weaken)

These are the reasons this project exists — never regress them:

- **Thin mode only.** No thick mode, no OCI, no ODPI-C, no Instant Client. A
  thick path would re-introduce the native dependency the project exists to
  avoid. The driver links **no native Oracle library**.
- **Pinned release toolchain + asupersync stay.** asupersync is the single
  load-bearing async-runtime dependency, pinned exactly (`=0.3.9`) because its
  `tls` feature fixes the rustls/ring graph. Keep defaults off so stable hosts
  never acquire `nightly-outcome-try`; keep the pinned nightly for releases.
  Bump the runtime deliberately, never via a caret floor.
- **Fail-closed decode.** Every untrusted input path (wire decoder, TLS/wallet
  readers, connect-string parser) returns a structured error on hostile or
  malformed input — never a panic, OOM, or stack overflow. The
  OOM-from-wire-length class is closed by construction via the protocol crate's
  `BoundedReader` invariant (an allocation can never exceed the bytes remaining
  in the message buffer). Do not add a decode path that allocates on an
  attacker-controlled length without that bound.

## The quality bar that defines this repo

This driver's credibility rests on evidence, not claims. Preserve it:

- **Reference parity.** rust-oracledb passes python-oracledb's **own** thin-mode
  pytest suite driven through the Rust engine: **2462 of 2578** reference tests
  pass, with **116** skips (every skip proven legitimate — thick-mode-only,
  external/OS auth, an inverted older-client vector check, or upstream
  hardcoded `@pytest.mark.skip`) and **0** regressions vs the recorded baseline.
  See `docs/PARITY_SKIPS.md`, `docs/RELEASE_CERTIFICATION.md`,
  `docs/FAKE_PARITY_AUDIT.md`. A change that drops parity or turns a proven skip
  into a hidden defect is a release blocker.
- **Fuzzing / robustness.** 21 cargo-fuzz targets cover the untrusted decode
  boundaries plus the connect-string parser and the `sql.rs` statement
  surface, with a differential oracle that cross-checks the decoder against
  python-oracledb's on identical wire bytes. See `docs/FUZZING.md`.
- **Multi-version live matrix (standing release gate).** `scripts/version_matrix.sh`
  runs one gvenzl-backed container per server generation (11g / 18c / 21c / 23ai;
  `.github/workflows/version-matrix.yml`). The 11g lane sits **below** the
  protocol floor (`TNS_VERSION_MIN_ACCEPTED = 315`; 11g negotiates 314) and its
  assertion is **inverted** — it passes only when the driver cleanly *refuses*
  with the structured `UnsupportedVersion` error. It runs on
  every push to `main` that changes the driver, and a release needs it green
  for the tagged commit.

## Workspace layout

Three published `oraclemcp-driver-cx*` crates plus one test-only harness. Source
directories retain their historical names to preserve path history:

```text
crates/oracledb-protocol   sans-I/O TNS/TTC codec. #![forbid(unsafe_code)].
                           Decodes everything an untrusted server puts on the
                           wire; every length-driven alloc is BoundedReader-checked.
crates/oracledb            the async driver on the asupersync runtime, plus the
                           BlockingConnection synchronous facade. Connection /
                           execute / fetch / LOB / pool / TLS / SODA.
crates/oracledb-derive     build-time proc-macro crate behind #[derive(FromRow)].
crates/oracledb-pyshim     PyO3 harness (publish = false) that slots under
                           python-oracledb so the reference's OWN pytest suite
                           drives the Rust engine. Holds the one audited unsafe.
```

**K10 row-by-row streaming contract.** `crates/oracledb/src/row_stream.rs`
defines `OwnedRowStream` — an owning `futures_core::Stream` of owned query rows.
It is `#[must_use]` and **holds the connection** until it is fully drained or the
connection is explicitly reclaimed with `OwnedRowStream::into_connection()`.
Preserve that ownership/recovery contract: a dropped or timed-out stream must
leave the connection reusable (break-and-drain), never poisoned.

## Code editing discipline

- Optimize for a clean architecture now, not backwards compatibility. No compat
  shims or `v2` file clones; migrate callers and remove old code.
- The bar for adding files is high; new files only for genuinely new domains.
- No bulk codemods or giant `sed`/regex refactors. Break large mechanical
  changes into small, reviewable edits; edit subtle changes by hand.
- Structured, minimal logs — no spammy debug output. The packet-level connect
  trace is a deliberate hard switch (`ORACLEDB_TRACE_CONNECT=1`), independent of
  `RUST_LOG`; keep it that way and keep secrets out of it.

## Release flow

The `vX.Y.Z` git tag is the source of truth (`.github/workflows/release.yml`):

- The tag must match the workspace version and be contained in `origin/main`
  (`scripts/release_preflight.sh`), and `ci.yml` and `version-matrix.yml` must be
  green on GitHub for the tagged commit. The release waits up to 45 minutes for
  runs still going, so `main` and the tag can be pushed together. No test runs a
  second time and there is no separate qualification run.
- Fuzzing, benchmarks, the feature powerset, macOS tests and the newest nightly
  run weekly (`soak.yml`, `tsan.yml`) and do not gate a release.
- On a non-pre-release tag the workspace publishes to crates.io in dependency
  order (`scripts/publish_crates.sh`, idempotent across retries), then the GitHub
  release is cut with the static binary attached. Pre-release tags (containing
  `-`) skip the crates.io publish. `workflow_dispatch` validates gates + build
  **without** publishing.
- `oracledb-pyshim` is `publish = false` and never goes to crates.io.

## Issue tracking — br (Beads), repo-local

This repo has its **own** local Beads database under `.beads/`
(`issue_prefix: rust-oracledb`, ids like `rust-oracledb-004o`). Work beads from
this repo root with `br`. **Never** use the sibling `oraclemcp` /
`plsql-intelligence` trackers for this repo's work.

```bash
br ready --json                      # unblocked work
br update <id> --status in_progress  # claim
br close  <id> --reason "…"          # finish; commit .beads/ with the code
br create "Title" -t bug|feature|task -p 0-4 --deps discovered-from:<id>
br sync --flush-only                 # export .beads/issues.jsonl before commit
```

Types: `bug`, `feature`, `task`, `epic`, `chore`. Priorities: `0` critical …
`4` backlog (default `2`). `.beads/` is authoritative state and must be committed
with the code (or planning) change it describes. Do not hand-edit `.beads/*.jsonl`
or keep markdown TODO lists or a second tracker.

## bv — graph-aware triage sidecar

`bv` computes PageRank / critical paths / parallel tracks over the beads graph.
**Use only `--robot-*` flags; bare `bv` opens a blocking TUI.**

```bash
bv --robot-triage   # start here   ·   bv --robot-next   # top pick + claim cmd
bv --robot-plan     # parallel tracks   ·   bv --robot-insights   # graph metrics
```

## cass / cass-memory — reuse prior work

`cass` indexes past agent sessions; `cm` surfaces procedural memory. Never run
bare `cass` (TUI); use `--robot`/`--json`.

```bash
cass search "<problem>" --robot --limit 5    # has this been solved before?
cm context "<task>" --json                   # relevant rules, anti-patterns, history
```

## MCP Agent Mail — multi-agent coordination

For concurrent agents: identities, inboxes, searchable threads, and advisory
file reservations (leases) so agents don't clobber each other.

- Register: `ensure_project` then `register_agent` with this repo's absolute path
  as `project_key`.
- Reserve before editing:
  `file_reservation_paths(project_key, agent, ["crates/**"], ttl_seconds=3600, exclusive=true)`.
- Communicate: `send_message(..., thread_id=…)`, then `fetch_inbox` /
  `acknowledge_message`. Pitfalls: `from_agent not registered` → re-`register_agent`
  with the right `project_key`; `FILE_RESERVATION_CONFLICT` → message the holder and
  split the file or take turns; never idle-wait for expiry.

## Landing the plane (session completion)

Work is not complete until it is pushed. When ending a session:

1. File repo-local beads in this checkout for any remaining work.
2. Run the quality gates above if code changed.
3. Update bead status; close finished work.
4. Push (only with the operator's go-ahead):
   ```bash
   git pull --rebase
   br sync --flush-only
   git add .beads/
   git commit -m "…"
   git push
   git status            # MUST show "up to date with origin"
   ```
5. Leave a short handoff for the next session.

Do not stop before pushing; that strands work locally. If a push fails, resolve
and retry. Never commit or push without the operator's in-session go-ahead.
