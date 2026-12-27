# Supply-chain provenance

This document describes the provenance and packaged-source guarantees for the
`rust-oracledb` workspace and how to verify them. The supporting checks run in
`ci.yml` on every commit and in `release.yml` at release time.

## Artifacts

`scripts/gen_sbom.sh` regenerates the following committed artifacts under
`docs/provenance/` deterministically from `cargo metadata` (no external SBOM
tooling required; sorted, no timestamps, so they diff cleanly):

| Artifact | Contents |
| --- | --- |
| `cyclonedx.json` | CycloneDX 1.5 SBOM of the published crates' **non-dev** dependency closure (`oraclemcp-driver-cx` + `oraclemcp-driver-cx-protocol` + `oraclemcp-driver-cx-derive`, following normal/build edges only). |
| `dependencies.tsv` | Human dependency inventory: `name`, `version`, `license`, `source`. |
| `github-actions.tsv` | Every external `uses:` in `.github/workflows/`, with its pinned ref. |

The release regenerates all three and attaches them, so the attached files are the
authoritative ones. The committed copies are refreshed by hand with
`scripts/gen_sbom.sh`; CI does not compare them.

## Release-time provenance

The `Release` workflow (`.github/workflows/release.yml`) additionally:

- builds the static `x86_64-unknown-linux-musl` smoke binary, starts the packed
  binary once and emits a `*.tar.gz.sha256` checksum;
- regenerates the SBOM + inventories and attaches them to the GitHub release
  (`oraclemcp-driver-cx-sbom-cyclonedx-<tag>.json`,
  `oraclemcp-driver-cx-dependencies-<tag>.tsv`,
  `oraclemcp-driver-cx-github-actions-<tag>.tsv`);
- records a signed GitHub **build-provenance attestation** for the static binary
  via `actions/attest-build-provenance` (job permissions `id-token: write` +
  `attestations: write`).

Verify the binary attestation after a release:

```bash
gh attestation verify oraclemcp-driver-cx-smoke-x86_64-unknown-linux-musl.tar.gz \
  --repo MuhDur/rust-oracledb
```

Every external action is pinned to a full-length commit SHA (enforced by review
and surfaced in `docs/provenance/github-actions.tsv`), including
`actions/attest-build-provenance` (`e8998f9…` == `v2`).

## Packaged-source guarantees

Two checks prove the published crates are self-consistent and build without any
workspace path resolution:

- **Inter-crate version-pin guard** (`scripts/release_preflight.sh`): the published
  `oraclemcp-driver-cx` crate's path-dependency version requirements on
  `oraclemcp-driver-cx-protocol` / `oraclemcp-driver-cx-derive` must equal the
  workspace version. This closes the stale-pin
  gap that bit 0.2.1/0.2.2 (a crate published with a requirement that resolves a
  wrong/old sibling from crates.io).
- **Packaged-crate build** (`cargo package` in `ci.yml`): packs all three crates
  and builds each one from its archive, the driver against the packed siblings
  and not against the workspace. At release time, `scripts/publish_crates.sh`
  waits for both leaves to become index-visible; `cargo publish` then builds the
  packed main crate against them and uploads only when that build succeeds.

## Crate integrity

Crates are published in dependency order by `scripts/publish_crates.sh`
(idempotent across retries). crates.io records each crate's `.crate` SHA-256 in
its index; consumers verify it automatically via `Cargo.lock`'s `checksum`
field. No external `[patch]`/`path`/`git` source is used by the published
crates, so a from-registry build resolves the full dependency closure from
crates.io.
