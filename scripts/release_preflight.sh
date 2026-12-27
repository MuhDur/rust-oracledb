#!/usr/bin/env bash
# Validate release metadata before a tag can publish crates or build assets.
# (Adapted from oraclemcp's scripts/release_preflight.sh; the OCI/MCP-registry
# checks do not apply to this pure-library workspace and are omitted.)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

usage() {
  cat <<'USAGE'
Usage: scripts/release_preflight.sh [--pre-tag|--require-green]

Without an option: secret scan and release metadata.
--require-green  also require that ci.yml and version-matrix.yml are green on
                 GitHub for exactly the checked-out commit. RELEASE_WAIT_MINUTES
                 (default 0) says how long to wait for runs still going.
--pre-tag        the same before the tag exists: needs RELEASE_TAG=vX.Y.Z and a
                 commit that is on origin/main.
USAGE
}

need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "release-preflight: missing required command: $1" >&2
    exit 2
  }
}

fail() {
  echo "release-preflight: $*" >&2
  exit 1
}

# The two workflows a release relies on. Neither may contain continue-on-error,
# so a successful run means that every job in it succeeded.
release_workflows=(ci.yml version-matrix.yml)

# Print "<state> <url>" for the newest run of a workflow at one commit. The state
# is missing, pending or the conclusion of the finished run. Runs of pull
# requests do not count: they test a merge commit, not this one.
workflow_state() {
  local workflow="$1" sha="$2" runs
  runs="$(gh run list --workflow "$workflow" --commit "$sha" --limit 100 \
    --json event,status,conclusion,url,createdAt)" || return 1
  jq -r '
    [.[] | select(.event == "push" or .event == "workflow_dispatch")]
    | sort_by(.createdAt) | last
    | if . == null then "missing -"
      elif .status != "completed" then "pending \(.url)"
      else "\(.conclusion) \(.url)" end
  ' <<<"$runs"
}

# Fail unless every release workflow is green for this commit. A run that is
# still going, or that GitHub has not listed yet, is waited for. The second
# argument is the ref to start a missing run on: it has to point at this commit.
require_green_commit() {
  local sha="$1" ref="$2" workflow state url waiting
  local deadline=$((SECONDS + ${RELEASE_WAIT_MINUTES:-0} * 60))
  local missing_deadline=$((SECONDS + 180))
  [ "$deadline" -ge "$missing_deadline" ] || missing_deadline="$deadline"
  while :; do
    waiting=""
    for workflow in "${release_workflows[@]}"; do
      read -r state url <<<"$(workflow_state "$workflow" "$sha" || echo "unknown -")"
      case "$state" in
        success) ;;
        missing)
          [ "$SECONDS" -lt "$missing_deadline" ] ||
            fail "$workflow has no run for $sha; start it with: gh workflow run $workflow --ref $ref"
          waiting="$waiting $workflow(missing)"
          ;;
        pending|unknown)
          [ "$SECONDS" -lt "$deadline" ] || fail "$workflow is $state for $sha: $url"
          waiting="$waiting $workflow($state)"
          ;;
        *) fail "$workflow is $state for $sha: $url" ;;
      esac
    done
    [ -n "$waiting" ] || break
    echo "release-preflight: waiting for$waiting"
    sleep 20
  done
  echo "release-preflight: ${release_workflows[*]} are green for $sha"
}

# The published driver's docs-only 0.9.3 republish intentionally does not
# advance the protocol, derive, or harness crates from workspace 0.9.2. Keep
# workspace-version extraction narrow: every other package must still agree,
# and release-surfaces.toml separately checks the driver manifest and lockfile.
workspace_version_from_packages() {
  local package_lines_input="$1"
  local workspace_versions
  local version_count
  workspace_versions="$(printf '%s\n' "$package_lines_input" | awk -F '\t' '$1 != "oraclemcp-driver-cx" { print $2 }' | sort -u)"
  version_count="$(printf '%s\n' "$workspace_versions" | sed '/^$/d' | wc -l | tr -d ' ')"
  [ "$version_count" = "1" ] || {
    printf '%s\n' "$workspace_versions" >&2
    return 1
  }
  printf '%s' "$workspace_versions"
}

mode="metadata"
case "${1:-}" in
  "") ;;
  --pre-tag) mode="pre-tag" ;;
  --require-green) mode="require-green" ;;
  -h|--help)
    usage
    exit 0
    ;;
  *)
    usage >&2
    exit 2
    ;;
esac

need cargo
need jq
need python3

bash "$ROOT/scripts/secret_scan.sh"
python3 "$ROOT/scripts/release_surface_manifest.py" --check

metadata="$(cargo metadata --no-deps --format-version 1)"

mapfile -t package_lines < <(jq -r '.packages[] | [.name, .version] | @tsv' <<<"$metadata")
[ "${#package_lines[@]}" -gt 0 ] || fail "no workspace packages found"

# Workspace-inheriting packages (including the publish=false pyshim harness)
# share [workspace.package].version. The driver package is checked separately
# through release-surfaces.toml because its docs-only republish is intentional.
package_lines_text="$(printf '%s\n' "${package_lines[@]}")"
version="$(workspace_version_from_packages "$package_lines_text")" || {
  printf 'release-preflight: all workspace-inheriting packages must share one version:\n' >&2
  printf '%s\n' "$package_lines_text" | awk -F '\t' '$1 != "oraclemcp-driver-cx" { print }' >&2
  exit 1
}

driver_count="$(printf '%s\n' "$package_lines_text" | awk -F '\t' '$1 == "oraclemcp-driver-cx" { count++ } END { print count + 0 }')"
[ "$driver_count" = "1" ] ||
  fail "expected exactly one oraclemcp-driver-cx package in cargo metadata"

# The changelog needs a real heading for the version, not a mention of it.
changelog="CHANGELOG.md"
[ -f "$changelog" ] && [ -r "$changelog" ] ||
  fail "$changelog is missing or unreadable"
version_re="${version//./\\.}"
grep -Eq "^## \\[$version_re\\](\\([^)]*\\))?( - [0-9]{4}-[0-9]{2}-[0-9]{2})?$" "$changelog" ||
  fail "$changelog has no release heading for workspace version $version"

# The three crates that actually get published, in dependency order.
expected_packages=(
  oraclemcp-driver-cx-protocol
  oraclemcp-driver-cx-derive
  oraclemcp-driver-cx
)

for package in "${expected_packages[@]}"; do
  if ! printf '%s\n' "${package_lines[@]}" | awk -F '\t' '{print $1}' | grep -Fx "$package" >/dev/null; then
    fail "expected workspace package missing: $package"
  fi
done

# Inter-crate version-pin guard (W4-T3.1). The package-version check above proves
# every workspace crate shares one version, but NOT that the published driver
# crate's path-dependency *requirements* on its siblings equal that version. A
# stale `version = "X"` requirement publishes a crate that resolves a wrong/old
# sibling from crates.io even though the workspace built against the local path —
# the gap that bit 0.2.1/0.2.2. Assert each inter-crate requirement pins the
# current workspace version.
for dep in oraclemcp-driver-cx-protocol oraclemcp-driver-cx-derive; do
  req="$(
    jq -r --arg d "$dep" '
      .packages[] | select(.name == "oraclemcp-driver-cx")
      | .dependencies[] | select(.name == $d) | .req
    ' <<<"$metadata"
  )"
  if [ -z "$req" ] || [ "$req" = "null" ]; then
    fail "the oraclemcp-driver-cx crate is missing its inter-crate dependency on $dep"
  fi
  # cargo normalizes `version = "X"` to the requirement `^X`; strip a leading
  # comparator (^ ~ = >= <=) and surrounding space to recover the pinned version.
  req_version="$(printf '%s' "$req" | sed -E 's/^[[:space:]]*[\^~=<>]*[[:space:]]*//')"
  [ "$req_version" = "$version" ] || fail \
    "oraclemcp-driver-cx's '$dep' requirement '$req' (pinned version '$req_version') does not match the workspace version '$version' — bump the inter-crate pin in crates/oracledb/Cargo.toml in lockstep"
done

tag="${RELEASE_TAG:-}"
if [ -z "$tag" ] && [ "${GITHUB_REF_TYPE:-}" = "tag" ]; then
  tag="${GITHUB_REF_NAME:-}"
fi
if [ -z "$tag" ] && [[ "${GITHUB_REF:-}" == refs/tags/* ]]; then
  tag="${GITHUB_REF#refs/tags/}"
fi

if [ -n "$tag" ]; then
  [[ "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] ||
    fail "tag '$tag' is not a supported semver tag (expected vX.Y.Z or vX.Y.Z-prerelease)"
  [ "$tag" = "v$version" ] ||
    fail "tag '$tag' does not match workspace version '$version' (expected v$version)"
fi

# On a real tag build, require the tagged commit to be contained in origin/main
# so crates.io can never publish from an off-branch commit.
if [ "${RELEASE_REQUIRE_MAIN:-false}" = "true" ] || [ "$mode" = "pre-tag" ]; then
  need git
  git fetch --no-tags origin main >/dev/null 2>&1 || fail "could not fetch origin/main for tag ancestry check"
  git merge-base --is-ancestor HEAD origin/main ||
    fail "release tag commit is not contained in origin/main"
fi

if [ "$mode" = "pre-tag" ]; then
  [ -n "$tag" ] || fail "--pre-tag requires RELEASE_TAG=v$version"
fi
if [ "$mode" != "metadata" ]; then
  need git
  need gh
  # Before the tag exists the commit has to be the tip of main to get a run.
  ref=main
  if [ "$mode" = "require-green" ] && [ -n "$tag" ]; then ref="$tag"; fi
  require_green_commit "$(git rev-parse HEAD)" "$ref"
fi

echo "release-preflight: OK version=$version tag=${tag:-none}"
