#!/usr/bin/env bash
#
# Downloads the Linux and macOS qod-node binaries CI built for this checkout and places them as the
# workflows do (scripts/release/stage-qod-node-binaries.sh), so that `sbt assembly`, a qod wheel and
# `qod fleet join` from this checkout have them without building Arrow. Git tracks no qod-node binary.
#
# The run is QOD_NODE_CI_RUN when set. Else a successful run of HEAD by one of the workflows that build
# qod-node for their own commit (qod-node.yml, and those that call it: WORKFLOWS); else the newest such
# run whose commit has the qod-node inputs of HEAD (QOD_NODE_INPUTS: the paths qod-node.yml builds on).
# Either way all three artifacts must still be kept, and the run was triggered by one of EVENTS, a
# release.yml run by a tag push only (a QOD_NODE_CI_RUN of another event is refused): only those
# build the commit they name from this repository's own workflow files. A pull_request or
# pull_request_target run builds refs/pull/<n>/merge, and a fork's runs the fork's own workflow
# files; release.yml dispatched by hand builds the tag it is given, while its run names the commit of
# the ref it was dispatched from. Needs gh, signed in, for the repository gh resolves (GH_REPO, or
# `gh repo set-default`), and the run's commit in this clone.
#
# A checkout whose qod-node inputs no kept run has built (a branch that changes them, before CI ran
# on it) gets none: push the branch and let qod-node.yml run on it (or dispatch it: gh workflow run
# qod-node.yml --ref <branch>), or build qod-node with cmake and start the manager with QOD_NODE_BIN.
#
# Usage: scripts/dev/fetch-qod-node-binaries.sh
set -euo pipefail
REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_DIR"

# The paths qod-node.yml builds on (its push and pull_request `paths`; ReleaseGateScriptsSpec pins
# the lists equal).
QOD_NODE_INPUTS=(
  'native/qod-node/**'
  'native/cmake/**'
  'scripts/spawn-quack-node.ps1'
  'scripts/release/glibc-floor.sh'
  'scripts/release/macos-floor.sh'
  'project/Versions.scala'
  '.github/workflows/qod-node.yml'
  'scripts/release/qod-node-build-info.sh'
)
WORKFLOWS=(qod-node.yml snapshot.yml one-image.yml quack-node-snapshot.yml nightly.yml release.yml)
ARTIFACTS=(qod-node-linux-x86_64 qod-node-linux-aarch64 qod-node-osx-aarch64)
# The events whose runs build the commit they name from this repository's own workflow files.
EVENTS=(push workflow_dispatch schedule)
# release.yml builds the tag it is given (qod-node.yml called with `ref: <tag>`), which is the run's
# commit only for a tag push.
RELEASE_EVENTS=(push)

die() { echo "$*" >&2; exit 1; }
command -v gh >/dev/null 2>&1 \
  || die "gh is not on PATH: install the GitHub CLI and sign in (gh auth login), or build qod-node with cmake and start the manager with QOD_NODE_BIN."

pathspecs=()
for p in "${QOD_NODE_INPUTS[@]}"; do pathspecs+=(":(glob)$p"); done

# same_inputs <sha>: the commit is in this clone and its qod-node inputs are HEAD's.
same_inputs() {
  git cat-file -e "$1^{commit}" 2>/dev/null && git diff --quiet "$1" HEAD -- "${pathspecs[@]}"
}

# kept <run id>: the run still holds every artifact.
kept() {
  local names a
  names="$(gh api "repos/{owner}/{repo}/actions/runs/$1/artifacts?per_page=100" \
           --jq '.artifacts[] | select(.expired | not) | .name')" || return 1
  for a in "${ARTIFACTS[@]}"; do
    grep -qx "$a" <<<"$names" || return 1
  done
}

# events_of <workflow file>: the events whose runs of that workflow are taken.
events_of() {
  if [[ "$1" == release.yml ]]; then echo "${RELEASE_EVENTS[*]}"; else echo "${EVENTS[*]}"; fi
}

# allowed <workflow file> <event>: a run of that workflow and event is taken.
allowed() {
  local e
  for e in $(events_of "$1"); do [[ "$2" == "$e" ]] && return 0; done
  return 1
}

head_sha="$(git rev-parse HEAD)"
run="${QOD_NODE_CI_RUN:-}"
if [[ -n "$run" ]]; then
  # "<event> <workflow path>"; a workflow called from another names the caller's file, which may
  # carry "@<ref>".
  read -r event wf_path < <(gh api "repos/{owner}/{repo}/actions/runs/$run" \
                              --jq '"\(.event) \(.path)"') \
    || die "cannot read CI run $run (QOD_NODE_CI_RUN)."
  wf="${wf_path##*/}"
  wf="${wf%%@*}"
  allowed "$wf" "$event" \
    || die "QOD_NODE_CI_RUN=$run is a $event run of $wf: only a run of $(events_of "$wf") of that workflow builds the commit it names from this repository's workflow files. Name another run, or unset QOD_NODE_CI_RUN."
else
  # "<created at> <run id> <commit>", newest first, runs of other events than the workflow's left out.
  runs="$(for wf in "${WORKFLOWS[@]}"; do
            read -r -a wf_events <<<"$(events_of "$wf")"
            of_events="$(printf ' or .event == "%s"' "${wf_events[@]}")"
            gh run list --workflow="$wf" --status=success --limit=100 \
              --json databaseId,headSha,createdAt,event \
              --jq '.[] | select('"${of_events# or }"')
                    | "\(.createdAt) \(.databaseId) \(.headSha)"' \
              || echo "WARN: cannot list the runs of $wf" >&2
          done | sort -r)"
  while read -r _ id sha; do
    if [[ -n "$id" && "$sha" == "$head_sha" ]] && kept "$id"; then run="$id"; break; fi
  done <<<"$runs"
  if [[ -z "$run" ]]; then
    while read -r _ id sha; do
      if [[ -n "$id" ]] && same_inputs "$sha" && kept "$id"; then run="$id"; break; fi
    done <<<"$runs"
  fi
fi
[[ -n "$run" ]] || die "no kept CI run built qod-node for HEAD ($head_sha) or for a commit with its qod-node inputs. Push the branch and let qod-node.yml run on it (or dispatch it: gh workflow run qod-node.yml --ref <branch>), or name a run with QOD_NODE_CI_RUN=<run id>. Without CI's binaries, build qod-node with cmake (native/qod-node) and start the manager with QOD_NODE_BIN=<that build>."

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
echo "downloading qod-node from CI run $run..."
names=()
for a in "${ARTIFACTS[@]}"; do names+=(-n "$a"); done
gh run download "$run" "${names[@]}" -D "$tmp"
if ! git diff --quiet HEAD -- "${pathspecs[@]}"; then
  echo "WARN: this checkout changes qod-node's inputs since HEAD; the binaries are built from a commit without those changes." >&2
fi
"$REPO_DIR/scripts/release/stage-qod-node-binaries.sh" "$tmp"
