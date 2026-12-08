#!/usr/bin/env bash
#
# Places the Linux and macOS qod-node binaries of a qod-node.yml run where every build that bundles
# them reads them: native/qod-node/binaries/<platform>/qod-node (build.sbt's jar, the node image) and
# cli/src/qod_cli/qod-node/<platform>/qod-node (the qod wheel, and through it the manager image's
# worker role). Git tracks neither: CI builds the binaries, and every workflow that builds the jar, the
# wheel or an image calls qod-node.yml in its own run and stages that run's binaries with this script
# before building. scripts/dev/fetch-qod-node-binaries.sh does the same for a local checkout.
#
# <dir> holds the run's artifacts as actions/download-artifact and `gh run download` lay them out:
# <dir>/qod-node-<platform>/qod-node. Every binary is checked before anything is placed
# (verify_qod_node_binaries: the node protocol and DuckDB release of this checkout, the exchange, the
# glibc floor, the macOS minimum, one DuckDB source id), so a missing or mismatched one places nothing
# and exits 1.
#
# Usage: scripts/release/stage-qod-node-binaries.sh <dir>
set -euo pipefail
[[ $# -eq 1 && -d "$1" ]] || { echo "usage: $0 <dir holding qod-node-<platform>/qod-node>" >&2; exit 2; }
artifacts="$(cd "$1" && pwd)"
# release-lib.sh moves to the repo root and brings verify_qod_node_binaries and the platform list.
# shellcheck source=SCRIPTDIR/release-lib.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/release-lib.sh"

staging="$(mktemp -d)"
trap 'rm -rf "$staging"' EXIT
for plat in "${QOD_NODE_UNIX_PLATFORMS[@]}"; do
  f="$artifacts/qod-node-$plat/qod-node"
  if [[ -f "$f" ]]; then
    mkdir -p "$staging/$plat"
    cp "$f" "$staging/$plat/qod-node"
  fi
done
verify_qod_node_binaries "$staging" || { echo "nothing was placed." >&2; exit 1; }

# An artifact download drops the executable bit; install sets it.
for plat in "${QOD_NODE_UNIX_PLATFORMS[@]}"; do
  for dest in native/qod-node/binaries cli/src/qod_cli/qod-node; do
    install -d "$dest/$plat"
    install -m 0755 "$staging/$plat/qod-node" "$dest/$plat/qod-node"
  done
done
echo "placed qod-node for ${QOD_NODE_UNIX_PLATFORMS[*]} under native/qod-node/binaries and cli/src/qod_cli/qod-node"
