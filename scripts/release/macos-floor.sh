#!/usr/bin/env bash
# shellcheck shell=bash
#
# The newest macOS the macOS native binaries (qod-node, libquackwire) may require.
#
# A Mach-O binary records the oldest macOS it runs on (LC_BUILD_VERSION minos), and the compiler sets it
# to the macOS of the Mac that builds unless told otherwise: the osx-aarch64 natives of releases 0.15.0
# to 0.16.1, built on a Mac running macOS 26, required macOS 26.0 (earlier ones 15 or 26), while the
# official libduckdb they load needs 11.0. native/cmake/macos-deployment-target.cmake sets the target for
# both natives, and this check holds every binary to it wherever one is produced or shipped: both refresh
# scripts, release-lib.sh's verify_* functions, and the macOS legs of qod-node.yml and quackwire.yml.
#
# The target is written once, in that cmake file; this file reads it. Sourced, it sets MACOS_FLOOR and
# defines macos_floor and macos_floor_check. Run, it prints the target, for any build that needs it
# (MACOSX_DEPLOYMENT_TARGET="$(scripts/release/macos-floor.sh)").
#
# The load commands are read with otool (vtool when otool is missing), which only macOS has. On any other
# host the check says once that it is skipped and passes: release.yml and snapshot.yml run the release
# gate on Linux, so a Mac (release.sh, the refresh scripts, the macOS CI legs) is where it binds.

_macos_floor_file="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)/native/cmake/macos-deployment-target.cmake"
MACOS_FLOOR="$(sed -nE 's/^[[:space:]]*set\(QOD_MACOS_DEPLOYMENT_TARGET[[:space:]]+"([0-9]+\.[0-9]+(\.[0-9]+)?)"\).*/\1/p' \
  "$_macos_floor_file" 2>/dev/null | head -n1 || true)"

# macos_floor - prints the deployment target, or says on stderr why it cannot and returns 1.
macos_floor() {
  [[ -n "$MACOS_FLOOR" ]] \
    || { echo "cannot read QOD_MACOS_DEPLOYMENT_TARGET from $_macos_floor_file" >&2; return 1; }
  printf '%s\n' "$MACOS_FLOOR"
}

# _macos_version_le <a> <b> - true when version a is at most version b (missing parts read as 0).
_macos_version_le() {
  awk -v a="$1" -v b="$2" 'BEGIN {
    na = split(a, x, "."); nb = split(b, y, ".")
    for (i = 1; i <= 3; i++) {
      p = (i <= na) ? x[i] + 0 : 0; q = (i <= nb) ? y[i] + 0 : 0
      if (p != q) exit !(p < q)
    }
    exit 0
  }'
}

# macos_floor_check <mach-o> - silent when no slice of <mach-o> needs a macOS newer than MACOS_FLOOR,
# else says why on stderr and returns 1. Skipped, with one line on stderr, off macOS.
macos_floor_check() {
  local file="$1" host listing newest
  host="$(uname -s)"
  if [[ "$host" != Darwin ]]; then
    if [[ -z "${_MACOS_FLOOR_SKIP_SAID:-}" ]]; then
      echo "macOS minimum version check skipped on this $host host: reading Mach-O load commands needs otool or vtool, which only macOS has. Run the release gate on a Mac to hold the osx-* binaries to macOS ${MACOS_FLOOR:-<unknown>}." >&2
      _MACOS_FLOOR_SKIP_SAID=1
    fi
    return 0
  fi
  macos_floor >/dev/null || return 1
  [[ -f "$file" ]] || { echo "$file: no such file" >&2; return 1; }
  if command -v otool >/dev/null 2>&1; then
    listing="$(otool -l "$file" 2>/dev/null)" \
      || { echo "otool cannot read $file (are the Xcode command line tools installed? xcode-select --install)" >&2; return 1; }
  elif command -v vtool >/dev/null 2>&1; then
    listing="$(vtool -show-build "$file" 2>/dev/null)" \
      || { echo "vtool cannot read $file: not a Mach-O binary?" >&2; return 1; }
  else
    echo "neither otool nor vtool is on PATH: install the Xcode command line tools (xcode-select --install)" >&2
    return 1
  fi
  # Every macOS minimum the file records, one per slice: LC_BUILD_VERSION's minos for platform macOS
  # (otool prints the platform as 1, vtool as MACOS), or LC_VERSION_MIN_MACOSX's version.
  newest="$(printf '%s\n' "$listing" | awk '
    $1 == "cmd" { cmd = $2; macos = (cmd == "LC_VERSION_MIN_MACOSX"); next }
    cmd == "LC_BUILD_VERSION" && $1 == "platform" { macos = ($2 == "1" || $2 == "MACOS"); next }
    macos && cmd == "LC_BUILD_VERSION" && $1 == "minos" { print $2; macos = 0 }
    macos && cmd == "LC_VERSION_MIN_MACOSX" && $1 == "version" { print $2; macos = 0 }' \
    | awk -F. '{ printf "%05d.%05d.%05d %s\n", $1, $2, $3, $0 }' \
    | sort | tail -n1 | cut -d' ' -f2)"
  [[ -n "$newest" ]] || { echo "$file names no macOS minimum version: not a macOS Mach-O binary?" >&2; return 1; }
  if ! _macos_version_le "$newest" "$MACOS_FLOOR"; then
    echo "$file needs macOS $newest; the limit is $MACOS_FLOOR. Build it with the deployment target of native/cmake/macos-deployment-target.cmake (see scripts/release/macos-floor.sh)." >&2
    return 1
  fi
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  macos_floor
fi
