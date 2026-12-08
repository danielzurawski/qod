# shellcheck shell=bash
#
# Reads and checks the build marker compiled into a qod-node binary (kBuildInfo in
# native/qod-node/src/build_info.cpp, values supplied by native/qod-node/CMakeLists.txt):
#
#   qod-node-build-info:protocol=1;duckdb=v2.0.0;duckdb_source=<id>;exchange=<true|false>
#
# exchange says whether the binary serves the distributed engine's Flight exchange (built with
# QOD_NODE_EXCHANGE): every Linux and macOS binary must, the Windows one cannot.
#
# CI builds the binaries (qod-node.yml) and git tracks none, so the marker is what ties a binary to the
# checkout that bundles it. The manager runs the same check at boot by running the binary
# (QodNodeBinary.check); this one reads the files without running them, so it works for every
# platform on any host.
#
# Sourced by release-lib.sh (verify_qod_node_binaries, which stage-qod-node-binaries.sh runs), by
# scripts/run-jar.sh's host build and by the macOS legs of qod-node.yml. Needs grep and sed, and python3
# for the macOS minimum; expects the repo root as the current directory.

# The platforms the manager jar and the qod wheel bundle a qod-node for (build.sbt). Windows is a
# release asset.
QOD_NODE_UNIX_PLATFORMS=(linux-x86_64 linux-aarch64 osx-aarch64)

# The node protocol the sources compile in (QodNodeBinarySpec pins QodNodeBinary.Protocol to it).
qod_node_pin_protocol() {
  sed -nE 's/^set\(QOD_NODE_PROTOCOL ([0-9]+)\).*/\1/p' native/qod-node/CMakeLists.txt
}

# The DuckDB release every qod-node of this build links, as its marker spells it: v<x.y.z> of
# Versions.duckdb.
qod_node_pin_duckdb() {
  local v
  v="$(sed -nE 's/^ *val duckdb *= *"([0-9]+\.[0-9]+\.[0-9]+)[^"]*".*/\1/p' project/Versions.scala)"
  [[ -n "$v" ]] && echo "v$v"
}

# qod_node_build_marker <file> - prints the marker, or nothing when the binary has none. The literal
# is plain ASCII in every format (ELF .rodata, Mach-O __cstring, PE .rdata).
qod_node_build_marker() {
  LC_ALL=C grep -a -o 'qod-node-build-info:[ -~]*' "$1" 2>/dev/null | head -n1
}

# qod_node_check_marker <file> [<exchange>] - prints the binary's DuckDB source id when its marker
# matches the pin (node protocol, DuckDB release) and, given <exchange> (true or false), says it serves
# the exchange or not; else says why on stderr and returns 1.
qod_node_check_marker() {
  local file="$1" exchange="${2:-}" protocol duckdb marker
  protocol="$(qod_node_pin_protocol)"
  duckdb="$(qod_node_pin_duckdb)"
  [[ -n "$protocol" && -n "$duckdb" ]] \
    || { echo "cannot read the qod-node pin (QOD_NODE_PROTOCOL in native/qod-node/CMakeLists.txt, Versions.duckdb in project/Versions.scala)" >&2; return 1; }
  marker="$(qod_node_build_marker "$file")"
  if [[ ! "$marker" =~ ^qod-node-build-info:protocol=([0-9]+)\;duckdb=(v[0-9.]+)\;duckdb_source=([0-9a-f]+)\;exchange=(true|false)$ ]]; then
    echo "$file has no qod-node build marker" >&2
    return 1
  fi
  if [[ -n "$exchange" && "${BASH_REMATCH[4]}" != "$exchange" ]]; then
    echo "$file says exchange=${BASH_REMATCH[4]}; its platform's qod-node says exchange=$exchange (Linux and macOS: built with -DQOD_NODE_EXCHANGE=ON, see native/qod-node/cmake/build-arrow-flight.sh; Windows: without)." >&2
    return 1
  fi
  if [[ "${BASH_REMATCH[1]}" != "$protocol" || "${BASH_REMATCH[2]}" != "$duckdb" ]]; then
    echo "$file is built for node protocol ${BASH_REMATCH[1]} and DuckDB ${BASH_REMATCH[2]}; the pin is protocol $protocol, DuckDB $duckdb: it is not this checkout's build (get this commit's from CI with scripts/dev/fetch-qod-node-binaries.sh, or build it with cmake)." >&2
    return 1
  fi
  echo "${BASH_REMATCH[3]}"
}

# The oldest macOS a qod-node runs on: the official libduckdb's own minimum, the deployment target
# native/qod-node/CMakeLists.txt and cmake/build-arrow-flight.sh build qod-node, Arrow and OpenSSL for.
# Once native/cmake/macos-deployment-target.cmake (starlake-ai/qod#404, on main) reaches this branch, read
# the target with scripts/release/macos-floor.sh's macos_floor instead of this constant.
QOD_NODE_MACOS_TARGET=11.0

# qod_node_macos_floor_check <file> - silent when no slice of the Mach-O <file> needs a macOS newer than
# QOD_NODE_MACOS_TARGET, else says why on stderr and returns 1. It reads the load commands itself
# (LC_BUILD_VERSION's minos for macOS, LC_VERSION_MIN_MACOSX's version) rather than with otool, which
# only macOS has, so it binds on the Linux runners that stage the binaries too.
qod_node_macos_floor_check() {
  python3 -I - "$1" "$QOD_NODE_MACOS_TARGET" <<'PY'
import struct, sys

path, target = sys.argv[1], sys.argv[2]
data = open(path, "rb").read()


def slices():
    if data[:4] in (b"\xca\xfe\xba\xbe", b"\xca\xfe\xba\xbf"):  # universal: big-endian fat header
        wide = data[3] == 0xBF
        count = struct.unpack_from(">I", data, 4)[0]
        for i in range(count):
            if wide:
                offset = struct.unpack_from(">Q", data, 8 + i * 32 + 8)[0]
            else:
                offset = struct.unpack_from(">I", data, 8 + i * 20 + 8)[0]
            yield offset
    else:
        yield 0


def minimums(at):
    magic = struct.unpack_from("<I", data, at)[0]
    if magic not in (0xFEEDFACE, 0xFEEDFACF):
        return
    ncmds = struct.unpack_from("<I", data, at + 16)[0]
    cursor = at + (32 if magic == 0xFEEDFACF else 28)
    for _ in range(ncmds):
        cmd, size = struct.unpack_from("<II", data, cursor)
        if cmd == 0x32 and struct.unpack_from("<I", data, cursor + 8)[0] == 1:  # LC_BUILD_VERSION, macOS
            yield struct.unpack_from("<I", data, cursor + 12)[0]
        elif cmd == 0x24:  # LC_VERSION_MIN_MACOSX
            yield struct.unpack_from("<I", data, cursor + 8)[0]
        cursor += size


try:
    found = [v for at in slices() for v in minimums(at)]
except (struct.error, OSError):
    found = []
if not found:
    sys.exit(f"{path} names no macOS minimum version: not a macOS Mach-O binary?")
newest = max(found)
text = f"{newest >> 16}.{(newest >> 8) & 0xFF}" + (f".{newest & 0xFF}" if newest & 0xFF else "")
limit = tuple(int(p) for p in target.split(".")) + (0, 0)
if (newest >> 16, (newest >> 8) & 0xFF, newest & 0xFF) > limit[:3]:
    sys.exit(f"{path} needs macOS {text}; qod-node must run on macOS {target}: build it for that deployment "
             f"target (native/qod-node/CMakeLists.txt, native/qod-node/cmake/build-arrow-flight.sh).")
PY
}
