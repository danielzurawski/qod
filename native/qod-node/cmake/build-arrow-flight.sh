#!/usr/bin/env bash
# Builds what qod-node's exchange links on Linux and macOS (the distributed SELECT engine's Flight exchange):
# Apache Arrow C++ with Flight, static, every dependency of Arrow's own bundled build (gRPC, Protocol
# Buffers, Abseil, c-ares, RE2) built from Arrow's pinned sources, with zlib, LZ4 and ZSTD (bundled, static)
# for Arrow IPC body compression, and OpenSSL, static, which gRPC needs. Installs into <prefix>; qod-node's CMake finds it with -DQOD_NODE_ARROW_HOME=<prefix>.
#
#   build-arrow-flight.sh <prefix>
#
# Run it where the binary is built (Linux CI: inside the manylinux_2_28 container, so that every object links
# against the same glibc floor as qod-node, scripts/release/glibc-floor.sh; macOS: the host or the runner). Each source archive is
# checked against the SHA-256 below; Arrow checks its bundled dependencies' archives against
# cpp/thirdparty/versions.txt. QOD_ARROW_DOWNLOADS names a folder that already holds the two archives
# (no download then). Nothing here is installed outside <prefix> and the build folder beside it.
#
# Every object is compiled with each function and datum in a section of its own, so that the link of a
# qod-node that ships (QOD_NODE_STRIP) keeps only what the binary reaches. On macOS every object is built
# for MACOS_TARGET, the oldest macOS qod-node runs on, and the script fails when an installed library holds
# one built for a later macOS.
set -euo pipefail

prefix="${1:?usage: build-arrow-flight.sh <prefix>}"
# The compiler flags below are split on spaces, so a prefix holding whitespace would break them.
case "$prefix" in
  /*) absolute="$prefix" ;;
  *) absolute="$PWD/$prefix" ;;
esac
if [[ "$absolute" =~ [[:space:]] ]]; then
  echo "build-arrow-flight: the prefix '$absolute' holds whitespace, which the compiler flags cannot carry:" \
    "choose a folder whose path has none" >&2
  exit 1
fi
ARROW_VERSION=26.0.1
ARROW_SHA256=1dd1b6701d9de58a4ed82b107539682f46ef6b9e22747e18e03204125c05a987
OPENSSL_VERSION=3.5.10
OPENSSL_SHA256=809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03
# The minimum macOS of qod-node, which CMakeLists.txt sets too: 11.0 is the official libduckdb's own. Once
# native/cmake/macos-deployment-target.cmake reaches this branch (the fix on main that sets the target for
# every native), read it with scripts/release/macos-floor.sh here and drop this constant.
MACOS_TARGET=11.0
section_flags="-ffunction-sections -fdata-sections"

if ! perl -MIPC::Cmd -MTime::Piece -e 1 2> /dev/null; then
  echo "build-arrow-flight: OpenSSL's build needs the perl modules IPC::Cmd and Time::Piece" \
    "(manylinux_2_28: dnf install -y perl-IPC-Cmd perl-Time-Piece)" >&2
  exit 1
fi
mkdir -p "$prefix"
prefix="$(cd "$prefix" && pwd)"
work="$prefix.build"
rm -rf "$work"
mkdir -p "$work"
downloads="${QOD_ARROW_DOWNLOADS:-$work/downloads}"
mkdir -p "$downloads"
jobs="$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)"
openssl_flags=(-ffunction-sections -fdata-sections)
if [[ "$(uname -s)" == Darwin ]]; then
  # Read by every compiler this build runs, Arrow's bundled dependencies included.
  export MACOSX_DEPLOYMENT_TARGET="$MACOS_TARGET"
  openssl_flags+=("-mmacosx-version-min=$MACOS_TARGET")
fi

sha256_check() {
  if command -v sha256sum > /dev/null; then
    sha256sum -c - > /dev/null
  else
    shasum -a 256 -c - > /dev/null
  fi
}

fetch() {
  local file="$1" url="$2" sha="$3"
  if [[ ! -f "$downloads/$file" ]]; then
    curl -fsSL --retry 3 -o "$downloads/$file" "$url"
  fi
  echo "$sha  $downloads/$file" | sha256_check || {
    echo "build-arrow-flight: $file does not match its SHA-256" >&2
    exit 1
  }
}

fetch "openssl-$OPENSSL_VERSION.tar.gz" \
  "https://github.com/openssl/openssl/releases/download/openssl-$OPENSSL_VERSION/openssl-$OPENSSL_VERSION.tar.gz" \
  "$OPENSSL_SHA256"
fetch "apache-arrow-$ARROW_VERSION.tar.gz" \
  "https://archive.apache.org/dist/arrow/arrow-$ARROW_VERSION/apache-arrow-$ARROW_VERSION.tar.gz" \
  "$ARROW_SHA256"

# OpenSSL: static libraries only, no engines or modules to load at run time, no tests.
tar -xzf "$downloads/openssl-$OPENSSL_VERSION.tar.gz" -C "$work"
(
  cd "$work/openssl-$OPENSSL_VERSION"
  ./Configure no-shared no-tests no-docs no-engine no-module no-apps --prefix="$prefix/openssl" \
    --libdir=lib -fPIC "${openssl_flags[@]}" > "$work/openssl-configure.log"
  make -j"$jobs" > "$work/openssl-build.log"
  make install_sw > "$work/openssl-install.log"
)

# Arrow: the IPC format and Flight, nothing else; no SIMD floor (runtime dispatch only matters for compute,
# which is off), the system allocator (DuckDB's process has its own). _GNU_SOURCE: the bundled uriparser
# calls reallocarray, which glibc 2.28 declares only then (GCC 14 refuses an implicit declaration).
tar -xzf "$downloads/apache-arrow-$ARROW_VERSION.tar.gz" -C "$work"
# Arrow's bundled gRPC (v1.76.0) links upb, which Arrow leaves out of libarrow_bundled_dependencies.a: a static
# consumer then misses every upb symbol gRPC's xDS code uses. Add grpc's upb closure to the archive (protobuf's
# own utf8_range is in it already).
toolchain="$work/apache-arrow-$ARROW_VERSION/cpp/cmake_modules/ThirdpartyToolchain.cmake"
marker='  # Add gRPC libraries to bundled static libs.'
grep -qF "$marker" "$toolchain" || {
  echo "build-arrow-flight: $toolchain no longer holds the line this script patches" >&2
  exit 1
}
UPB_LIBS="upb_json_lib upb_textformat_lib upb_lex_lib upb_reflection_lib upb_mini_descriptor_lib upb_wire_lib \
upb_message_lib upb_mini_table_lib upb_hash_lib upb_base_lib upb_mem_lib" MARKER="$marker" perl -0pi -e '
  my $libs = $ENV{UPB_LIBS};
  my $block = "  foreach(qod_upb $libs)\n    if(NOT TARGET \${qod_upb})\n" .
              "      message(FATAL_ERROR \"bundled gRPC has no target \${qod_upb}\")\n    endif()\n" .
              "    list(APPEND ARROW_BUNDLED_STATIC_LIBS \${qod_upb})\n  endforeach()\n";
  s/\Q$ENV{MARKER}\E/$block$ENV{MARKER}/' "$toolchain"
# Every compile reads the OpenSSL built above ahead of any other on the machine. gRPC takes its include folder
# only from the imported OpenSSL targets, as a system folder, and Apple's clang searches /usr/local/include ahead
# of every system folder named on the command line: on an Intel Mac with Homebrew's OpenSSL there, gRPC compiled
# against that OpenSSL's headers (engines on) and needed ENGINE_ symbols this OpenSSL does not have. A -I folder
# comes ahead of /usr/local/include, CPATH and every system folder. It wins only because CMake, detecting the
# compiler with CMAKE_<LANG>_FLAGS, records this folder as an implicit include folder and so drops the imported
# OpenSSL targets' -isystem duplicate (clang would otherwise drop the -I and keep the folder at the system
# position, behind /usr/local/include): the folder must not be passed through a target too, and the flag must
# stay in CMAKE_<LANG>_FLAGS.
openssl_include="-I$prefix/openssl/include"
# macOS: a newer SDK declares pipe2 for a later macOS than the one this build targets, and the bundled c-ares
# would call it; it falls back to pipe when told the platform lacks it.
platform_flags=()
if [[ "$(uname -s)" == Darwin ]]; then
  platform_flags+=(-DHAVE_PIPE2=0 "-DCMAKE_OSX_DEPLOYMENT_TARGET=$MACOS_TARGET")
fi
cmake -S "$work/apache-arrow-$ARROW_VERSION/cpp" -B "$work/arrow-build" \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_INSTALL_PREFIX="$prefix" \
  -DCMAKE_INSTALL_LIBDIR=lib \
  -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
  -DCMAKE_C_FLAGS="-D_GNU_SOURCE $openssl_include $section_flags" \
  -DCMAKE_CXX_FLAGS="$openssl_include $section_flags" \
  -DARROW_BUILD_SHARED=OFF \
  -DARROW_BUILD_STATIC=ON \
  -DARROW_DEPENDENCY_SOURCE=BUNDLED \
  -DARROW_DEPENDENCY_USE_SHARED=OFF \
  -DARROW_FLIGHT=ON \
  -DARROW_IPC=ON \
  -DARROW_COMPUTE=OFF \
  -DARROW_CSV=OFF \
  -DARROW_JSON=OFF \
  -DARROW_PARQUET=OFF \
  -DARROW_FILESYSTEM=OFF \
  -DARROW_JEMALLOC=OFF \
  -DARROW_MIMALLOC=OFF \
  -DARROW_SIMD_LEVEL=NONE \
  -DARROW_RUNTIME_SIMD_LEVEL=NONE \
  -DARROW_WITH_ZLIB=ON \
  -DARROW_WITH_LZ4=ON \
  -DARROW_WITH_ZSTD=ON \
  -DARROW_OPENSSL_USE_SHARED=OFF \
  -DOPENSSL_ROOT_DIR="$prefix/openssl" \
  -DOPENSSL_USE_STATIC_LIBS=ON \
  ${platform_flags[@]+"${platform_flags[@]}"} \
  > "$work/arrow-configure.log"
cmake --build "$work/arrow-build" -j"$jobs" > "$work/arrow-build.log"
cmake --install "$work/arrow-build" > "$work/arrow-install.log"
# The exchange server sets its receive limit on gRPC's ServerBuilder, through Arrow's builder hook, and Arrow
# installs no gRPC or Abseil header: install those of the gRPC and Abseil it built, Abseil's options.h pinned to
# the ABI it was built with, as Abseil's own install does.
deps="$work/arrow-build/_deps"
for need in "$deps/grpc-src/include/grpcpp/server_builder.h" "$deps/absl-src/absl" \
  "$work/arrow-build/options-pinned.h"; do
  [[ -e "$need" ]] || {
    echo "build-arrow-flight: $need is missing: Arrow's bundled build no longer lays out gRPC and Abseil" \
      "as this script expects" >&2
    exit 1
  }
done
cp -R "$deps/grpc-src/include/." "$prefix/include/"
(
  cd "$deps/absl-src"
  find absl -type f \( -name '*.h' -o -name '*.inc' \) ! -path '*/testdata/*' ! -path '*/copts/*' \
    ! -path absl/base/options.h | while IFS= read -r header; do
    mkdir -p "$prefix/include/$(dirname "$header")"
    cp "$header" "$prefix/include/$header"
  done
)
cp "$work/arrow-build/options-pinned.h" "$prefix/include/absl/base/options.h"
if [[ "$(uname -s)" == Darwin ]]; then
  # The macOS each object needs: LC_BUILD_VERSION's minos, or LC_VERSION_MIN_MACOSX's version.
  needed="$(for library in "$prefix"/lib/*.a "$prefix"/openssl/lib/*.a; do otool -l "$library"; done | awk '
    $1 == "cmd" { cmd = $2; next }
    (cmd == "LC_BUILD_VERSION" && $1 == "minos") || (cmd == "LC_VERSION_MIN_MACOSX" && $1 == "version") { print $2 }' |
    sort -u)"
  [[ -n "$needed" ]] || {
    echo "build-arrow-flight: no installed library names the macOS it needs" >&2
    exit 1
  }
  for version in $needed; do
    newest="$(printf '%s\n%s\n' "$version" "$MACOS_TARGET" | sort -t. -k1,1n -k2,2n -k3,3n | tail -n1)"
    if [[ "$newest" != "$MACOS_TARGET" ]]; then
      echo "build-arrow-flight: an installed library holds objects that need macOS $version, past $MACOS_TARGET" >&2
      exit 1
    fi
  done
fi
# Every OpenSSL symbol the installed libraries need must be one the OpenSSL built here defines: a compile that took
# another OpenSSL's headers needs symbols this one lacks (ENGINE_ ones, as it is built without engines), and only
# the link of qod-node would say so otherwise. nm prints an undefined symbol with no address, a defined one with
# one; macOS names carry a leading underscore.
symbols_of() {
  local which="$1" listing
  shift
  listing="$(nm -g "$@")" || {
    echo "build-arrow-flight: nm failed on $*: cannot check the libraries against OpenSSL" >&2
    return 1
  }
  printf '%s\n' "$listing" | awk -v which="$which" -v strip="$([[ "$(uname -s)" == Darwin ]] && echo 1)" '
    function bare(s) { if (strip && substr(s, 1, 1) == "_") s = substr(s, 2); return s }
    which == "undefined" && NF == 2 && $1 == "U" { print bare($2) }
    which == "defined" && NF == 3 { print bare($3) }' | LC_ALL=C sort -u
}
openssl_defined="$(symbols_of defined "$prefix/openssl/lib/libssl.a" "$prefix/openssl/lib/libcrypto.a")"
arrow_defined="$(symbols_of defined "$prefix"/lib/*.a)"
arrow_undefined="$(symbols_of undefined "$prefix"/lib/*.a)"
for name in openssl_defined arrow_defined arrow_undefined; do
  [[ -n "${!name}" ]] || {
    echo "build-arrow-flight: nm listed no symbols for $name: cannot check the libraries against OpenSSL" >&2
    exit 1
  }
done
openssl_names='^(AES|ASN1|ASYNC|BIO|BN|BUF|CMS|COMP|CONF|CRYPTO|CT|CTLOG|DES|DH|DSA|DTLS|EC|ECDH|ECDSA|ENGINE|ERR'
openssl_names+='|EVP|HMAC|MD5|OBJ|OCSP|OPENSSL|OSSL|PEM|PKCS[0-9]+|RAND|RSA|SCT|SHA1|SHA224|SHA256|SHA384|SHA512'
openssl_names+='|SMIME|SSL|TLS|TS|UI|X509|X509V3|d2i|i2d|i2o|o2i)_'
missing="$(LC_ALL=C comm -23 <(printf '%s\n' "$arrow_undefined") \
  <(printf '%s\n%s\n' "$openssl_defined" "$arrow_defined" | LC_ALL=C sort -u) | grep -E "$openssl_names" || true)"
if [[ -n "$missing" ]]; then
  echo "build-arrow-flight: the installed libraries need OpenSSL symbols the OpenSSL built here does not define" \
    "(a compile read another OpenSSL's headers): $(tr "\n" " " <<< "$missing")" >&2
  exit 1
fi
echo "$ARROW_VERSION openssl-$OPENSSL_VERSION" > "$prefix/VERSION"
rm -rf "$work"
echo "build-arrow-flight: Arrow $ARROW_VERSION with Flight in $prefix"
