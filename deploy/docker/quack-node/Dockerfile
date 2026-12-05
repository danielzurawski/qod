# syntax=docker/dockerfile:1.7
#
# Image for one Quack node pod (the data plane that the manager spawns via
# KubernetesQuackBackend). Runs the project's spawn-quack-node.sh, the same boot script
# LocalQuackBackend uses, which starts qod-node (native/qod-node: CI's binary of this checkout,
# staged under native/qod-node/binaries before the build, linked against the release libduckdb
# installed beside it). Env-var contract:
#
#   QOD_NODE_PORT            - set by the manager's pod template
#   QOD_SECRETS_DIR          - read-only Secret volume: token, pgPassword, encryptionKey,
#                              federation / object-store SQL, object-store credentials
#                              (one file per key; never env vars)
#   pgHost / pgPort / pgUser / dbName / schemaName / dataPath
#                            - merged from defaultMetastore + spec.metastore
#   QOD_S3_ENDPOINT / _REGION / _URL_STYLE / _USE_SSL - optional object-store settings
#   QOD_AZURE_ACCOUNT_NAME / QOD_AZURE_CREDENTIAL_CHAIN - optional Azure credential chain
#                              (with workload identity the webhook adds AZURE_* and a token mount)
#   HTTP_PROXY / HTTPS_PROXY           - optional egress proxy
#
# The DuckDB CLI only serves the build: it pre-installs the node's extensions. The image ships
# libduckdb and qod-node, no CLI.
#
# Build: docker build -t starlakeai/quack-on-demand-node:local -f deploy/docker/quack-node/Dockerfile .

FROM debian:bookworm-slim AS duckdb

ARG TARGETARCH
ARG DUCKDB_VERSION=2.0.1
# The node protocol of this build (QOD_NODE_PROTOCOL in native/qod-node/CMakeLists.txt, which
# QodNodeBinarySpec pins): a staged qod-node of another protocol fails the build. Pods never pass
# through the manager's QodNodeBinary check, so this is theirs.
ARG QOD_NODE_PROTOCOL=14

RUN <<EOF
set -eu
apt-get update
apt-get install -y --no-install-recommends ca-certificates curl
rm -rf /var/lib/apt/lists/*
EOF

# The release CLI (build only) and shared library (linux-amd64 / linux-arm64), and the staged
# qod-node of the target architecture as /opt/qod-node/bin/qod-node: its rpath finds libduckdb in
# /opt/qod-node/lib. Git tracks no qod-node binary, so the whole native/qod-node directory is copied
# and a missing binary is named below rather than failing the COPY.
COPY native/qod-node/ /tmp/qod-node-src/
RUN <<EOF
set -eu
case "${TARGETARCH:-$(dpkg --print-architecture)}" in
  amd64) ARCH=linux-amd64; PLATFORM=linux-x86_64 ;;
  arm64) ARCH=linux-arm64; PLATFORM=linux-aarch64 ;;
  *) echo "unsupported architecture" >&2; exit 1 ;;
esac
base="https://github.com/duckdb/duckdb/releases/download/v${DUCKDB_VERSION}"
mkdir -p /opt/qod-node/bin /opt/qod-node/lib /tmp/libs
# The sha256 of each DuckDB release asset this image downloads, one line per <version>/<asset>.
# They must equal _DUCKDB_SHA256 in cli/src/qod_cli/launcher.py (scripts/release/release_manifest.py
# --check-pins refuses a difference), and a DUCKDB_VERSION with no line here fails the build.
duckdb_sha256() {
  case "$1" in
    2.0.1/duckdb-cli-linux-amd64.tar.gz) echo b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca ;;
    2.0.1/duckdb-cli-linux-arm64.tar.gz) echo 84e37891fcc45c887e30220f51a4914995cd8174139e87f8efd311ac83c956a7 ;;
    2.0.1/duckdb-shared-libs-linux-amd64.tar.gz) echo e25502612fed533a243b61f23a2a574daad030e7e88906222a5f0ab30d06769e ;;
    2.0.1/duckdb-shared-libs-linux-arm64.tar.gz) echo 811e8b4d0226f5e531f583aadc798070ffb33b350e3823be563a2ebeb2c68593 ;;
  esac
}
# Downloads one release asset to a file and checks its sha256 before anything unpacks it.
fetch_duckdb() {
  digest="$(duckdb_sha256 "${DUCKDB_VERSION}/$1")"
  if [ -z "$digest" ]; then
    echo "no pinned sha256 for $1 of DuckDB ${DUCKDB_VERSION}: add it to duckdb_sha256 in this Dockerfile and to _DUCKDB_SHA256 in cli/src/qod_cli/launcher.py" >&2
    exit 1
  fi
  curl -fsSL --retry 5 --retry-all-errors --retry-delay 5 "$base/$1" -o "$2"
  echo "$digest  $2" | sha256sum -c -
}
fetch_duckdb "duckdb-cli-${ARCH}.tar.gz" /tmp/cli.tar.gz
fetch_duckdb "duckdb-shared-libs-${ARCH}.tar.gz" /tmp/libs.tar.gz
tar -xzf /tmp/cli.tar.gz -C /usr/local/bin duckdb
tar -xzf /tmp/libs.tar.gz -C /tmp/libs
cp /tmp/libs/libduckdb.so /opt/qod-node/lib/
test -f "/tmp/qod-node-src/binaries/$PLATFORM/qod-node" \
  || { echo "no qod-node for $PLATFORM under native/qod-node/binaries: stage CI's before building (scripts/release/stage-qod-node-binaries.sh in a workflow, scripts/dev/fetch-qod-node-binaries.sh in a checkout)" >&2; exit 1; }
install -m 0755 "/tmp/qod-node-src/binaries/$PLATFORM/qod-node" /opt/qod-node/bin/qod-node
# The binary must start against this libduckdb, and be built for it and for this node protocol.
/opt/qod-node/bin/qod-node --build-info
/opt/qod-node/bin/qod-node --build-info | grep -q "qod-node-build-info:protocol=${QOD_NODE_PROTOCOL};duckdb=v${DUCKDB_VERSION};" \
  || { echo "the staged qod-node is not node protocol ${QOD_NODE_PROTOCOL}: stage the binaries of this commit (scripts/dev/fetch-qod-node-binaries.sh)" >&2; exit 1; }
# Every pod serves the distributed engine's exchange beside quack (QOD_EXCHANGE_PORT, set by the manager).
/opt/qod-node/bin/qod-node --build-info | grep -q ';exchange=true' \
  || { echo "the staged qod-node does not serve the exchange: stage CI's binaries of this commit (scripts/dev/fetch-qod-node-binaries.sh)" >&2; exit 1; }
# Pre-install every extension a node's init SQL INSTALLs, since the pod's root filesystem is
# read-only and may have no outbound network: ducklake, postgres, quack, httpfs and aws; avro, which
# the spawn script INSTALLs at every node start; azure for an Azure data path; iceberg (with avro)
# for an iceberg_rest source and mysql for a mysql source. One statement per line: the CLI skips the
# rest of a line after a failing statement. The check below fails the build on a missing one.
mkdir -p /opt/duckdb-extensions
HOME=/opt/duckdb-extensions duckdb <<'SQL'
INSTALL ducklake;
INSTALL postgres;
INSTALL quack;
INSTALL httpfs;
INSTALL aws;
INSTALL avro;
INSTALL azure;
INSTALL iceberg;
INSTALL mysql;
SQL
installed="$(HOME=/opt/duckdb-extensions duckdb -noheader -list -c "SELECT extension_name FROM duckdb_extensions() WHERE installed AND install_mode <> 'STATICALLY_LINKED' ORDER BY 1")"
for e in avro aws azure ducklake httpfs iceberg mysql_scanner postgres_scanner quack; do
  echo "$installed" | grep -qx "$e" || { echo "extension $e is not installed" >&2; exit 1; }
done
chmod -R a+rX /opt/duckdb-extensions
EOF

FROM debian:bookworm-slim

RUN <<EOF
set -eu
apt-get update
apt-get install -y --no-install-recommends \
  ca-certificates bash postgresql-client tini
rm -rf /var/lib/apt/lists/*
EOF

COPY --from=duckdb /opt/qod-node /opt/qod-node
COPY --from=duckdb /opt/duckdb-extensions /opt/duckdb-extensions
ENV QOD_NODE_BIN=/opt/qod-node/bin/qod-node

# The local spawn script is the single source of truth across local + K8s.
COPY scripts/spawn-quack-node.sh           /app/scripts/spawn-quack-node.sh
COPY deploy/docker/quack-node/entrypoint.sh       /usr/local/bin/quack-entrypoint
RUN chmod +x /app/scripts/spawn-quack-node.sh /usr/local/bin/quack-entrypoint

# Non-root with a writable HOME for DuckDB's extension cache. Re-use the
# pre-installed extension directory. Pre-create the default data path
# (matches values.yaml storage.dataPath = /var/quack/ducklake) so the
# spawn script's `mkdir -p` doesn't hit Permission denied at boot.
RUN useradd --create-home --shell /bin/bash --uid 1000 quack \
 && chown -R quack:quack /opt/duckdb-extensions \
 && install -d -o quack -g quack -m 0755 /var/quack /var/quack/ducklake
ENV HOME=/home/quack
USER quack
WORKDIR /home/quack
# Symlink the pre-installed extensions into the per-user .duckdb so qod-node
# finds them without re-downloading.
RUN ln -sfn /opt/duckdb-extensions/.duckdb /home/quack/.duckdb || true

EXPOSE 8080

# tini reaps zombie children + propagates SIGTERM cleanly to the spawn script, which stops
# qod-node.
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/quack-entrypoint"]
