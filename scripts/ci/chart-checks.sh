#!/usr/bin/env bash
# chart-checks.sh: render checks for deploy/charts/quack-on-demand, run by
# .github/workflows/helm-chart.yml and runnable on a laptop from the repository root (helm 3, and a
# Python with PyYAML as $PYTHON, python3 by default).
#
# The NetworkPolicies must open, from the manager to the node pods, exactly the port node pods listen
# on (QOD_K8S_QUACK_PORT, from quackNode.port), at the default and at another value (#419). The
# removed networkPolicy.nodePortRange and a QOD_K8S_QUACK_PORT set through env must be refused, and so
# must a quackNode.port of 65535, which leaves no exchange port above it.
#
# The manager must have a startup probe: a single manager opens its port only once its catalogs are
# initialized and its nodes started, and the liveness probe alone would restart it meanwhile.
set -euo pipefail

chart=deploy/charts/quack-on-demand
base=(--set postgres.host=pg --set postgres.user=qod --set admin.password=x
  --set networkPolicy.enabled=true)

helm lint "$chart" "${base[@]}"

# Prints "<configmap port> <nodes ingress port> <manager egress port>" of a render read on stdin.
ports() {
  "${PYTHON:-python3}" -I -c '
import sys, yaml
docs = [d for d in yaml.safe_load_all(sys.stdin) if d]
def one(kind, suffix):
    found = [d for d in docs if d["kind"] == kind and d["metadata"]["name"].endswith(suffix)]
    assert len(found) == 1, (kind, suffix, len(found))
    return found[0]
cm = [d for d in docs if d["kind"] == "ConfigMap" and "QOD_K8S_QUACK_PORT" in (d.get("data") or {})]
assert len(cm) == 1, "QOD_K8S_QUACK_PORT is in no ConfigMap"
nodes = one("NetworkPolicy", "-nodes")["spec"]["ingress"][0]["ports"]
mgr = [r for r in one("NetworkPolicy", "-manager")["spec"]["egress"]
       if any(t.get("podSelector", {}).get("matchLabels") == {"managed-by": "quack-on-demand"}
              for t in r.get("to") or [])]
assert len(mgr) == 1, "no manager egress rule to the node pods"
mgr = mgr[0]["ports"]
for p in nodes + mgr:
    assert "endPort" not in p, "a node rule still opens a range: %r" % p
assert len(nodes) == 1 and len(mgr) == 1
print(cm[0]["data"]["QOD_K8S_QUACK_PORT"], nodes[0]["port"], mgr[0]["port"])
'
}

expect() { # <want> <extra helm args...>
  want=$1
  shift
  got=$(helm template qod "$chart" "${base[@]}" "$@" | ports)
  if [ "$got" != "$want $want $want" ]; then
    echo "FAIL: QOD_K8S_QUACK_PORT, node ingress and manager egress ports: $got (want $want)" >&2
    exit 1
  fi
  echo "ok: node pods on $want, and both NetworkPolicies open $want"
}

refused() { # <message fragment> <extra helm args...>
  fragment=$1
  shift
  if out=$(helm template qod "$chart" "${base[@]}" "$@" 2>&1); then
    echo "FAIL: rendered with $*" >&2
    exit 1
  fi
  if ! grep -qF "$fragment" <<<"$out"; then
    echo "FAIL: refused with $* but without '$fragment':" >&2
    echo "$out" >&2
    exit 1
  fi
  echo "ok: refused $*"
}

# The manager container's startup probe, as "<path> <port> <seconds allowed>", or "none".
startup() { # <want> <extra helm args...>
  want=$1
  shift
  got=$(helm template qod "$chart" "${base[@]}" "$@" | "${PYTHON:-python3}" -I -c '
import sys, yaml
found = [d for d in yaml.safe_load_all(sys.stdin) if d and d["kind"] == "Deployment"]
assert len(found) == 1, len(found)
managers = [c for c in found[0]["spec"]["template"]["spec"]["containers"] if "livenessProbe" in c]
assert len(managers) == 1, len(managers)
p = managers[0].get("startupProbe")
print("none" if p is None else "%s %s %s" % (
    p["httpGet"]["path"], p["httpGet"]["port"], p["periodSeconds"] * p["failureThreshold"]))
')
  if [ "$got" != "$want" ]; then
    echo "FAIL: startup probe with '$*': $got (want $want)" >&2
    exit 1
  fi
  echo "ok: startup probe with '$*': $got"
}

# The manager's readiness probe path.
readiness() { # <want> <extra helm args...>
  want=$1
  shift
  got=$(helm template qod "$chart" "${base[@]}" "$@" | "${PYTHON:-python3}" -I -c '
import sys, yaml
found = [d for d in yaml.safe_load_all(sys.stdin) if d and d["kind"] == "Deployment"]
assert len(found) == 1, len(found)
managers = [c for c in found[0]["spec"]["template"]["spec"]["containers"] if "livenessProbe" in c]
assert len(managers) == 1, len(managers)
print(managers[0]["readinessProbe"]["httpGet"]["path"])
')
  if [ "$got" != "$want" ]; then
    echo "FAIL: readiness probe with '$*': $got (want $want)" >&2
    exit 1
  fi
  echo "ok: readiness probe with '$*': $got"
}

readiness /ready
readiness /ready/nodes --set probes.readiness.path=/ready/nodes
# As with values kept from a release without it (helm upgrade --reuse-values).
readiness /ready --set probes.readiness.path=null
startup "/health rest-ui 1800"
startup "/health rest-ui 3600" --set probes.startup.failureThreshold=720
# As with values kept from a release without it (helm upgrade --reuse-values), and to turn it off.
startup none --set probes.startup=null
expect 8080
expect 9090 --set quackNode.port=9090
refused "networkPolicy.nodePortRange was removed" --set networkPolicy.nodePortRange.from=8080
refused "env.QOD_K8S_QUACK_PORT must stay unset" --set-string env.QOD_K8S_QUACK_PORT=9090
expect 65534 --set quackNode.port=65534
refused "quackNode.port must be a port number from 1 to 65534" --set quackNode.port=65535
refused "quackNode.port must be a port number" --set quackNode.port=70000
refused "quackNode.port must be a port number" --set-string quackNode.port=http
