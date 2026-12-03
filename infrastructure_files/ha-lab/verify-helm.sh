#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."
lab=infrastructure_files/ha-lab
namespace=netbird-ha-lab
chart=charts/netbird-ha
: "${KUBECONFIG:?set KUBECONFIG to the isolated local kind kubeconfig}"
test "$(kubectl config current-context)" = kind-netbird-ha
test "$(kubectl get nodes -o name)" = node/netbird-ha-control-plane

tmp=$(mktemp -d)
forward_pid=
owns_namespace=false
stop_forward() {
    if [ -n "$forward_pid" ]; then
        kill "$forward_pid" 2>/dev/null || true
        wait "$forward_pid" 2>/dev/null || true
        forward_pid=
    fi
}
cleanup() {
    stop_forward
    if "$owns_namespace"; then
        kubectl delete namespace "$namespace" --timeout=90s
    fi
    rm -f "$tmp"/forward.log "$tmp"/request "$tmp"/key-* "$tmp"/postgres-dsn \
        "$tmp"/redis-url "$tmp"/store-encryption-key "$tmp"/session-cookie-key \
        "$tmp"/management-wireguard-key "$tmp"/relay-auth-secret
    rmdir "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
k() { kubectl -n "$namespace" "$@"; }

forward() {
    stop_forward
    : >"$tmp/forward.log"
    kubectl -n "$namespace" port-forward --address 127.0.0.1 "pod/$1" ":$2" >"$tmp/forward.log" 2>&1 &
    forward_pid=$!
    for _ in $(seq 1 50); do
        port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9][0-9]*\) ->.*/\1/p' "$tmp/forward.log")
        if [ -n "$port" ]; then
            return
        fi
        if ! kill -0 "$forward_pid" 2>/dev/null; then break; fi
        sleep 0.1
    done
    cat "$tmp/forward.log" >&2
    exit 1
}

check_release() {
    for component in management signal; do
        pods=$(k get pods -l "app.kubernetes.io/instance=nb-ha,app.kubernetes.io/component=$component" \
            -o json | python3 -c '
import json, sys
for pod in json.load(sys.stdin)["items"]:
    meta = pod["metadata"]
    if not meta.get("deletionTimestamp") and any(
        c["type"] == "Ready" and c["status"] == "True"
        for c in pod.get("status", {}).get("conditions", [])
    ):
        print(meta["name"])
')
        set -- $pods
        test "$#" -eq 2
        if [ "$component" = management ]; then backend_port=8080; else backend_port=10000; fi
        index=0
        for pod in "$@"; do
            forward "$pod" "$backend_port"
            curl --fail --silent --show-error --max-time 5 "http://127.0.0.1:$port/readyz" >/dev/null
            if [ "$component" = management ]; then
                curl --fail --silent --show-error --max-time 5 --http2-prior-knowledge \
                    -H 'content-type: application/grpc' -H 'te: trailers' --data-binary "@$tmp/request" \
                    "http://127.0.0.1:$port/management.ManagementService/GetServerKey" |
                python3 -c '
import base64, sys
response = sys.stdin.buffer.read()
assert len(response) >= 51 and response[0] == 0
assert response[5:7] == bytes([10, 44])
key = response[7:51]
assert len(base64.b64decode(key, validate=True)) == 32
sys.stdout.buffer.write(key)
' >"$tmp/key-$index"
            fi
            index=$((index + 1))
        done
        stop_forward
    done
    cmp "$tmp/key-0" "$tmp/key-1"
    k rollout status statefulset/nb-ha-relay --timeout=90s
    for index in 0 1; do
        test "$(k get endpointslice -l "kubernetes.io/service-name=nb-ha-relay-$index" \
            -o jsonpath='{range .items[*].endpoints[?(@.conditions.ready==true)]}{.targetRef.name}{end}')" = "nb-ha-relay-$index"
    done
}

helm lint "$chart" --strict -f "$lab/helm-values.yaml"
kubectl create namespace "$namespace"
owns_namespace=true
k apply -f "$lab/dependencies.yaml"
k rollout status deployment/postgres --timeout=120s
k rollout status deployment/redis --timeout=120s
for instance in postgres redis; do
    resolved=false
    for _ in $(seq 1 30); do
        if k exec deployment/postgres -- timeout 3 nslookup "$instance.$namespace.svc.cluster.local." >/dev/null 2>&1; then
            resolved=true
            break
        fi
        sleep 1
    done
    if ! "$resolved"; then
        echo "Lab endpoint $instance could not be resolved from inside kind" >&2
        exit 1
    fi
done
umask 077
python3 - "$tmp" <<'PY'
import base64
from pathlib import Path
import secrets
import sys

directory = Path(sys.argv[1])
key = bytearray(secrets.token_bytes(32))
key[0] &= 248
key[31] &= 127
key[31] |= 64
values = {
    "postgres-dsn": b"host=postgres.netbird-ha-lab.svc.cluster.local port=5432 user=netbird password=local-ha-fixture dbname=netbird sslmode=disable",
    "redis-url": b"redis://redis.netbird-ha-lab.svc.cluster.local:6379",
    "store-encryption-key": base64.b64encode(secrets.token_bytes(32)),
    "session-cookie-key": base64.b64encode(secrets.token_bytes(32)),
    "management-wireguard-key": base64.b64encode(key),
    "relay-auth-secret": secrets.token_hex(32).encode(),
    "request": bytes(5),
}
for name, value in values.items():
    (directory / name).write_bytes(value)
PY
k create secret generic helm-lab-secrets \
    --from-file=postgres-dsn="$tmp/postgres-dsn" --from-file=redis-url="$tmp/redis-url" \
    --from-file=store-encryption-key="$tmp/store-encryption-key" \
    --from-file=session-cookie-key="$tmp/session-cookie-key" \
    --from-file=management-wireguard-key="$tmp/management-wireguard-key" \
    --from-file=relay-auth-secret="$tmp/relay-auth-secret"

helm upgrade --install nb-ha "$chart" -n "$namespace" -f "$lab/helm-values.yaml" --wait --timeout 4m
check_release
forward nb-ha-management-0 8080
setup_a="127.0.0.1:$port"
(
    forward_pid=
    trap stop_forward EXIT
    forward nb-ha-management-1 8080
    setup_b="127.0.0.1:$port"
    (
        forward_pid=
        trap stop_forward EXIT
        pg_pod=$(k get pods -l app=postgres -o jsonpath='{.items[0].metadata.name}')
        forward "$pg_pod" 5432
        NB_HA_STAGE=fresh-setup NB_HA_MANAGEMENT_A="$setup_a" NB_HA_MANAGEMENT_B="$setup_b" \
            NB_HA_SETUP_POSTGRES="127.0.0.1:$port" \
            go test -p "${GOMAXPROCS:-2}" -count=1 -v -run '^TestFreshSetupAcrossManagementPods$' "./$lab"
    )
)
stop_forward
cp "$tmp/key-0" "$tmp/key-original"
echo "Installed two Management, two Signal and two independently addressed Relay pods"

# Observe every status transition from this resource version, including during Helm's wait.
relay_version=$(k get statefulset nb-ha-relay -o jsonpath='{.metadata.resourceVersion}')
old_uids=$(k get pods -l app.kubernetes.io/component=relay -o jsonpath='{.items[*].metadata.uid}')
helm upgrade nb-ha "$chart" -n "$namespace" -f "$lab/helm-values.yaml" \
    --set management.drainSeconds=6 --set signal.drainSeconds=6 --set relay.image.pullPolicy=IfNotPresent --wait --timeout 4m
k rollout status statefulset/nb-ha-management --timeout=90s
k rollout status deployment/nb-ha-signal --timeout=90s
check_release
relay_version_path="/apis/apps/v1/namespaces/$namespace/statefulsets?watch=1&fieldSelector=metadata.name%3Dnb-ha-relay&resourceVersion=$relay_version&timeoutSeconds=2"
k get --raw "$relay_version_path" | python3 -c '
import json, sys
counts = [json.loads(line)["object"]["status"].get("readyReplicas", 0) for line in sys.stdin if line.strip()]
assert counts and min(counts) == 1 and counts[-1] == 2, counts
'
new_uids=$(k get pods -l app.kubernetes.io/component=relay -o jsonpath='{.items[*].metadata.uid}')
for uid in $old_uids; do
    case " $new_uids " in *" $uid "*) echo "Relay pod was not replaced" >&2; exit 1 ;; esac
done
cmp "$tmp/key-original" "$tmp/key-0"
echo "Helm rolling upgrade preserved the shared Management transport key"
helm uninstall nb-ha -n "$namespace" --wait --timeout 2m
