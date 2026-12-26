#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."
lab=infrastructure_files/ha-lab
namespace=netbird-ha-lab
stock_version=${NB_HA_STOCK_VERSION:-0.85.2}
case "$stock_version" in
    0.85.2|0.86.0) ;;
    *) echo 'Expected NB_HA_STOCK_VERSION=0.85.2 or 0.86.0' >&2; exit 1 ;;
esac
stock_image="ghcr.io/netbirdio/netbird-server:$stock_version"
: "${KUBECONFIG:?set KUBECONFIG to the isolated local kind kubeconfig}"
test "$(kubectl config current-context)" = kind-netbird-ha || {
    echo 'Expected the isolated kind-netbird-ha context' >&2
    exit 1
}
[ "$(kubectl get nodes --no-headers | wc -l)" -eq 1 ] || {
    echo 'Expected one node for this lab' >&2
    exit 1
}
kubectl get node netbird-ha-control-plane >/dev/null

tmp=$(mktemp -d)
pids=
probe_pid=
cleanup_forwards() {
    if [ -n "$probe_pid" ]; then
        kill "$probe_pid" 2>/dev/null || true
        wait "$probe_pid" 2>/dev/null || true
        probe_pid=
    fi
    for pid in $pids; do
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    pids=
}
cleanup() {
    cleanup_forwards
    rm -f "$tmp"/*.log "$tmp/fixture.json" "$tmp/setup-key" "$tmp/transport-key"
    rmdir "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
k() { kubectl -n "$namespace" "$@"; }

forward() {
    port_file="$tmp/$1.log"
    : >"$port_file"
    kubectl -n "$namespace" port-forward --address 127.0.0.1 "$2" ":$3" >"$port_file" 2>&1 &
    pid=$!
    pids="$pids $pid"
    for _ in $(seq 1 50); do
        port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9][0-9]*\) ->.*/\1/p' "$port_file")
        if [ -n "$port" ]; then
            export "$1=127.0.0.1:$port"
            return
        fi
        if ! kill -0 "$pid" 2>/dev/null; then break; fi
        sleep 0.1
    done
    cat "$port_file" >&2
    exit 1
}

run_stage() {
    NB_HA_STAGE=$1 NB_HA_HTTP="http://$NB_HA_EDGE" NB_HA_FIXTURE="$tmp/fixture.json" \
        go test -p "${GOMAXPROCS:-2}" -count=1 -v "./$lab"
}

verify_fresh_tunnel() {
    target=$1
    component=$2
    if [ "$component" = relay ]; then
        k scale statefulset/relay --replicas=1
        k wait --for=delete pod/relay-1 --timeout=90s
    else
        k scale statefulset/management statefulset/signal --replicas=1
        k wait --for=delete pod/management-1 pod/signal-1 --timeout=90s
        forward NB_HA_EDGE deployment/edge 8080
        export NB_HA_MANAGEMENT_A="$NB_HA_EDGE"
        if ! run_stage degraded; then
            k get endpointslice -l kubernetes.io/service-name=management-grpc -o wide >&2 || true
            k logs deployment/edge --since=90s | grep -E '/management.ManagementService/(GetServerKey|Login) ' >&2 || true
            return 1
        fi
    fi

    k get deployment/client-a -o json | python3 -c '
import json, sys
template = json.load(sys.stdin)["spec"]["template"]["spec"]
template["hostname"] = "client-fresh"
print(json.dumps({"apiVersion":"v1", "kind":"Pod", "metadata":{"name":"client-fresh"}, "spec":template}))
' | k apply -f -
    k wait --for=condition=Ready pod/client-fresh --timeout=90s
    fresh_marker=/tmp/ha-fresh-tunnel-done
    k exec pod/client-fresh -c probe -- touch "$fresh_marker"
    # A released peer can spend 30s dialing a lost relay before retrying.
    started=$(date +%s)
    deadline=$((started + 90))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        if k exec pod/client-fresh -c probe -- /usr/local/bin/dataplane watch "$target:18080" "$fresh_marker"; then
            echo "Fresh NetBird peer reached $target:18080 in $(($(date +%s) - started))s during $component disruption"
            k delete pod/client-fresh --timeout=75s
            if [ "$component" = relay ]; then
                k scale statefulset/relay --replicas=2
                k rollout status statefulset/relay --timeout=120s
                return
            fi
            k scale statefulset/management statefulset/signal --replicas=2
            k rollout status statefulset/management --timeout=120s
            k rollout status statefulset/signal --timeout=120s
            return
        fi
        sleep 1
    done
    k exec pod/client-fresh -c peer -- netbird status --detail || true
    k exec deployment/client-b -c peer -- netbird status --detail || true
    echo 'Fresh NetBird peer could not establish a tunnel during replica disruption' >&2
    exit 1
}

run_tunnel() {
    force=$1
    expected=$2
    k set env deployment/client-a deployment/client-b --containers=peer "NB_FORCE_RELAY=$force"
    k rollout status deployment/client-a --timeout=120s
    k rollout status deployment/client-b --timeout=120s
    target=
    for _ in $(seq 1 50); do
        target=$(k exec deployment/client-b -c peer -- netbird status --ipv4 2>/dev/null || true)
        if [ -n "$target" ] && k exec deployment/client-a -c peer -- netbird status --json 2>/dev/null |
            python3 -c 'import json,sys; p=[p for p in json.load(sys.stdin)["peers"]["details"] if p["netbirdIp"]==sys.argv[1] and p["status"]=="Connected" and p["connectionType"]==sys.argv[2]]; sys.exit(not p)' "$target" "$expected" 2>/dev/null; then
            break
        fi
        target=
        sleep 2
    done
    if [ -z "$target" ]; then
        k exec deployment/client-a -c peer -- netbird status --detail || true
        k exec deployment/client-b -c peer -- netbird status --detail || true
        echo "Could not establish $expected tunnel" >&2
        exit 1
    fi

    logs="$tmp/tunnel-$expected.log"
    marker="/tmp/ha-rollout-$expected-done"
    kubectl -n "$namespace" exec deployment/client-a -c probe -- /usr/local/bin/dataplane watch "$target:18080" "$marker" >"$logs" 2>&1 &
    probe_pid=$!
    for _ in $(seq 1 50); do
        if grep -q '^sample=' "$logs"; then break; fi
        if ! kill -0 "$probe_pid" 2>/dev/null; then break; fi
        sleep 0.1
    done
    if ! grep -q '^sample=' "$logs"; then
        cat "$logs" >&2
        echo "Probe did not establish its $expected TCP stream" >&2
        exit 1
    fi

    if [ "$expected" = P2P ]; then
        verify_fresh_tunnel "$target" control-plane
    fi
    k rollout restart statefulset/management statefulset/signal
    for resource in statefulset/management statefulset/signal; do
        k rollout status "$resource" --timeout=120s
    done
    k exec deployment/client-a -c probe -- touch "$marker"
    result=0
    wait "$probe_pid" || result=$?
    probe_pid=
    if [ "$result" -ne 0 ]; then
        cat "$logs" >&2
        exit "$result"
    fi
    echo "$expected TCP stayed open during rollout ($(grep -c '^sample=' "$logs") heartbeats)"
    if [ "$expected" = Relayed ]; then
        verify_fresh_tunnel "$target" relay
    fi
}

umask 077
python3 -c 'import base64, secrets, sys; key=bytearray(secrets.token_bytes(32)); key[0]&=248; key[31]&=127; key[31]|=64; sys.stdout.buffer.write(base64.b64encode(key))' >"$tmp/transport-key"
k apply -f "$lab/dependencies.yaml"
k create secret generic lab-management --from-file=transportKey="$tmp/transport-key"
k rollout status deployment/postgres --timeout=180s
k rollout status deployment/redis --timeout=180s
k apply -f "$lab/control-plane.yaml" -f "$lab/edge.yaml"
for resource in deployment/edge statefulset/signal statefulset/relay; do
    k rollout status "$resource" --timeout=180s
done
echo "Seeding with $stock_image"
if [ "$stock_version" = 0.85.2 ]; then
    # kubectl set image --local emits nothing when the image is unchanged.
    k apply -f "$lab/stock.yaml"
else
    k set image --local -f "$lab/stock.yaml" "management=$stock_image" -o yaml | k apply -f -
fi
k rollout status deployment/stock --timeout=180s
forward NB_HA_MANAGEMENT_A deployment/stock 8080
forward NB_HA_EDGE deployment/edge 8080
run_stage seed
cleanup_forwards

k scale deployment/stock --replicas=0
k wait --for=delete pod -l slot=stock --timeout=45s
k scale statefulset/management --replicas=2
k rollout status statefulset/management --timeout=180s
umask 077
python3 -c 'import json,sys; sys.stdout.write(json.load(open(sys.argv[1]))["SetupKey"])' "$tmp/fixture.json" >"$tmp/setup-key"
k create secret generic lab-setup --from-file=setupKey="$tmp/setup-key"
k apply -f "$lab/peers.yaml"
run_tunnel false P2P
run_tunnel true Relayed
k scale deployment/client-a deployment/client-b --replicas=0
cleanup_forwards
forward NB_HA_EDGE deployment/edge 8080
forward NB_HA_MANAGEMENT_A pod/management-0 8080
forward NB_HA_MANAGEMENT_B pod/management-1 8080
forward NB_HA_SIGNAL_A pod/signal-0 10000
forward NB_HA_SIGNAL_B pod/signal-1 10000
forward NB_HA_SIGNAL_EDGE deployment/edge 10000
forward NB_HA_REDIS service/redis 6379
NB_TEST_REDIS_ADDRESS="redis://$NB_HA_REDIS" go test -p "${GOMAXPROCS:-2}" -count=1 -v -run 'Test(RedisMapInvalidationAndSubscriptionRecovery|NewManagementStreamReconcilesIndependently)$' ./management/internals/controllers/network_map/controller
go test -p "${GOMAXPROCS:-2}" -count=1 -v -run TestHAChannelOverflowFencesOnlySaturatedStream ./management/internals/controllers/network_map/update_channel
NB_TEST_REDIS_ADDRESS="redis://$NB_HA_REDIS" go test -p "${GOMAXPROCS:-2}" -count=1 -run TestRedisSignalAcrossInstances ./signal/server
NB_TEST_REDIS_ADDRESS="redis://$NB_HA_REDIS" go test -p "${GOMAXPROCS:-2}" -count=1 -run TestOneTimeTokenConsumedOnceAcrossStores ./management/internals/shared/grpc
NB_TEST_REDIS_ADDRESS="redis://$NB_HA_REDIS" go test -p "${GOMAXPROCS:-2}" -count=1 -run TestRedisGrantAcrossManagementInstances ./management/internals/modules/mcpapi
run_stage active
cleanup_forwards

k rollout restart statefulset/management statefulset/signal
for resource in statefulset/management statefulset/signal; do
    k rollout status "$resource" --timeout=180s
done
forward NB_HA_EDGE deployment/edge 8080
forward NB_HA_MANAGEMENT_A pod/management-0 8080
run_stage post-rollout
cleanup_forwards

k scale statefulset/management --replicas=0
k wait --for=delete pod -l app=management --timeout=60s
echo "Rolling back to $stock_image on the same PostgreSQL database"
k scale deployment/stock --replicas=1
k rollout status deployment/stock --timeout=180s
forward NB_HA_EDGE deployment/edge 8080
forward NB_HA_MANAGEMENT_A deployment/stock 8080
run_stage rollback
