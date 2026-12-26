# NetBird Community HA

By default, the chart installs two Management replicas, two Signal replicas and one
StatefulSet for the independently addressed Relay pods. Each Relay has its own
Service. Management uses the Combined binary in Management-only mode. The remote Signal,
Relay and STUN addresses disable the embedded instances.

## Configure an installation

Provide an existing PostgreSQL database. The default HA installation also requires an external Redis endpoint. Management uses
the same PostgreSQL DSN for network state, activity, access logs and the
embedded Dex store. Both control-plane workloads use the same Redis endpoint.
Redis needs Lua, Pub/Sub and subscription introspection. Set `topologySpreadPolicy: DoNotSchedule` to require two eligible hosts
for production placement. The default `ScheduleAnyway` allows the one-node
laboratory and can colocate pods when the cluster has insufficient capacity.

Create an existing Kubernetes Secret in the release namespace. Keep its values
outside Helm values and Helm release history. The key names below can be
overridden with `secrets.keys`.

| Default Secret key | Value |
|---|---|
| `postgres-dsn` | PostgreSQL DSN, including the deployment's TLS settings |
| `redis-url` | Shared `redis://` or `rediss://` URL for external Redis |
| `redis-password` | Random password for bundled Redis, at least 32 characters from `A-Z a-z 0-9 . _ ~ -` |
| `store-encryption-key` | Existing database encryption key for in-place migration |
| `session-cookie-key` | Existing embedded IdP session cookie encryption key when migrating |
| `management-wireguard-key` | Dedicated private transport key generated with `wg genkey`, kept stable across HA rollouts |
| `relay-auth-secret` | Shared secret used by Management to sign Relay tokens |

Keep `management.publicURL` and `management.issuer` aligned with the existing
deployment. Set `management.trustedProxyCIDRs` to the addresses or networks of
the ingress that is authorized to supply forwarded client IPs. Configure the
external dashboard against these same endpoints if you use it.

Example values with an existing Traefik ingress and external UDP STUN:

```yaml
secrets:
  existingSecret: netbird-ha-secrets
management:
  publicURL: https://access.example.com
  trustedProxyCIDRs: [10.42.0.0/24]
signal:
  publicURL: https://access.example.com:443
traefik:
  enabled: true
  tlsSecretName: netbird-public-tls
relay:
  instances:
    - publicURL: rels://relay-a.example.com:443
      stunURI: stun:stun-a.example.com:3478
    - publicURL: rels://relay-b.example.com:443
      stunURI: stun:stun-b.example.com:3478
```

With Traefik enabled, install its IngressRoute CRD in advance and provide DNS
and TLS for the Management, Signal and Relay hostnames. Management and Signal
can share an HTTPS origin. Clients in 0.84.1 need an explicit port on their
Signal address. For the default HA profile, set `signal.publicURL` with that
port, for example `https://access.example.com:443`. The singleton profile
fills in the standard port when needed. Traefik uses pod endpoints and h2c backends for
native gRPC, and routes the WebSocket fallback separately. The optional
IngressRoute carries Management API and embedded Dex paths, leaving the
dashboard root to the existing dashboard route.

The Relay StatefulSet upgrades one pod at a time. Clients using a restarting
Relay can reconnect to another advertised address. Preserve the order of Relay
instances when changing values because pod and Service names use the list index.
With `relay.serviceType: LoadBalancer`, point each STUN address at its matching
external UDP Service. Set per-instance `serviceAnnotations` where the load
balancer controller needs a specific address or DNS setting. With ClusterIP, provide a separate reachable STUN service
or UDP proxy. At the TLS-terminating HTTP ingress the chart exposes Relay over
WebSocket. A direct QUIC Relay requires a separate TLS and UDP setup.

```sh
helm lint charts/netbird-ha --strict -f production-values.yaml
helm upgrade --install netbird-ha charts/netbird-ha -n netbird \
  -f production-values.yaml --wait --timeout 15m
```

For an in-place migration, keep the same database, encryption key, issuer and
cookie key. Back up PostgreSQL and capture the current routes and deployment
before moving any traffic. Bring the HA workloads to readiness before routing
traffic to them, and preserve the old deployment and database snapshot for
rollback. Stock Management generates a new transport key on startup. A client
with a cached key must fetch the current key again across the initial cutover.
The [kind lab](../../infrastructure_files/ha-lab/README.md) exercises the
upgrade to 0.86.0-ha and rollback on the same PostgreSQL database. Run it
separately for Community 0.85.2 and 0.86.0. It uses clients on 0.86.0 and
0.85.2 and forces WebSocket for relayed traffic. Go tests cover the QUIC
control stream separately. Rehearse other starting versions before cutover.

## Singleton installation

Use `values-singleton.yaml` for one Management, one Signal, one Relay and one
bundled Redis pod. Signal can start a temporary second pod during a rolling
update. Management and Relay each restart in place. Plan for interruptions
during restarts or node failures. PostgreSQL stays external.

1. Provision PostgreSQL and a default StorageClass, or specify
   `redis.persistence.storageClassName`. Redis uses a separate 8 GiB
   ReadWriteOnce volume. Confirm the provisioner's backup and restore support.
2. Provision the existing Secret through your normal Secret or SOPS workflow.
   Generate a random Redis password with, for example, `openssl rand -hex 32`.
   Management, Signal and Redis read the same Secret key. Keep the password in
   the Secret provider.
3. Set the following values in your installation file. Supply any ingress,
   TLS, and LoadBalancer configuration required by your own endpoints.

```yaml
secrets:
  existingSecret: netbird-secrets
management:
  publicURL: https://access.example.com
relay:
  instances:
    - publicURL: rels://relay.example.com:443
      stunURI: stun:stun.example.com:3478
```

```sh
helm lint ./netbird-ha --strict \
  -f ./netbird-ha/values-singleton.yaml -f deployment-values.yaml
helm upgrade --install nb-ha ./netbird-ha -n netbird \
  -f ./netbird-ha/values-singleton.yaml -f deployment-values.yaml \
  --wait --timeout 20m
```

For the packaged chart, pass the `.tgz` to Helm and the same profile file to
`-f`. The profile is included in the archive and can be extracted without
installing it.

Bundled Redis uses a ClusterIP Service and requires password authentication.
Redis transport is plaintext within the cluster. Use the external Redis mode
with a `rediss://` endpoint when encrypted Redis transport is required. Redis
loads its append-only files from the PVC before its startup probe can pass.
Management and Signal start after an authenticated Redis `PING` succeeds.

The singleton profile defines these memory requests and limits.

| Component | Request | Limit |
|---|---:|---:|
| Management | 128 MiB | 512 MiB |
| Signal | 32 MiB | 128 MiB |
| Relay | 32 MiB | 256 MiB |
| Bundled Redis | 192 MiB | 2560 MiB |

Management has headroom for GeoIP imports and peer state. Size your own
overrides for the number of peers and the traffic the Relay carries.

The bundled Redis inherits the chart's `redis.maxMemory` of `1gb` (1 GiB)
with a `noeviction` policy. A GeoIP refresh keeps the active and staged
database pairs together. The container limit leaves 512 MiB above twice
`redis.maxMemory` to accommodate AOF rewrite copy-on-write, AOF buffers and
allocator overhead. If your deployment needs more Redis capacity, adjust
`redis.maxMemory` and `redis.resources` together in the deployment values passed
after the singleton profile.

Set the volume size before installation. To expand an existing
claim, follow the StorageClass expansion procedure for the PVC and coordinate
any change to the StatefulSet claim template separately. Kubernetes retains
the claim `data-<release>-redis-0` when the pod or StatefulSet is removed.
Use storage snapshots or backups to protect against volume loss.

### Upgrade and rollback

For a chart-only upgrade of existing HA, pass your existing deployment values
without the singleton profile. The chart continues reading `redis-url` from
the existing Secret. You can also keep the existing HA configuration with
`--reuse-values`. When opting into the singleton profile from chart 0.1.1,
pass your deployment values explicitly or use `--reset-then-reuse-values` to
load the new chart defaults before applying the profile.

To use one NetBird replica of each type with external Redis, apply the
singleton profile and set `redis.enabled: false`.

For an in-place switch from HA to bundled Redis, keep the same release name,
namespace, database, keys, issuer, and first Relay address. Back up
PostgreSQL and the previous Redis database. Retain the old Redis endpoint and
`redis-url` for rollback, and add `redis-password` before the upgrade. Plan a
maintenance window. The new Redis starts with its own data. NetBird rebuilds
transient Redis state as connections re-establish and downloads GeoIP if its
snapshot is absent. Existing sessions and tokens backed by Redis can be
interrupted. Verify Management and Signal readiness and existing clients'
ability to reconnect through the retained Relay before ending maintenance.

To return to the previous topology and Redis endpoint, use
`helm history nb-ha -n netbird` to identify the previous revision, then run
`helm rollback nb-ha <revision> -n netbird --wait --timeout 20m`. Recheck
the old endpoint, workload readiness and client reconnects. If a
StatefulSet blocks on an unhealthy pod created by the failed rollout, confirm
the rollback template is applied, then delete that pod so the controller can
recreate it. The bundled Redis claim remains available to a future upgrade
using the same release name and namespace.

A password change requires a coordinated restart because all three workloads
read the credential through environment variables. Update the Secret, restart
Redis and wait for its readiness, then restart Management and Signal. Existing
connections can be interrupted during the rotation.

## Shared geolocation databases

Geolocation is enabled by default. On a cold Redis cache, one Management pod
downloads and validates the GeoLite City MMDB and its matching city catalogue.
Management pods open local readers from that Redis snapshot. A replacement pod can
serve geolocation from a complete snapshot while the HTTPS source is offline.
Existing installations that explicitly set `management.disableGeolocation: true`
can enable it by setting the value to `false`.

Management checks the source every six hours and polls Redis every minute.
A successful update switches each running pod to the matching database pair.
If an update fails, a pod with a loaded snapshot continues serving that
generation. If Redis has no snapshot and the source is unreachable, a new
Management process exits during startup. Its REST and gRPC APIs are unavailable.
A running process keeps serving from its local readers. A new pod also needs
Redis to be reachable even when the snapshot is present.
Allow time on a first installation for the download and SQLite import. With
geolocation enabled, the Management startup probe allows twelve minutes per pod.

Before a rollout, keep any existing Management pods serving traffic. To warm
an empty cache, start one geolocation-enabled Management instance against the
target Redis database with access to the configured source. Wait for its
`/readyz` endpoint and the `activated shared geolocation databases` log entry.
On an existing installation a running geolocation-enabled instance can also
repopulate an emptied cache on its next poll. Check the release with
`redis-cli`, using the same host, authentication, TLS and database settings as
Management:

```sh
source_url=https://pkgs.netbird.io/geolocation-dbs  # Or the configured mirror, without trailing slashes.
source_hash=$(printf '%s' "${source_url%/}" | sha256sum | cut -d' ' -f1)
redis-cli HGET "netbird:ha:v1:geolocation:{${source_hash}}:active" manifest
```

The manifest contains the release date and the digests and sizes of both
databases. Keep the same source URL and Redis database through the rollout.
Enable Redis persistence and retain a tested backup containing the complete
active hash before replacing Redis. When restoring to a new Redis endpoint,
start one Management pod outside the serving pool against it and verify
readiness before switching the control plane to that Redis endpoint.

Budget Redis capacity for the uncompressed MMDB plus the generated SQLite
catalogue, in addition to the other HA data. During refresh Redis holds both
the active and the staging generation. The per-generation limits are 192 MiB
for the MMDB and 128 MiB for SQLite. At those limits, two generations occupy
640 MiB before Redis overhead, replication buffers or persistence overhead.
Use `MEMORY USAGE` on the `netbird:ha:v1:geolocation:*:active` hash to measure
the current generation on your Redis server.

For example, release `20261013` used 69.8 MiB for the active hash on Redis 7.4
(50,883,239 bytes of MMDB and 7,770,112 bytes of SQLite). Two releases of
that size need about 140 MiB for their hashes during refresh. An abandoned
staging generation expires after ten minutes.

When Redis ACLs restrict commands, allow string and hash operations for
`netbird:ha:v1:geolocation:*` (including `HSTRLEN`), Lua scripts, and
`RENAME`, `PEXPIRE`, `PERSIST` and `UNLINK` for publishing generations.

To use a mirror, set `management.geolocationSourceURL` to its HTTPS base URL.
Its paths and SHA256 files must match the NetBird geolocation service. If the
mirror uses a private CA, set `management.geolocationCAConfigMap` to a ConfigMap
of trusted PEM certificates in the release namespace. These certificates join
the Management process's system trust roots. The source URL scopes the Redis
cache, so switching mirrors starts a separate snapshot.

### Upgrading an earlier HA chart with one Deployment per Relay

Stage the new Relay pods before Helm removes the old Deployments. The example
uses release `nb-ha`, namespace `netbird` and two existing Relay addresses.
Use the release's existing values, image credentials and address order. Include
every Relay index when switching Services.

```sh
set -eu
helm template nb-ha charts/netbird-ha -n netbird -f production-values.yaml \
  --show-only templates/relay.yaml | kubectl -n netbird apply --server-side --field-manager=helm -f -
kubectl -n netbird rollout status statefulset/nb-ha-relay --timeout=5m
for i in 0 1; do
  name="nb-ha-relay-$i"
  kubectl -n netbird patch service "$name" --type=json \
    -p="[{\"op\":\"replace\",\"path\":\"/spec/selector\",\"value\":{\"statefulset.kubernetes.io/pod-name\":\"$name\"}}]"
  kubectl -n netbird wait endpointslice -l "kubernetes.io/service-name=$name" \
    --for="jsonpath={.endpoints[?(@.conditions.ready==true)].targetRef.name}=$name" --timeout=90s
done
helm upgrade nb-ha charts/netbird-ha -n netbird -f production-values.yaml --wait
```

During the switch, each Service keeps its external address. Until the final
Helm upgrade, the old Deployments remain available if an address needs to
switch back to its original selector.

Management uses an ordered StatefulSet so the first replica can finish initial
PostgreSQL schema creation before the second starts. Signal uses a rolling
Deployment. Both workloads have an endpoint-drain window. Existing overlay
connections can outlive a control-plane reconnect. The one-node lab does not establish a multi-host recovery time.

## Metrics and pod annotations

By default (`metrics.enabled: true`, `metrics.port: 9090`), the chart declares a
`metrics` container port on the Management, Signal and Relay workloads and emits
standard `prometheus.io/scrape: "true"`, `prometheus.io/port`, and
`prometheus.io/path: "/metrics"` pod annotations for annotation-based scrapers
such as Prometheus or VictoriaMetrics `vmagent`. Set `metrics.enabled: false` to
omit the `prometheus.io/*` annotations while keeping the container port
declared, or override `metrics.port` to change the listening port across all
three components.

Per-component `podAnnotations` maps are supported under
`management.podAnnotations`, `signal.podAnnotations`, `relay.podAnnotations`
and `redis.podAnnotations`. On Management, the chart-computed
`checksum/config` annotation is always preserved. Bundled Redis does not emit
`prometheus.io/*` annotations because it does not serve a Prometheus `/metrics`
endpoint.

## Container release

NetBird HA CI runs Go lint and control-plane tests on Linux. Full CI runs
amd64 image builds and Helm acceptance in parallel with cutover and
active-active acceptance on a separate kind cluster. Release tags also
build and smoke-test arm64 images on a native GitHub runner.

For each release, push the commit with the new chart `appVersion` to its
stable release branch. Wait for the branch push CI to succeed, then tag
that exact commit while the amd64 artifact is available. The artifact is
retained for seven days. The `0.86.0-ha` tag requires `release/0.86` and a
matching chart `appVersion`. Additional HA revisions of upstream 0.86.0
append a revision suffix, for example `0.86.0-ha.2`.

The tag run reuses eligible validation and amd64 images from that exact
release branch push, then publishes a multi-platform OCI index for each
image after the native arm64 checks pass. Without an eligible branch run
and artifact, the tag runs the full checks. If the artifact becomes
unavailable or its integrity or metadata check fails during download and
validation, the tag rebuilds and tests the amd64 candidates before
publication.

- `ghcr.io/therodev-corp/netbird-ha-management`
- `ghcr.io/therodev-corp/netbird-ha-signal`
- `ghcr.io/therodev-corp/netbird-ha-relay`

Use `management.image.digest`, `signal.image.digest` and `relay.image.digest`
to pin the recorded OCI indexes. Chart pulls require package visibility or
an `imagePullSecrets` entry. If publication stops partway through, rerun
failed jobs while the workflow artifacts are retained. The publish job skips
matching indexes and rejects a conflicting digest.

For the local smoke run, build and load the three images into the existing
one-node kind. Use its isolated kubeconfig.

```sh
for component in management signal relay; do
  image="netbird-ha-local/netbird-ha-$component:kind"
  docker buildx build --load --platform linux/amd64 \
    -f infrastructure_files/ha-release/Dockerfile \
    --build-arg "COMPONENT=$component" --tag "$image" .
  kind load docker-image "$image" --name netbird-ha
done
sh infrastructure_files/ha-lab/verify-helm.sh
```
