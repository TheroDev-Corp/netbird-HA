# NetBird Community HA

The chart installs two Management replicas, two Signal replicas and one
StatefulSet for the independently addressed Relay pods. Each Relay has its own
Service. Management uses the Combined binary in Management-only mode. The remote Signal,
Relay and STUN addresses disable the embedded instances.

## Configure an installation

Provide an existing PostgreSQL database and Redis endpoint. Management uses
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
| `redis-url` | Shared `redis://` or `rediss://` URL |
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
can share an HTTPS origin. Traefik uses pod endpoints and h2c backends for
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
The earlier rehearsal covered Community 0.84.1. A deployment starting from
0.83.2 needs its own migration rehearsal before switching production traffic.

### Shared geolocation databases

Geolocation is enabled by default. On a cold Redis cache, one Management pod
downloads and validates the GeoLite City MMDB and its matching city catalogue.
Both pods open local readers from that Redis snapshot. A replacement pod can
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

## Container release

NetBird HA CI runs Go lint and control-plane tests on Linux. Full CI runs
amd64 image builds and Helm acceptance in parallel with cutover and
active-active acceptance on a separate kind cluster. Release tags also
build and smoke-test arm64 images on a native GitHub runner.

For each release, push the commit with the new chart `appVersion` to its
stable release branch. Wait for the branch push CI to succeed, then tag
that exact commit while the amd64 artifact is available. The artifact is
retained for seven days. For example, `0.84.1-ha.2` names HA revision 2 of
NetBird 0.84.1, so it requires `release/0.84` and a matching chart
`appVersion`.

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
