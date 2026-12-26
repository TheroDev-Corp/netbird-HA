# Community HA laboratory

The laboratory uses a single existing kind cluster named `netbird-ha`. Its
workloads use the `netbird-ha-lab` namespace and synthetic credentials.
Traefik watches EndpointSlice changes in that namespace and keeps the same
entrypoint while Management or Signal pods are replaced. Build the
four Linux binaries once with a low Go parallelism, then use Docker only to
package the binaries. The verifier runs the tests serially.

```sh
export KUBECONFIG=/path/to/your/kind-netbird-ha-kubeconfig
export GOMAXPROCS=2
sh infrastructure_files/ha-lab/build-local.sh
kind load docker-image netbird-ha-local:lab --name netbird-ha
sh infrastructure_files/ha-lab/verify-kind.sh
```

Use a fresh lab namespace for a full rehearsal. The rehearsal registers peers
on Community 0.85.2, starts two HA Management replicas on the same PostgreSQL
database, then returns to Community. It checks Signal across different pods,
ACL changes and connected-peer deletion across Management pods, and automatic
fencing of a superseded ephemeral peer stream across replicas.
It also checks OAuth with PKCE, cross-replica Bearer token use and
concurrent use of a one-off setup key. A fresh peer gets
a tunnel with one Management and one Signal replica available. Established TCP
streams are checked during rollouts over both the direct and relayed paths.
Client A and the fresh peer run 0.86.0. Client B stays on 0.85.2 to check
mixed-version connectivity. The lab records peer IDs and IPs before switching
Management, then checks them again after rollout and rollback.
The relayed test pins WebSocket (`NB_RELAY_TRANSPORT=ws`). It does not test QUIC.

For a second rehearsal in a fresh lab namespace, run
`NB_HA_STOCK_VERSION=0.86.0 sh infrastructure_files/ha-lab/verify-kind.sh`.
Each run uses its selected stock image for both seed and rollback. It creates
a legacy default route on stock and verifies its contents during HA, after
rollout and on the original stock version with the same database.

The exit node test writes through Management A and reads through B. A live
Sync stream on B checks route metrics, policy and group membership changes,
withdrawal of the preferred router and removal of the exit node. The test
checks that the dependent policy disappears. It verifies control-plane route
distribution only. It does not send internet traffic through an exit peer.

The Redis test runs two in-process stores for MCP grant consumption and Proxy
one-time token consumption against the same lab Redis. The Management fan-out
test gates its PostgreSQL polling ticks to verify Redis delivery and
subscription recovery independently.

## HA configuration

- Signal instances use `NB_SIGNAL_REDIS_ADDRESS` with the same Redis endpoint.
  The endpoint must support Redis Lua and Pub/Sub. A Signal replica advertises
  readiness at `/readyz` when its instance inbox is subscribed.
- Management instances use `NB_MANAGEMENT_HA_ENABLED=true` with
  `NB_CACHE_REDIS_ADDRESS` and the same writable PostgreSQL database for the
  network state. Configure the auth and activity stores in PostgreSQL as well.
  Management readiness requires PostgreSQL and the replica's Redis subscription.
  PostgreSQL reconciliation continues when Redis delivery is interrupted.
  Distribute one dedicated private WireGuard key to all Management replicas via
  `NB_MANAGEMENT_HA_WIREGUARD_KEY`. Generate it with `wg genkey` and store it as a
  deployment secret. Keep this key stable across HA rollouts so a request
  encrypted with the key advertised by one replica can be decrypted by another.
  Stock Management generates a new process key on startup. Clients must
  fetch the advertised key again if they cached it across the initial cutover.
- Share the store encryption key, IdP session cookie key, issuer, and any
  configured peer-auth signing key across Management instances. Preserve the
  values already in use for an in-place migration.
- Advertise one Signal URL through an HTTP/2-capable load balancer. Give each
  external Relay its own advertised address. A Management or Signal rollout
  should leave the Relay processes running.
- Reserve a private Redis endpoint for NetBird, with transport security and
  credentials on a shared network. The Redis server is trusted to carry
  coordination events. Use a single logical endpoint, including during
  provider-side failover.

The one-node topology verifies pod behavior. Host failure, the public ingress,
and independent PostgreSQL and Redis failover require separate failure domains.
The Management session generation is based on the replica's clock. Synchronize
replica clocks before a multi-host rollout and verify a peer can reconnect to a
different host after failure; the one-node lab shares a single clock.
