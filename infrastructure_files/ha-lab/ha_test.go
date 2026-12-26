package ha_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/netbirdio/netbird/encryption"
	"github.com/netbirdio/netbird/shared/management/client/rest"
	"github.com/netbirdio/netbird/shared/management/http/api"
	mgmt "github.com/netbirdio/netbird/shared/management/proto"
	signal "github.com/netbirdio/netbird/shared/signal/proto"
)

type fixture struct {
	LegacyRoute        api.Route
	PAT                string
	SetupKey           string
	Peers              map[string]string
	TransportPublicKey string
}

func config(t *testing.T, name string) string {
	t.Helper()
	v := os.Getenv(name)
	require.NotEmpty(t, v, "missing %s", name)
	return v
}

func conn(t *testing.T, endpoint string) *grpc.ClientConn {
	t.Helper()
	c, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func newPeerKey(t *testing.T) wgtypes.Key {
	t.Helper()
	key, err := wgtypes.GeneratePrivateKey()
	require.NoError(t, err)
	return key
}

func publicKey(ctx context.Context, c mgmt.ManagementServiceClient) (wgtypes.Key, error) {
	resp, err := c.GetServerKey(ctx, &mgmt.Empty{})
	if err != nil {
		return wgtypes.Key{}, err
	}
	return wgtypes.ParseKey(resp.GetKey())
}

func enroll(ctx context.Context, c mgmt.ManagementServiceClient, privateKey wgtypes.Key, hostname, setupKey string) error {
	pub, err := publicKey(ctx, c)
	if err != nil {
		return err
	}
	return enrollWithServerKey(ctx, c, pub, privateKey, hostname, setupKey)
}

func enrollWithServerKey(ctx context.Context, c mgmt.ManagementServiceClient, pub, privateKey wgtypes.Key, hostname, setupKey string) error {
	body, err := encryption.EncryptMessage(pub, privateKey, &mgmt.LoginRequest{
		SetupKey: setupKey,
		Meta:     &mgmt.PeerSystemMeta{Hostname: hostname, GoOS: "linux", NetbirdVersion: "0.86.0"},
	})
	if err != nil {
		return err
	}
	_, err = c.Login(ctx, &mgmt.EncryptedMessage{WgPubKey: privateKey.PublicKey().String(), Body: body})
	return err
}

func createKey(t *testing.T, ctx context.Context, c *rest.Client, kind string) string {
	t.Helper()
	key, err := c.SetupKeys.Create(ctx, api.PostApiSetupKeysJSONRequestBody{
		Name: "ha-kind-" + kind, Type: kind, ExpiresIn: 3600, AutoGroups: []string{},
	})
	require.NoError(t, err)
	return key.Key
}

func peerIdentity(t *testing.T, ctx context.Context, c *rest.Client, hostname string) string {
	t.Helper()
	peers, err := c.Peers.List(ctx)
	require.NoError(t, err)
	for _, peer := range peers {
		if peer.Hostname == hostname {
			return peer.Id + "/" + peer.Ip
		}
	}
	t.Fatalf("peer %s missing from Management API", hostname)
	return ""
}

func TestManagementInPlace(t *testing.T) {
	stage := os.Getenv("NB_HA_STAGE")
	if stage == "" {
		t.Skip("run through infrastructure_files/ha-lab/verify-kind.sh")
	}
	ctx, stop := context.WithTimeout(t.Context(), 45*time.Second)
	defer stop()
	a := mgmt.NewManagementServiceClient(conn(t, config(t, "NB_HA_MANAGEMENT_A")))
	stable := config(t, "NB_HA_HTTP")
	edge := mgmt.NewManagementServiceClient(conn(t, config(t, "NB_HA_EDGE")))
	instance := rest.NewWithOptions(rest.WithManagementURL(stable)).Instance
	if stage == "seed" || stage == "rollback" {
		stockKey, err := publicKey(ctx, a)
		require.NoError(t, err, "direct stock Management gRPC during %s", stage)
		// Traefik tracks management-api and management-grpc EndpointSlices independently.
		started := time.Now()
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			probeCtx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			key, err := publicKey(probeCtx, edge)
			if assert.NoError(collect, err) {
				assert.Equal(collect, stockKey, key)
			}
			status, err := instance.GetStatus(probeCtx)
			if assert.NoError(collect, err) {
				assert.Equal(collect, stage == "seed", status.SetupRequired, "unexpected stock setup state")
			}
		}, 10*time.Second, 200*time.Millisecond, "Traefik must serve stock Management during %s", stage)
		t.Logf("stock Management gRPC and HTTP reached through Traefik after %s during %s", time.Since(started).Round(time.Millisecond), stage)
	} else {
		_, err := publicKey(ctx, edge)
		require.NoError(t, err, "Management gRPC through Traefik")
	}
	path := config(t, "NB_HA_FIXTURE")
	data := fixture{Peers: make(map[string]string)}
	if stage == "seed" {
		create, days := true, 1
		result, err := instance.Setup(ctx, api.PostApiSetupJSONRequestBody{
			Email: labEmail, Password: labPassword, Name: "Local HA test", CreatePat: &create, PatExpireIn: &days,
		})
		require.NoError(t, err)
		require.NotNil(t, result.PersonalAccessToken)
		data.PAT = *result.PersonalAccessToken
	} else {
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, &data))
	}
	apiClient := rest.New(stable, data.PAT)
	if stage == "active" || stage == "post-rollout" || stage == "rollback" {
		route, err := apiClient.Routes.Get(ctx, data.LegacyRoute.Id)
		require.NoError(t, err)
		require.Equal(t, data.LegacyRoute, *route, "stock default route changed during %s", stage)
	}
	switch stage {
	case "seed":
		data.SetupKey = createKey(t, ctx, apiClient, "reusable")
		require.NoError(t, enroll(ctx, a, newPeerKey(t), "ha-stock-peer", data.SetupKey))
		data.Peers["ha-stock-peer"] = peerIdentity(t, ctx, apiClient, "ha-stock-peer")
		data.LegacyRoute = seedLegacyRoute(t, ctx, apiClient)
	case "active":
		b := mgmt.NewManagementServiceClient(conn(t, config(t, "NB_HA_MANAGEMENT_B")))
		keyA, err := publicKey(ctx, a)
		require.NoError(t, err)
		keyB, err := publicKey(ctx, b)
		require.NoError(t, err)
		require.Equal(t, keyA, keyB, "Management pods must advertise the same transport key")
		data.TransportPublicKey = keyA.String()
		require.NoError(t, enrollWithServerKey(ctx, b, keyA, newPeerKey(t), "ha-cross-pod-enrollment", data.SetupKey))
		t.Log("fresh Login on B decrypted a request encrypted with the server key advertised by A")
		for hostname, identity := range data.Peers {
			require.Equal(t, identity, peerIdentity(t, ctx, apiClient, hostname))
		}
		testPolicyFanout(t, ctx, a, b, rest.New("http://"+config(t, "NB_HA_MANAGEMENT_A"), data.PAT), data.SetupKey)
		data.Peers["ha-active-target"] = peerIdentity(t, ctx, apiClient, "ha-active-target")

		key := createKey(t, ctx, apiClient, "one-off")
		aKey, bKey := newPeerKey(t), newPeerKey(t)
		start := make(chan struct{})
		outcomes := make(chan error, 2)
		go func() { <-start; outcomes <- enroll(ctx, a, aKey, "ha-key-a", key) }()
		go func() { <-start; outcomes <- enroll(ctx, b, bKey, "ha-key-b", key) }()
		close(start)
		successes := 0
		for range 2 {
			if err := <-outcomes; err == nil {
				successes++
			}
		}
		require.Equal(t, 1, successes, "one-off key must have exactly one successful registration")
	case "degraded":
		started := time.Now()
		key, err := publicKey(ctx, edge)
		require.NoError(t, err, "GetServerKey through Traefik after scale-down")
		t.Logf("degraded GetServerKey completed in %s", time.Since(started))
		require.NoError(t, enrollWithServerKey(ctx, edge, key, newPeerKey(t), "ha-during-disruption", data.SetupKey),
			"Login through Traefik after scale-down")
		t.Log("fresh GetServerKey and Login RPCs succeeded through the stable endpoint with one replica")
		return
	case "post-rollout", "rollback":
		if stage == "post-rollout" {
			key, err := publicKey(ctx, a)
			require.NoError(t, err)
			require.Equal(t, data.TransportPublicKey, key.String(), "Management transport identity changed across the HA rollout")
		}
		for hostname, identity := range data.Peers {
			require.Equal(t, identity, peerIdentity(t, ctx, apiClient, hostname))
		}
		require.NoError(t, enroll(ctx, edge, newPeerKey(t), "ha-"+stage+"-peer", data.SetupKey))
		return
	default:
		t.Fatalf("unknown NB_HA_STAGE %q", stage)
	}
	out, err := json.Marshal(data)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, out, 0600))
}

func testPolicyFanout(t *testing.T, ctx context.Context, a, b mgmt.ManagementServiceClient, apiClient *rest.Client, setupKey string) {
	t.Helper()
	watcher, target := newPeerKey(t), newPeerKey(t)
	ephemeral := true
	watcherKey, err := apiClient.SetupKeys.Create(ctx, api.PostApiSetupKeysJSONRequestBody{
		Name: "ha-kind-ephemeral", Type: "one-off", ExpiresIn: 3600, AutoGroups: []string{}, Ephemeral: &ephemeral,
	})
	require.NoError(t, err)
	require.NoError(t, enroll(ctx, a, watcher, "ha-active-watcher", watcherKey.Key))
	require.NoError(t, enroll(ctx, b, target, "ha-active-target", setupKey))

	bCtx, closeB := context.WithCancel(ctx)
	defer closeB()
	serverKey, stream := openSync(t, bCtx, b, watcher, "ha-active-watcher")

	targetKey := target.PublicKey().String()
	current := readSync(t, stream, serverKey, watcher)
	require.True(t, includesPeer(current, targetKey), "default policy must allow the target")
	policies, err := apiClient.Policies.List(ctx)
	require.NoError(t, err)
	require.Len(t, policies, 1, "lab account must contain only the default policy")
	require.NotNil(t, policies[0].Id)
	all, err := apiClient.Groups.GetByName(ctx, "All")
	require.NoError(t, err)
	ids := []string{all.Id}
	policy := api.PolicyCreate{
		Name: policies[0].Name,
		Rules: []api.PolicyRuleUpdate{{
			Name: "All peers", Enabled: true, Action: "accept", Protocol: "all",
			Bidirectional: true, Sources: &ids, Destinations: &ids,
		}},
	}
	change := func(enabled bool) {
		t.Helper()
		policy.Enabled = enabled
		_, err := apiClient.Policies.Update(ctx, *policies[0].Id, policy)
		require.NoError(t, err)
		for {
			next := readSync(t, stream, serverKey, watcher)
			if next != nil && next.GetSerial() > current.GetSerial() && includesPeer(next, targetKey) == enabled {
				current = next
				return
			}
		}
	}
	change(false)
	t.Log("ACL revoked on A and observed by the stream on B")

	// Reject every publisher while keeping readers and cache commands working.
	// PostgreSQL serial reconciliation must deliver this second change without Pub/Sub.
	r := redis.NewClient(&redis.Options{Addr: config(t, "NB_HA_REDIS")})
	t.Cleanup(func() { _ = r.Close() })
	require.NoError(t, r.Do(ctx, "ACL", "SETUSER", "default", "-publish").Err())
	t.Cleanup(func() {
		revert, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := r.Do(revert, "ACL", "SETUSER", "default", "+publish").Err(); err != nil {
			t.Errorf("restore Redis PUBLISH after simulated delivery loss: %v", err)
		}
	})
	change(true)
	t.Log("ACL restored on B by PostgreSQL reconciliation with Pub/Sub publishing disabled")

	// Opening a newer stream on A supersedes B. Ending B must not mark the peer
	// offline in the shared liveness table.
	_, newer := openSync(t, ctx, a, watcher, "ha-active-watcher")
	_, err = newer.Recv()
	require.NoError(t, err)
	for {
		if _, err := stream.Recv(); err != nil {
			require.ErrorIs(t, err, io.EOF, "B must fence the old stream without client cancellation")
			break
		}
	}

	// With Redis publishing still denied, delete a peer on A that has its Sync
	// stream on B. The last response must clear the map before server EOF.
	const removedHost = "ha-deleted-while-connected"
	removed := newPeerKey(t)
	require.NoError(t, enroll(ctx, a, removed, removedHost, setupKey))
	deletedServerKey, deleted := openSync(t, ctx, b, removed, removedHost)
	message, err := deleted.Recv()
	require.NoError(t, err)
	initial := new(mgmt.SyncResponse)
	require.NoError(t, encryption.DecryptMessage(deletedServerKey, removed, message.GetBody(), initial))
	require.NotEmpty(t, initial.GetNetworkMap().GetRemotePeers())
	peersOnA, err := apiClient.Peers.List(ctx, rest.PeerNameFilter(removedHost))
	require.NoError(t, err)
	require.Len(t, peersOnA, 1)
	require.NoError(t, apiClient.Peers.Delete(ctx, peersOnA[0].Id))
	var last *mgmt.SyncResponse
	for {
		message, err = deleted.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		last = new(mgmt.SyncResponse)
		require.NoError(t, encryption.DecryptMessage(deletedServerKey, removed, message.GetBody(), last))
	}
	require.NotNil(t, last, "deleting a remote stream must deliver a terminal response")
	require.True(t, last.GetNetworkMap().GetRemotePeersIsEmpty())
	require.True(t, last.GetNetworkMap().GetFirewallRulesIsEmpty())
	require.Greater(t, last.GetNetworkMap().GetSerial(), initial.GetNetworkMap().GetSerial())
	t.Log("peer deleted on A received a terminal empty map and EOF on B with Pub/Sub publishing disabled")
	peers, err := apiClient.Peers.List(ctx)
	require.NoError(t, err)
	for _, peer := range peers {
		if peer.Hostname == "ha-active-watcher" {
			require.True(t, peer.Ephemeral, "watcher must exercise ephemeral peer handoff")
			require.True(t, peer.Connected, "closing the old Management stream must not mark the peer offline")
			return
		}
	}
	t.Fatal("Management watcher missing after cross-pod reconnect")
}

func includesPeer(network *mgmt.NetworkMap, id string) bool {
	for _, p := range network.GetRemotePeers() {
		if p.GetWgPubKey() == id {
			return true
		}
	}
	return false
}

func TestSignalAcrossPods(t *testing.T) {
	if os.Getenv("NB_HA_STAGE") != "active" {
		t.Skip("Signal pod pair is required")
	}
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()
	a := signal.NewSignalExchangeClient(conn(t, config(t, "NB_HA_SIGNAL_A")))
	b := signal.NewSignalExchangeClient(conn(t, config(t, "NB_HA_SIGNAL_B")))
	edge := signal.NewSignalExchangeClient(conn(t, config(t, "NB_HA_SIGNAL_EDGE")))
	sender := newPeerKey(t).PublicKey().String()
	target := newPeerKey(t).PublicKey().String()
	register := func(client signal.SignalExchangeClient, key string) (signal.SignalExchange_ConnectStreamClient, context.CancelFunc) {
		t.Helper()
		streamCtx, cancel := context.WithCancel(metadata.AppendToOutgoingContext(ctx, signal.HeaderId, key))
		t.Cleanup(cancel)
		stream, err := client.ConnectStream(streamCtx)
		require.NoError(t, err)
		header, err := stream.Header()
		require.NoError(t, err)
		require.Equal(t, []string{"1"}, header.Get(signal.HeaderRegistered))
		return stream, cancel
	}
	_, _ = register(a, sender)
	old, cancelOld := register(b, target)
	_, err := a.Send(ctx, &signal.EncryptedMessage{Key: sender, RemoteKey: target, Body: []byte("cross-pod")})
	require.NoError(t, err)
	msg, err := old.Recv()
	require.NoError(t, err)
	require.Equal(t, "cross-pod", string(msg.GetBody()))

	current, _ := register(a, target)
	cancelOld()
	_, err = old.Recv()
	require.Error(t, err)
	_, err = b.Send(ctx, &signal.EncryptedMessage{Key: sender, RemoteKey: target, Body: []byte("replacement")})
	require.NoError(t, err)
	msg, err = current.Recv()
	require.NoError(t, err)
	require.Equal(t, "replacement", string(msg.GetBody()))

	_, err = edge.Send(ctx, &signal.EncryptedMessage{Key: sender, RemoteKey: target, Body: []byte("via-traefik")})
	require.NoError(t, err)
	msg, err = current.Recv()
	require.NoError(t, err)
	require.Equal(t, "via-traefik", string(msg.GetBody()))
}

func openSync(t *testing.T, streamCtx context.Context, c mgmt.ManagementServiceClient, privateKey wgtypes.Key, hostname string) (wgtypes.Key, mgmt.ManagementService_SyncClient) {
	t.Helper()
	serverKey, err := publicKey(streamCtx, c)
	require.NoError(t, err)
	req, err := encryption.EncryptMessage(serverKey, privateKey, &mgmt.SyncRequest{
		Meta: &mgmt.PeerSystemMeta{Hostname: hostname, GoOS: "linux", NetbirdVersion: "0.86.0"},
	})
	require.NoError(t, err)
	stream, err := c.Sync(streamCtx, &mgmt.EncryptedMessage{WgPubKey: privateKey.PublicKey().String(), Body: req})
	require.NoError(t, err)
	return serverKey, stream
}

func readSync(t *testing.T, stream mgmt.ManagementService_SyncClient, serverKey, watcher wgtypes.Key) *mgmt.NetworkMap {
	t.Helper()
	msg, err := stream.Recv()
	require.NoError(t, err)
	response := new(mgmt.SyncResponse)
	require.NoError(t, encryption.DecryptMessage(serverKey, watcher, msg.GetBody(), response))
	return response.GetNetworkMap()
}
