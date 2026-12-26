package ha_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"

	"github.com/netbirdio/netbird/shared/management/client/rest"
	"github.com/netbirdio/netbird/shared/management/http/api"
	mgmt "github.com/netbirdio/netbird/shared/management/proto"
)

func seedLegacyRoute(t *testing.T, ctx context.Context, c *rest.Client) api.Route {
	t.Helper()
	peers, err := c.Peers.List(ctx, rest.PeerNameFilter("ha-stock-peer"))
	require.NoError(t, err)
	require.Len(t, peers, 1)
	// Keep the stock default route away from the real tunnel probes.
	group, err := c.Groups.Create(ctx, api.GroupRequest{Name: "ha-legacy-clients", Peers: &[]string{}})
	require.NoError(t, err)
	prefix := "0.0.0.0/0"
	route, err := c.Routes.Create(ctx, api.RouteRequest{
		NetworkId: "ha-legacy", Network: &prefix, Peer: &peers[0].Id, Groups: []string{group.Id},
		Enabled: true, Masquerade: true, Metric: 100,
	})
	require.NoError(t, err)
	require.NotEmpty(t, route.Id)
	return *route
}

// The REST client supplies authentication but has no typed exit node methods.
func exitRequest(t *testing.T, ctx context.Context, c *rest.Client, method, path string, req *api.ExitNodeRequest) api.ExitNode {
	t.Helper()
	var body io.Reader
	if req != nil {
		raw, err := json.Marshal(req)
		require.NoError(t, err)
		body = bytes.NewReader(raw)
	}
	resp, err := c.NewRequest(ctx, method, path, body, nil)
	require.NoError(t, err)
	defer resp.Body.Close()
	var node api.ExitNode
	if method != http.MethodDelete {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&node))
		require.NotEmpty(t, node.Id)
	}
	return node
}

// TestExitNodesAcrossManagementPods checks what a connected source receives on B after writes on A.
func TestExitNodesAcrossManagementPods(t *testing.T) {
	if os.Getenv("NB_HA_STAGE") != "active" {
		t.Skip("requires two Management pods")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	raw, err := os.ReadFile(config(t, "NB_HA_FIXTURE"))
	require.NoError(t, err)
	var data fixture
	require.NoError(t, json.Unmarshal(raw, &data))
	addrA, addrB := config(t, "NB_HA_MANAGEMENT_A"), config(t, "NB_HA_MANAGEMENT_B")
	a, b := rest.New("http://"+addrA, data.PAT), rest.New("http://"+addrB, data.PAT)
	login := mgmt.NewManagementServiceClient(conn(t, addrA))
	register := func(host string) (wgtypes.Key, string) {
		t.Helper()
		key := newPeerKey(t)
		require.NoError(t, enroll(ctx, login, key, host, data.SetupKey))
		peers, err := b.Peers.List(ctx, rest.PeerNameFilter(host))
		require.NoError(t, err)
		require.Len(t, peers, 1)
		return key, peers[0].Id
	}
	primary, primaryID := register("ha-exit-primary")
	backup, backupID := register("ha-exit-backup")
	source, sourceID := register("ha-exit-client")
	group, err := a.Groups.Create(ctx, api.GroupRequest{Name: "ha-exit-clients", Peers: &[]string{sourceID}})
	require.NoError(t, err)
	req := api.ExitNodeRequest{Name: "ha-exit", Enabled: true, Peers: []api.ExitNodePeer{
		{PeerId: primaryID, Metric: 100, Enabled: true},
		{PeerId: backupID, Metric: 200, Enabled: true},
	}}
	node := exitRequest(t, ctx, a, http.MethodPost, "/api/exit-nodes", &req)
	path := "/api/exit-nodes/" + node.Id
	stored := exitRequest(t, ctx, b, http.MethodGet, path, nil)
	require.Equal(t, node.Id, stored.Id)
	require.ElementsMatch(t, req.Peers, stored.Peers)
	server, stream := openSync(t, ctx, mgmt.NewManagementServiceClient(conn(t, addrB)), source, "ha-exit-client")
	routes := func(n *mgmt.NetworkMap) map[string]int64 {
		got := make(map[string]int64)
		for _, r := range n.GetRoutes() {
			if r.GetNetwork() == "0.0.0.0/0" {
				require.Equal(t, req.Name, r.GetNetID())
				require.True(t, r.GetMasquerade())
				got[r.GetPeer()] = r.GetMetric()
			}
		}
		return got
	}
	initial := readSync(t, stream, server, source)
	require.NotNil(t, initial)
	require.Empty(t, routes(initial), "no exit access before the policy")
	serial := initial.GetSerial()
	awaitRoutes := func(reason string, want map[string]int64) {
		t.Helper()
		t.Log(reason)
		for {
			next := readSync(t, stream, server, source)
			if next.GetSerial() > serial && maps.Equal(routes(next), want) {
				serial = next.GetSerial()
				return
			}
		}
	}
	both := map[string]int64{primary.PublicKey().String(): 100, backup.PublicKey().String(): 200}
	policy := api.PolicyUpdate{Name: "ha-exit-access", Enabled: true, Rules: []api.PolicyRuleUpdate{{
		Name: "ha-exit-access", Enabled: true, Action: "accept", Protocol: "all",
		Sources: &[]string{group.Id}, DestinationResource: &api.Resource{Id: node.Id, Type: api.ResourceTypeExitNode},
	}}}
	created, err := a.Policies.Create(ctx, policy)
	require.NoError(t, err)
	require.NotNil(t, created.Id)
	awaitRoutes("grant both routers with distinct priorities", both)
	policy.Enabled = false
	_, err = a.Policies.Update(ctx, *created.Id, api.PolicyCreate(policy))
	require.NoError(t, err)
	awaitRoutes("revoke access by disabling the policy", nil)
	policy.Enabled = true
	_, err = a.Policies.Update(ctx, *created.Id, api.PolicyCreate(policy))
	require.NoError(t, err)
	awaitRoutes("restore policy access", both)

	setMembers := func(ids []string) {
		t.Helper()
		_, err := a.Groups.Update(ctx, group.Id, api.GroupRequest{Name: group.Name, Peers: &ids})
		require.NoError(t, err)
	}
	setMembers([]string{})
	awaitRoutes("revoke access by removing the source", nil)
	setMembers([]string{sourceID})
	awaitRoutes("restore source membership", both)
	req.Peers[0].Enabled = false
	exitRequest(t, ctx, a, http.MethodPut, path, &req)
	awaitRoutes("withdraw the primary and retain the backup", map[string]int64{backup.PublicKey().String(): 200})
	exitRequest(t, ctx, a, http.MethodDelete, path, nil)
	awaitRoutes("withdraw the remaining route on delete", nil)
	_, err = b.Policies.Get(ctx, *created.Id)
	require.True(t, rest.IsNotFound(err), "dependent policy should disappear on B, got %v", err)
	resp, err := b.NewRequest(ctx, http.MethodGet, path, nil, nil)
	if resp != nil {
		defer resp.Body.Close()
	}
	require.True(t, rest.IsNotFound(err), "deleted exit node should disappear on B, got %v", err)
}
