package ha_test

import (
	"context"
	"encoding/json"
	"github.com/google/uuid"
	"os"
	"testing"
	"time"

	"github.com/netbirdio/netbird/shared/management/client/rest"
	"github.com/netbirdio/netbird/shared/management/http/api"
	mgmt "github.com/netbirdio/netbird/shared/management/proto"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

func TestProxyMappingAcrossManagementPods(t *testing.T) {
	if os.Getenv("NB_HA_STAGE") != "active" {
		t.Skip("two Management pods are required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	raw, err := os.ReadFile(config(t, "NB_HA_FIXTURE"))
	require.NoError(t, err)
	var data fixture
	require.NoError(t, json.Unmarshal(raw, &data))
	a := rest.New("http://"+config(t, "NB_HA_MANAGEMENT_A"), data.PAT)
	token, err := a.ReverseProxyTokens.Create(ctx, api.ProxyTokenRequest{Name: "ha-proxy"})
	require.NoError(t, err)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		require.NoError(t, a.ReverseProxyTokens.Delete(cleanup, token.Id))
	}()
	streamCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token.PlainToken)
	cluster := "proxy-" + uuid.NewString() + ".ha.test"
	request := &mgmt.GetMappingUpdateRequest{ProxyId: uuid.NewString(), Address: cluster}
	stream, err := mgmt.NewProxyServiceClient(conn(t, config(t, "NB_HA_MANAGEMENT_B"))).GetMappingUpdate(streamCtx, request)
	require.NoError(t, err)
	snapshot, err := stream.Recv()
	require.NoError(t, err)
	require.True(t, snapshot.GetInitialSyncComplete(), "proxy registered on Management B")
	peers, err := a.Peers.List(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, peers, "fixture must have a target peer")
	targets := []api.ServiceTarget{{Enabled: true, TargetId: peers[0].Id, TargetType: api.ServiceTargetTargetTypePeer, Protocol: "http", Port: 8080}}
	service := api.ServiceRequest{Name: "ha-test", Domain: "route." + cluster, Enabled: true, Targets: &targets}
	created, err := a.ReverseProxyServices.Create(ctx, service)
	require.NoError(t, err)
	read := func(kind mgmt.ProxyMappingUpdateType) *mgmt.ProxyMapping {
		t.Helper()
		response, err := stream.Recv()
		require.NoError(t, err, "read mapping from the existing stream on Management B")
		require.Len(t, response.Mapping, 1, "exactly one service changed")
		mapping := response.Mapping[0]
		require.Equal(t, created.Id, mapping.Id, "mapping for the service written on Management A")
		require.Equal(t, kind, mapping.Type, "mapping operation")
		return mapping
	}
	first := read(mgmt.ProxyMappingUpdateType_UPDATE_TYPE_CREATED)
	require.NotEmpty(t, first.AuthToken, "new mapping must have an enrollment token")
	pass := true
	service.PassHostHeader = &pass
	_, err = a.ReverseProxyServices.Update(ctx, created.Id, service)
	require.NoError(t, err)
	update := read(mgmt.ProxyMappingUpdateType_UPDATE_TYPE_MODIFIED)
	require.True(t, update.PassHostHeader, "updated service options reach the stream")
	require.NotEmpty(t, update.AuthToken, "modified mapping must have an enrollment token")
	require.NotEqual(t, first.AuthToken, update.AuthToken, "each delivery gets a fresh token")
	r := redis.NewClient(&redis.Options{Addr: config(t, "NB_HA_REDIS")})
	defer func() { require.NoError(t, r.Close()) }()
	require.NoError(t, r.Do(ctx, "ACL", "SETUSER", "default", "-publish").Err())
	defer func() {
		c, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		require.NoError(t, r.Do(c, "ACL", "SETUSER", "default", "+publish").Err())
	}()
	require.NoError(t, a.ReverseProxyServices.Delete(ctx, created.Id))
	read(mgmt.ProxyMappingUpdateType_UPDATE_TYPE_REMOVED)
	require.NoError(t, r.Do(ctx, "ACL", "SETUSER", "default", "+publish").Err())
	newer, err := mgmt.NewProxyServiceClient(conn(t, config(t, "NB_HA_MANAGEMENT_A"))).GetMappingUpdate(streamCtx, request)
	require.NoError(t, err)
	snapshot, err = newer.Recv()
	require.NoError(t, err)
	require.True(t, snapshot.GetInitialSyncComplete(), "new session on A owns the proxy")
	_, err = stream.Recv()
	require.Error(t, err, "previous session on B must be fenced")
	require.NoError(t, ctx.Err(), "old stream must close before the test deadline")
}
