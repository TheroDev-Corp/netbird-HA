package controller

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/netbirdio/netbird/management/internals/controllers/network_map"
	"github.com/netbirdio/netbird/management/internals/controllers/network_map/update_channel"
	"github.com/netbirdio/netbird/management/server/account"
	"github.com/netbirdio/netbird/management/server/peer"
	"github.com/netbirdio/netbird/management/server/types"
	"github.com/netbirdio/netbird/shared/management/proto"
)

func TestRedisMapInvalidationAndSubscriptionRecovery(t *testing.T) {
	address := os.Getenv("NB_TEST_REDIS_ADDRESS")
	if address == "" {
		t.Skip("set NB_TEST_REDIS_ADDRESS to run Management tests with Redis")
	}
	options, err := redis.ParseURL(address)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	mocks := gomock.NewController(t)
	repo := NewMockRepository(mocks)
	requestBuffer := account.NewMockRequestBuffer(mocks)
	r := &redisMapUpdates{
		client: redis.NewClient(options), instance: uuid.NewString(),
		updates: update_channel.NewPeersUpdateManager(nil),
	}
	defer r.client.Close()
	c := &Controller{repo: repo, requestBuffer: requestBuffer, peersUpdateManager: r.updates}
	c.ha.Store(r)
	subscription, err := r.subscribe(ctx)
	require.NoError(t, err)

	poll := make(chan time.Time)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.runRedisUpdates(ctx, r, subscription, poll)
	}()
	defer func() { cancel(); <-done }()
	require.True(t, c.RedisReady(ctx))

	accountID := uuid.NewString()
	startSession := func(id string) chan *network_map.UpdateMessage {
		ch := r.updates.CreateHAChannel(ctx, id)
		c.TrackHASyncSession(accountID, id, 11, 3, 22054, ch)
		return ch
	}
	expectSession := func(id string, p *peer.Peer) {
		t.Helper()
		peers := make(map[string]*peer.Peer)
		if p != nil {
			peers[id] = p
		}
		repo.EXPECT().GetAccountNetwork(gomock.Any(), accountID).Return(&types.Network{Serial: 4}, nil)
		repo.EXPECT().GetPeersByIDs(gomock.Any(), accountID, []string{id}).Return(peers, nil)
	}
	expectTerminal := func(ch chan *network_map.UpdateMessage) {
		t.Helper()
		select {
		case update, ok := <-ch:
			require.True(t, ok)
			require.Equal(t, network_map.MessageTypeTerminal, update.MessageType)
			require.Equal(t, uint64(4), update.Update.GetNetworkMap().GetSerial())
			require.True(t, update.Update.GetNetworkMap().GetRemotePeersIsEmpty())
		case <-ctx.Done():
			t.Fatal("timed out waiting for terminal map")
		}
		_, open := <-ch
		require.False(t, open)
	}

	deletedID := uuid.NewString()
	deleted := startSession(deletedID)
	expectSession(deletedID, nil)
	require.NoError(t, r.client.Publish(ctx, mapUpdateChannel,
		`{"source":"test","account":"`+accountID+`","peers":["`+deletedID+`"],"disconnect":true}`).Err())
	// No polling tick has been sent. This map can only come from the subscriber.
	expectTerminal(deleted)

	aclID := uuid.NewString()
	aclStream := startSession(aclID)
	aclReceived := make(chan struct{})
	requestBuffer.EXPECT().GetAccountWithBackpressure(gomock.Any(), accountID).DoAndReturn(
		func(context.Context, string) (*types.Account, error) {
			close(aclReceived)
			return nil, errors.New("stop after observing the ACL refresh request")
		},
	)
	require.NoError(t, r.client.Publish(ctx, mapUpdateChannel,
		`{"source":"test","account":"`+accountID+`","peers":["`+aclID+`"]}`).Err())
	select {
	case <-aclReceived:
	case <-ctx.Done():
		t.Fatal("Redis did not trigger a normal map refresh while PostgreSQL polling was disabled")
	}
	r.updates.TerminateHAChannel(ctx, aclID, aclStream, nil)

	otherSubscriber := r.client.Subscribe(ctx, mapUpdateChannel)
	defer otherSubscriber.Close()
	_, err = otherSubscriber.Receive(ctx)
	require.NoError(t, err)
	require.NoError(t, subscription.Close())
	require.Eventually(t, func() bool { return !r.subscribed.Load() }, 3*time.Second, 25*time.Millisecond)
	require.False(t, c.RedisReady(ctx), "another subscriber must not keep this replica ready")
	expiredID := uuid.NewString()
	expired := startSession(expiredID)
	// ReleasePeerConnection increments the token and clears connection ownership.
	expectSession(expiredID, &peer.Peer{Status: &peer.PeerStatus{SessionStartedAt: 12, LoginExpired: true}})
	select {
	case poll <- time.Now():
	case <-ctx.Done():
		t.Fatal("reconciliation loop stopped with the subscription")
	}
	expectTerminal(expired)
	require.Eventually(t, func() bool { return c.RedisReady(ctx) }, 3*time.Second, 25*time.Millisecond)

	// A delayed revocation must re-read the current generation. It can no
	// longer close a replacement session that logged in again.
	freshID := uuid.NewString()
	fresh := startSession(freshID)
	expectSession(freshID, &peer.Peer{Status: &peer.PeerStatus{SessionStartedAt: 11, Connected: true}})
	c.receiveMapUpdate(ctx, r, `{"source":"test","account":"`+accountID+`","peers":["`+freshID+`"],"disconnect":true}`)
	_, _, active := r.updates.HAPendingMap(freshID, fresh)
	require.True(t, active)
}

func TestNewManagementStreamReconcilesIndependently(t *testing.T) {
	const accountID, peerID = "account", "peer"
	mocks := gomock.NewController(t)
	repo := NewMockRepository(mocks)
	requestBuffer := account.NewMockRequestBuffer(mocks)
	updates := update_channel.NewPeersUpdateManager(nil)
	r := &redisMapUpdates{updates: updates}
	c := &Controller{repo: repo, requestBuffer: requestBuffer, peersUpdateManager: updates}
	c.ha.Store(r)
	ctx := t.Context()
	update := &network_map.UpdateMessage{Update: &proto.SyncResponse{
		NetworkMap: &proto.NetworkMap{Serial: 9},
	}}
	first := updates.CreateHAChannel(ctx, peerID)
	c.TrackHASyncSession(accountID, peerID, 1, 8, 0, first)
	updates.SendUpdate(ctx, peerID, update)

	expectRead := func(generation int64) {
		t.Helper()
		repo.EXPECT().GetAccountNetwork(gomock.Any(), accountID).Return(&types.Network{Serial: 9}, nil)
		repo.EXPECT().GetPeersByIDs(gomock.Any(), accountID, []string{peerID}).Return(map[string]*peer.Peer{
			peerID: {Status: &peer.PeerStatus{SessionStartedAt: generation}},
		}, nil)
	}
	expectRead(1)
	c.reconcileMapUpdates(ctx, r)

	// A new stream took its initial snapshot before serial 9 was committed
	// and registered its channel after the first stream caught up.
	second := updates.CreateHAChannel(ctx, peerID)
	c.TrackHASyncSession(accountID, peerID, 2, 8, 0, second)
	for range 2 {
		expectRead(2)
		requestBuffer.EXPECT().GetAccountWithBackpressure(gomock.Any(), accountID).
			Return(nil, errors.New("injected snapshot failure"))
		c.reconcileMapUpdates(ctx, r)
	}
	updates.SendUpdate(ctx, peerID, update)
	expectRead(2)
	c.reconcileMapUpdates(ctx, r)
	require.Same(t, update, <-second)
}
