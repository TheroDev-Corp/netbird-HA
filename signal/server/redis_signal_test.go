package server

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	gproto "google.golang.org/protobuf/proto"

	"github.com/netbirdio/netbird/shared/signal/proto"
	"github.com/netbirdio/netbird/signal/peer"
)

type redisTestStream struct {
	proto.SignalExchange_ConnectStreamServer
	ctx       context.Context
	delivered chan *proto.EncryptedMessage
}

func (s *redisTestStream) Context() context.Context { return s.ctx }

func (s *redisTestStream) Send(msg *proto.EncryptedMessage) error {
	select {
	case s.delivered <- msg:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func connectRedisTestPeer(t *testing.T, s *Server, key string, md metadata.MD) (*peer.Peer, <-chan *proto.EncryptedMessage) {
	t.Helper()
	ctx, cancel := context.WithCancel(metadata.NewIncomingContext(t.Context(), metadata.Join(metadata.Pairs(proto.HeaderId, key), md)))
	t.Cleanup(cancel)
	stream := &redisTestStream{ctx: ctx, delivered: make(chan *proto.EncryptedMessage, 4)}
	p, err := s.RegisterPeer(stream, cancel)
	require.NoError(t, err)
	t.Cleanup(func() { s.DeregisterPeer(p) })
	return p, stream.delivered
}

func TestRedisSignalAcrossInstances(t *testing.T) {
	address := os.Getenv("NB_TEST_REDIS_ADDRESS")
	if address == "" {
		t.Skip("set NB_TEST_REDIS_ADDRESS to run Signal tests with Redis")
	}

	start := func(cfg PeerAuthConfig) *Server {
		s, err := newSignalServer(t.Context(), otel.Meter("signal-test"), cfg, address)
		require.NoError(t, err)
		t.Cleanup(s.Stop)
		return s
	}

	cfg := PeerAuthConfig{Keys: signalAuthTestKeys(t)}
	a, b := start(cfg), start(cfg)
	sender := uuid.NewString()
	target := newSignalPeer(t, signalTestMgmtKey("management"))
	targetAuth := target.metadata(t, "signal.example.com", time.Now())
	connectRedisTestPeer(t, a, sender, nil)
	old, inboxB := connectRedisTestPeer(t, b, target.key, targetAuth)
	oldLease, err := b.ha.lease(t.Context(), target.key)
	require.NoError(t, err)

	msg := &proto.EncryptedMessage{Key: sender, RemoteKey: target.key, Body: []byte("first")}
	_, err = a.Send(t.Context(), msg)
	require.NoError(t, err)
	select {
	case got := <-inboxB:
		require.True(t, gproto.Equal(msg, got))
	case <-time.After(4 * time.Second):
		t.Fatal("Signal B did not receive the message from A")
	}

	// A legacy call on A cannot claim or impersonate an authenticated peer on B.
	err = registerWith(t, a, target.key, nil)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = a.Send(t.Context(), &proto.EncryptedMessage{Key: target.key, RemoteKey: sender})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	connectRedisTestPeer(t, a, target.key, targetAuth)
	currentLease, err := a.ha.lease(t.Context(), target.key)
	require.NoError(t, err)
	require.NotEqual(t, oldLease, currentLease)
	require.Equal(t, labelTypeNotConnected, b.receiveRedisSignal(b.ha, t.Context(), oldLease, msg))
	b.DeregisterPeer(old)
	leaseAfterClose, err := a.ha.lease(t.Context(), target.key)
	require.NoError(t, err)
	require.Equal(t, currentLease, leaseAfterClose)
	renewed, err := renewSignalLease.Run(t.Context(), b.ha.client, []string{signalPeerKey(target.key)}, oldLease, 300).Int()
	require.NoError(t, err)
	require.Zero(t, renewed)

	current, inboxA := connectRedisTestPeer(t, a, target.key, targetAuth)
	currentLease, err = a.ha.lease(t.Context(), target.key)
	require.NoError(t, err)
	stale := &peer.Peer{
		Id: current.Id, StreamID: current.StreamID - 1, Authenticated: true, Stream: current.Stream,
	}
	require.ErrorIs(t, a.ha.register(stale, a.registry), peer.ErrPeerAlreadyRegistered)
	leaseAfterStale, err := a.ha.lease(t.Context(), target.key)
	require.NoError(t, err)
	require.Equal(t, currentLease, leaseAfterStale, "late local registration must leave the working Redis lease intact")
	msg = &proto.EncryptedMessage{Key: sender, RemoteKey: target.key, Body: []byte("after reconnect")}
	_, err = b.Send(t.Context(), msg)
	require.NoError(t, err)
	select {
	case got := <-inboxA:
		require.True(t, gproto.Equal(msg, got))
	case <-time.After(4 * time.Second):
		t.Fatal("Signal A did not receive the message after reconnect")
	}
}

func TestStockSignalUsesLocalStreams(t *testing.T) {
	a, err := newSignalServer(t.Context(), otel.Meter("signal-test"), PeerAuthConfig{}, "")
	require.NoError(t, err)
	t.Cleanup(a.Stop)
	b, err := newSignalServer(t.Context(), otel.Meter("signal-test"), PeerAuthConfig{}, "")
	require.NoError(t, err)
	t.Cleanup(b.Stop)

	from, remote, local := uuid.NewString(), uuid.NewString(), uuid.NewString()
	connectRedisTestPeer(t, a, from, nil)
	_, localInbox := connectRedisTestPeer(t, a, local, nil)
	_, remoteInbox := connectRedisTestPeer(t, b, remote, nil)
	_, err = a.Send(t.Context(), &proto.EncryptedMessage{Key: from, RemoteKey: local})
	require.NoError(t, err)
	select {
	case <-localInbox:
	case <-time.After(time.Second):
		t.Fatal("single-instance local delivery failed")
	}
	_, _ = a.Send(t.Context(), &proto.EncryptedMessage{Key: from, RemoteKey: remote})
	select {
	case <-remoteInbox:
		t.Fatal("standalone Community Signal unexpectedly addressed a stream on another instance")
	case <-time.After(150 * time.Millisecond):
	}
}
