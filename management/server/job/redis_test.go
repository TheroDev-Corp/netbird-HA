package job

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	nbpeer "github.com/netbirdio/netbird/management/server/peer"
	"github.com/netbirdio/netbird/management/server/store"
	"github.com/netbirdio/netbird/management/server/types"
	"github.com/netbirdio/netbird/shared/management/proto"
)

func TestRedisJobHandoffAndUncertainReceipt(t *testing.T) {
	address := os.Getenv("NB_TEST_REDIS_ADDRESS")
	if address == "" {
		t.Skip("set NB_TEST_REDIS_ADDRESS to test distributed job dispatch")
	}
	db, closeDB, err := store.NewTestStoreFromSQL(t.Context(), "../testdata/extended-store.sql", t.TempDir())
	require.NoError(t, err)
	t.Cleanup(closeDB)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	const account = "bf1c8084-ba50-4ce7-9439-34653001fc3b"
	peer := uuid.NewString()
	require.NoError(t, db.AddPeerToAccount(ctx, &nbpeer.Peer{ID: peer, AccountID: account, Key: peer, DNSLabel: "peer", IP: netip.MustParseAddr("100.64.1.1"), Status: &nbpeer.PeerStatus{}}))
	a, b := NewJobManager(nil, db, nil), NewJobManager(nil, db, nil)
	for _, manager := range []*Manager{a, b} {
		stop, err := manager.StartRedisDelivery(ctx, address)
		require.NoError(t, err)
		t.Cleanup(stop)
	}
	old, err := b.OpenStream(ctx, account, peer)
	require.NoError(t, err)
	newJob := func() *types.Job {
		return &types.Job{ID: uuid.NewString(), AccountID: account, PeerID: peer, Status: types.JobStatusPending, CreatedAt: time.Now().UTC(), Workload: types.Workload{Type: types.JobTypeBundle, Parameters: []byte(`{"log_file_count":1}`)}}
	}
	first := newJob()
	dispatch := make(chan error, 1)
	go func() { dispatch <- a.Dispatch(ctx, first) }()
	ev, err := old.Event(ctx)
	require.NoError(t, err)
	require.Equal(t, first.ID, string(ev.Request.ID), "the remote session must receive the newly committed job")
	sending, releaseSend := make(chan struct{}), make(chan struct{})
	sent := make(chan error, 1)
	go func() {
		sent <- b.Deliver(ctx, account, old, ev, func() error {
			close(sending)
			select {
			case <-releaseSend:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	<-sending
	type streamResult struct {
		stream *Channel
		err    error
	}
	opened := make(chan streamResult, 1)
	go func() { next, err := a.OpenStream(ctx, account, peer); opened <- streamResult{next, err} }()
	select {
	case <-opened:
		t.Fatal("replacement acquired ownership during the old stream's write")
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseSend)
	require.NoError(t, <-sent)
	require.NoError(t, <-dispatch)
	next := <-opened
	require.NoError(t, next.err)
	b.CloseStream(ctx, account, peer, old)
	j, err := db.GetPeerJobByID(ctx, account, first.ID)
	require.NoError(t, err)
	require.Equal(t, types.JobStatusFailed, j.Status, "replacing a stream must retire its pending job")
	require.Error(t, b.HandleStreamResponse(ctx, old, &proto.JobResponse{ID: []byte(first.ID), Status: proto.JobStatus_failed}, ""), "a replaced stream must be fenced")

	second := newJob()
	go func() { dispatch <- b.Dispatch(ctx, second) }()
	ev, err = next.stream.Event(ctx)
	require.NoError(t, err)
	require.NoError(t, a.Deliver(ctx, account, next.stream, ev, func() error { return nil }))
	require.NoError(t, <-dispatch)
	// Losing the acknowledgement after a successful write must leave room for a late response.
	r := b.delivery.Load()
	require.NoError(t, r.client.Del(ctx, ackKey(second.ID)).Err())
	notice := jobNotice{Account: account, Peer: peer, Job: second.ID, Owner: next.stream.owner}
	require.Error(t, b.resolveDispatch(ctx, r, notice, errors.New("receipt unavailable")))
	j, err = db.GetPeerJobByID(ctx, account, second.ID)
	require.NoError(t, err)
	require.Equal(t, types.JobStatusPending, j.Status, "an uncertain send must not overwrite the result")
	require.NoError(t, a.HandleStreamResponse(ctx, next.stream, &proto.JobResponse{ID: []byte(second.ID), Status: proto.JobStatus_succeeded, WorkloadResults: &proto.JobResponse_Bundle{Bundle: &proto.BundleResult{UploadKey: "verified"}}}, ""))
	require.NoError(t, b.resolveDispatch(ctx, r, notice, errors.New("receipt unavailable")), "the durable result confirms delivery")
	third := newJob()
	go func() { dispatch <- b.Dispatch(ctx, third) }()
	ev, err = next.stream.Event(ctx)
	require.NoError(t, err)
	require.NoError(t, a.Deliver(ctx, account, next.stream, ev, func() error { return nil }))
	require.NoError(t, <-dispatch)
	require.NoError(t, r.client.Del(ctx, ackKey(third.ID)).Err())
	require.NoError(t, a.HandleStreamResponse(ctx, next.stream, &proto.JobResponse{ID: []byte(third.ID), Status: proto.JobStatus_failed}, ""))
	notice.Job = third.ID
	require.NoError(t, b.resolveDispatch(ctx, r, notice, errors.New("receipt unavailable")), "a failed peer response also proves delivery")
	a.CloseStream(ctx, account, peer, next.stream)
}
