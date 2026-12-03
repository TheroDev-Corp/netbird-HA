package mcpapi

import (
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestRedisGrantAcrossManagementInstances(t *testing.T) {
	address := os.Getenv("NB_TEST_REDIS_ADDRESS")
	if address == "" {
		t.Skip("set NB_TEST_REDIS_ADDRESS to run the cross-replica grant test")
	}
	ctx := t.Context()
	open := func() GrantStore {
		t.Helper()
		store, err := NewGrantStore(ctx, address)
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.(*redisGrants).client.Close() })
		return store
	}
	a, b := open(), open()
	id, code := uuid.NewString(), uuid.NewString()
	record := grantRecord{UserID: "lab-user", AccountID: "lab-account", ClientKey: "lab-client", Current: "refresh-0"}

	_, reused, err := a.start(ctx, code, time.Minute, id, record, time.Minute)
	require.NoError(t, err)
	require.False(t, reused)
	previous, reused, err := b.start(ctx, code, time.Minute, uuid.NewString(), record, time.Minute)
	require.NoError(t, err)
	require.True(t, reused)
	require.Equal(t, id, previous)

	got, found, err := b.load(ctx, id)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, record, got)

	now := time.Now()
	outcome, refresh, err := b.rotate(ctx, id, "refresh-0", "refresh-1", now)
	require.NoError(t, err)
	require.Equal(t, grantRotated, outcome)
	require.Equal(t, "refresh-1", refresh)
	outcome, refresh, err = a.rotate(ctx, id, "refresh-0", "refresh-2", now)
	require.NoError(t, err)
	require.Equal(t, grantServed, outcome)
	require.Equal(t, "refresh-1", refresh)

	revoked, err := b.revoke(ctx, id)
	require.NoError(t, err)
	require.True(t, revoked)
	_, found, err = a.load(ctx, id)
	require.NoError(t, err)
	require.False(t, found)
}
