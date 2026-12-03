package grpc

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	nbcache "github.com/netbirdio/netbird/management/server/cache"
)

func TestOneTimeTokenConsumedOnceAcrossStores(t *testing.T) {
	address := os.Getenv("NB_TEST_REDIS_ADDRESS")
	if address == "" {
		t.Skip("set NB_TEST_REDIS_ADDRESS to run the cross-replica token test")
	}
	t.Setenv(nbcache.RedisStoreEnvVar, address)
	newStore := func() *OneTimeTokenStore {
		t.Helper()
		store, err := nbcache.NewStore(t.Context(), time.Minute, time.Minute, 4)
		require.NoError(t, err)
		return NewOneTimeTokenStore(t.Context(), store)
	}
	a, b := newStore(), newStore()
	token, err := a.GenerateToken("kind-account", "kind-proxy", time.Minute)
	require.NoError(t, err)
	require.Error(t, b.ValidateAndConsume(token, "kind-account", "wrong-proxy"))

	start := make(chan struct{})
	results := make(chan error, 2)
	for _, s := range []*OneTimeTokenStore{a, b} {
		go func() {
			<-start
			results <- s.ValidateAndConsume(token, "kind-account", "kind-proxy")
		}()
	}
	close(start)
	successes := 0
	for range 2 {
		if err := <-results; err == nil {
			successes++
		}
	}
	require.Equal(t, 1, successes)
}
