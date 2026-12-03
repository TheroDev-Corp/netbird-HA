package dex

import (
	"context"
	"database/sql"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"

	"github.com/netbirdio/netbird/management/server/testutil"
)

func TestFirstPostgresUser(t *testing.T) {
	cleanup, dsn, err := testutil.CreatePostgresTestContainer()
	require.NoError(t, err)
	t.Cleanup(cleanup)
	dsn = strings.TrimSuffix(dsn, "?") + "?sslmode=disable"
	cfg := &YAMLConfig{Storage: Storage{Type: "postgres", Config: map[string]interface{}{"dsn": dsn}}}
	st, err := cfg.Storage.OpenStorage(slog.Default())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	provider := &Provider{yamlConfig: cfg, storage: st}
	ctx := t.Context()
	lock, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = lock.ExecContext(ctx, "LOCK TABLE password IN SHARE ROW EXCLUSIVE MODE")
	require.NoError(t, err)
	cancelled, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	_, err = provider.CreateFirstPostgresUser(cancelled, "cancelled@example.invalid", "Cancelled", "fixture-password")
	require.Error(t, err)
	require.ErrorIs(t, cancelled.Err(), context.DeadlineExceeded)
	require.NoError(t, lock.Rollback())
	users, err := provider.ListUsers(ctx)
	require.NoError(t, err)
	require.Empty(t, users, "an interrupted transaction must leave setup open")
	type result struct {
		id, email string
		err       error
	}
	results := make(chan result, 2)
	for _, email := range []string{"first@example.invalid", "other@example.invalid"} {
		go func() {
			id, err := provider.CreateFirstPostgresUser(ctx, email, "First", "fixture-password")
			results <- result{id: id, email: email, err: err}
		}()
	}
	a, b := <-results, <-results
	if a.err != nil {
		a, b = b, a
	}
	require.NoError(t, a.err)
	require.ErrorIs(t, b.err, ErrSetupCompleted)
	users, err = provider.ListUsers(ctx)
	require.NoError(t, err)
	require.Len(t, users, 1, "Dex must expose exactly one committed credential")
	require.Equal(t, a.email, users[0].Email)
	credential, err := provider.GetUserByID(ctx, a.id)
	require.NoError(t, err)
	require.NoError(t, bcrypt.CompareHashAndPassword(credential.Hash, []byte("fixture-password")))
}
