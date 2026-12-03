package ha_test

import (
	"context"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/netbirdio/netbird/shared/management/client/rest"
	"github.com/netbirdio/netbird/shared/management/http/api"
)

func TestFreshSetupAcrossManagementPods(t *testing.T) {
	if os.Getenv("NB_HA_STAGE") != "fresh-setup" {
		t.Skip("requires two Management pods on an empty installation")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	a, b := config(t, "NB_HA_MANAGEMENT_A"), config(t, "NB_HA_MANAGEMENT_B")
	endpoints := []string{"http://" + a, "http://" + b}
	clients := make([]*rest.Client, 0, len(endpoints))
	checkRequired := func(want bool) {
		t.Helper()
		for i, c := range clients {
			got, err := c.Instance.GetStatus(ctx)
			require.NoError(t, err)
			require.Equal(t, want, got.SetupRequired, "Management %d must report the persisted installation state", i+1)
		}
	}
	for _, endpoint := range endpoints {
		clients = append(clients, rest.NewWithOptions(rest.WithManagementURL(endpoint)))
	}
	pg, err := pgx.Connect(ctx, "postgres://netbird:local-ha-fixture@"+config(t, "NB_HA_SETUP_POSTGRES")+"/netbird?sslmode=disable")
	require.NoError(t, err)
	t.Cleanup(func() { _ = pg.Close(context.Background()) })
	checkCounts := func(credentials, accounts, owners int) {
		t.Helper()
		var haveCredentials, haveAccounts, haveOwners int
		err := pg.QueryRow(ctx, "SELECT (SELECT count(*) FROM password), (SELECT count(*) FROM accounts), (SELECT count(*) FROM users WHERE role = 'owner')").Scan(&haveCredentials, &haveAccounts, &haveOwners)
		require.NoError(t, err)
		require.Equal(t, credentials, haveCredentials, "Dex credential count")
		require.Equal(t, accounts, haveAccounts, "Management account count")
		require.Equal(t, owners, haveOwners, "Management owner count")
	}
	checkRequired(true)
	checkCounts(0, 0, 0)
	req := api.PostApiSetupJSONRequestBody{Email: "owner@example.test", Name: "Fresh install owner", Password: uuid.NewString()}
	invalid := req
	invalid.Email = ""
	_, err = clients[1].Instance.Setup(ctx, invalid)
	var apiErr *rest.APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusUnprocessableEntity, apiErr.StatusCode, "an invalid setup request must be rejected")
	checkRequired(true)
	created, err := clients[0].Instance.Setup(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, created.UserId, "initial setup must return an owner ID")
	require.Nil(t, created.PersonalAccessToken, "the owner will provision the Management account by signing in")
	checkRequired(false)
	checkCounts(1, 0, 0)

	// Both pods must reject repeat setup before the owner first signs in.
	start := make(chan struct{})
	statuses := make(chan error, len(clients))
	for _, c := range clients {
		repeat := req
		repeat.Email = uuid.NewString() + "@example.test"
		go func() {
			<-start
			_, err := c.Instance.Setup(ctx, repeat)
			statuses <- err
		}()
	}
	close(start)
	for range clients {
		err := <-statuses
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusPreconditionFailed, apiErr.StatusCode, "setup must stay closed on both pods")
	}
	checkCounts(1, 0, 0)
	bearer := signInThroughDex(t, ctx, "http://nb-ha-management.netbird-ha-lab.svc.cluster.local:8080/oauth2", a, b, req.Email, req.Password)
	if file := os.Getenv("NB_HA_OWNER_TOKEN_FILE"); file != "" {
		require.NoError(t, os.WriteFile(file, []byte(bearer), 0o600))
	}
	for _, endpoint := range endpoints {
		users, err := rest.NewWithBearerToken(endpoint, bearer).Users.List(ctx)
		require.NoError(t, err)
		require.Len(t, users, 1, "both APIs must expose the same single user")
		require.Equal(t, created.UserId, users[0].Id, "the initial user must have the ID returned by setup")
		require.Equal(t, "owner", users[0].Role, "initial setup must grant the owner role")
	}
	checkCounts(1, 1, 1)
}
