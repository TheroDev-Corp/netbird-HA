package ha_test

import (
	"context"
	"encoding/json"
	"html"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/netbirdio/netbird/shared/management/client/rest"
)

const (
	labIssuer   = "http://edge.netbird-ha-lab.svc.cluster.local:8080/oauth2"
	labEmail    = "lab@example.test"
	labPassword = "Local-only-HA-fixture-2026!"
	cliRedirect = "http://localhost:53000/"
)

var (
	loginForm      = regexp.MustCompile(`<form[^>]*\saction="([^"]*)"`)
	localConnector = regexp.MustCompile(`href="([^"]*/auth/local[^"]*)"`)
)

func TestOAuthAcrossManagementPods(t *testing.T) {
	if os.Getenv("NB_HA_STAGE") != "active" {
		t.Skip("two Management pods are required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()

	a := config(t, "NB_HA_MANAGEMENT_A")
	b := config(t, "NB_HA_MANAGEMENT_B")
	token := signInThroughDex(t, ctx, labIssuer, a, b, labEmail, labPassword)
	_, err := rest.NewWithBearerToken("http://"+b, token).Peers.List(ctx)
	require.NoError(t, err, "Management B rejected a Bearer token issued by A")
}

func signInThroughDex(t *testing.T, ctx context.Context, issuerURL, a, b, email, password string) string {
	t.Helper()
	issuer, err := url.Parse(issuerURL)
	require.NoError(t, err)
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	transport := func(addr string) *http.Transport {
		return &http.Transport{DialContext: func(ctx context.Context, network, requested string) (net.Conn, error) {
			if requested != issuer.Host {
				return nil, &net.AddrError{Err: "unexpected OAuth destination", Addr: requested}
			}
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		}}
	}
	aTransport, bTransport := transport(a), transport(b)
	defer aTransport.CloseIdleConnections()
	defer bTransport.CloseIdleConnections()
	browser := &http.Client{Jar: jar, Transport: aTransport, CheckRedirect: func(req *http.Request, _ []*http.Request) error {
		if req.URL.Host == "localhost:53000" {
			return http.ErrUseLastResponse
		}
		return nil
	}}
	get := func(addr string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, addr, nil)
		require.NoError(t, err)
		res, err := browser.Do(req)
		require.NoError(t, err)
		return res
	}
	post := func(addr string, values url.Values) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, addr, strings.NewReader(values.Encode()))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		res, err := browser.Do(req)
		require.NoError(t, err)
		return res
	}

	discovery := get(issuerURL + "/.well-known/openid-configuration")
	defer discovery.Body.Close()
	require.Equal(t, http.StatusOK, discovery.StatusCode)
	var meta struct {
		Auth  string `json:"authorization_endpoint"`
		Token string `json:"token_endpoint"`
	}
	require.NoError(t, json.NewDecoder(discovery.Body).Decode(&meta))

	verifier, state := oauth2.GenerateVerifier(), uuid.NewString()
	query := url.Values{
		"client_id": {"netbird-cli"}, "redirect_uri": {cliRedirect}, "response_type": {"code"},
		"scope": {"openid profile email"}, "state": {state}, "code_challenge": {oauth2.S256ChallengeFromVerifier(verifier)}, "code_challenge_method": {"S256"},
	}
	pageURL := meta.Auth + "?" + query.Encode()
	for range 4 {
		page := get(pageURL)
		body, err := io.ReadAll(page.Body)
		_ = page.Body.Close()
		require.Equal(t, http.StatusOK, page.StatusCode)
		require.NoError(t, err)
		if strings.Contains(string(body), `name="password"`) {
			matches := loginForm.FindStringSubmatch(string(body))
			require.Len(t, matches, 2, "Dex password form action")
			action, err := page.Request.URL.Parse(html.UnescapeString(matches[1]))
			require.NoError(t, err)

			// The browser already has the transaction state and cookies from A.
			// Submit credentials on B and redeem the code on A using the same issuer.
			browser.Transport = bTransport
			redirect := post(action.String(), url.Values{"login": {email}, "password": {password}})
			_ = redirect.Body.Close()
			location, err := redirect.Location()
			require.NoError(t, err, "Dex submitted form did not redirect (HTTP %d)", redirect.StatusCode)
			require.Equal(t, "localhost:53000", location.Host)
			require.Equal(t, state, location.Query().Get("state"))
			code := location.Query().Get("code")
			require.NotEmpty(t, code, "Dex returned no authorization code")

			browser.Transport = aTransport
			token := post(meta.Token, url.Values{
				"grant_type": {"authorization_code"}, "client_id": {"netbird-cli"}, "redirect_uri": {cliRedirect},
				"code": {code}, "code_verifier": {verifier},
			})
			var result struct {
				AccessToken string `json:"access_token"`
			}
			decodeErr := json.NewDecoder(token.Body).Decode(&result)
			_ = token.Body.Close()
			require.Equal(t, http.StatusOK, token.StatusCode)
			require.NoError(t, decodeErr)
			require.NotEmpty(t, result.AccessToken, "replica A did not exchange the code issued by B")
			return result.AccessToken
		}
		matches := localConnector.FindStringSubmatch(string(body))
		require.Len(t, matches, 2, "Dex did not provide the local connector")
		link, err := page.Request.URL.Parse(html.UnescapeString(matches[1]))
		require.NoError(t, err)
		pageURL = link.String()
	}
	t.Fatal("Dex did not reach its password form")
	return ""
}
