package geolocation

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestImportCityCSVRetry(t *testing.T) {
	dir := t.TempDir()
	csv := filepath.Join(dir, geoLiteCityCSV)
	const name = "geonames_20260101.db"
	const header = "id,locale,continent,continent_name,iso,country,s1,n1,s2,n2,city,metro,tz,eu\n"
	require.NoError(t, os.WriteFile(csv, []byte(header+"broken\n"), 0600))
	require.Error(t, importCityCSV(t.Context(), dir, csv, name))
	require.NoFileExists(t, filepath.Join(dir, name), "an unsuccessful import must allow retry of the same edition")
	require.NoError(t, os.WriteFile(csv, []byte(header), 0600))
	require.Error(t, importCityCSV(t.Context(), dir, csv, name))
	require.NoFileExists(t, filepath.Join(dir, name), "a header-only CSV must not become the active database")
	require.NoError(t, os.WriteFile(csv, []byte(header+"1,en,EU,Europe,SE,Sweden,,,,,Linköping,,Europe/Stockholm,1\n"), 0600))
	require.NoError(t, importCityCSV(t.Context(), dir, csv, name))
	store, err := NewSqliteStore(t.Context(), dir, name)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.close()) })
	cities, err := store.GetCitiesByCountry("SE")
	require.NoError(t, err)
	require.Len(t, cities, 1, "the retried release must serve a city")
	require.Equal(t, "Linköping", cities[0].CityName, "the corrected CSV must be visible")
}

func TestSharedGeolocationCrashRecovery(t *testing.T) {
	if dir := os.Getenv("NB_TEST_GEO_CRASH_WORKSPACE"); dir != "" {
		workspace, err := openGeoWorkspace(context.Background(), dir)
		require.NoError(t, err)
		defer workspace.close()
		for _, name := range []string{"geo-build-in-progress", "geo-snapshot-active"} {
			require.NoError(t, os.Mkdir(filepath.Join(workspace.dir, name), 0700))
		}
		_, err = os.Stdout.WriteString("workspace ready\n")
		require.NoError(t, err)
		_, _ = os.Stdin.Read(make([]byte, 1))
		return
	}
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "geo-snapshot-other-owner")
	require.NoError(t, os.Mkdir(sentinel, 0700))
	for range 3 {
		func() {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSharedGeolocationCrashRecovery$")
			cmd.Env = append(os.Environ(), "NB_TEST_GEO_CRASH_WORKSPACE="+dir)
			stdin, err := cmd.StdinPipe()
			require.NoError(t, err)
			defer stdin.Close()
			stdout, err := cmd.StdoutPipe()
			require.NoError(t, err)
			cmd.Stderr = os.Stderr
			require.NoError(t, cmd.Start())
			defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
			scanner := bufio.NewScanner(stdout)
			require.True(t, scanner.Scan(), "child must acquire the workspace")
			require.Equal(t, "workspace ready", scanner.Text(), "child startup should complete")
			_, err = openGeoWorkspace(t.Context(), dir)
			require.Error(t, err, "another live process exclusively owns this workspace")
			for _, name := range []string{"geo-build-in-progress", "geo-snapshot-active"} {
				require.DirExists(t, filepath.Join(dir, "geo-work", name), "losing contender must preserve working files")
			}
		}()
	}
	workspace, err := openGeoWorkspace(t.Context(), dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, workspace.close()) })
	entries, err := os.ReadDir(workspace.dir)
	require.NoError(t, err)
	require.Empty(t, entries, "a new owner must remove all interrupted builds and snapshots")
	require.DirExists(t, sentinel, "unowned files in the Management data directory must survive recovery")
}

func TestSharedGeolocationColdOriginOutage(t *testing.T) {
	origin, address, opts := setupGeoTestOrigin(t)
	var offline atomic.Bool
	offline.Store(true)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		origin.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	opts.sourceURL, opts.client = server.URL, server.Client()
	opts.freshness = time.Hour
	dir := t.TempDir()
	g, err := newSharedGeolocation(t.Context(), dir, address, opts)
	require.Error(t, err, "cold start must fail while no validated release is available")
	require.Nil(t, g, "a geolocation service without data must never be installed")
	offline.Store(false)
	g, err = newSharedGeolocation(t.Context(), dir, address, opts)
	require.NoError(t, err, "origin recovery must allow a retry in the same directory")
	t.Cleanup(func() { require.NoError(t, g.Stop()) })
	city, location, err := geoTestCity(g)
	require.NoError(t, err)
	require.Equal(t, "Linköping", city, "MMDB must resolve the restored fixture")
	require.Equal(t, city, location, "the recovered SQL database must match the MMDB")
}
