package geolocation

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type geoTestArchive struct {
	name string
	data []byte
}

type geoTestOrigin struct {
	mu        sync.Mutex
	tarball   geoTestArchive
	zipfile   geoTestArchive
	pulls     map[string]int
	metadata  map[string]int
	gate      chan struct{}
	entered   chan struct{}
	blockNext string
}

func geoTestRelease(t *testing.T, date, city string) (geoTestArchive, geoTestArchive) {
	t.Helper()
	raw, err := os.ReadFile(mmdbPath)
	require.NoError(t, err)
	// Replace only this UTF-8 string with an equally long string to preserve MMDB offsets.
	original := []byte("Linköping")
	require.Len(t, []byte(city), len(original), "MMDB fixture city must retain its byte length")
	require.Equal(t, 1, bytes.Count(raw, original), "the fixture must contain exactly one matching city")
	raw = bytes.Replace(raw, original, []byte(city), 1)

	var tgz, zipped bytes.Buffer
	gz := gzip.NewWriter(&tgz)
	tw := tar.NewWriter(gz)
	err = tw.WriteHeader(&tar.Header{Name: "GeoLite2-City_" + date + "/" + geoLiteCityMMDB, Mode: 0600, Size: int64(len(raw))})
	require.NoError(t, err)
	_, err = tw.Write(raw)
	require.NoError(t, err)
	require.NoError(t, tw.Close())
	require.NoError(t, gz.Close())

	zw := zip.NewWriter(&zipped)
	w, err := zw.Create("GeoLite2-City-CSV_" + date + "/" + geoLiteCityCSV)
	require.NoError(t, err)
	_, err = fmt.Fprintf(w, "geoname_id,locale_code,continent_code,continent_name,country_iso_code,country_name,subdivision_1_iso_code,subdivision_1_name,subdivision_2_iso_code,subdivision_2_name,city_name,metro_code,time_zone,is_in_european_union\n2694762,en,EU,Europe,SE,Sweden,,,,,%s,,Europe/Stockholm,1\n", city)
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	return geoTestArchive{"GeoLite2-City_" + date + ".tar.gz", tgz.Bytes()},
		geoTestArchive{"GeoLite2-City-CSV_" + date + ".zip", zipped.Bytes()}
}

func (o *geoTestOrigin) setRelease(tarball, zipfile geoTestArchive) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.tarball, o.zipfile = tarball, zipfile
}

// block holds either every request or only the next request matching the given suffix.
func (o *geoTestOrigin) block(suffix string) (<-chan struct{}, func()) {
	o.mu.Lock()
	defer o.mu.Unlock()
	gate, entered := make(chan struct{}), make(chan struct{}, 1)
	o.gate, o.entered = gate, entered
	o.blockNext = suffix
	return entered, sync.OnceFunc(func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.gate, o.entered = nil, nil
		close(gate)
	})
}

func (o *geoTestOrigin) counts() (int, int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.pulls[o.tarball.name], o.pulls[o.zipfile.name]
}

func (o *geoTestOrigin) readMetadata(name string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.metadata[name] != 0
}

func (o *geoTestOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	suffix := r.URL.Query().Get("suffix")
	var f geoTestArchive
	switch {
	case r.URL.Path == "/GeoLite2-City/download" && strings.TrimSuffix(suffix, ".sha256") == "tar.gz":
		f = o.tarball
	case r.URL.Path == "/GeoLite2-City-CSV/download" && strings.TrimSuffix(suffix, ".sha256") == "zip":
		f = o.zipfile
	default:
		o.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	name, data := f.name, f.data
	if strings.HasSuffix(suffix, ".sha256") {
		data = fmt.Appendf(nil, "%x  %s\n", sha256.Sum256(data), name)
		o.metadata[name]++
		name += ".sha256"
	} else if r.Method == http.MethodGet {
		o.pulls[name]++
	}
	gate := o.gate
	if o.blockNext != "" {
		if suffix == o.blockNext {
			o.gate = nil
		} else {
			gate = nil
		}
	}
	if gate != nil {
		select {
		case o.entered <- struct{}{}:
		default:
		}
	}
	o.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
	}
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", name))
	w.Header().Set("Content-Length", fmt.Sprint(len(data)))
	if r.Method == http.MethodGet {
		_, _ = w.Write(data)
	}
}

func setupGeoTestOrigin(t *testing.T) (*geoTestOrigin, string, sharedOptions) {
	t.Helper()
	address := os.Getenv("NB_TEST_REDIS_ADDRESS")
	if address == "" {
		t.Skip("set NB_TEST_REDIS_ADDRESS to exercise the shared cache")
	}
	o := &geoTestOrigin{pulls: make(map[string]int), metadata: make(map[string]int)}
	o.setRelease(geoTestRelease(t, "20240305", "Linköping"))
	srv := httptest.NewTLSServer(o)
	t.Cleanup(srv.Close)
	return o, address, sharedOptions{
		sourceURL: srv.URL, client: srv.Client(), pollInterval: 100 * time.Millisecond,
		freshness: time.Second, retryInterval: time.Second,
	}
}

func geoTestCity(g Geolocation) (string, string, error) {
	r, err := g.Lookup(net.ParseIP("89.160.20.128"))
	if err != nil {
		return "", "", err
	}
	if r.Country.ISOCode != "SE" || r.City.GeonameID != 2694762 {
		return "", "", fmt.Errorf("unexpected MMDB record: %v", r)
	}
	cities, err := g.GetCitiesByCountry("SE")
	if err != nil {
		return "", "", err
	}
	if len(cities) != 1 || cities[0].GeoNameID != 2694762 {
		return "", "", fmt.Errorf("unexpected SQLite cities: %v", cities)
	}
	return r.City.Names.En, cities[0].CityName, nil
}

func TestSharedGeolocationCache(t *testing.T) {
	origin, address, opts := setupGeoTestOrigin(t)
	type startResult struct {
		g   *sharedGeolocation
		err error
	}
	start := func() <-chan startResult {
		dir := t.TempDir()
		c := make(chan startResult, 1)
		go func() {
			g, err := newSharedGeolocation(t.Context(), dir, address, opts)
			c <- startResult{g, err}
		}()
		return c
	}
	await := func(c <-chan startResult) *sharedGeolocation {
		t.Helper()
		select {
		case result := <-c:
			require.NoError(t, result.err)
			t.Cleanup(func() { require.NoError(t, result.g.Stop()) })
			return result.g
		case <-time.After(10 * time.Second):
			t.Fatal("replica did not become usable")
			return nil
		}
	}
	check := func(g Geolocation, city string) {
		t.Helper()
		mmdbCity, sqliteCity, err := geoTestCity(g)
		require.NoError(t, err)
		require.Equal(t, city, mmdbCity, "IP lookup should use the selected release")
		require.Equal(t, city, sqliteCity, "city list should use the selected release")
	}

	a, b := start(), start()
	first, second := await(a), await(b)
	check(first, "Linköping")
	check(second, "Linköping")
	mmdbPulls, csvPulls := origin.counts()
	require.Equal(t, 1, mmdbPulls, "two concurrent starts should fetch the MMDB archive once")
	require.Equal(t, 1, csvPulls, "two concurrent starts should fetch the CSV archive once")
	require.NoError(t, first.Stop())
	require.NoError(t, second.Stop())

	// Age out the freshness marker while all pods are gone, then keep the upstream
	// blocked through readiness. The new pod has no surviving local data directory.
	time.Sleep(opts.freshness + 100*time.Millisecond)
	entered, unblock := origin.block("")
	t.Cleanup(unblock)
	replacement := await(start())
	check(replacement, "Linköping")
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the replacement never checked for a newer release")
	}
	unblock()
	second = await(start())
	check(second, "Linköping")
	mmdbPulls, csvPulls = origin.counts()
	require.Equal(t, 1, mmdbPulls, "replacement must restore the MMDB from Redis")
	require.Equal(t, 1, csvPulls, "replacement must restore the city list from Redis")

	newMMDB, newCSV := geoTestRelease(t, "20240312", "SecondCity")
	oldMMDB, _ := geoTestRelease(t, "20240305", "Linköping")
	origin.setRelease(oldMMDB, newCSV)
	require.Eventually(t, func() bool { return origin.readMetadata(newCSV.name) },
		8*time.Second, 50*time.Millisecond, "a replica should observe the inconsistent upstream release dates")
	check(replacement, "Linköping")
	check(second, "Linköping")

	var reads atomic.Int64
	stopReaders := make(chan struct{})
	var workers sync.WaitGroup
	failures := make(chan error, 2)
	for _, g := range []Geolocation{replacement, second} {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				m, s, err := geoTestCity(g)
				// Separate method calls may straddle one valid release switch.
				if err != nil || (m != "Linköping" && m != "SecondCity") || (s != "Linköping" && s != "SecondCity") {
					failures <- fmt.Errorf("MMDB=%q, SQLite=%q, lookup error=%v", m, s, err)
					return
				}
				reads.Add(1)
				time.Sleep(time.Millisecond)
			}
		}()
	}
	stop := sync.OnceFunc(func() { close(stopReaders); workers.Wait() })
	t.Cleanup(stop)
	origin.setRelease(newMMDB, newCSV)
	require.Eventually(t, func() bool {
		for _, g := range []Geolocation{replacement, second} {
			m, s, err := geoTestCity(g)
			if err != nil || m != "SecondCity" || s != "SecondCity" {
				return false
			}
		}
		return true
	}, 12*time.Second, 50*time.Millisecond, "both live readers should adopt the new MMDB and matching city list")
	stop()
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	require.Positive(t, reads.Load(), "clients should keep reading while the cached release changes")
	mmdbPulls, csvPulls = origin.counts()
	require.Equal(t, 1, mmdbPulls, "one publisher should fetch the new MMDB")
	require.Equal(t, 1, csvPulls, "one publisher should fetch the new CSV")
}

func TestSharedGeolocationCancelColdStart(t *testing.T) {
	origin, address, opts := setupGeoTestOrigin(t)
	entered, unblock := origin.block("")
	t.Cleanup(unblock)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	dir := t.TempDir()
	stopped := make(chan error, 1)
	go func() {
		_, err := newSharedGeolocation(ctx, dir, address, opts)
		stopped <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("cold publisher did not reach the origin")
	}
	cancel()
	select {
	case err := <-stopped:
		require.Error(t, err, "an interrupted publication must not expose a partial release")
	case <-time.After(5 * time.Second):
		t.Fatal("cold publisher did not stop after context cancellation")
	}
	unblock()
	retry, done := context.WithTimeout(t.Context(), 10*time.Second)
	defer done()
	g, err := newSharedGeolocation(retry, t.TempDir(), address, opts)
	require.NoError(t, err, "another pod must be able to acquire the released publisher lease")
	defer func() { require.NoError(t, g.Stop()) }()
	m, s, err := geoTestCity(g)
	require.NoError(t, err)
	require.Equal(t, "Linköping", m, "the replacement must have a readable MMDB")
	require.Equal(t, m, s, "the replacement must have the complete matching release")
}

func TestSharedGeolocationStalePublisher(t *testing.T) {
	origin, address, opts := setupGeoTestOrigin(t)
	opts.freshness = time.Hour
	options, err := redis.ParseURL(address)
	require.NoError(t, err)
	client := redis.NewClient(options)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	lease := fmt.Sprintf("netbird:ha:v1:geolocation:{%x}:lease", sha256.Sum256([]byte(opts.sourceURL)))

	// Pause the original publisher after both metadata and the last archive were
	// selected. It can still finish with a checksum-valid pair after a takeover.
	entered, release := origin.block("zip")
	t.Cleanup(release)
	type result struct {
		g   *sharedGeolocation
		err error
	}
	pending := make(chan result, 1)
	dir := t.TempDir()
	go func() {
		g, err := newSharedGeolocation(t.Context(), dir, address, opts)
		pending <- result{g, err}
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("original publisher did not reach the final archive")
	}
	origin.setRelease(geoTestRelease(t, "20240312", "SecondCity"))
	deleted, err := client.Del(t.Context(), lease).Result()
	require.NoError(t, err)
	require.EqualValues(t, 1, deleted, "simulate expiry of this fixture's first publisher lease")

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	winner, err := newSharedGeolocation(ctx, t.TempDir(), address, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, winner.Stop()) })
	checkNew := func(g Geolocation) {
		t.Helper()
		m, s, err := geoTestCity(g)
		require.NoError(t, err)
		require.Equal(t, "SecondCity", m, "only the new owner's MMDB may be active")
		require.Equal(t, m, s, "the winning release must contain both files")
	}
	checkNew(winner)
	release()
	select {
	case first := <-pending:
		if first.err == nil {
			t.Cleanup(func() { require.NoError(t, first.g.Stop()) })
			checkNew(first.g)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("fenced publisher did not finish")
	}
	// Independently restore into another empty directory after the stale publisher
	// has finished. This verifies the published bytes, including any late commit.
	reader, err := newSharedGeolocation(t.Context(), t.TempDir(), address, opts)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Stop()) })
	checkNew(reader)
}
