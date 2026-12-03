package geolocation

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	log "github.com/sirupsen/logrus"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// SourceURLEnv selects the HTTPS mirror containing the two GeoLite City editions.
const SourceURLEnv = "NB_GEOLOCATION_SOURCE_URL"

type sharedOptions struct {
	sourceURL                              string
	client                                 *http.Client
	pollInterval, freshness, retryInterval time.Duration
}

type sharedGeolocation struct {
	cache     geoCache
	workspace *geoWorkspace
	opts      sharedOptions
	cancel    context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error

	mu       sync.RWMutex
	current  *geolocationImpl
	manifest string
}

// NewSharedGeolocation opens a validated GeoLite release from Redis and keeps
// both local readers synchronized with the shared generation.
func NewSharedGeolocation(ctx context.Context, dataDir, redisURL, sourceURL string) (Geolocation, error) {
	if sourceURL == "" {
		sourceURL = defaultGeoSource
	}
	client := &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if req.URL.Scheme != "https" || len(via) >= 10 {
				return errors.New("invalid geolocation mirror redirect")
			}
			return nil
		},
	}
	geo, err := newSharedGeolocation(ctx, dataDir, redisURL, sharedOptions{
		sourceURL: sourceURL, client: client, pollInterval: time.Minute,
		freshness: 6 * time.Hour, retryInterval: time.Minute,
	})
	if err != nil {
		return nil, err
	}
	return geo, nil
}

func newSharedGeolocation(parent context.Context, dir, redisURL string, opts sharedOptions) (*sharedGeolocation, error) {
	opts.sourceURL = strings.TrimRight(opts.sourceURL, "/")
	u, err := url.Parse(opts.sourceURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("geolocation source must be an HTTPS base URL")
	}
	redisOpts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, errors.New("invalid geolocation Redis URL")
	}
	redisOpts.ContextTimeoutEnabled = true
	workspace, err := openGeoWorkspace(parent, dir)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	s := &sharedGeolocation{
		workspace: workspace, opts: opts, cancel: cancel, done: make(chan struct{}),
		cache: geoCache{redis.NewClient(redisOpts), fmt.Sprintf("netbird:ha:v1:geolocation:{%x}", sha256.Sum256([]byte(opts.sourceURL)))},
	}
	if err := s.start(ctx); err != nil {
		cancel()
		return nil, errors.Join(err, s.cache.rdb.Close(), workspace.close())
	}
	go s.run(ctx)
	return s, nil
}

func (s *sharedGeolocation) start(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		raw, err := s.cache.manifest(ctx)
		if err != nil {
			return err
		}
		if raw != "" {
			err := s.install(ctx, raw)
			if !errors.Is(err, errChanged) && !errors.Is(err, errCorrupt) {
				return err
			}
		} else if err := s.refresh(ctx); err != nil && !errors.Is(err, errOwnership) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *sharedGeolocation) run(ctx context.Context) {
	defer close(s.done)
	ticker := time.NewTicker(s.opts.pollInterval)
	defer ticker.Stop()
	for {
		if err := s.update(ctx); err != nil && ctx.Err() == nil {
			log.WithError(err).Warn("refresh shared geolocation databases")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *sharedGeolocation) update(ctx context.Context) error {
	if err := s.refresh(ctx); err != nil {
		return err
	}
	raw, err := s.cache.manifest(ctx)
	if err != nil || raw == "" || raw == s.manifest {
		return err
	}
	return s.install(ctx, raw)
}

var releaseLease = redis.NewScript(`
redis.call("UNLINK", KEYS[2])
if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) end return 0`)
var renewLease = redis.NewScript(`if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("PEXPIRE", KEYS[1], ARGV[2]) end return 0`)
var markChecked = redis.NewScript(`if redis.call("GET", KEYS[1]) ~= ARGV[1] then return 0 end
redis.call("SET", KEYS[2], "1", "PX", ARGV[2]); return 1`)

func (s *sharedGeolocation) refresh(ctx context.Context) error {
	c := s.cache
	fresh := func() (bool, error) {
		n, err := c.rdb.Exists(ctx, c.checked(), c.active()).Result()
		return n == 2, err
	}
	if ok, err := fresh(); ok || err != nil {
		return err
	}
	id := uuid.NewString()
	owned, err := c.rdb.SetNX(ctx, c.lease(), id, leaseTTL).Result()
	if err != nil || !owned {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if err := releaseLease.Run(cleanup, c.rdb, []string{c.lease(), c.stage(id)}, id).Err(); err != nil {
			log.WithError(err).Debug("release geolocation writer lease")
		}
	}()
	if ok, err := fresh(); ok || err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 9*time.Minute)
	defer cancel()
	ctx, loseLease := context.WithCancelCause(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(leaseTTL / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := checkOwnership(renewLease.Run(ctx, c.rdb, []string{c.lease()}, id, leaseTTL.Milliseconds()).Int64()); err != nil {
					loseLease(errors.Join(errOwnership, err))
					return
				}
			}
		}
	}()
	defer func() { loseLease(context.Canceled); <-done }()
	if err := s.prepareRelease(ctx, id); err != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		if markErr := s.setChecked(ctx, id, s.opts.retryInterval); markErr != nil {
			return errors.Join(err, markErr)
		}
		return err
	}
	return nil
}

func (s *sharedGeolocation) setChecked(ctx context.Context, id string, ttl time.Duration) error {
	return checkOwnership(markChecked.Run(ctx, s.cache.rdb, []string{s.cache.lease(), s.cache.checked()}, id, ttl.Milliseconds()).Int64())
}

func (s *sharedGeolocation) prepareRelease(ctx context.Context, id string) error {
	r, err := readRelease(ctx, s.opts.client, s.opts.sourceURL)
	if err != nil {
		return err
	}
	raw, err := s.cache.manifest(ctx)
	if err != nil {
		return err
	}
	var old geoManifest
	if raw != "" && json.Unmarshal([]byte(raw), &old) == nil {
		if old.Version == r.version() {
			return s.setChecked(ctx, id, s.opts.freshness)
		}
		if date, _, ok := strings.Cut(old.Version, ":"); ok && date > r.city.date {
			return errors.New("geolocation source has an older release than the cache")
		}
	}
	dir, err := os.MkdirTemp(s.workspace.dir, "geo-build-")
	if err != nil {
		return err
	}
	defer removeGeoDir(dir)
	if err := r.prepare(ctx, s.opts.client, dir); err != nil {
		return err
	}
	reader, err := openSharedPair(ctx, dir)
	if err != nil {
		return err
	}
	if err := errors.Join(validateSharedPair(ctx, reader), reader.Stop()); err != nil {
		return err
	}
	return s.cache.publish(ctx, id, dir, r.version(), s.opts.freshness)
}

func validateSharedPair(ctx context.Context, reader *geolocationImpl) error {
	networks := reader.db.Networks()
	if !networks.Next() {
		return errors.Join(errors.New("empty city database"), networks.Err())
	}
	var sample Record
	if _, err := networks.Network(&sample); err != nil {
		return fmt.Errorf("decode city record: %w", err)
	}
	var integrity string
	if err := reader.locationDB.db.WithContext(ctx).Raw("PRAGMA quick_check").Scan(&integrity).Error; err != nil {
		return err
	}
	if integrity != "ok" {
		return errors.New("invalid city locations database")
	}
	return nil
}

func removeGeoDir(dir string) {
	if err := os.RemoveAll(dir); err != nil {
		log.WithError(err).Warn("remove local geolocation generation")
	}
}

func openSharedPair(ctx context.Context, dir string) (*geolocationImpl, error) {
	name := filepath.Join(dir, mmdbLocal)
	city, err := openDB(name)
	if err != nil {
		return nil, err
	}
	if city.Metadata.DatabaseType != "GeoLite2-City" && city.Metadata.DatabaseType != "GeoIP2-City" {
		_ = city.Close()
		return nil, fmt.Errorf("unexpected city database type %q", city.Metadata.DatabaseType)
	}
	path, err := filepath.Abs(filepath.Join(dir, sqliteLocal))
	if err != nil {
		_ = city.Close()
		return nil, err
	}
	uri := "file:" + (&url.URL{Path: filepath.ToSlash(path)}).EscapedPath() + "?mode=ro&immutable=1"
	db, err := gorm.Open(sqlite.Open(uri), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		_ = city.Close()
		return nil, err
	}
	store := &SqliteStore{db: db, filePath: path}
	var sample GeoNames
	if err := db.WithContext(ctx).First(&sample).Error; err != nil {
		return nil, errors.Join(err, city.Close(), store.close())
	}
	return &geolocationImpl{db: city, mmdbPath: name, locationDB: store, stopCh: make(chan struct{})}, nil
}

func (s *sharedGeolocation) install(ctx context.Context, raw string) error {
	dir, err := os.MkdirTemp(s.workspace.dir, "geo-snapshot-")
	if err != nil {
		return err
	}
	version, err := s.cache.restore(ctx, raw, dir)
	if err != nil {
		removeGeoDir(dir)
		if errors.Is(err, errCorrupt) {
			return errors.Join(err, invalidateGeneration.Run(ctx, s.cache.rdb, []string{s.cache.active(), s.cache.checked()}, raw).Err())
		}
		return err
	}
	next, err := openSharedPair(ctx, dir)
	if err != nil {
		removeGeoDir(dir)
		return err
	}
	s.mu.Lock()
	old := s.current
	s.current = next
	s.manifest = raw
	s.mu.Unlock()
	log.WithField("version", version).Info("activated shared geolocation databases")
	return closeSharedPair(old)
}

func closeSharedPair(pair *geolocationImpl) error {
	if pair == nil {
		return nil
	}
	err := pair.Stop()
	removeGeoDir(filepath.Dir(pair.mmdbPath))
	return err
}

func (s *sharedGeolocation) Lookup(ip net.IP) (*Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.current == nil {
		return nil, errors.New("geolocation stopped")
	}
	return s.current.Lookup(ip)
}

func (s *sharedGeolocation) GetAllCountries() ([]Country, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.current == nil {
		return nil, errors.New("geolocation stopped")
	}
	return s.current.GetAllCountries()
}

func (s *sharedGeolocation) GetCitiesByCountry(country string) ([]City, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.current == nil {
		return nil, errors.New("geolocation stopped")
	}
	return s.current.GetCitiesByCountry(country)
}

func (s *sharedGeolocation) Stop() error {
	s.closeOnce.Do(func() {
		s.cancel()
		<-s.done
		s.mu.Lock()
		old := s.current
		s.current = nil
		s.mu.Unlock()
		s.closeErr = errors.Join(closeSharedPair(old), s.cache.rdb.Close(), s.workspace.close())
	})
	return s.closeErr
}
