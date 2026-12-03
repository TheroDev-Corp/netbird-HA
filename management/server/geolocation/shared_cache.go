package geolocation

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	chunkSize = 1 << 20
	leaseTTL  = 30 * time.Second
	stageTTL  = 10 * time.Minute
)

var (
	errOwnership = errors.New("geolocation cache writer lost its lease")
	errChanged   = errors.New("geolocation cache generation changed")
	errCorrupt   = errors.New("invalid geolocation cache entry")
)

var writeChunk = redis.NewScript(`
if redis.call("GET", KEYS[1]) ~= ARGV[1] then return 0 end
redis.call("HSET", KEYS[2], ARGV[2], ARGV[3])
redis.call("PEXPIRE", KEYS[2], ARGV[4])
return 1`)

var publishGeneration = redis.NewScript(`
if redis.call("GET", KEYS[1]) ~= ARGV[1] then return 0 end
if redis.call("HLEN", KEYS[2]) ~= tonumber(ARGV[4]) then return 0 end
redis.call("HSET", KEYS[2], "manifest", ARGV[2])
redis.call("RENAME", KEYS[2], KEYS[3])
redis.call("PERSIST", KEYS[3])
redis.call("SET", KEYS[4], "1", "PX", ARGV[3])
return 1`)

var readChunk = redis.NewScript(`
if redis.call("HGET", KEYS[1], "manifest") ~= ARGV[1] then return false end
if redis.call("HSTRLEN", KEYS[1], ARGV[2]) ~= tonumber(ARGV[3]) then return "" end
return redis.call("HGET", KEYS[1], ARGV[2])`)

var invalidateGeneration = redis.NewScript(`
if redis.call("HGET", KEYS[1], "manifest") == ARGV[1] then
  return redis.call("DEL", KEYS[1], KEYS[2])
end
return 0`)

type cachedFile struct {
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type geoManifest struct {
	Version string     `json:"version"`
	City    cachedFile `json:"city"`
	Names   cachedFile `json:"names"`
}

type geoCache struct {
	rdb    *redis.Client
	prefix string
}

func (c geoCache) lease() string          { return c.prefix + ":lease" }
func (c geoCache) active() string         { return c.prefix + ":active" }
func (c geoCache) checked() string        { return c.prefix + ":checked" }
func (c geoCache) stage(id string) string { return c.prefix + ":stage:" + id }

func checkOwnership(v int64, err error) error {
	if err != nil {
		return err
	}
	if v != 1 {
		return errOwnership
	}
	return nil
}

func (c geoCache) manifest(ctx context.Context) (string, error) {
	raw, err := c.rdb.HGet(ctx, c.active(), "manifest").Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return raw, err
}

func (c geoCache) publish(ctx context.Context, id, dir, version string, fresh time.Duration) error {
	city, err := c.upload(ctx, id, dir, mmdbLocal, maxMMDBSize)
	if err != nil {
		return err
	}
	names, err := c.upload(ctx, id, dir, sqliteLocal, maxSQLiteSize)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(geoManifest{version, city, names})
	if err != nil {
		return err
	}
	chunks := chunkCount(city.Size) + chunkCount(names.Size)
	return checkOwnership(publishGeneration.Run(ctx, c.rdb, []string{c.lease(), c.stage(id), c.active(), c.checked()},
		id, raw, fresh.Milliseconds(), chunks).Int64())
}

func chunkCount(size int64) int64 { return (size + chunkSize - 1) / chunkSize }

func (c geoCache) upload(ctx context.Context, id, dir, name string, limit int64) (cachedFile, error) {
	f, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		return cachedFile{}, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return cachedFile{}, err
	}
	size := st.Size()
	if size <= 0 || size > limit {
		return cachedFile{}, fmt.Errorf("unexpected %s size: %d", name, size)
	}
	hash := sha256.New()
	data := make([]byte, chunkSize)
	for i := int64(0); i < chunkCount(size); i++ {
		data = data[:min(int64(chunkSize), size-i*chunkSize)]
		if _, err := io.ReadFull(io.TeeReader(f, hash), data); err != nil {
			return cachedFile{}, err
		}
		field := fmt.Sprintf("%s:%d", name, i)
		if err := checkOwnership(writeChunk.Run(ctx, c.rdb, []string{c.lease(), c.stage(id)},
			id, field, data, stageTTL.Milliseconds()).Int64()); err != nil {
			return cachedFile{}, err
		}
	}
	return cachedFile{size, hex.EncodeToString(hash.Sum(nil))}, nil
}

func (c geoCache) restore(ctx context.Context, raw string, dir string) (string, error) {
	var m geoManifest
	if err := json.Unmarshal([]byte(raw), &m); err != nil || len(m.Version) != len("20060102::")+4*sha256.Size {
		return "", errCorrupt
	}
	if err := c.restoreFile(ctx, raw, dir, mmdbLocal, m.City, maxMMDBSize); err != nil {
		return "", err
	}
	return m.Version, c.restoreFile(ctx, raw, dir, sqliteLocal, m.Names, maxSQLiteSize)
}

func (c geoCache) restoreFile(ctx context.Context, raw, dir, name string, desc cachedFile, limit int64) (result error) {
	if desc.Size <= 0 || desc.Size > limit || len(desc.SHA256) != 2*sha256.Size {
		return errCorrupt
	}
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, f.Close()) }()
	hash := sha256.New()
	dest := io.MultiWriter(f, hash)
	for i := int64(0); i < chunkCount(desc.Size); i++ {
		size := min(int64(chunkSize), desc.Size-i*chunkSize)
		data, err := readChunk.Run(ctx, c.rdb, []string{c.active()}, raw, fmt.Sprintf("%s:%d", name, i), size).Text()
		if errors.Is(err, redis.Nil) {
			return errChanged
		}
		if err != nil {
			return err
		}
		if int64(len(data)) != size {
			return errCorrupt
		}
		if _, err := io.WriteString(dest, data); err != nil {
			return err
		}
	}
	if hex.EncodeToString(hash.Sum(nil)) != desc.SHA256 {
		return errCorrupt
	}
	return nil
}
