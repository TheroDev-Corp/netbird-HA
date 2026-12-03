package geolocation

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"
)

const (
	defaultGeoSource = "https://pkgs.netbird.io/geolocation-dbs"
	maxArchiveSize   = 128 << 20
	maxMMDBSize      = 192 << 20
	maxSQLiteSize    = 128 << 20
	maxCityCSVSize   = 64 << 20
	mmdbLocal        = "city.mmdb"
	sqliteLocal      = "cities.db"
)

type sourceArchive struct {
	url      string
	checksum string
	date     string
}

type sourceRelease struct {
	city, names sourceArchive
}

func (r sourceRelease) version() string {
	return r.city.date + ":" + r.city.checksum + ":" + r.names.checksum
}

func readRelease(ctx context.Context, client *http.Client, base string) (sourceRelease, error) {
	city, err := readArchiveMetadata(ctx, client, base, "GeoLite2-City", "tar.gz")
	if err != nil {
		return sourceRelease{}, err
	}
	names, err := readArchiveMetadata(ctx, client, base, "GeoLite2-City-CSV", "zip")
	if err != nil {
		return sourceRelease{}, err
	}
	if city.date != names.date {
		return sourceRelease{}, fmt.Errorf("city and location releases differ: %s and %s", city.date, names.date)
	}
	return sourceRelease{city, names}, nil
}

func getGeo(ctx context.Context, client *http.Client, address string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("geolocation source returned HTTP %d", resp.StatusCode)
	}
	return resp.Body, nil
}

func readArchiveMetadata(ctx context.Context, client *http.Client, base, edition, suffix string) (sourceArchive, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	address := base + "/" + edition + "/download?suffix=" + suffix
	body, err := getGeo(ctx, client, address+".sha256")
	if err != nil {
		return sourceArchive{}, err
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, 1025))
	if err != nil {
		return sourceArchive{}, err
	}
	fields := strings.Fields(string(data))
	if len(data) > 1024 || len(fields) != 2 {
		return sourceArchive{}, errors.New("invalid geolocation checksum response")
	}
	checksum, err := hex.DecodeString(fields[0])
	if err != nil || len(checksum) != sha256.Size {
		return sourceArchive{}, errors.New("invalid geolocation SHA-256")
	}
	name := strings.TrimPrefix(fields[1], "*")
	date := strings.TrimSuffix(strings.TrimPrefix(name, edition+"_"), "."+suffix)
	if _, err := time.Parse("20060102", date); err != nil || name != edition+"_"+date+"."+suffix {
		return sourceArchive{}, fmt.Errorf("invalid release filename for %s", edition)
	}
	return sourceArchive{address, hex.EncodeToString(checksum), date}, nil
}

func copyBounded(dst io.Writer, src io.Reader, limit int64) error {
	n, err := io.Copy(dst, io.LimitReader(src, limit+1))
	if err != nil {
		return err
	}
	if n == 0 || n > limit {
		return fmt.Errorf("unexpected geolocation file size %d (limit %d)", n, limit)
	}
	return nil
}

func writeBounded(name string, src io.Reader, limit int64) error {
	file, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	return errors.Join(copyBounded(file, src, limit), file.Close())
}

func (a sourceArchive) download(ctx context.Context, client *http.Client, name string) error {
	body, err := getGeo(ctx, client, a.url)
	if err != nil {
		return err
	}
	defer body.Close()
	hash := sha256.New()
	if err := writeBounded(name, io.TeeReader(body, hash), maxArchiveSize); err != nil {
		return err
	}
	if hex.EncodeToString(hash.Sum(nil)) != a.checksum {
		return errors.New("geolocation archive checksum mismatch")
	}
	return nil
}

func (r sourceRelease) prepare(ctx context.Context, client *http.Client, dir string) error {
	tgz, zipFile := filepath.Join(dir, "city.tgz"), filepath.Join(dir, "locations.zip")
	if err := r.city.download(ctx, client, tgz); err != nil {
		return err
	}
	if err := extractCity(tgz, filepath.Join(dir, mmdbLocal)); err != nil {
		return err
	}
	if err := r.names.download(ctx, client, zipFile); err != nil {
		return err
	}
	csvFile := filepath.Join(dir, "locations.csv")
	if err := extractLocations(zipFile, csvFile); err != nil {
		return err
	}
	return importCityCSV(ctx, dir, csvFile, sqliteLocal)
}

func extractCity(archive, dst string) error {
	file, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer file.Close()
	gz, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer gz.Close()
	entries := tar.NewReader(io.LimitReader(gz, maxMMDBSize+(1<<20)))
	for {
		header, err := entries.Next()
		if err != nil {
			return fmt.Errorf("find city MMDB: %w", err)
		}
		if header.Typeflag == tar.TypeReg && path.Base(header.Name) == geoLiteCityMMDB {
			return writeBounded(dst, entries, maxMMDBSize)
		}
	}
}

func extractLocations(archive, dst string) error {
	z, err := zip.OpenReader(archive)
	if err != nil {
		return err
	}
	defer z.Close()
	for _, entry := range z.File {
		if !entry.Mode().IsRegular() || path.Base(entry.Name) != geoLiteCityCSV {
			continue
		}
		r, err := entry.Open()
		if err != nil {
			return err
		}
		defer r.Close()
		return writeBounded(dst, r, maxCityCSVSize)
	}
	return errors.New("city locations in English missing from ZIP")
}
