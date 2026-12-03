package geolocation

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	"gorm.io/driver/sqlite"
)

type geoWorkspace struct {
	dir   string
	db    *sql.DB
	owner *sql.Tx
}

func openGeoWorkspace(ctx context.Context, dataDir string) (*geoWorkspace, error) {
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return nil, err
	}
	path, err := filepath.Abs(filepath.Join(dataDir, "geo-work.lock"))
	if err != nil {
		return nil, err
	}
	// SQLite holds an OS write lock until rollback or process death. Keep the lock
	// file outside the disposable directory so every contender locks the same inode.
	dsn := "file:" + (&url.URL{Path: filepath.ToSlash(path)}).EscapedPath() + "?_busy_timeout=0&_txlock=immediate"
	db, err := sql.Open(sqlite.DriverName, dsn)
	if err != nil {
		return nil, err
	}
	owner, err := db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("lock geolocation workspace: %w", err), db.Close())
	}
	workspace := &geoWorkspace{dir: filepath.Join(dataDir, "geo-work"), db: db, owner: owner}
	if err := os.RemoveAll(workspace.dir); err != nil {
		return nil, errors.Join(err, workspace.close())
	}
	if err := os.Mkdir(workspace.dir, 0700); err != nil {
		return nil, errors.Join(err, workspace.close())
	}
	return workspace, nil
}

func (w *geoWorkspace) close() error {
	return errors.Join(w.owner.Rollback(), w.db.Close())
}
