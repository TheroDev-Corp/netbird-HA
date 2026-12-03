package dex

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

// ErrSetupCompleted indicates that a local credential already exists.
var ErrSetupCompleted = errors.New("setup already completed")

// CreateFirstPostgresUser inserts the first local credential in shared Dex storage.
func (p *Provider) CreateFirstPostgresUser(ctx context.Context, email, username, password string) (string, error) {
	dsn, _ := p.yamlConfig.Storage.Config["dsn"].(string)
	cfg, err := parsePostgresDSN(dsn)
	if err != nil {
		return "", errors.New("invalid embedded IdP PostgreSQL configuration")
	}
	// Use the same normalized connection parameters and TLS default as Dex.
	params := url.Values{}
	params.Set("host", cfg.Host)
	params.Set("port", strconv.Itoa(int(cfg.Port)))
	params.Set("dbname", cfg.Database)
	if cfg.User != "" {
		params.Set("user", cfg.User)
	}
	if cfg.Password != "" {
		params.Set("password", cfg.Password)
	}
	mode := cfg.SSL.Mode
	if mode == "" {
		mode = "verify-full"
	}
	params.Set("sslmode", mode)
	db, err := sql.Open("postgres", "postgresql:///?"+params.Encode())
	if err != nil {
		return "", errors.New("open embedded IdP PostgreSQL database")
	}
	defer db.Close()
	return createFirstPostgresUser(ctx, db, email, username, password)
}

func createFirstPostgresUser(ctx context.Context, db *sql.DB, email, username, password string) (string, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return "", fmt.Errorf("hash local password: %w", err)
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return "", fmt.Errorf("begin local user setup: %w", err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			slog.WarnContext(ctx, "rolling back first local credential", "error", err)
		}
	}()
	// Serialize the empty-table check with all credential writers. A process crash
	// releases the lock and either commits or rolls back the credential with it.
	if _, err := tx.ExecContext(ctx, "LOCK TABLE password IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return "", fmt.Errorf("lock local credentials: %w", err)
	}
	userID := uuid.NewString()
	result, err := tx.ExecContext(ctx, `INSERT INTO password (email, hash, username, user_id)
        SELECT $1::text, $2::bytea, $3::text, $4::text
        WHERE NOT EXISTS (SELECT 1 FROM password)`, strings.ToLower(email), hash, username, userID)
	if err != nil {
		return "", fmt.Errorf("insert first local credential: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return "", fmt.Errorf("count first local credentials: %w", err)
	}
	if count == 0 {
		return "", ErrSetupCompleted
	}
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("commit first local credential: %w", err)
	}
	return EncodeDexUserID(userID, LocalConnectorID), nil
}
