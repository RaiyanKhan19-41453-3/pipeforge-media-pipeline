package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Service struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Service { return &Service{pool: pool} }

func HashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

func (s *Service) Verify(ctx context.Context, key string) (string, bool, error) {
	var tenantID string
	var revoked bool
	err := s.pool.QueryRow(ctx,
		`SELECT tenant_id, revoked FROM api_keys WHERE key_hash = $1`, HashKey(key)).
		Scan(&tenantID, &revoked)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("lookup api key: %w", err)
	}
	return tenantID, !revoked, nil
}

func (s *Service) CreateTenant(ctx context.Context, name string) (string, error) {
	id := uuid.NewString()
	_, err := s.pool.Exec(ctx, `INSERT INTO tenants (id, name) VALUES ($1, $2)`, id, name)
	return id, err
}

func (s *Service) CreateAPIKey(ctx context.Context, tenantID, name string) (string, string, error) {
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return "", "", err
	}
	plaintext := "pf_" + hex.EncodeToString(buf)
	id := uuid.NewString()
	_, err := s.pool.Exec(ctx,
		`INSERT INTO api_keys (id, tenant_id, name, key_hash) VALUES ($1, $2, $3, $4)`,
		id, tenantID, name, HashKey(plaintext))
	if err != nil {
		return "", "", fmt.Errorf("insert api key: %w", err)
	}
	return id, plaintext, nil
}

func (s *Service) RevokeAPIKey(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `UPDATE api_keys SET revoked = true WHERE id = $1`, id)
	return err
}

func (s *Service) Healthy(ctx context.Context) error {
	return s.pool.Ping(ctx)
}
