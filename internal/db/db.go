package db

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
)

type DB struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, connStr string) (*DB, error) {
	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		return nil, err
	}
	return &DB{pool: pool}, nil
}

func (d *DB) Close() { d.pool.Close() }

func (d *DB) Write(ctx context.Context, key string, value string) error {
	_, err := d.pool.Exec(ctx,
		"INSERT INTO users (id, value) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value",
		key, value,
	)
	return err
}

func (d *DB) Read(ctx context.Context, key string) (string, error) {
	var value string
	err := d.pool.QueryRow(ctx, "SELECT value FROM users WHERE id = $1", key).Scan(&value)
	return value, err
}
