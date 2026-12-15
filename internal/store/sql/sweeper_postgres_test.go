//go:build e2e_postgres

package sql

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// TestSweeper_ReArmDuringPostgresSweepSurvives is the PostgreSQL interleaving
// from the #281 review: a /watch re-arms (expires_at = NULL) a registration
// that a sweep batch is deleting. The re-arm must wait for the batch on the
// row it holds and then recreate the parent and callback rows — not commit a
// callback row under a parent the batch deletes.
func TestSweeper_ReArmDuringPostgresSweepSurvives(t *testing.T) {
	db := openTestPostgres(t)

	assertReArmSurvivesSweep(t, db, postgresDialect(), func(addDone <-chan error) {
		select {
		case err := <-addDone:
			t.Errorf("re-registration finished while the sweep held the expired row (err=%v)", err)
		case <-time.After(500 * time.Millisecond):
		}
	})
}

// TestSweeper_PostgresWaitsForReArmAndKeepsRow: a re-arm that holds the row
// when the sweep reaches it commits first; the sweep, waiting on the row
// lock, must re-check expiry on the committed row and leave it — the key
// subquery's snapshot still lists it as expired.
func TestSweeper_PostgresWaitsForReArmAndKeepsRow(t *testing.T) {
	db := openTestPostgres(t)
	d := postgresDialect()
	r := newRegistrationStore(db, d, 0)
	ctx := context.Background()
	if err := r.Add("tx-locked", "http://cb", "tok"); err != nil {
		t.Fatal(err)
	}
	if err := r.BatchUpdateTTL([]string{"tx-locked"}, -1*time.Minute); err != nil {
		t.Fatal(err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "UPDATE registrations SET expires_at = NULL WHERE txid = $1", "tx-locked"); err != nil {
		t.Fatal(err)
	}

	sw := newSweeper(db, d, time.Hour, time.Hour,
		slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	done := make(chan struct{})
	go func() { sw.sweepOnce(ctx); close(done) }()
	time.Sleep(500 * time.Millisecond) // let the sweep reach the row lock
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the sweep never finished")
	}

	got, err := r.Get("tx-locked")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].URL != "http://cb" {
		t.Fatalf("a row re-armed while the sweep waited must not be swept, got %v", got)
	}
}

// openTestPostgres boots a disposable PostgreSQL container, migrates it, and
// returns a pool with room for a sweep and a concurrent writer. Requires a
// Docker-compatible engine (DOCKER_HOST may point at a podman socket).
func openTestPostgres(t *testing.T) *sql.DB {
	t.Helper()
	ctx := context.Background()
	container, err := tcpostgres.Run(
		ctx,
		"postgres:16-alpine",
		tcpostgres.WithDatabase("merkle"),
		tcpostgres.WithUsername("merkle"),
		tcpostgres.WithPassword("merkle"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		if strings.Contains(err.Error(), "get provider") || strings.Contains(err.Error(), "Docker") {
			t.Skipf("Docker not available; skipping: %v", err)
		}
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("terminate postgres: %v", err)
		}
	})
	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	db.SetMaxOpenConns(4)
	t.Cleanup(func() { _ = db.Close() })
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	if err := runMigrations(ctx, db, postgresDialect(), logger); err != nil {
		t.Fatalf("migrations: %v", err)
	}
	return db
}
