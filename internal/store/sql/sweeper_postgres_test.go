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

// newPostgresTestDB boots a disposable PostgreSQL container and runs the
// migrations against it. Requires Docker on the host.
func newPostgresTestDB(t *testing.T) (*sql.DB, *dialect) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping PostgreSQL test in short mode")
	}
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
		if termErr := container.Terminate(context.Background()); termErr != nil {
			t.Logf("terminate postgres: %v", termErr)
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
	t.Cleanup(func() { _ = db.Close() })

	d := postgresDialect()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	if err := runMigrations(ctx, db, d, logger); err != nil {
		t.Fatalf("migrations: %v", err)
	}
	return db, d
}

// waitForLockWaiterOrDone returns once done is closed or some other backend
// is blocked waiting on a lock, whichever happens first.
func waitForLockWaiterOrDone(t *testing.T, db *sql.DB, done <-chan struct{}) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-done:
			return
		default:
		}
		var waiting int
		if err := db.QueryRowContext(context.Background(),
			"SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()",
		).Scan(&waiting); err != nil {
			t.Fatalf("poll pg_stat_activity: %v", err)
		}
		if waiting > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for the concurrent transaction to finish or block on a lock")
}

// expireRegistration registers txid and models its post-mine TTL having run
// out, so the next sweep selects it.
func expireRegistration(t *testing.T, r *registrationStore, txid string) {
	t.Helper()
	if err := r.Add(txid, "http://cb", "tok"); err != nil {
		t.Fatal(err)
	}
	if err := r.BatchUpdateTTL([]string{txid}, -1*time.Minute); err != nil {
		t.Fatal(err)
	}
}

// assertWatched fails unless txid is registered with no expiry and still
// carries its callback.
func assertWatched(t *testing.T, db *sql.DB, r *registrationStore, txid string) {
	t.Helper()
	got, err := r.Get(txid)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].URL != "http://cb" || got[0].Token != "tok" {
		t.Fatalf("a re-registered tx must still be watched after the sweep, got callbacks %v", got)
	}
	var expiresAt sql.NullTime
	if err := db.QueryRowContext(context.Background(),
		"SELECT expires_at FROM registrations WHERE txid = $1", txid,
	).Scan(&expiresAt); err != nil {
		t.Fatalf("registrations row for a re-registered tx: %v", err)
	}
	if expiresAt.Valid {
		t.Fatalf("a re-registered tx must not expire, got expires_at = %v", expiresAt.Time)
	}
}

// TestSweeperPostgres_ReAddAfterSelectionKeepsWatch covers a /watch landing
// between the sweeper selecting an expired txid and deleting it. The
// re-registration reports success, so the txid must still be watched once
// both have committed — either the sweep backs off or the re-add re-creates
// what the sweep deleted. Run with and without the per-txid callback cap,
// which takes Add through a different (locking) path.
func TestSweeperPostgres_ReAddAfterSelectionKeepsWatch(t *testing.T) {
	db, d := newPostgresTestDB(t)

	for _, tc := range []struct {
		name         string
		maxCallbacks int
	}{
		{name: "uncapped", maxCallbacks: 0},
		{name: "capped", maxCallbacks: 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRegistrationStore(db, d, tc.maxCallbacks)
			txid := "tx-reorged-" + tc.name
			expireRegistration(t, r, txid)

			sw := newSweeper(db, d, time.Hour, time.Hour, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
			addDone := make(chan struct{})
			var addErr error
			selected := false
			sw.onExpiredKeys = func(parent string, keys []interface{}) {
				if parent != "registrations" {
					return
				}
				for _, k := range keys {
					if k == txid {
						selected = true
					}
				}
				if !selected {
					t.Fatalf("sweeper did not select the expired txid, got keys %v", keys)
				}
				go func() {
					defer close(addDone)
					addErr = r.Add(txid, "http://cb", "tok")
				}()
				waitForLockWaiterOrDone(t, db, addDone)
			}
			sw.sweepOnce(context.Background())

			if !selected {
				t.Fatal("sweeper never selected the expired txid; the interleaving was not exercised")
			}
			select {
			case <-addDone:
			case <-time.After(10 * time.Second):
				t.Fatal("re-registration did not complete after the sweep committed")
			}
			if addErr != nil {
				t.Fatalf("re-registration: %v", addErr)
			}
			assertWatched(t, db, r, txid)
		})
	}
}

// TestSweeperPostgres_InFlightReAddIsNotSwept covers the opposite order: a
// re-registration has cleared expires_at but not yet committed when the sweep
// runs. The sweep must not delete the registration from under it.
func TestSweeperPostgres_InFlightReAddIsNotSwept(t *testing.T) {
	db, d := newPostgresTestDB(t)
	r := newRegistrationStore(db, d, 0)
	const txid = "tx-reorged"
	expireRegistration(t, r, txid)

	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	// The first statement of Add: re-arm the parent row.
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO registrations (txid) VALUES ($1) ON CONFLICT (txid) DO UPDATE SET expires_at = NULL", txid,
	); err != nil {
		t.Fatal(err)
	}

	sw := newSweeper(db, d, time.Hour, time.Hour, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		sw.sweepOnce(ctx)
	}()
	waitForLockWaiterOrDone(t, db, sweepDone)

	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sweepDone:
	case <-time.After(10 * time.Second):
		t.Fatal("sweep did not complete after the re-registration committed")
	}
	assertWatched(t, db, r, txid)
}
