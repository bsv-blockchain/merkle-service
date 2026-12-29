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
		// The re-registration must be blocked on the row the batch holds,
		// not merely slow to start.
		waitForLockWaiter(t, db, addDone)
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
	// Commit only once the sweep is blocked on the row lock: committing
	// earlier lets its key subquery see the re-armed row and skip it, and the
	// expiry re-check on the DELETE would go untested.
	waitForLockWaiter(t, db, nil)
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

// TestSweeper_PostgresSeenCounterMineTimeDeleteDuringSweep: the mine-time
// BatchDelete of a seen counter lands while a sweep batch holds that counter
// among other expired ones. Both must lock the parent row before its subtree
// rows: in the opposite order each waits for the other, Postgres aborts one
// as a deadlock, and an aborted sweep rolls back the batch, leaving unrelated
// expired counters behind.
func TestSweeper_PostgresSeenCounterMineTimeDeleteDuringSweep(t *testing.T) {
	db := openTestPostgres(t)
	d := postgresDialect()
	sc := newSeenCounter(db, d, 2, 60)
	for _, txid := range []string{"tx-mined", "tx-other"} {
		for _, subtree := range []string{"st1", "st2"} {
			if _, err := sc.Increment(txid, subtree); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := db.ExecContext(context.Background(),
		"UPDATE seen_counters SET expires_at = now() - interval '1 minute'"); err != nil {
		t.Fatal(err)
	}

	var table ttlTable
	for _, tt := range ttlTables {
		if tt.parent == "seen_counters" {
			table = tt
		}
	}
	deleteDone := make(chan error, 1)
	fired := false
	sw := newSweeper(db, d, time.Hour, time.Hour,
		slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	sw.afterParentDelete = func(string) {
		if fired {
			return
		}
		fired = true
		// The block carrying tx-mined is processed while the batch still
		// holds its deleted parent rows.
		go func() { deleteDone <- sc.BatchDelete([]string{"tx-mined"}) }()
		waitForLockWaiter(t, db, deleteDone)
	}
	swept, sweepErr := sw.sweepTable(context.Background(), table)
	if !fired {
		t.Fatal("the sweep never deleted the expired counters")
	}
	var deleteErr error
	select {
	case deleteErr = <-deleteDone:
	case <-time.After(10 * time.Second):
		t.Fatal("the mine-time delete never completed")
	}
	if sweepErr != nil || deleteErr != nil {
		t.Fatalf("sweep err %v, mine-time delete err %v; want both to succeed", sweepErr, deleteErr)
	}
	if swept != 2 {
		t.Errorf("sweep deleted %d counters, want both expired ones", swept)
	}
	var parents, children int
	if err := db.QueryRowContext(context.Background(),
		"SELECT (SELECT count(*) FROM seen_counters), (SELECT count(*) FROM seen_counter_subtrees)",
	).Scan(&parents, &children); err != nil {
		t.Fatal(err)
	}
	if parents != 0 || children != 0 {
		t.Errorf("left %d counters and %d subtree rows, want none", parents, children)
	}
}

// waitForLockWaiter blocks until some backend on the test database waits on a
// heavyweight lock (a row lock held by another transaction), failing the test
// after 10s. finished, when set, fails the test if it delivers first: the
// operation expected to block completed instead.
func waitForLockWaiter(t *testing.T, db *sql.DB, finished <-chan error) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		select {
		case err := <-finished:
			t.Fatalf("finished before blocking on the row lock (err=%v)", err)
		default:
		}
		var waiting int
		if err := db.QueryRowContext(context.Background(),
			"SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'",
		).Scan(&waiting); err != nil {
			t.Fatalf("read pg_stat_activity: %v", err)
		}
		if waiting > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no backend ever blocked on the row lock")
		}
		time.Sleep(10 * time.Millisecond)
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
