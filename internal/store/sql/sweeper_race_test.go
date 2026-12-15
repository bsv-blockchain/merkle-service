package sql

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"testing"
	"time"
)

// TestSweeper_ReArmDuringSQLiteSweepSurvives: a /watch that re-arms an
// expired registration while a sweep batch holds it must end with the txid
// watched — in WAL and in rollback-journal mode (the shipped DSN sets only
// busy_timeout). SQLite runs the batch under its database write lock, so the
// re-arm waits for the commit and recreates the rows.
func TestSweeper_ReArmDuringSQLiteSweepSurvives(t *testing.T) {
	for _, mode := range []string{"wal", "delete"} {
		t.Run(mode, func(t *testing.T) {
			tmp := t.TempDir() + "/race.db"
			db, err := sql.Open("sqlite", "file:"+tmp+"?_pragma=busy_timeout(5000)&_pragma=journal_mode("+mode+")")
			if err != nil {
				t.Fatalf("open sqlite: %v", err)
			}
			// Two connections: the sweep holds one for its whole batch, the
			// re-arm needs the other.
			db.SetMaxOpenConns(2)
			t.Cleanup(func() { _ = db.Close() })
			d := sqliteDialect()
			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			if err := runMigrations(context.Background(), db, d, logger); err != nil {
				t.Fatalf("migrations: %v", err)
			}
			assertReArmSurvivesSweep(t, db, d, nil)
		})
	}
}

// assertReArmSurvivesSweep registers a txid, expires it, and runs one sweep
// that re-registers the txid after the batch has deleted the parent row and
// before it deletes the children or commits. whileHeld, when set, runs while
// the sweep still holds the batch, with the re-registration already started.
// The re-registration must end with the txid watched and not expiring.
func assertReArmSurvivesSweep(t *testing.T, db *sql.DB, d *dialect, whileHeld func(addDone <-chan error)) {
	t.Helper()
	r := newRegistrationStore(db, d, 0)
	if err := r.Add("tx-rearm", "http://cb", "tok"); err != nil {
		t.Fatal(err)
	}
	// Mined, and the post-mine TTL has run out by the time the sweeper looks.
	if err := r.BatchUpdateTTL([]string{"tx-rearm"}, -1*time.Minute); err != nil {
		t.Fatal(err)
	}

	addDone := make(chan error, 1)
	fired := false
	sw := newSweeper(db, d, time.Hour, time.Hour,
		slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	sw.afterParentDelete = func(table string) {
		if table != "registrations" || fired {
			return
		}
		fired = true
		// The block was orphaned; the client re-registers to keep watching.
		go func() { addDone <- r.Add("tx-rearm", "http://cb", "tok") }()
		if whileHeld != nil {
			whileHeld(addDone)
		}
	}
	sw.sweepOnce(context.Background())
	if !fired {
		t.Fatal("the sweep never deleted the expired registration")
	}

	select {
	case err := <-addDone:
		if err != nil {
			t.Fatalf("re-registration: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("re-registration never completed")
	}

	got, err := r.Get("tx-rearm")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].URL != "http://cb" || got[0].Token != "tok" {
		t.Fatalf("a txid re-registered during the sweep must stay watched, got %v", got)
	}
	var expires sql.NullString
	q := "SELECT expires_at FROM registrations WHERE txid = " + d.placeholder(1)
	if err := db.QueryRowContext(context.Background(), q, "tx-rearm").Scan(&expires); err != nil {
		t.Fatalf("registration row: %v", err)
	}
	if expires.Valid {
		t.Fatalf("the re-registered txid must not expire, expires_at=%v", expires.String)
	}
}
