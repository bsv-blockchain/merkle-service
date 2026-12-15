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
// expired registration between the sweeper's key snapshot and its DELETEs
// must not lose its rows. SQLite needs no row lock for it: the re-arm
// commits, and the sweep's now-stale write transaction fails and rolls back.
func TestSweeper_ReArmDuringSQLiteSweepSurvives(t *testing.T) {
	tmp := t.TempDir() + "/race.db"
	db, err := sql.Open("sqlite", "file:"+tmp+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	// Two connections: the sweep holds one for its whole batch, the re-arm
	// needs the other.
	db.SetMaxOpenConns(2)
	t.Cleanup(func() { _ = db.Close() })
	d := sqliteDialect()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	if err := runMigrations(context.Background(), db, d, logger); err != nil {
		t.Fatalf("migrations: %v", err)
	}

	assertReArmSurvivesSweep(t, db, d, nil)
}

// assertReArmSurvivesSweep registers a txid, expires it, and runs one sweep
// that re-registers the txid after selecting its key and before deleting
// anything. beforeDelete, when set, runs after the re-registration has been
// started (and, where it blocks, has had time to reach its lock) and before
// the sweep resumes. The re-registration must end with the txid watched.
func assertReArmSurvivesSweep(t *testing.T, db *sql.DB, d *dialect, beforeDelete func(addDone <-chan error)) {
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
	sw.afterSelect = func(table string) {
		if table != "registrations" || fired {
			return
		}
		fired = true
		// The block was orphaned; the client re-registers to keep watching.
		go func() { addDone <- r.Add("tx-rearm", "http://cb", "tok") }()
		if beforeDelete != nil {
			beforeDelete(addDone)
			return
		}
		if err := <-addDone; err != nil {
			t.Errorf("re-registration: %v", err)
		}
		addDone <- nil
	}
	sw.sweepOnce(context.Background())
	if !fired {
		t.Fatal("the sweep never selected the expired registration")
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
	var expires sql.NullTime
	q := "SELECT expires_at FROM registrations WHERE txid = " + d.placeholder(1)
	if err := db.QueryRowContext(context.Background(), q, "tx-rearm").Scan(&expires); err != nil {
		t.Fatalf("registration row: %v", err)
	}
	if expires.Valid {
		t.Fatalf("the re-armed registration must not expire, expires_at=%v", expires.Time)
	}
}
