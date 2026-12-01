package sql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	storepkg "github.com/bsv-blockchain/merkle-service/internal/store"
)

// newTestDB opens a fresh in-memory SQLite and runs migrations. Each test
// gets its own database — ":memory:" is shared across connections in some
// drivers, so we use a unique temp file per test.
func newTestDB(t *testing.T) (*sql.DB, *dialect) {
	t.Helper()
	tmp := t.TempDir() + "/test.db"
	db, err := sql.Open("sqlite", "file:"+tmp+"?_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	// Single connection keeps BEGIN IMMEDIATE behavior predictable in tests.
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	d := sqliteDialect()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	if err := runMigrations(context.Background(), db, d, logger); err != nil {
		t.Fatalf("migrations: %v", err)
	}
	return db, d
}

func TestRegistrationStore_IdempotentAdd(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)

	for i := 0; i < 3; i++ {
		if err := s.Add("tx1", "http://cb1", ""); err != nil {
			t.Fatalf("Add: %v", err)
		}
	}
	got, err := s.Get("tx1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(got) != 1 || got[0].URL != "http://cb1" {
		t.Fatalf("got %v, want [http://cb1]", got)
	}
}

// TestRegistrationStore_TokenRoundTrip verifies the new callback_token column
// is persisted and retrieved on /watch round-trip, including the
// "re-registration refreshes the token" semantics that let arcade rotate
// without bouncing every txid.
func TestRegistrationStore_TokenRoundTrip(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)

	if err := s.Add("tx1", "http://cb", "tok-v1"); err != nil {
		t.Fatalf("Add: %v", err)
	}
	got, err := s.Get("tx1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(got) != 1 || got[0].URL != "http://cb" || got[0].Token != "tok-v1" {
		t.Fatalf("first round-trip: got %+v, want [{http://cb tok-v1}]", got)
	}

	// Re-register the same URL with a rotated token: Get should now return
	// the new token (refresh-on-conflict).
	if addErr := s.Add("tx1", "http://cb", "tok-v2"); addErr != nil {
		t.Fatalf("Add (rotation): %v", addErr)
	}
	got, err = s.Get("tx1")
	if err != nil {
		t.Fatalf("Get after rotation: %v", err)
	}
	if len(got) != 1 || got[0].Token != "tok-v2" {
		t.Fatalf("rotated round-trip: got %+v, want token tok-v2", got)
	}

	// Empty token is a valid value (back-compat: deployments where arcade
	// hasn't shipped the matching change). Get returns Token = "".
	if addErr := s.Add("tx2", "http://cb2", ""); addErr != nil {
		t.Fatalf("Add empty token: %v", addErr)
	}
	got, err = s.Get("tx2")
	if err != nil {
		t.Fatalf("Get empty token: %v", err)
	}
	if len(got) != 1 || got[0].Token != "" {
		t.Fatalf("empty-token round-trip: got %+v, want token \"\"", got)
	}
}

func TestRegistrationStore_BatchGet(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)
	if err := s.Add("a", "u1", "tok-a1"); err != nil {
		t.Fatal(err)
	}
	if err := s.Add("a", "u2", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Add("b", "u3", "tok-b"); err != nil {
		t.Fatal(err)
	}

	got, err := s.BatchGet([]string{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got["a"]) != 2 {
		t.Fatalf("a urls = %v, want 2", got["a"])
	}
	if len(got["b"]) != 1 {
		t.Fatalf("b urls = %v, want 1", got["b"])
	}
	// Locate u1 and verify token survived the batch fetch.
	foundToken := false
	for _, e := range got["a"] {
		if e.URL == "u1" && e.Token == "tok-a1" {
			foundToken = true
		}
	}
	if !foundToken {
		t.Fatalf("expected (u1, tok-a1) in got[\"a\"]: %+v", got["a"])
	}
	if got["b"][0].Token != "tok-b" {
		t.Fatalf("got[\"b\"][0].Token = %q, want tok-b", got["b"][0].Token)
	}
	if _, ok := got["c"]; ok {
		t.Fatalf("c should not be present")
	}
}

// TestRegistrationStore_BatchChunking is the regression test for the Postgres
// "extended protocol limited to 65535 parameters" failure. Subtrees can carry
// 2^17+ txids; before chunking, BatchGet/BatchUpdateTTL emitted one bind
// parameter per txid in a single statement and Postgres rejected the prepared
// statement, sending the subtree to DLQ after maxAttempts retries. The fix
// chunks both calls into batches of batchParamChunkSize. SQLite has no
// parameter cap, so this test exercises the chunking logic by passing
// 2*batchParamChunkSize+1 txids and verifying results merge correctly across
// chunks.
func TestRegistrationStore_BatchChunking(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)

	const total = 2*batchParamChunkSize + 1
	// Register half of the txids so BatchGet has both hits and misses to merge.
	registered := make(map[string]bool, total/2)
	for i := 0; i < total; i += 2 {
		txid := fmt.Sprintf("tx%06d", i)
		if err := s.Add(txid, fmt.Sprintf("http://cb/%d", i), fmt.Sprintf("tok-%d", i)); err != nil {
			t.Fatalf("Add %s: %v", txid, err)
		}
		registered[txid] = true
	}

	txids := make([]string, total)
	for i := 0; i < total; i++ {
		txids[i] = fmt.Sprintf("tx%06d", i)
	}

	got, err := s.BatchGet(txids)
	if err != nil {
		t.Fatalf("BatchGet across chunks: %v", err)
	}
	if len(got) != len(registered) {
		t.Fatalf("BatchGet returned %d txids, want %d", len(got), len(registered))
	}
	for txid := range registered {
		entries, ok := got[txid]
		if !ok {
			t.Fatalf("missing txid %s in BatchGet result", txid)
		}
		if len(entries) != 1 {
			t.Fatalf("txid %s: %d entries, want 1", txid, len(entries))
		}
	}

	// BatchUpdateTTL must also chunk without erroring out.
	if err := s.BatchUpdateTTL(txids, time.Hour); err != nil {
		t.Fatalf("BatchUpdateTTL across chunks: %v", err)
	}
}

// TestRegistrationStore_MaxCallbacksPerTxID covers F-050: once the per-txid
// callback URL cap is reached, further Add calls return the sentinel error,
// the row count in registration_urls is exactly the cap, and existing rows
// are not mutated.
func TestRegistrationStore_MaxCallbacksPerTxID(t *testing.T) {
	db, d := newTestDB(t)
	const max = 3
	s := newRegistrationStore(db, d, max)

	// First `max` distinct URLs succeed.
	for i := 0; i < max; i++ {
		if err := s.Add("tx1", fmt.Sprintf("http://cb/%d", i), ""); err != nil {
			t.Fatalf("Add #%d: %v", i, err)
		}
	}

	// (max+1)-th distinct URL is rejected with the sentinel.
	err := s.Add("tx1", "http://cb/overflow", "")
	if !errors.Is(err, storepkg.ErrMaxCallbacksPerTxIDExceeded) {
		t.Fatalf("expected ErrMaxCallbacksPerTxIDExceeded, got %v", err)
	}

	// DB count is exactly `max` — the rejected insert did not slip through.
	var count int
	if err := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM registration_urls WHERE txid = ?", "tx1").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != max {
		t.Fatalf("registration_urls count = %d, want %d", count, max)
	}

	// A different txid is unaffected by the first txid's cap.
	if err := s.Add("tx2", "http://cb/tx2", ""); err != nil {
		t.Fatalf("unrelated txid Add: %v", err)
	}
}

// TestRegistrationStore_MaxCallbacksIdempotent verifies that re-registering
// an already-known URL is a no-op and never trips the cap, even when the
// txid is already at `max` distinct URLs.
func TestRegistrationStore_MaxCallbacksIdempotent(t *testing.T) {
	db, d := newTestDB(t)
	const max = 2
	s := newRegistrationStore(db, d, max)

	if err := s.Add("tx1", "http://cb/a", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.Add("tx1", "http://cb/b", ""); err != nil {
		t.Fatal(err)
	}

	// At cap: re-adding either existing URL must succeed (idempotent set add).
	for _, url := range []string{"http://cb/a", "http://cb/b"} {
		if err := s.Add("tx1", url, ""); err != nil {
			t.Fatalf("idempotent re-add of %q: %v", url, err)
		}
	}

	// And a NEW URL still trips the cap.
	if err := s.Add("tx1", "http://cb/c", ""); !errors.Is(err, storepkg.ErrMaxCallbacksPerTxIDExceeded) {
		t.Fatalf("expected ErrMaxCallbacksPerTxIDExceeded, got %v", err)
	}

	// Count should still be exactly `max`.
	var count int
	if err := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM registration_urls WHERE txid = ?", "tx1").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != max {
		t.Fatalf("registration_urls count = %d, want %d", count, max)
	}
}

// TestRegistrationStore_MaxCallbacksDisabled covers the legacy unbounded
// path: when maxCallbacksPerTxID is 0 the cap is disabled and arbitrarily
// many URLs may be registered without ever returning the sentinel.
func TestRegistrationStore_MaxCallbacksDisabled(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)

	for i := 0; i < 25; i++ {
		if err := s.Add("tx1", fmt.Sprintf("http://cb/%d", i), ""); err != nil {
			t.Fatalf("Add #%d: %v", i, err)
		}
	}
	urls, err := s.Get("tx1")
	if err != nil {
		t.Fatal(err)
	}
	if len(urls) != 25 {
		t.Fatalf("got %d urls, want 25 (cap disabled)", len(urls))
	}
}

func TestCallbackDedup_RecordAndExists(t *testing.T) {
	db, d := newTestDB(t)
	s := newCallbackDedup(db, d)

	ok, err := s.Exists("tx", "url", "MINED")
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("Exists=true before Record")
	}

	if err = s.Record("tx", "url", "MINED", 1*time.Hour); err != nil {
		t.Fatal(err)
	}
	ok, err = s.Exists("tx", "url", "MINED")
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("Exists=false after Record")
	}

	// Idempotent re-record.
	if err := s.Record("tx", "url", "MINED", 1*time.Hour); err != nil {
		t.Fatalf("re-record: %v", err)
	}
}

// TestCallbackDedup_DeleteRemovesEntry verifies the /reprocess
// dedup-clear path: a recorded entry can be removed so that a
// freshly-emitted callback for the same (txid, url, statusType) is
// not skipped as a duplicate. Guards
// bsv-blockchain/merkle-service#122.
func TestCallbackDedup_DeleteRemovesEntry(t *testing.T) {
	db, d := newTestDB(t)
	s := newCallbackDedup(db, d)

	if err := s.Record("tx", "url", "BLOCK_PROCESSED", 1*time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("tx", "url", "BLOCK_PROCESSED"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	ok, err := s.Exists("tx", "url", "BLOCK_PROCESSED")
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("Exists=true after Delete; expected false")
	}
}

// TestCallbackDedup_DeleteAbsentKeyIsNoError verifies that calling
// Delete on a key that was never recorded is idempotent (no error
// returned).
func TestCallbackDedup_DeleteAbsentKeyIsNoError(t *testing.T) {
	db, d := newTestDB(t)
	s := newCallbackDedup(db, d)

	if err := s.Delete("never-recorded", "url", "BLOCK_PROCESSED"); err != nil {
		t.Fatalf("Delete on absent key returned %v; want nil", err)
	}
}

// TestCallbackDedup_DeleteDoesNotAffectOtherKeys verifies that Delete
// is scoped exactly to the (txid, url, statusType) triple — a sibling
// entry differing only by statusType is untouched.
func TestCallbackDedup_DeleteDoesNotAffectOtherKeys(t *testing.T) {
	db, d := newTestDB(t)
	s := newCallbackDedup(db, d)

	if err := s.Record("tx", "url", "BLOCK_PROCESSED", 1*time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := s.Record("tx", "url", "STUMP", 1*time.Hour); err != nil {
		t.Fatal(err)
	}

	if err := s.Delete("tx", "url", "BLOCK_PROCESSED"); err != nil {
		t.Fatal(err)
	}

	bp, err := s.Exists("tx", "url", "BLOCK_PROCESSED")
	if err != nil {
		t.Fatal(err)
	}
	if bp {
		t.Error("BLOCK_PROCESSED Exists=true after Delete")
	}
	st, err := s.Exists("tx", "url", "STUMP")
	if err != nil {
		t.Fatal(err)
	}
	if !st {
		t.Error("sibling STUMP entry was wrongly removed")
	}
}

func TestCallbackDedup_TTLExpiry(t *testing.T) {
	db, d := newTestDB(t)
	s := newCallbackDedup(db, d)

	// 1-second TTL so the check-clause can observe the expiry without
	// needing the sweeper goroutine to run.
	if err := s.Record("tx", "url", "MINED", 1*time.Second); err != nil {
		t.Fatal(err)
	}
	// Wait past the TTL. SQLite's CURRENT_TIMESTAMP has second precision so
	// we pad by 2s.
	time.Sleep(2100 * time.Millisecond)
	ok, err := s.Exists("tx", "url", "MINED")
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("Exists should be false after TTL elapses")
	}
}

func TestCallbackURLRegistry_AddGetAll(t *testing.T) {
	db, d := newTestDB(t)
	r := newCallbackURLRegistry(db, d, time.Hour)

	if err := r.Add("http://one", "tok-1"); err != nil {
		t.Fatal(err)
	}
	if err := r.Add("http://two", ""); err != nil {
		t.Fatal(err)
	}
	if err := r.Add("http://one", "tok-1-rotated"); err != nil {
		t.Fatal(err)
	} // duplicate URL — token refreshes

	all, err := r.GetAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 {
		t.Fatalf("got %v, want 2 URLs", all)
	}
	// Verify token is preserved end-to-end and that re-Add rotates it.
	tokenByURL := map[string]string{}
	for _, e := range all {
		tokenByURL[e.URL] = e.Token
	}
	if tokenByURL["http://one"] != "tok-1-rotated" {
		t.Fatalf("expected http://one token tok-1-rotated, got %q", tokenByURL["http://one"])
	}
	if tokenByURL["http://two"] != "" {
		t.Fatalf("expected http://two token \"\", got %q", tokenByURL["http://two"])
	}
}

// TestCallbackURLRegistry_RetentionWindow is the regression test for F-037 /
// issue #23. Pre-fix the SQL registry stored every URL forever; post-fix
// `last_seen_at` is refreshed by Add and rows older than the retention window
// no longer appear in GetAll (and the sweeper deletes them).
func TestCallbackURLRegistry_RetentionWindow(t *testing.T) {
	db, d := newTestDB(t)
	r := newCallbackURLRegistry(db, d, time.Hour)

	if err := r.Add("http://recent", ""); err != nil {
		t.Fatal(err)
	}

	// Insert a stale row by hand — simulates a URL whose last Add was far
	// outside the retention window.
	stale := "http://stale"
	q := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
		"INSERT INTO callback_urls (callback_url, last_seen_at) VALUES (%s, %s)",
		d.placeholder(1), d.intervalSeconds(-2*int(time.Hour/time.Second)),
	)
	if _, err := db.ExecContext(context.Background(), q, stale); err != nil {
		t.Fatalf("seed stale row: %v", err)
	}

	all, err := r.GetAll()
	if err != nil {
		t.Fatalf("GetAll: %v", err)
	}
	for _, e := range all {
		if e.URL == stale {
			t.Fatalf("GetAll returned stale URL %q (retention window not enforced)", e.URL)
		}
	}
	if len(all) != 1 || all[0].URL != "http://recent" {
		t.Fatalf("expected only http://recent, got %v", all)
	}

	// Re-Add the stale URL: that should refresh last_seen_at and bring it
	// back into the active window.
	if err = r.Add(stale, ""); err != nil {
		t.Fatalf("re-Add stale: %v", err)
	}
	all, err = r.GetAll()
	if err != nil {
		t.Fatalf("GetAll after refresh: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("expected 2 URLs after refresh, got %v", all)
	}
}

// TestCallbackURLRegistry_SweeperEvicts confirms the sweeper deletes stale
// URLs (issue #23). Without this, the table would grow unboundedly even
// though GetAll filters — and a long-running deployment would still pay the
// row-count cost for every Add (full-table scan on the unique index).
func TestCallbackURLRegistry_SweeperEvicts(t *testing.T) {
	db, d := newTestDB(t)
	r := newCallbackURLRegistry(db, d, time.Hour)

	if err := r.Add("http://recent", ""); err != nil {
		t.Fatal(err)
	}
	stale := "http://ancient"
	q := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
		"INSERT INTO callback_urls (callback_url, last_seen_at) VALUES (%s, %s)",
		d.placeholder(1), d.intervalSeconds(-2*int(time.Hour/time.Second)),
	)
	if _, err := db.ExecContext(context.Background(), q, stale); err != nil {
		t.Fatalf("seed stale row: %v", err)
	}

	// Use a sweeper interval that won't tick during the test — we drive it
	// directly via sweepOnce so the test is deterministic.
	sw := newSweeper(db, d, time.Hour, time.Hour, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	sw.sweepOnce(context.Background())

	var n int
	if err := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM callback_urls").Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 1 {
		t.Fatalf("after sweep expected 1 row in callback_urls, got %d", n)
	}
}

func TestSeenCounter_ThresholdFiresOnce(t *testing.T) {
	db, d := newTestDB(t)
	s := newSeenCounter(db, d, 3, 86400)

	var firedCount int
	// Increment with 5 distinct subtreeIDs.
	for i := 0; i < 5; i++ {
		res, err := s.Increment("tx", fmt.Sprintf("st%d", i))
		if err != nil {
			t.Fatalf("Increment %d: %v", i, err)
		}
		if res.ThresholdReached {
			firedCount++
		}
	}
	if firedCount != 1 {
		t.Fatalf("threshold fired %d times, want exactly 1", firedCount)
	}

	// Duplicate subtreeID shouldn't bump count further.
	res, err := s.Increment("tx", "st0")
	if err != nil {
		t.Fatal(err)
	}
	if res.ThresholdReached {
		t.Fatal("duplicate subtreeID should not refire threshold")
	}
}

// TestSeenCounter_ConcurrentThresholdFiresOnce is the F-045 regression test:
// many goroutines call Increment for the same txid past the threshold and
// exactly one must observe ThresholdReached=true. The previous
// read-then-update sequence allowed two concurrent callers to both see
// fired=0 and both report fired, producing duplicate SEEN_MULTIPLE_NODES
// callbacks. The fix folds the check + flip into a single conditional UPDATE
// so only one caller wins.
func TestSeenCounter_ConcurrentThresholdFiresOnce(t *testing.T) {
	tmp := t.TempDir() + "/concurrent.db"
	// Allow multiple connections so goroutines actually contend; SQLite
	// serializes writes via its file lock, which is exactly the property we
	// rely on for atomicity. Without WAL + multiple conns the test would just
	// queue every goroutine through one conn and never exercise the race.
	db, err := sql.Open("sqlite", "file:"+tmp+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	db.SetMaxOpenConns(8)
	t.Cleanup(func() { _ = db.Close() })

	d := sqliteDialect()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	if err := runMigrations(context.Background(), db, d, logger); err != nil {
		t.Fatalf("migrations: %v", err)
	}

	const (
		threshold = 5
		workers   = 32
	)
	s := newSeenCounter(db, d, threshold, 86400)

	var firedCount int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			res, err := s.Increment("tx-race", fmt.Sprintf("st%d", i))
			if err != nil {
				t.Errorf("Increment %d: %v", i, err)
				return
			}
			if res.ThresholdReached {
				atomic.AddInt64(&firedCount, 1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if got := atomic.LoadInt64(&firedCount); got != 1 {
		t.Fatalf("F-045 regression: threshold fired %d times across %d concurrent workers, want exactly 1", got, workers)
	}
}

func TestSubtreeCounter_InitAndDecrement(t *testing.T) {
	db, d := newTestDB(t)
	s := newSubtreeCounter(db, d, 600)

	// Stash BlockProcessedData at Init: it must round-trip through block_data and
	// surface only on the final (remaining == 0) decrement — never before.
	wantData := &storepkg.BlockProcessedData{
		MerkleRoot:    "aabbcc",
		SubtreeCount:  3,
		SubtreeHashes: []string{"deadbeef", "feedface"},
		CoinbaseBUMP:  "0102030405",
	}
	if err := s.Init("blk", 3, wantData); err != nil {
		t.Fatal(err)
	}
	for want := 2; want >= 0; want-- {
		got, data, err := s.Decrement("blk")
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Fatalf("Decrement = %d, want %d", got, want)
		}
		if want > 0 {
			if data != nil {
				t.Fatalf("expected nil block data on intermediate decrement (remaining %d), got %+v", got, data)
			}
			continue
		}
		// Final decrement: the stashed data must surface and match. The nil check
		// short-circuits the field comparisons, so data is never dereferenced
		// when nil.
		if data == nil || data.MerkleRoot != wantData.MerkleRoot || data.SubtreeCount != wantData.SubtreeCount ||
			data.CoinbaseBUMP != wantData.CoinbaseBUMP || len(data.SubtreeHashes) != len(wantData.SubtreeHashes) {
			t.Fatalf("block data round-trip mismatch on final decrement: got %+v, want %+v", data, wantData)
		}
	}
}

// Remaining reads the count without changing it, and reports a missing row as
// not found.
func TestSubtreeCounter_Remaining(t *testing.T) {
	db, d := newTestDB(t)
	s := newSubtreeCounter(db, d, 600)

	if _, found, err := s.Remaining("blk"); err != nil || found {
		t.Fatalf("Remaining before Init = found %v, err %v; want false, nil", found, err)
	}
	if err := s.Init("blk", 2, nil); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{2, 2} {
		if got, found, err := s.Remaining("blk"); err != nil || !found || got != want {
			t.Fatalf("Remaining = %d, found %v, err %v; want %d, true, nil", got, found, err, want)
		}
	}
	for want := 1; want >= 0; want-- {
		if _, _, err := s.Decrement("blk"); err != nil {
			t.Fatal(err)
		}
		if got, found, err := s.Remaining("blk"); err != nil || !found || got != want {
			t.Fatalf("Remaining after Decrement = %d, found %v, err %v; want %d, true, nil", got, found, err, want)
		}
	}
}

// TestSubtreeCounter_DecrementMissingRow verifies that Decrement returns
// (0, storepkg.ErrCounterNotFound) — not sql.ErrNoRows, and not (0, nil) —
// when the counter row doesn't exist. The row may legitimately be absent
// because Init never ran (e.g. process crash between Init and message
// publish), or the sweeper purged an expired counter. Returning a typed
// "not found" error lets the worker ack the item without emitting a
// premature BLOCK_PROCESSED while other subtrees of the same block may
// still be in flight; the Aerospike backend behaves the same way, and the
// unbounded-redelivery-loop concern that previously justified (0, nil) was
// resolved when the worker started ack'ing on ErrCounterNotFound.
func TestSubtreeCounter_DecrementMissingRow(t *testing.T) {
	db, d := newTestDB(t)
	s := newSubtreeCounter(db, d, 600)

	got, _, err := s.Decrement("nonexistent-block")
	if !errors.Is(err, storepkg.ErrCounterNotFound) {
		t.Fatalf("Decrement on missing row = (%d, %v), want (0, ErrCounterNotFound)", got, err)
	}
	if got != 0 {
		t.Fatalf("Decrement on missing row = %d, want 0", got)
	}

	// Sanity check: real ErrNoRows must not leak through even after an
	// underlying failure has been observed once.
	if initErr := s.Init("real-blk", 1, nil); initErr != nil {
		t.Fatal(initErr)
	}
	if _, _, decErr := s.Decrement("real-blk"); decErr != nil {
		t.Fatalf("Decrement on existing row: %v", decErr)
	}
	got, _, err = s.Decrement("still-nonexistent")
	if !errors.Is(err, storepkg.ErrCounterNotFound) {
		t.Fatalf("Decrement on missing row = (%d, %v), want (0, ErrCounterNotFound)", got, err)
	}
	if got != 0 {
		t.Fatalf("Decrement on missing row = %d, want 0", got)
	}
	if errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("Decrement leaked sql.ErrNoRows for missing row")
	}
}

// TestSubtreeCounter_DecrementRestampsTTL verifies that Decrement refreshes
// expires_at on every call, matching the Aerospike backend's inactivity-window
// semantics. Without this, the Init-time TTL is a hard deadline on the whole
// block: a block that drains slower than ttlSec would have its counter swept
// mid-flight, after which Decrement maps the missing row to ErrCounterNotFound
// and the worker acks the remaining items with no BLOCK_PROCESSED.
func TestSubtreeCounter_DecrementRestampsTTL(t *testing.T) {
	db, d := newTestDB(t)
	s := newSubtreeCounter(db, d, 600)

	if err := s.Init("blk", 3, nil); err != nil {
		t.Fatal(err)
	}

	// Backdate the row's expiry firmly into the past — the state the sweeper
	// would see for a block that has outlived its Init TTL.
	if _, err := db.ExecContext(
		context.Background(),
		fmt.Sprintf("UPDATE subtree_counters SET expires_at = %s WHERE block_hash = %s", d.intervalSeconds(-3600), d.placeholder(1)),
		"blk",
	); err != nil {
		t.Fatal(err)
	}

	if _, _, err := s.Decrement("blk"); err != nil {
		t.Fatal(err)
	}

	// After Decrement the expiry must be back in the future.
	var future bool
	if err := db.QueryRowContext(
		context.Background(),
		fmt.Sprintf("SELECT expires_at > %s FROM subtree_counters WHERE block_hash = %s", d.now, d.placeholder(1)),
		"blk",
	).Scan(&future); err != nil {
		t.Fatal(err)
	}
	if !future {
		t.Fatal("Decrement did not re-stamp expires_at into the future")
	}
}

func TestSubtreeCounter_ConcurrentDecrement(t *testing.T) {
	db, d := newTestDB(t)
	s := newSubtreeCounter(db, d, 600)

	const initial = 50
	if err := s.Init("blk", initial, nil); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	results := make([]int, initial)
	for i := 0; i < initial; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			v, _, err := s.Decrement("blk")
			if err != nil {
				t.Errorf("Decrement: %v", err)
				return
			}
			results[i] = v
		}(i)
	}
	wg.Wait()

	// Every result in [0, initial-1] must appear exactly once.
	seen := map[int]bool{}
	for _, r := range results {
		if seen[r] {
			t.Fatalf("duplicate result %d", r)
		}
		seen[r] = true
	}
	for want := 0; want < initial; want++ {
		if !seen[want] {
			t.Fatalf("missing result %d", want)
		}
	}
}

// TestSubtreeCounter_ConcurrentDecrementMultiConn is the F-052 regression
// test. The previous implementation opened the SQLite transaction with the
// default deferred isolation, so two connections could both run the
// SELECT before either ran the UPDATE — each saw the same `remaining`
// value and wrote back the same decremented value, silently losing a
// decrement. The fix opens the txn with sql.LevelSerializable, which
// modernc.org/sqlite implements as BEGIN IMMEDIATE: the second connection
// blocks at BEGIN until the first commits, so the read+write pair is
// serialized.
//
// To actually exercise the race we configure the pool with multiple
// connections (the shared newTestDB helper pins MaxOpenConns to 1 and
// trivially serializes everything through the single conn).
func TestSubtreeCounter_ConcurrentDecrementMultiConn(t *testing.T) {
	tmp := t.TempDir() + "/subtree_race.db"
	db, err := sql.Open("sqlite", "file:"+tmp+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	db.SetMaxOpenConns(8)
	t.Cleanup(func() { _ = db.Close() })

	d := sqliteDialect()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	if err := runMigrations(context.Background(), db, d, logger); err != nil {
		t.Fatalf("migrations: %v", err)
	}

	s := newSubtreeCounter(db, d, 600)
	const initial = 64
	if err := s.Init("blk", initial, nil); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	results := make([]int, initial)
	start := make(chan struct{})
	for i := 0; i < initial; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			v, _, err := s.Decrement("blk")
			if err != nil {
				t.Errorf("Decrement: %v", err)
				return
			}
			results[i] = v
		}(i)
	}
	close(start)
	wg.Wait()

	// Every result in [0, initial-1] must appear exactly once. Pre-fix this
	// would fail with duplicates and missing values when two goroutines
	// raced through the SELECT-then-UPDATE.
	seen := map[int]bool{}
	for _, r := range results {
		if seen[r] {
			t.Fatalf("F-052 regression: duplicate Decrement result %d (lost a decrement)", r)
		}
		seen[r] = true
	}
	for want := 0; want < initial; want++ {
		if !seen[want] {
			t.Fatalf("F-052 regression: missing Decrement result %d", want)
		}
	}

	// Final stored value must be 0, not some larger value left behind by
	// clobbered writes.
	var remaining int
	if err := db.QueryRowContext(context.Background(), "SELECT remaining FROM subtree_counters WHERE block_hash = ?", "blk").Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("final remaining = %d, want 0", remaining)
	}
}

func TestCallbackAccumulator_RoundTrip(t *testing.T) {
	db, d := newTestDB(t)
	s := newCallbackAccumulator(db, d, 600)

	if err := s.Append("blk", "u1", []string{"tx1", "tx2"}, 0, []byte{0xAA}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append("blk", "u1", []string{"tx3"}, 1, []byte{0xBB}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append("blk", "u2", []string{"tx4"}, 0, []byte{0xCC}); err != nil {
		t.Fatal(err)
	}

	got, err := s.ReadAndDelete("blk")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d URLs, want 2", len(got))
	}
	if len(got["u1"].Entries) != 2 {
		t.Fatalf("u1 entries = %d, want 2", len(got["u1"].Entries))
	}
	if len(got["u2"].Entries) != 1 {
		t.Fatalf("u2 entries = %d, want 1", len(got["u2"].Entries))
	}

	// Second read returns empty.
	got2, err := s.ReadAndDelete("blk")
	if err != nil {
		t.Fatal(err)
	}
	if got2 != nil {
		t.Fatalf("second read should be nil, got %v", got2)
	}
}

func TestSweeper_DeletesExpiredRows(t *testing.T) {
	db, d := newTestDB(t)
	dedup := newCallbackDedup(db, d)

	// Record one entry with a short TTL (will expire) and one with a long TTL.
	if err := dedup.Record("tx-expired", "u", "MINED", 1*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := dedup.Record("tx-fresh", "u", "MINED", 1*time.Hour); err != nil {
		t.Fatal(err)
	}

	// Wait for the first entry to expire, then sweep.
	time.Sleep(2100 * time.Millisecond)
	sw := newSweeper(db, d, 10*time.Millisecond, time.Hour, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	sw.sweepOnce(context.Background())

	// Verify the expired row is gone at the row level (not just filtered by
	// the expires_at check). Count via SELECT so we don't rely on Exists'
	// own expiry filter.
	var count int
	if err := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM callback_dedup WHERE dedup_key = ?",
		dedupKey("tx-expired", "u", "MINED")).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("expired row still present after sweep: count=%d", count)
	}

	// Fresh entry still exists.
	ok, err := dedup.Exists("tx-fresh", "u", "MINED")
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("fresh entry was deleted")
	}
}

func TestSweeper_StopsOnClose(t *testing.T) {
	db, d := newTestDB(t)
	sw := newSweeper(db, d, 5*time.Millisecond, time.Hour, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))

	ctx, cancel := context.WithCancel(context.Background())
	var started atomic.Bool
	go func() {
		started.Store(true)
		sw.run(ctx)
	}()
	// Let it tick a few times.
	time.Sleep(50 * time.Millisecond)
	cancel()

	done := make(chan struct{})
	go func() {
		sw.waitStopped()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("sweeper did not stop after cancel")
	}
}

// Ensure all SQL stores actually satisfy the exported interfaces.
func TestSQLBackend_InterfaceSatisfaction(t *testing.T) {
	db, d := newTestDB(t)
	var (
		_ storepkg.RegistrationStore        = newRegistrationStore(db, d, 0)
		_ storepkg.CallbackDedupStore       = newCallbackDedup(db, d)
		_ storepkg.CallbackURLRegistry      = newCallbackURLRegistry(db, d, time.Hour)
		_ storepkg.CallbackAccumulatorStore = newCallbackAccumulator(db, d, 60)
		_ storepkg.SeenCounterStore         = newSeenCounter(db, d, 3, 86400)
		_ storepkg.SubtreeCounterStore      = newSubtreeCounter(db, d, 60)
	)
}

func TestMigrations_Idempotent(t *testing.T) {
	db, d := newTestDB(t)
	// Run migrations a second time — should be a no-op.
	if err := runMigrations(context.Background(), db, d, nil); err != nil {
		t.Fatalf("second migration run failed: %v", err)
	}
	var count int
	if err := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM schema_migrations").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count == 0 {
		t.Fatal("schema_migrations empty after run")
	}
}

// Several service instances starting at once against one SQLite file must not
// apply the same migration twice (#43). Each *sql.DB stands in for a process.
func TestMigrations_ConcurrentSQLiteStarts(t *testing.T) {
	for _, tc := range []struct {
		name        string
		query       string
		wantTimeout int
	}{
		// No busy_timeout of its own: the harshest case, which failed with
		// SQLITE_BUSY at once before this fix.
		{name: "no busy_timeout", query: "", wantTimeout: 0},
		// The form docs/sql-backend.md documents.
		{name: "documented busy_timeout", query: "?_pragma=busy_timeout(5000)", wantTimeout: 5000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testConcurrentSQLiteStarts(t, "file:"+t.TempDir()+"/concurrent.db"+tc.query, tc.wantTimeout)
		})
	}
}

func testConcurrentSQLiteStarts(t *testing.T, dsn string, wantTimeout int) {
	t.Helper()
	migs, err := loadMigrations()
	if err != nil {
		t.Fatal(err)
	}

	const starts = 6
	dbs := make([]*sql.DB, starts)
	for i := range dbs {
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1) // one connection, so the busy_timeout check below sees it
		t.Cleanup(func() { _ = db.Close() })
		dbs[i] = db
	}

	var wg sync.WaitGroup
	errs := make(chan error, starts)
	begin := make(chan struct{})
	for _, db := range dbs {
		wg.Add(1)
		go func(db *sql.DB) {
			defer wg.Done()
			<-begin
			errs <- runMigrations(context.Background(), db, sqliteDialect(), nil)
		}(db)
	}
	close(begin)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("concurrent start failed: %v", err)
		}
	}

	var count int
	if err := dbs[0].QueryRowContext(context.Background(), "SELECT COUNT(*) FROM schema_migrations").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != len(migs) {
		t.Fatalf("schema_migrations has %d rows, want %d", count, len(migs))
	}

	// The migration raised busy_timeout only for itself.
	for i, db := range dbs {
		var timeout int
		if err := db.QueryRowContext(context.Background(), "PRAGMA busy_timeout").Scan(&timeout); err != nil {
			t.Fatal(err)
		}
		if timeout != wantTimeout {
			t.Errorf("start %d: busy_timeout left at %d, want the DSN's %d", i, timeout, wantTimeout)
		}
		// No transaction was left open on the pooled connection.
		if _, err := db.ExecContext(context.Background(), "BEGIN"); err != nil {
			t.Errorf("start %d: connection left inside a transaction: %v", i, err)
		} else if _, err := db.ExecContext(context.Background(), "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
	}
}

// A start that finds another writer holding the SQLite lock waits for it
// instead of failing (#43).
func TestMigrations_SQLiteWaitsForWriteLock(t *testing.T) {
	path := t.TempDir() + "/locked.db"
	holderDB, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = holderDB.Close() })
	holder, err := holderDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Close() }()
	if _, err = holder.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}

	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	done := make(chan error, 1)
	go func() { done <- runMigrations(context.Background(), db, sqliteDialect(), nil) }()

	select {
	case err := <-done:
		t.Fatalf("migration finished while another writer held the lock: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	if _, err := holder.ExecContext(context.Background(), "COMMIT"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("migration after the lock was released: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("migration still waiting after the lock was released")
	}
}

// A start cancelled while it waits for the lock returns an error and leaves
// its pooled connection clean: no open transaction, busy_timeout restored.
func TestMigrations_SQLiteCancelledWhileWaiting(t *testing.T) {
	// SQLite's busy wait ignores ctx, so keep it short here.
	prev := sqliteMigrationBusyTimeoutMs
	sqliteMigrationBusyTimeoutMs = 500
	t.Cleanup(func() { sqliteMigrationBusyTimeoutMs = prev })

	path := t.TempDir() + "/cancel.db"
	holderDB, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = holderDB.Close() })
	holder, err := holderDB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Close() }()
	if _, err = holder.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}

	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := runMigrations(ctx, db, sqliteDialect(), nil); err == nil {
		t.Fatal("migration succeeded while another writer held the lock")
	}
	if _, err := holder.ExecContext(context.Background(), "COMMIT"); err != nil {
		t.Fatal(err)
	}

	var timeout int
	if err := db.QueryRowContext(context.Background(), "PRAGMA busy_timeout").Scan(&timeout); err != nil {
		t.Fatal(err)
	}
	if timeout != 0 {
		t.Errorf("busy_timeout left at %d, want 0", timeout)
	}
	if _, err := db.ExecContext(context.Background(), "BEGIN"); err != nil {
		t.Errorf("connection left inside a transaction: %v", err)
	} else if _, err := db.ExecContext(context.Background(), "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	// And a later start completes normally.
	if err := runMigrations(context.Background(), db, sqliteDialect(), nil); err != nil {
		t.Fatalf("migration after cancellation: %v", err)
	}
}

// TestSeenCounter_BatchIncrement verifies the batched path preserves the
// per-txid Increment semantics: unique-subtree counting, exactly-once
// threshold fire across successive batches, and idempotent re-runs.
func TestSeenCounter_BatchIncrement(t *testing.T) {
	db, d := newTestDB(t)
	s := newSeenCounter(db, d, 2, 86400)

	txids := []string{"tx-a", "tx-b", "tx-c"}

	// First subtree: every txid at count 1, none fired.
	results, err := s.BatchIncrement(txids, "st1")
	if err != nil {
		t.Fatalf("BatchIncrement st1: %v", err)
	}
	if len(results) != len(txids) {
		t.Fatalf("results for %d txids, want %d", len(results), len(txids))
	}
	for txid, res := range results {
		if res.NewCount != 1 || res.ThresholdReached {
			t.Errorf("%s after st1: count=%d fired=%v, want count=1 fired=false", txid, res.NewCount, res.ThresholdReached)
		}
	}

	// Second distinct subtree: every txid crosses threshold=2 exactly once.
	results, err = s.BatchIncrement(txids, "st2")
	if err != nil {
		t.Fatalf("BatchIncrement st2: %v", err)
	}
	for txid, res := range results {
		if res.NewCount != 2 || !res.ThresholdReached {
			t.Errorf("%s after st2: count=%d fired=%v, want count=2 fired=true", txid, res.NewCount, res.ThresholdReached)
		}
	}

	// Idempotent re-run of the same batch: counts unchanged, no re-fire.
	results, err = s.BatchIncrement(txids, "st2")
	if err != nil {
		t.Fatalf("BatchIncrement st2 rerun: %v", err)
	}
	for txid, res := range results {
		if res.NewCount != 2 || res.ThresholdReached {
			t.Errorf("%s after st2 rerun: count=%d fired=%v, want count=2 fired=false (exactly-once)", txid, res.NewCount, res.ThresholdReached)
		}
	}
}

// TestSeenCounter_BatchDelete pins the mine-time cleanup: once a txid is
// mined its seen counter is dead weight (the counter exists to track
// pre-mine propagation), so the worker batch-deletes counters for the mined
// registered txids. Deletion must remove both the counter row and its
// per-subtree child rows, so a hypothetical later increment starts fresh.
func TestSeenCounter_BatchDelete(t *testing.T) {
	db, d := newTestDB(t)
	s := newSeenCounter(db, d, 3, 86400)

	for _, txid := range []string{"tx-a", "tx-b", "tx-keep"} {
		for i := 0; i < 2; i++ {
			if _, err := s.Increment(txid, fmt.Sprintf("st%d", i)); err != nil {
				t.Fatalf("Increment(%s): %v", txid, err)
			}
		}
	}

	if err := s.BatchDelete([]string{"tx-a", "tx-b", "tx-absent"}); err != nil {
		t.Fatalf("BatchDelete: %v", err)
	}

	// Deleted txids restart from a clean slate.
	res, err := s.Increment("tx-a", "st-new")
	if err != nil {
		t.Fatalf("Increment after delete: %v", err)
	}
	if res.NewCount != 1 {
		t.Errorf("count after delete+increment = %d, want 1 (fresh counter)", res.NewCount)
	}

	// Untouched txid keeps its history.
	res, err = s.Increment("tx-keep", "st2")
	if err != nil {
		t.Fatalf("Increment(tx-keep): %v", err)
	}
	if res.NewCount != 3 {
		t.Errorf("tx-keep count = %d, want 3 (2 prior + 1 new)", res.NewCount)
	}
}

// TestSeenCounter_IncrementRestampsTTL verifies that every Increment re-stamps
// expires_at (inactivity-window semantics, matching the Aerospike backend) —
// including rows created before migration 0009, whose expires_at is NULL until
// their next sighting.
func TestSeenCounter_IncrementRestampsTTL(t *testing.T) {
	db, d := newTestDB(t)
	s := newSeenCounter(db, d, 3, 86400)

	if _, err := s.Increment("tx-ttl", "st1"); err != nil {
		t.Fatal(err)
	}

	// Backdate the row's expiry firmly into the past — the state the sweeper
	// would see for a txid with no recent sightings.
	if _, err := db.ExecContext(
		context.Background(),
		fmt.Sprintf("UPDATE seen_counters SET expires_at = %s WHERE txid = %s", d.intervalSeconds(-3600), d.placeholder(1)),
		"tx-ttl",
	); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Increment("tx-ttl", "st2"); err != nil {
		t.Fatal(err)
	}

	var future bool
	if err := db.QueryRowContext(
		context.Background(),
		fmt.Sprintf("SELECT expires_at > %s FROM seen_counters WHERE txid = %s", d.now, d.placeholder(1)),
		"tx-ttl",
	).Scan(&future); err != nil {
		t.Fatal(err)
	}
	if !future {
		t.Fatal("Increment did not re-stamp expires_at into the future")
	}

	// A legacy row (NULL expires_at, as left by migration 0009) picks up an
	// expiry on its next increment.
	if _, err := db.ExecContext(
		context.Background(),
		fmt.Sprintf("UPDATE seen_counters SET expires_at = NULL WHERE txid = %s", d.placeholder(1)),
		"tx-ttl",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Increment("tx-ttl", "st3"); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(
		context.Background(),
		fmt.Sprintf("SELECT expires_at IS NOT NULL FROM seen_counters WHERE txid = %s", d.placeholder(1)),
		"tx-ttl",
	).Scan(&future); err != nil {
		t.Fatal(err)
	}
	if !future {
		t.Fatal("Increment left a legacy NULL expires_at unstamped")
	}
}

// TestSweeper_DeletesExpiredSeenCounters verifies the sweeper reclaims expired
// seen counters along with their child subtree rows, leaves active counters
// alone, and never touches legacy rows whose expires_at is still NULL.
func TestSweeper_DeletesExpiredSeenCounters(t *testing.T) {
	db, d := newTestDB(t)
	s := newSeenCounter(db, d, 3, 86400)

	for txid, subtree := range map[string]string{
		"tx-expired": "st1",
		"tx-fresh":   "st2",
		"tx-legacy":  "st3",
	} {
		if _, err := s.Increment(txid, subtree); err != nil {
			t.Fatal(err)
		}
	}

	// Expire one counter and strip another back to the pre-0009 NULL state.
	if _, err := db.ExecContext(
		context.Background(),
		fmt.Sprintf("UPDATE seen_counters SET expires_at = %s WHERE txid = %s", d.intervalSeconds(-3600), d.placeholder(1)),
		"tx-expired",
	); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(
		context.Background(),
		fmt.Sprintf("UPDATE seen_counters SET expires_at = NULL WHERE txid = %s", d.placeholder(1)),
		"tx-legacy",
	); err != nil {
		t.Fatal(err)
	}

	sw := newSweeper(db, d, 10*time.Millisecond, time.Hour, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})))
	sw.sweepOnce(context.Background())

	counts := func(txid string) (parents, children int) {
		if err := db.QueryRowContext(context.Background(),
			fmt.Sprintf("SELECT COUNT(*) FROM seen_counters WHERE txid = %s", d.placeholder(1)), txid).Scan(&parents); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(context.Background(),
			fmt.Sprintf("SELECT COUNT(*) FROM seen_counter_subtrees WHERE txid = %s", d.placeholder(1)), txid).Scan(&children); err != nil {
			t.Fatal(err)
		}
		return parents, children
	}

	if p, c := counts("tx-expired"); p != 0 || c != 0 {
		t.Fatalf("expired counter not fully swept: parents=%d children=%d", p, c)
	}
	if p, c := counts("tx-fresh"); p != 1 || c != 1 {
		t.Fatalf("fresh counter was swept: parents=%d children=%d", p, c)
	}
	if p, c := counts("tx-legacy"); p != 1 || c != 1 {
		t.Fatalf("legacy NULL-expiry counter was swept: parents=%d children=%d", p, c)
	}
}
