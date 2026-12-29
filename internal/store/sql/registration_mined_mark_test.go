package sql

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	storepkg "github.com/bsv-blockchain/merkle-service/internal/store"
)

// TestRegistrationStore_MinedMarkRoundTrip: BatchMarkMined stamps the row and
// sets expires_at; a later AddServingLate for another URL is served the mark
// and keeps both registrations.
func TestRegistrationStore_MinedMarkRoundTrip(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)

	freshMined, freshErr := s.AddServingLate("tx1", "http://cb1", "tok1", nil)
	if freshErr != nil {
		t.Fatalf("AddServingLate: %v", freshErr)
	}
	if freshMined {
		t.Fatal("fresh registration reported mined")
	}

	mark := storepkg.MinedMark{BlockHash: "blk", BlockHeight: 42, SubtreeIndex: 7, Path: []byte{1, 2, 3}}
	if markErr := s.BatchMarkMined(map[string]storepkg.MinedMark{"tx1": mark, "unknown": mark}, 30*time.Minute); markErr != nil {
		t.Fatalf("BatchMarkMined: %v", markErr)
	}

	var got storepkg.MinedMark
	mined, err := s.AddServingLate("tx1", "http://cb2", "tok2", func(m storepkg.MinedMark) error { got = m; return nil })
	if err != nil {
		t.Fatalf("AddServingLate after mark: %v", err)
	}
	if !mined {
		t.Fatal("expected mined=true after BatchMarkMined")
	}
	if got.BlockHash != mark.BlockHash || got.BlockHeight != mark.BlockHeight || got.SubtreeIndex != mark.SubtreeIndex || !bytes.Equal(got.Path, mark.Path) {
		t.Errorf("mark = %+v, want %+v", got, mark)
	}

	var withTTL int
	if qErr := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM registrations WHERE txid = 'tx1' AND expires_at IS NOT NULL").Scan(&withTTL); qErr != nil {
		t.Fatalf("query expires_at: %v", qErr)
	}
	if withTTL != 1 {
		t.Errorf("expires_at not set by BatchMarkMined")
	}

	entries, err := s.Get("tx1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(entries) != 2 {
		t.Errorf("got %d registrations, want 2 (late Add must not disturb the row)", len(entries))
	}

	var unknownRows int
	if qErr := db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM registrations WHERE txid = 'unknown'").Scan(&unknownRows); qErr != nil {
		t.Fatalf("query unknown: %v", qErr)
	}
	if unknownRows != 0 {
		t.Errorf("BatchMarkMined created a row for an unregistered txid")
	}
}

// TestRegistrationStore_MinedMark_ReAddKeepsTTL: Add on a marked row leaves
// expires_at alone (ON CONFLICT DO NOTHING never touches it).
func TestRegistrationStore_MinedMark_ReAddKeepsTTL(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)
	if err := s.Add("tx1", "http://cb1", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := s.BatchMarkMined(map[string]storepkg.MinedMark{"tx1": {BlockHash: "blk", Path: []byte{9}}}, time.Hour); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	var before string
	if err := db.QueryRowContext(context.Background(), "SELECT expires_at FROM registrations WHERE txid = 'tx1'").Scan(&before); err != nil {
		t.Fatalf("read expires_at: %v", err)
	}
	if err := s.Add("tx1", "http://cb2", ""); err != nil {
		t.Fatalf("second Add: %v", err)
	}
	var after string
	if err := db.QueryRowContext(context.Background(), "SELECT expires_at FROM registrations WHERE txid = 'tx1'").Scan(&after); err != nil {
		t.Fatalf("re-read expires_at: %v", err)
	}
	if before == "" || before != after {
		t.Errorf("expires_at changed by a late Add: %q -> %q", before, after)
	}
}

// lateTxID is the txid the late-registration tests below register.
const lateTxID = "tx-late"

// TestRegistrationStore_MinedMark_SameURLAgainIsNotLate: a new URL on a marked
// row is late; a URL already on the row watching again (a subscriber following
// its tx after a reorg) is not, and drops the mark, which may name an orphaned
// block — so a later new URL is not served from it. With and without the cap.
func TestRegistrationStore_MinedMark_SameURLAgainIsNotLate(t *testing.T) {
	for _, maxCallbacks := range []int{0, 5} {
		t.Run(fmt.Sprintf("cap=%d", maxCallbacks), func(t *testing.T) {
			db, d := newTestDB(t)
			s := newRegistrationStore(db, d, maxCallbacks)
			if err := s.Add(lateTxID, "http://cb1", "tok1"); err != nil {
				t.Fatalf("Add: %v", err)
			}
			if err := s.BatchMarkMined(map[string]storepkg.MinedMark{lateTxID: {BlockHash: "orphan", Path: []byte{9}}}, time.Hour); err != nil {
				t.Fatalf("BatchMarkMined: %v", err)
			}
			if mined, err := s.AddServingLate(lateTxID, "http://cb2", "", nil); err != nil || !mined {
				t.Fatalf("new URL = mined %v, err %v; want true, nil", mined, err)
			}
			if mined, err := s.AddServingLate(lateTxID, "http://cb1", "tok1b", nil); err != nil || mined {
				t.Fatalf("same URL again = mined %v, err %v; want false, nil", mined, err)
			}
			entries, err := s.Get(lateTxID)
			if err != nil || len(entries) != 2 {
				t.Fatalf("Get = %+v, %v; want both URLs", entries, err)
			}
			for _, e := range entries {
				if e.URL == "http://cb1" && e.Token != "tok1b" {
					t.Errorf("token not refreshed: %+v", e)
				}
			}
			if mined, err := s.AddServingLate(lateTxID, "http://cb3", "", nil); err != nil || mined {
				t.Fatalf("new URL after the re-watch = mined %v, err %v; want false (mark dropped), nil", mined, err)
			}
		})
	}
}

// TestRegistrationStore_FailedServeStoresNothing: when serving a late
// registration fails (the API's publish), nothing is written — the URL, the
// mark and expires_at are as before — so the retry is served as late again.
func TestRegistrationStore_FailedServeStoresNothing(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)
	if err := s.Add(lateTxID, "http://cb1", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := s.BatchMarkMined(map[string]storepkg.MinedMark{lateTxID: {BlockHash: "blk", Path: []byte{9}}}, time.Hour); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	var before string
	if err := db.QueryRowContext(context.Background(), "SELECT expires_at FROM registrations WHERE txid = '"+lateTxID+"'").Scan(&before); err != nil {
		t.Fatalf("read expires_at: %v", err)
	}
	errPublish := errors.New("kafka unavailable")
	if _, err := s.AddServingLate(lateTxID, "http://late", "", func(storepkg.MinedMark) error { return errPublish }); !errors.Is(err, errPublish) {
		t.Fatalf("failed serve: err %v; want the serve error", err)
	}
	if entries, err := s.Get(lateTxID); err != nil || len(entries) != 1 || entries[0].URL != "http://cb1" {
		t.Fatalf("Get after a failed serve = %+v, %v; want only http://cb1", entries, err)
	}
	served := 0
	if late, err := s.AddServingLate(lateTxID, "http://late", "", func(storepkg.MinedMark) error { served++; return nil }); err != nil || !late || served != 1 {
		t.Fatalf("retry = late %v, served %d, err %v; want true, 1, nil", late, served, err)
	}
	var after string
	if err := db.QueryRowContext(context.Background(), "SELECT expires_at FROM registrations WHERE txid = '"+lateTxID+"'").Scan(&after); err != nil {
		t.Fatalf("re-read expires_at: %v", err)
	}
	if before != after {
		t.Errorf("expires_at changed: %q -> %q", before, after)
	}
}

// TestRegistrationStore_BatchMarkMined_ManyRowsAcrossChunks: a registrant set
// larger than one statement's chunk is marked completely, with the TTL, and
// unknown txids create no rows.
func TestRegistrationStore_BatchMarkMined_ManyRowsAcrossChunks(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)
	ctx := context.Background()

	const n = markChunk*2 + markChunk/2
	marks := make(map[string]storepkg.MinedMark, n+1)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	insertQ := fmt.Sprintf("INSERT INTO registrations (txid) VALUES (%s)", d.placeholder(1)) //nolint:gosec // test-only, internal placeholder
	for i := range n {
		txid := fmt.Sprintf("tx%05d", i)
		if _, execErr := tx.ExecContext(ctx, insertQ, txid); execErr != nil {
			t.Fatalf("insert %s: %v", txid, execErr)
		}
		marks[txid] = storepkg.MinedMark{BlockHash: "blk", BlockHeight: 42, SubtreeIndex: i % 7, Path: []byte{byte(i), byte(i >> 8)}}
	}
	if commitErr := tx.Commit(); commitErr != nil {
		t.Fatalf("commit: %v", commitErr)
	}
	marks["unknown"] = storepkg.MinedMark{BlockHash: "blk", Path: []byte{9}}

	if markErr := s.BatchMarkMined(marks, 30*time.Minute); markErr != nil {
		t.Fatalf("BatchMarkMined: %v", markErr)
	}

	var marked, withTTL, total int
	if qErr := db.QueryRowContext(ctx, "SELECT COUNT(*), COUNT(expires_at), COUNT(mined_block_hash) FROM registrations").Scan(&total, &withTTL, &marked); qErr != nil {
		t.Fatalf("count: %v", qErr)
	}
	if total != n || withTTL != n || marked != n {
		t.Errorf("rows=%d withTTL=%d marked=%d, want %d each (no row for the unknown txid)", total, withTTL, marked, n)
	}
	for _, i := range []int{0, markChunk - 1, markChunk, n - 1} {
		txid := fmt.Sprintf("tx%05d", i)
		var got storepkg.MinedMark
		mined, addErr := s.AddServingLate(txid, "http://cb", "tok", func(m storepkg.MinedMark) error { got = m; return nil })
		if addErr != nil || !mined {
			t.Fatalf("AddServingLate(%s): mined=%v err=%v", txid, mined, addErr)
		}
		want := marks[txid]
		if got.SubtreeIndex != want.SubtreeIndex || !bytes.Equal(got.Path, want.Path) || got.BlockHeight != 42 {
			t.Errorf("%s: mark = %+v, want %+v", txid, got, want)
		}
	}
}

// lateBlock is the block hash of the mark markedRow stamps.
const lateBlock = "blk"

// markedRow returns a store whose lateTxID row holds one URL and a mined mark.
func markedRow(t *testing.T, maxCallbacks int) *registrationStore {
	t.Helper()
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, maxCallbacks)
	if err := s.Add(lateTxID, "http://cb1", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := s.BatchMarkMined(map[string]storepkg.MinedMark{lateTxID: {BlockHash: lateBlock, Path: []byte{9}}}, time.Hour); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	return s
}

// TestRegistrationStore_LateAtCap_NothingServed: a new URL on a marked row
// that is already at the per-txid cap is refused before anything is served.
func TestRegistrationStore_LateAtCap_NothingServed(t *testing.T) {
	s := markedRow(t, 1)
	served := 0
	_, err := s.AddServingLate(lateTxID, "http://late", "", func(storepkg.MinedMark) error { served++; return nil })
	if !errors.Is(err, storepkg.ErrMaxCallbacksPerTxIDExceeded) || served != 0 {
		t.Fatalf("at cap: err %v, served %d; want ErrMaxCallbacksPerTxIDExceeded and nothing served", err, served)
	}
}

// TestRegistrationStore_ServeRunsOutsideTheTransaction: while a late
// registration's serve (the API's Kafka publish) is in progress, the row is
// not locked — the block path can write a mark and another subscriber can
// register — and once the serve returns the URL is stored. A slow publish
// therefore cannot stall the txid or outlive the insert's transaction.
func TestRegistrationStore_ServeRunsOutsideTheTransaction(t *testing.T) {
	s := markedRow(t, 0)
	serving, release := make(chan struct{}), make(chan struct{})
	type result struct {
		late bool
		err  error
	}
	done := make(chan result, 1)
	go func() {
		late, err := s.AddServingLate(lateTxID, "http://late", "", func(storepkg.MinedMark) error {
			close(serving)
			<-release
			return nil
		})
		done <- result{late, err}
	}()
	<-serving

	other := make(chan error, 2)
	go func() { other <- s.Add(lateTxID, "http://cb2", "") }()
	go func() { // the block path stamping the same row again (a re-driven work item)
		other <- s.BatchMarkMined(map[string]storepkg.MinedMark{lateTxID: {BlockHash: lateBlock, Path: []byte{9}}}, time.Hour)
	}()
	for i := 0; i < 2; i++ {
		select {
		case err := <-other:
			if err != nil {
				t.Fatalf("write during the serve: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("a write for the txid blocked while the late registration was being served")
		}
	}

	close(release)
	if r := <-done; r.err != nil || !r.late {
		t.Fatalf("AddServingLate = late %v, err %v; want true, nil", r.late, r.err)
	}
	entries, err := s.Get(lateTxID)
	if err != nil || len(entries) != 3 {
		t.Fatalf("Get = %+v, %v; want cb1, cb2 and the late URL", entries, err)
	}
}

// TestRegistrationStore_MarkMovedDuringServeIsServedAgain: the block path
// re-stamps the row while a late registration is being served (a re-mine).
// The second transaction sees a mark it has not served and serves that too
// before storing the URL.
func TestRegistrationStore_MarkMovedDuringServeIsServedAgain(t *testing.T) {
	s := markedRow(t, 0)
	var served []string
	late, err := s.AddServingLate(lateTxID, "http://late", "", func(m storepkg.MinedMark) error {
		served = append(served, m.BlockHash)
		if len(served) == 1 {
			return s.BatchMarkMined(map[string]storepkg.MinedMark{lateTxID: {BlockHash: "blk2", Path: []byte{8}}}, time.Hour)
		}
		return nil
	})
	if err != nil || !late || len(served) != 2 || served[0] != lateBlock || served[1] != "blk2" {
		t.Fatalf("late %v, served %v, err %v; want true, [blk blk2], nil", late, served, err)
	}
	if entries, err := s.Get(lateTxID); err != nil || len(entries) != 2 {
		t.Fatalf("Get = %+v, %v; want both URLs", entries, err)
	}
}

// TestRegistrationStore_SameLateWatchTwiceAtOnce_KeepsTheMark: two identical
// late /watch calls overlap. The one that stores second finds its URL already
// there; it is still the late registration, not a re-watch, so it reports
// late and leaves the mark for other subscribers.
func TestRegistrationStore_SameLateWatchTwiceAtOnce_KeepsTheMark(t *testing.T) {
	s := markedRow(t, 0)
	late, err := s.AddServingLate(lateTxID, "http://late", "", func(storepkg.MinedMark) error {
		_, innerErr := s.AddServingLate(lateTxID, "http://late", "", func(storepkg.MinedMark) error { return nil })
		return innerErr
	})
	if err != nil || !late {
		t.Fatalf("outer call = late %v, err %v; want true, nil", late, err)
	}
	served := 0
	if late, err := s.AddServingLate(lateTxID, "http://other", "", func(storepkg.MinedMark) error { served++; return nil }); err != nil || !late || served != 1 {
		t.Fatalf("another new URL = late %v, served %d, err %v; want it served from the kept mark", late, served, err)
	}
}

// TestRegistrationStore_CapReachedDuringServe: another subscriber takes the
// last slot while a late registration is being served. The callbacks were
// already queued, so this is the one case where a served URL is refused.
func TestRegistrationStore_CapReachedDuringServe(t *testing.T) {
	s := markedRow(t, 2)
	served := 0
	_, err := s.AddServingLate(lateTxID, "http://late", "", func(storepkg.MinedMark) error {
		served++
		return s.Add(lateTxID, "http://cb2", "")
	})
	if !errors.Is(err, storepkg.ErrMaxCallbacksPerTxIDExceeded) || served != 1 {
		t.Fatalf("err %v, served %d; want ErrMaxCallbacksPerTxIDExceeded after one serve", err, served)
	}
	if entries, err := s.Get(lateTxID); err != nil || len(entries) != 2 {
		t.Fatalf("Get = %+v, %v; want cb1 and cb2 only", entries, err)
	}
}

// TestRegistrationStore_MarkMovedAndURLStoredMeanwhile_ServesTheCurrentMark:
// while a late registration is being served, the block is processed again
// with a different subtree layout and a concurrent identical /watch stores
// the URL. The first call finds its URL already there, but under a mark it
// has not served; it serves that one too, so its caller learns the mark that
// is current, and keeps the mark for other subscribers.
func TestRegistrationStore_MarkMovedAndURLStoredMeanwhile_ServesTheCurrentMark(t *testing.T) {
	s := markedRow(t, 0)
	relaid := storepkg.MinedMark{BlockHash: lateBlock, SubtreeIndex: 3, Path: []byte{7}}
	var served []int
	late, err := s.AddServingLate(lateTxID, "http://late", "", func(m storepkg.MinedMark) error {
		served = append(served, m.SubtreeIndex)
		if len(served) > 1 {
			return nil
		}
		if err := s.BatchMarkMined(map[string]storepkg.MinedMark{lateTxID: relaid}, time.Hour); err != nil {
			return err
		}
		_, innerErr := s.AddServingLate(lateTxID, "http://late", "", func(storepkg.MinedMark) error { return nil })
		return innerErr
	})
	if err != nil || !late || len(served) != 2 || served[0] != 0 || served[1] != 3 {
		t.Fatalf("late %v, served subtrees %v, err %v; want true, [0 3], nil", late, served, err)
	}
	again := 0
	if late, err := s.AddServingLate(lateTxID, "http://other", "", func(storepkg.MinedMark) error { again++; return nil }); err != nil || !late || again != 1 {
		t.Fatalf("another new URL = late %v, served %d, err %v; want it served from the kept mark", late, again, err)
	}
}

// TestRegistrationStore_RepeatServeFailsForAStoredURL_IsNotAnError: as above,
// but serving the mark that became current fails. The registration exists (a
// concurrent identical /watch stored it), so the call succeeds: an error
// would send the caller back as a re-watch, which drops the mark.
func TestRegistrationStore_RepeatServeFailsForAStoredURL_IsNotAnError(t *testing.T) {
	s := markedRow(t, 0)
	relaid := storepkg.MinedMark{BlockHash: lateBlock, SubtreeIndex: 3, Path: []byte{7}}
	calls := 0
	late, err := s.AddServingLate(lateTxID, "http://late", "tok-new", func(storepkg.MinedMark) error {
		calls++
		if calls > 1 {
			return errors.New("kafka unavailable")
		}
		if err := s.BatchMarkMined(map[string]storepkg.MinedMark{lateTxID: relaid}, time.Hour); err != nil {
			return err
		}
		_, innerErr := s.AddServingLate(lateTxID, "http://late", "tok-old", func(storepkg.MinedMark) error { return nil })
		return innerErr
	})
	if err != nil || !late || calls != 2 {
		t.Fatalf("late %v, serve calls %d, err %v; want true, 2, nil", late, calls, err)
	}
	// The call that succeeded carried the newer token; it must be the one
	// stored, as for any /watch that finds its URL already there.
	entries, getErr := s.Get(lateTxID)
	if getErr != nil {
		t.Fatalf("Get: %v", getErr)
	}
	if !slices.Contains(entries, storepkg.CallbackEntry{URL: "http://late", Token: "tok-new"}) {
		t.Errorf("entries = %+v, want the late URL stored with tok-new", entries)
	}
	again := 0
	if late, err := s.AddServingLate(lateTxID, "http://other", "", func(storepkg.MinedMark) error { again++; return nil }); err != nil || !late || again != 1 {
		t.Fatalf("another new URL = late %v, served %d, err %v; want it served from the kept mark", late, again, err)
	}
}

// TestRegistrationStore_MinedMark_ReWatchReArms: a URL already on a marked row
// watching again (a subscriber following its tx after a reorg) re-arms the
// row — expires_at cleared, mark dropped — so the tx is still watched when it
// is mined again past the post-mine TTL. A new URL on the same row keeps the
// TTL (TestRegistrationStore_MinedMark_ReAddKeepsTTL).
func TestRegistrationStore_MinedMark_ReWatchReArms(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)
	if err := s.Add("tx1", "http://cb1", "tok"); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := s.BatchMarkMined(map[string]storepkg.MinedMark{"tx1": {BlockHash: "orphan", Path: []byte{9}}}, time.Hour); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	if err := s.Add("tx1", "http://cb1", "tok"); err != nil {
		t.Fatalf("re-watch: %v", err)
	}
	var expires, mark sql.NullString
	if err := db.QueryRowContext(context.Background(),
		"SELECT expires_at, mined_block_hash FROM registrations WHERE txid = 'tx1'").Scan(&expires, &mark); err != nil {
		t.Fatalf("read row: %v", err)
	}
	if expires.Valid || mark.Valid {
		t.Errorf("re-watch must re-arm the row: expires_at=%v mined_block_hash=%v, want both NULL", expires, mark)
	}
}

// TestRegistrationStore_NewURLOnExpiringRowKeepsTTL: the URL probe also runs
// on an expiring row without a mark (its TTL set by UpdateTTL), so a URL
// already on it re-arms it; a new URL is stored and leaves the TTL alone.
// With and without the cap.
func TestRegistrationStore_NewURLOnExpiringRowKeepsTTL(t *testing.T) {
	for _, maxCallbacks := range []int{0, 5} {
		t.Run(fmt.Sprintf("cap=%d", maxCallbacks), func(t *testing.T) {
			db, d := newTestDB(t)
			s := newRegistrationStore(db, d, maxCallbacks)
			if err := s.Add("tx1", "http://cb1", ""); err != nil {
				t.Fatalf("Add: %v", err)
			}
			if err := s.UpdateTTL("tx1", time.Hour); err != nil {
				t.Fatalf("UpdateTTL: %v", err)
			}
			var before string
			if err := db.QueryRowContext(context.Background(), "SELECT expires_at FROM registrations WHERE txid = 'tx1'").Scan(&before); err != nil {
				t.Fatalf("read expires_at: %v", err)
			}
			if mined, err := s.AddServingLate("tx1", "http://cb2", "tok2", nil); err != nil || mined {
				t.Fatalf("new URL = mined %v, err %v; want false, nil", mined, err)
			}
			var after sql.NullString
			if err := db.QueryRowContext(context.Background(), "SELECT expires_at FROM registrations WHERE txid = 'tx1'").Scan(&after); err != nil {
				t.Fatalf("re-read expires_at: %v", err)
			}
			if !after.Valid || after.String != before {
				t.Errorf("a new URL must leave the TTL alone: %q -> %v", before, after)
			}
			if err := s.Add("tx1", "http://cb2", "tok2b"); err != nil {
				t.Fatalf("re-watch: %v", err)
			}
			if err := db.QueryRowContext(context.Background(), "SELECT expires_at FROM registrations WHERE txid = 'tx1'").Scan(&after); err != nil {
				t.Fatalf("re-read expires_at: %v", err)
			}
			if after.Valid {
				t.Errorf("a re-watch must re-arm the row, expires_at=%v", after)
			}
			if entries, err := s.Get("tx1"); err != nil || !slices.Contains(entries, storepkg.CallbackEntry{URL: "http://cb2", Token: "tok2b"}) || len(entries) != 2 {
				t.Errorf("Get = %+v, %v; want cb1 and cb2 with the refreshed token", entries, err)
			}
		})
	}
}

// TestRegistrationStore_ServedLateKeepsTTLWhenURLStoredMeanwhile: a late
// registration whose URL a concurrent identical /watch stores while the mark
// is being served is still the late registration — it keeps the post-mine
// TTL, as on Aerospike, instead of re-arming the row like a re-watch.
func TestRegistrationStore_ServedLateKeepsTTLWhenURLStoredMeanwhile(t *testing.T) {
	db, d := newTestDB(t)
	s := newRegistrationStore(db, d, 0)
	if err := s.Add(lateTxID, "http://cb1", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := s.BatchMarkMined(map[string]storepkg.MinedMark{lateTxID: {BlockHash: "blk", Path: []byte{9}}}, time.Hour); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	var before string
	if err := db.QueryRowContext(context.Background(), "SELECT expires_at FROM registrations WHERE txid = '"+lateTxID+"'").Scan(&before); err != nil {
		t.Fatalf("read expires_at: %v", err)
	}
	serve := func(storepkg.MinedMark) error {
		// The concurrent identical /watch, landing while this one serves.
		return s.Add(lateTxID, "http://late", "")
	}
	if late, err := s.AddServingLate(lateTxID, "http://late", "", serve); err != nil || !late {
		t.Fatalf("late = %v, err %v; want true, nil", late, err)
	}
	var after sql.NullString
	if err := db.QueryRowContext(context.Background(), "SELECT expires_at FROM registrations WHERE txid = '"+lateTxID+"'").Scan(&after); err != nil {
		t.Fatalf("re-read expires_at: %v", err)
	}
	if !after.Valid || after.String != before {
		t.Errorf("a served late registration must keep the post-mine TTL: %q -> %v", before, after)
	}
}
