package sql

import (
	"bytes"
	"context"
	"errors"
	"fmt"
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
