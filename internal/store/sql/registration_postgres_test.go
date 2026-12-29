//go:build e2e_postgres

package sql

import (
	"context"
	"database/sql"
	"testing"
	"time"

	storepkg "github.com/bsv-blockchain/merkle-service/internal/store"
)

// storeURLUnderLock opens a transaction that holds the txid's registrations
// row and inserts callbackURL under it — the second pass of a late /watch for
// the same URL, caught before it commits. The caller commits or rolls back.
func storeURLUnderLock(db *sql.DB, txid, callbackURL string) (*sql.Tx, error) {
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, "SELECT 1 FROM registrations WHERE txid = $1 FOR NO KEY UPDATE", txid); err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO registration_urls (txid, callback_url, callback_token) VALUES ($1, $2, '')", txid, callbackURL,
	); err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	return tx, nil
}

// readArming returns the row's expires_at and mined_block_hash.
func readArming(t *testing.T, db *sql.DB, txid string) (expires, mark sql.NullString) {
	t.Helper()
	if err := db.QueryRowContext(context.Background(),
		"SELECT expires_at::text, mined_block_hash FROM registrations WHERE txid = $1", txid,
	).Scan(&expires, &mark); err != nil {
		t.Fatalf("read registration row: %v", err)
	}
	return expires, mark
}

// TestRegistration_PostgresReWatchBehindSameURLInsertReArms: a /watch whose
// parent-row upsert waits for another /watch that is storing the same URL
// finds that URL once it holds the row, so it is a re-watch: it must re-arm
// the row (expires_at cleared) as well as drop the mark. Deciding the re-arm
// from the upsert's snapshot, which predates the other commit, dropped the
// mark but left the post-mine TTL running.
func TestRegistration_PostgresReWatchBehindSameURLInsertReArms(t *testing.T) {
	db := openTestPostgres(t)
	s := newRegistrationStore(db, postgresDialect(), 0)
	if err := s.Add(lateTxID, "http://cb1", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.BatchMarkMined(map[string]storepkg.MinedMark{lateTxID: {BlockHash: lateBlock, Path: []byte{9}}}, time.Hour); err != nil {
		t.Fatal(err)
	}

	other, err := storeURLUnderLock(db, lateTxID, "http://late")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Rollback() })
	addDone := make(chan error, 1)
	go func() { addDone <- s.Add(lateTxID, "http://late", "tok") }()
	waitForLockWaiter(t, db, addDone)
	if err := other.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-addDone:
		if err != nil {
			t.Fatalf("re-watch: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("re-watch never completed")
	}

	if expires, mark := readArming(t, db, lateTxID); expires.Valid || mark.Valid {
		t.Errorf("re-watch must re-arm the row and drop the mark together: expires_at=%v mined_block_hash=%v, want both NULL", expires, mark)
	}
}

// TestRegistration_PostgresServedLateBehindSameURLInsertKeepsTTL: the same
// interleaving for a late registration that has already served the mark. Its
// storing pass waits for a concurrent identical /watch that stores the URL
// first; finding the URL then does not make it a re-watch, so the post-mine
// TTL and the mark stay.
func TestRegistration_PostgresServedLateBehindSameURLInsertKeepsTTL(t *testing.T) {
	db := openTestPostgres(t)
	s := newRegistrationStore(db, postgresDialect(), 0)
	if err := s.Add(lateTxID, "http://cb1", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.BatchMarkMined(map[string]storepkg.MinedMark{lateTxID: {BlockHash: lateBlock, Path: []byte{9}}}, time.Hour); err != nil {
		t.Fatal(err)
	}
	before, _ := readArming(t, db, lateTxID)

	type result struct {
		late bool
		err  error
	}
	served := make(chan *sql.Tx, 1)
	done := make(chan result, 1)
	go func() {
		late, err := s.AddServingLate(lateTxID, "http://late", "tok", func(storepkg.MinedMark) error {
			tx, err := storeURLUnderLock(db, lateTxID, "http://late")
			if err != nil {
				return err
			}
			served <- tx
			return nil
		})
		done <- result{late, err}
	}()
	var other *sql.Tx
	select {
	case other = <-served:
		t.Cleanup(func() { _ = other.Rollback() })
	case r := <-done:
		t.Fatalf("finished without serving: late %v, err %v", r.late, r.err)
	case <-time.After(10 * time.Second):
		t.Fatal("the late registration was never served")
	}
	waitForLockWaiter(t, db, nil)
	if err := other.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		if r.err != nil || !r.late {
			t.Fatalf("AddServingLate = late %v, err %v; want true, nil", r.late, r.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the late registration never completed")
	}

	expires, mark := readArming(t, db, lateTxID)
	if !expires.Valid || expires.String != before.String {
		t.Errorf("a served late registration must keep the post-mine TTL: %v -> %v", before, expires)
	}
	if !mark.Valid || mark.String != lateBlock {
		t.Errorf("a served late registration must keep the mark, got %v", mark)
	}
}
