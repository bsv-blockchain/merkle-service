//go:build integration

package store_test

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"

	"github.com/bsv-blockchain/merkle-service/internal/store"
)

// TestRegistrationStore_MinedMark_RoundTripAndTTLPreserved: BatchMarkMined
// writes the mark and the post-mine TTL in one batch; a later
// AddServingLate for another URL is served the mark and leaves the TTL in
// place (the pre-fix Add reset it to never-expire).
func TestRegistrationStore_MinedMark_RoundTripAndTTLPreserved(t *testing.T) {
	client := newAerospikeClient(t)
	setName := uniqueSet(t, "reg_mined")
	regStore := store.NewRegistrationStore(client, setName, 3, 100, 0, slog.Default())

	txid := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	mined, err := regStore.AddServingLate(txid, "https://a.example/cb", "tok-a", nil)
	if err != nil {
		t.Fatalf("AddServingLate: %v", err)
	}
	if mined {
		t.Fatal("fresh registration reported mined")
	}

	mark := store.MinedMark{
		BlockHash:    "00000000000000001499a2239b7a2f921fd1b932669dba773f4a77bc48ceb0d5",
		BlockHeight:  974207,
		SubtreeIndex: 3,
		Path:         []byte{0xde, 0xad, 0xbe, 0xef},
	}
	if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: mark}, 30*time.Minute); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}

	var got store.MinedMark
	mined, err = regStore.AddServingLate(txid, "https://b.example/cb", "tok-b", func(m store.MinedMark) error { got = m; return nil })
	if err != nil {
		t.Fatalf("AddServingLate after mark: %v", err)
	}
	if !mined {
		t.Fatal("expected mined=true after BatchMarkMined")
	}
	if got.BlockHash != mark.BlockHash || got.BlockHeight != mark.BlockHeight || got.SubtreeIndex != mark.SubtreeIndex || !bytes.Equal(got.Path, mark.Path) {
		t.Errorf("mark = %+v, want %+v", got, mark)
	}

	entries, err := regStore.Get(txid)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(entries) != 2 {
		t.Errorf("got %d registrations, want 2", len(entries))
	}

	key, err := as.NewKey("test", setName, txid)
	if err != nil {
		t.Fatalf("NewKey: %v", err)
	}
	rec, err := client.Client().GetHeader(nil, key)
	if err != nil {
		t.Fatalf("GetHeader: %v", err)
	}
	// 30 min minus the few seconds this test took; a reset would read as
	// 0 (never expire) or the namespace default.
	if rec.Expiration < 1700 || rec.Expiration > 1800 {
		t.Errorf("record TTL after late Add = %d s, want ~1800 (post-mine TTL preserved)", rec.Expiration)
	}
}

// TestRegistrationStore_MinedMark_SameURLAgainReArms: a URL already on a mined
// record that watches the txid again (a subscriber following its tx after a
// reorg) is not a late registration, and re-arms the record past the post-mine
// TTL so a re-mine after that TTL is still seen — the behaviour the update path
// had before late registration recovery.
func TestRegistrationStore_MinedMark_SameURLAgainReArms(t *testing.T) {
	client := newAerospikeClient(t)
	setName := uniqueSet(t, "reg_rewatch")
	regStore := store.NewRegistrationStore(client, setName, 3, 100, 0, slog.Default())

	txid := "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	if err := regStore.Add(txid, "https://a.example/cb", "tok-a"); err != nil {
		t.Fatalf("Add: %v", err)
	}
	mark := store.MinedMark{BlockHash: "orphan", BlockHeight: 1, Path: []byte{1}}
	if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: mark}, 30*time.Minute); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	if mined, err := regStore.AddServingLate(txid, "https://a.example/cb", "tok-a", nil); err != nil || mined {
		t.Fatalf("same URL again = mined %v, err %v; want false, nil", mined, err)
	}

	key, err := as.NewKey("test", setName, txid)
	if err != nil {
		t.Fatalf("NewKey: %v", err)
	}
	rec, err := client.Client().GetHeader(nil, key)
	if err != nil {
		t.Fatalf("GetHeader: %v", err)
	}
	if rec.Expiration <= 1800 {
		t.Errorf("record TTL after re-watch = %d s, want re-armed past the 1800 s post-mine TTL", rec.Expiration)
	}
	// The re-watch dropped the mark, which may name an orphaned block.
	if mined, err := regStore.AddServingLate(txid, "https://b.example/cb", "", nil); err != nil || mined {
		t.Fatalf("new URL after the re-watch = mined %v, err %v; want false (mark dropped), nil", mined, err)
	}
}

// TestRegistrationStore_FailedServeStoresNothing: when serving a late
// registration fails (the API's publish), nothing is written, so the retry is
// served as late again and the post-mine TTL is kept throughout.
func TestRegistrationStore_FailedServeStoresNothing(t *testing.T) {
	client := newAerospikeClient(t)
	setName := uniqueSet(t, "reg_failserve")
	regStore := store.NewRegistrationStore(client, setName, 3, 100, 0, slog.Default())

	txid := "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	if err := regStore.Add(txid, "https://a.example/cb", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: {BlockHash: "blk", Path: []byte{1}}}, 30*time.Minute); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	errPublish := errors.New("kafka unavailable")
	if _, err := regStore.AddServingLate(txid, "https://late.example/cb", "", func(store.MinedMark) error { return errPublish }); !errors.Is(err, errPublish) {
		t.Fatalf("failed serve: err %v; want the serve error", err)
	}
	entries, err := regStore.Get(txid)
	if err != nil || len(entries) != 1 || entries[0].URL != "https://a.example/cb" {
		t.Fatalf("Get after a failed serve = %+v, %v; want only a.example", entries, err)
	}
	served := 0
	if late, err := regStore.AddServingLate(txid, "https://late.example/cb", "", func(store.MinedMark) error { served++; return nil }); err != nil || !late || served != 1 {
		t.Fatalf("retry = late %v, served %d, err %v; want true, 1, nil", late, served, err)
	}
	key, err := as.NewKey("test", setName, txid)
	if err != nil {
		t.Fatalf("NewKey: %v", err)
	}
	rec, err := client.Client().GetHeader(nil, key)
	if err != nil {
		t.Fatalf("GetHeader: %v", err)
	}
	if rec.Expiration < 1700 || rec.Expiration > 1800 {
		t.Errorf("record TTL after a failed serve and retry = %d s, want ~1800 (post-mine TTL kept)", rec.Expiration)
	}
}

// TestRegistrationStore_MarkMovedDuringServeIsServedAgain: if the mark changes
// while a late registration is being served — another block (a re-mine), or
// the same block split into subtrees differently — the CAS retry serves the
// new proof too, since that block path ran before this URL was written; an
// identical rewrite is not served twice.
func TestRegistrationStore_MarkMovedDuringServeIsServedAgain(t *testing.T) {
	client := newAerospikeClient(t)
	setName := uniqueSet(t, "reg_markmoved")
	regStore := store.NewRegistrationStore(client, setName, 3, 100, 0, slog.Default())

	txid := "abababababababababababababababababababababababababababababababab"
	m1 := store.MinedMark{BlockHash: "orphan", Path: []byte{1}}
	m2 := store.MinedMark{BlockHash: "remined", Path: []byte{2}}
	m2split := store.MinedMark{BlockHash: "remined", SubtreeIndex: 1, Path: []byte{3}}
	if err := regStore.Add(txid, "https://a.example/cb", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: m1}, 30*time.Minute); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}

	// While each publish is in flight, the block path rewrites the mark.
	for i, tc := range []struct {
		rewrite store.MinedMark
		want    string
	}{
		{m2, "[orphan/0 remined/0]"},       // another block: served again
		{m2, "[remined/0]"},                // identical rewrite: served once
		{m2split, "[remined/0 remined/1]"}, // same block, other split: served again
	} {
		url := fmt.Sprintf("https://late%d.example/cb", i)
		var served []string
		late, err := regStore.AddServingLate(txid, url, "", func(m store.MinedMark) error {
			served = append(served, fmt.Sprintf("%s/%d", m.BlockHash, m.SubtreeIndex))
			if len(served) == 1 {
				return regStore.BatchMarkMined(map[string]store.MinedMark{txid: tc.rewrite}, 30*time.Minute)
			}
			return nil
		})
		if err != nil || !late {
			t.Fatalf("%s: late %v, err %v; want true, nil", url, late, err)
		}
		if fmt.Sprint(served) != tc.want {
			t.Errorf("%s served %v, want %s", url, served, tc.want)
		}
	}
}

// TestRegistrationStore_MinedMark_AbsentForUnmarkedRecord: a record the block
// path never touched reports mined=false on every Add.
func TestRegistrationStore_MinedMark_AbsentForUnmarkedRecord(t *testing.T) {
	client := newAerospikeClient(t)
	setName := uniqueSet(t, "reg_unmarked")
	regStore := store.NewRegistrationStore(client, setName, 3, 100, 0, slog.Default())
	txid := "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	for _, u := range []string{"https://a.example/cb", "https://b.example/cb"} {
		if mined, err := regStore.AddServingLate(txid, u, "", nil); err != nil || mined {
			t.Fatalf("AddServingLate(%s) = mined %v, err %v; want false, nil", u, mined, err)
		}
	}
}
