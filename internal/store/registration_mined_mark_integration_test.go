//go:build integration

package store_test

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"slices"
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

// TestRegistrationStore_NewURLNotServed_ReArms: with serving off on the
// api-server (serveLate nil) a new URL on a mined record is reported late but
// is not served, so it re-arms the record as before late registration
// recovery: keeping the post-mine TTL would let the record expire before a
// /reprocess could find the URL.
func TestRegistrationStore_NewURLNotServed_ReArms(t *testing.T) {
	client := newAerospikeClient(t)
	setName := uniqueSet(t, "reg_unserved")
	regStore := store.NewRegistrationStore(client, setName, 3, 100, 0, slog.Default())

	txid := "abababababababababababababababababababababababababababababababab"
	if err := regStore.Add(txid, "https://a.example/cb", "tok-a"); err != nil {
		t.Fatalf("Add: %v", err)
	}
	mark := store.MinedMark{BlockHash: "blk", BlockHeight: 1, Path: []byte{1}}
	if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: mark}, 30*time.Minute); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	if late, err := regStore.AddServingLate(txid, "https://b.example/cb", "tok-b", nil); err != nil || !late {
		t.Fatalf("new URL with serving off = late %v, err %v; want true, nil", late, err)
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
		t.Errorf("record TTL after an unserved new URL = %d s, want re-armed past the 1800 s post-mine TTL", rec.Expiration)
	}
	// The re-arm dropped the mark: kept, it would outlive its post-mine TTL
	// and could later serve an orphaned block's proof.
	if late, err := regStore.AddServingLate(txid, "https://c.example/cb", "", func(store.MinedMark) error { return nil }); err != nil || late {
		t.Fatalf("new URL after the unserved one = late %v, err %v; want false (mark dropped), nil", late, err)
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

// TestRegistrationStore_LateAtCap_NothingServed: a new URL on a marked record
// that is already at the per-txid cap is refused before anything is served.
func TestRegistrationStore_LateAtCap_NothingServed(t *testing.T) {
	client := newAerospikeClient(t)
	regStore := store.NewRegistrationStore(client, uniqueSet(t, "reg_latecap"), 3, 100, 1, slog.Default())

	txid := "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"
	if err := regStore.Add(txid, "https://a.example/cb", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: {BlockHash: "blk", Path: []byte{1}}}, 30*time.Minute); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	served := 0
	_, err := regStore.AddServingLate(txid, "https://late.example/cb", "", func(store.MinedMark) error { served++; return nil })
	if !errors.Is(err, store.ErrMaxCallbacksPerTxIDExceeded) || served != 0 {
		t.Fatalf("at cap: err %v, served %d; want ErrMaxCallbacksPerTxIDExceeded and nothing served", err, served)
	}
}

// TestRegistrationStore_CapReachedDuringServe: another subscriber takes the
// last slot while a late registration is being served, so the write loses the
// CAS and the retry finds the record at the cap. The callbacks were already
// queued; this is the one case where a served URL is refused.
func TestRegistrationStore_CapReachedDuringServe(t *testing.T) {
	client := newAerospikeClient(t)
	regStore := store.NewRegistrationStore(client, uniqueSet(t, "reg_capserve"), 3, 100, 2, slog.Default())

	txid := "dcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdc"
	if err := regStore.Add(txid, "https://a.example/cb", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: {BlockHash: "blk", Path: []byte{1}}}, 30*time.Minute); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	served := 0
	_, err := regStore.AddServingLate(txid, "https://late.example/cb", "", func(store.MinedMark) error {
		served++
		_, addErr := regStore.AddServingLate(txid, "https://b.example/cb", "", nil)
		return addErr
	})
	if !errors.Is(err, store.ErrMaxCallbacksPerTxIDExceeded) || served != 1 {
		t.Fatalf("err %v, served %d; want ErrMaxCallbacksPerTxIDExceeded after one serve", err, served)
	}
	if entries, err := regStore.Get(txid); err != nil || len(entries) != 2 {
		t.Fatalf("Get = %+v, %v; want a.example and b.example only", entries, err)
	}
}

// TestRegistrationStore_SameLateWatchTwiceAtOnce_KeepsMarkAndTTL: two
// identical late /watch calls overlap. The one whose write loses the CAS
// finds its URL already there on the retry; it is still the late
// registration, not a re-watch, so it reports late and leaves both the mark
// and the post-mine TTL in place.
func TestRegistrationStore_SameLateWatchTwiceAtOnce_KeepsMarkAndTTL(t *testing.T) {
	client := newAerospikeClient(t)
	setName := uniqueSet(t, "reg_twice")
	regStore := store.NewRegistrationStore(client, setName, 3, 100, 0, slog.Default())

	txid := "efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef"
	if err := regStore.Add(txid, "https://a.example/cb", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: {BlockHash: "blk", Path: []byte{1}}}, 30*time.Minute); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	late, err := regStore.AddServingLate(txid, "https://late.example/cb", "", func(store.MinedMark) error {
		_, innerErr := regStore.AddServingLate(txid, "https://late.example/cb", "", func(store.MinedMark) error { return nil })
		return innerErr
	})
	if err != nil || !late {
		t.Fatalf("outer call = late %v, err %v; want true, nil", late, err)
	}
	served := 0
	if late, err := regStore.AddServingLate(txid, "https://other.example/cb", "", func(store.MinedMark) error { served++; return nil }); err != nil || !late || served != 1 {
		t.Fatalf("another new URL = late %v, served %d, err %v; want it served from the kept mark", late, served, err)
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
		t.Errorf("record TTL = %d s, want ~1800 (post-mine TTL kept, not re-armed)", rec.Expiration)
	}
}

// TestRegistrationStore_MarkMovedAndURLStoredMeanwhile_ServesTheCurrentMark:
// while a late registration is being served, the block is processed again
// with a different subtree layout and a concurrent identical /watch stores
// the URL. The first call's write loses the CAS and finds its URL already
// there, but under a mark it has not served; it serves that one too, so its
// caller learns the mark that is current, and keeps the mark.
func TestRegistrationStore_MarkMovedAndURLStoredMeanwhile_ServesTheCurrentMark(t *testing.T) {
	client := newAerospikeClient(t)
	regStore := store.NewRegistrationStore(client, uniqueSet(t, "reg_relaid"), 3, 100, 0, slog.Default())

	txid := "fafafafafafafafafafafafafafafafafafafafafafafafafafafafafafafafa"
	if err := regStore.Add(txid, "https://a.example/cb", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: {BlockHash: "blk", Path: []byte{1}}}, 30*time.Minute); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	relaid := store.MinedMark{BlockHash: "blk", SubtreeIndex: 3, Path: []byte{7}}
	var served []int
	late, err := regStore.AddServingLate(txid, "https://late.example/cb", "", func(m store.MinedMark) error {
		served = append(served, m.SubtreeIndex)
		if len(served) > 1 {
			return nil
		}
		if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: relaid}, 30*time.Minute); err != nil {
			return err
		}
		_, innerErr := regStore.AddServingLate(txid, "https://late.example/cb", "", func(store.MinedMark) error { return nil })
		return innerErr
	})
	if err != nil || !late || len(served) != 2 || served[0] != 0 || served[1] != 3 {
		t.Fatalf("late %v, served subtrees %v, err %v; want true, [0 3], nil", late, served, err)
	}
	again := 0
	if late, err := regStore.AddServingLate(txid, "https://other.example/cb", "", func(store.MinedMark) error { again++; return nil }); err != nil || !late || again != 1 {
		t.Fatalf("another new URL = late %v, served %d, err %v; want it served from the kept mark", late, again, err)
	}
}

// TestRegistrationStore_RepeatServeFailsForAStoredURL_IsNotAnError: as above,
// but serving the mark that became current fails. The registration exists (a
// concurrent identical /watch stored it), so the call succeeds: an error
// would send the caller back as a re-watch, which drops the mark.
func TestRegistrationStore_RepeatServeFailsForAStoredURL_IsNotAnError(t *testing.T) {
	client := newAerospikeClient(t)
	regStore := store.NewRegistrationStore(client, uniqueSet(t, "reg_repeatfail"), 3, 100, 0, slog.Default())

	txid := "fbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfbfb"
	if err := regStore.Add(txid, "https://a.example/cb", ""); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: {BlockHash: "blk", Path: []byte{1}}}, 30*time.Minute); err != nil {
		t.Fatalf("BatchMarkMined: %v", err)
	}
	relaid := store.MinedMark{BlockHash: "blk", SubtreeIndex: 3, Path: []byte{7}}
	calls := 0
	late, err := regStore.AddServingLate(txid, "https://late.example/cb", "tok-new", func(store.MinedMark) error {
		calls++
		if calls > 1 {
			return errors.New("kafka unavailable")
		}
		if err := regStore.BatchMarkMined(map[string]store.MinedMark{txid: relaid}, 30*time.Minute); err != nil {
			return err
		}
		_, innerErr := regStore.AddServingLate(txid, "https://late.example/cb", "tok-old", func(store.MinedMark) error { return nil })
		return innerErr
	})
	if err != nil || !late || calls != 2 {
		t.Fatalf("late %v, serve calls %d, err %v; want true, 2, nil", late, calls, err)
	}
	// The call that succeeded carried the newer token; it must be the one
	// stored, as for any /watch that finds its URL already there.
	entries, getErr := regStore.Get(txid)
	if getErr != nil {
		t.Fatalf("Get: %v", getErr)
	}
	if !slices.Contains(entries, store.CallbackEntry{URL: "https://late.example/cb", Token: "tok-new"}) {
		t.Errorf("entries = %+v, want the late URL stored with tok-new", entries)
	}
	again := 0
	if late, err := regStore.AddServingLate(txid, "https://other.example/cb", "", func(store.MinedMark) error { again++; return nil }); err != nil || !late || again != 1 {
		t.Fatalf("another new URL = late %v, served %d, err %v; want it served from the kept mark", late, again, err)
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
