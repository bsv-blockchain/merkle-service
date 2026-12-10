package block

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	subtreepkg "github.com/bsv-blockchain/go-subtree"

	"github.com/bsv-blockchain/merkle-service/internal/datahub"
	"github.com/bsv-blockchain/merkle-service/internal/kafka"
	"github.com/bsv-blockchain/merkle-service/internal/store"
	"github.com/bsv-blockchain/merkle-service/internal/stump"
)

// buildExpectedStump builds the STUMP a subscriber should receive for the
// given leaf indices, independently of ProcessBlockSubtree: same tree, same
// encoder, only the selected indices.
func buildExpectedStump(t *testing.T, rawBytes []byte, blockHeight uint64, indices map[int]string) []byte {
	t.Helper()
	nodes, err := datahub.ParseRawNodes(rawBytes)
	if err != nil {
		t.Fatalf("ParseRawNodes: %v", err)
	}
	mts, err := subtreepkg.BuildMerkleTreeStoreFromBytes(nodes)
	if err != nil {
		t.Fatalf("BuildMerkleTreeStoreFromBytes: %v", err)
	}
	leaves := make([][]byte, len(nodes))
	for i := range nodes {
		leaves[i] = nodes[i].Hash[:]
	}
	internal := make([][]byte, len(*mts))
	for i := range *mts {
		internal[i] = (*mts)[i][:]
	}
	s := stump.Build(blockHeight, leaves, internal, indices)
	if s == nil {
		t.Fatalf("stump.Build returned nil for indices %v", indices)
	}
	return s.Encode()
}

// TestProcessBlockSubtree_OneStumpPerCallbackURL covers issue #282: the live
// path must build one STUMP per callback URL from that URL's txids only, as
// the block-processing spec requires and as the /reprocess path already did.
// A subscriber's STUMP must be byte-identical to a STUMP built from its own
// registrations alone, and must not be the combined STUMP of every tenant.
func TestProcessBlockSubtree_OneStumpPerCallbackURL(t *testing.T) {
	rawBytes := buildRawSubtreeBytes(t, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rawBytes)
	}))
	defer server.Close()

	txids, err := datahub.ParseRawTxids(rawBytes)
	if err != nil {
		t.Fatalf("ParseRawTxids: %v", err)
	}
	subtreeHash := contentAddressOf(t, rawBytes)
	// Same subscriber URLs as late_registration_test.go (package-level consts).
	const urlA, urlB = lateURLA, lateURLB
	const tokA, tokB = "tok-a", "tok-b"
	// A watches leaves 0, 1 and 3; B watches 2 and 3 (3 is shared).
	regStore := &reprocessRegStore{byTxID: map[string][]store.CallbackEntry{
		txids[0]: {{URL: urlA, Token: tokA}},
		txids[1]: {{URL: urlA, Token: tokA}},
		txids[2]: {{URL: urlB, Token: tokB}},
		txids[3]: {{URL: urlA, Token: tokA}, {URL: urlB, Token: tokB}},
	}}
	subtreeStore := store.NewSubtreeStore(store.NewMemoryBlobStore(), 1, testLogger())

	const height = uint64(42)
	result, err := ProcessBlockSubtree(
		context.Background(),
		subtreeHash, height, "blk-282", 0, server.URL,
		datahub.NewClient(5, 0, testLogger()),
		subtreeStore,
		regStore,
		nil, nil,
		0, false,
		"", "", // live path: no URL filter
		nil,
		testLogger(),
	)
	if err != nil {
		t.Fatalf("ProcessBlockSubtree: %v", err)
	}
	if result == nil {
		t.Fatal("expected a result with two callback groups")
	}
	if got := len(result.CallbackGroups); got != 2 {
		t.Fatalf("CallbackGroups has %d URLs, want 2: %v", got, keys(result.CallbackGroups))
	}
	if got := len(result.Stumps); got != 2 {
		t.Fatalf("Stumps has %d entries, want 2", got)
	}
	if got := len(result.CallbackGroups[urlA]); got != 3 {
		t.Errorf("urlA matched %d txids, want 3", got)
	}
	if got := len(result.CallbackGroups[urlB]); got != 2 {
		t.Errorf("urlB matched %d txids, want 2", got)
	}

	wantA := buildExpectedStump(t, rawBytes, height, map[int]string{0: txids[0], 1: txids[1], 3: txids[3]})
	wantB := buildExpectedStump(t, rawBytes, height, map[int]string{2: txids[2], 3: txids[3]})
	combined := buildExpectedStump(t, rawBytes, height, map[int]string{0: txids[0], 1: txids[1], 2: txids[2], 3: txids[3]})

	if !bytes.Equal(result.Stumps[urlA], wantA) {
		t.Errorf("urlA STUMP differs from one built from urlA's txids alone")
	}
	if !bytes.Equal(result.Stumps[urlB], wantB) {
		t.Errorf("urlB STUMP differs from one built from urlB's txids alone")
	}
	// Regression guard: the pre-fix behavior handed every URL the combined STUMP.
	if bytes.Equal(result.Stumps[urlA], combined) || bytes.Equal(result.Stumps[urlB], combined) {
		t.Errorf("a subscriber received the combined all-tenant STUMP")
	}
	if bytes.Equal(result.Stumps[urlA], result.Stumps[urlB]) {
		t.Errorf("urlA and urlB received identical STUMPs despite different registrations")
	}
}

// TestPublishSubtreeCallbacks_OneBlobPerCallbackURL verifies the worker stores
// each URL's STUMP separately and that every message references its own URL's
// blob, not a shared one.
func TestPublishSubtreeCallbacks_OneBlobPerCallbackURL(t *testing.T) {
	cbMock := &callbackFailingProducer{}
	stumpStore := store.NewStumpStore(store.NewMemoryBlobStore(), 0, testLogger())
	s := &SubtreeWorkerService{stumpStore: stumpStore}
	s.InitBase("subtree-worker-test")
	s.Logger = testLogger()
	s.callbackProducer = kafka.NewTestProducer(cbMock, "callback-test", s.Logger)

	const urlA = "http://cb.example.test/a"
	const urlB = "http://cb.example.test/b"
	stumpA := []byte{0x01, 0x02, 0x03}
	stumpB := []byte{0x04, 0x05, 0x06}
	wm := &kafka.SubtreeWorkMessage{BlockHash: "blk-282", BlockHeight: 10, SubtreeIndex: 2}
	res := &SubtreeResult{
		Stumps:         map[string][]byte{urlA: stumpA, urlB: stumpB},
		CallbackGroups: map[string][]string{urlA: {"tx1"}, urlB: {"tx2"}},
	}

	if err := s.publishSubtreeCallbacks(context.Background(), wm, res); err != nil {
		t.Fatalf("publishSubtreeCallbacks: %v", err)
	}

	cbMock.mu.Lock()
	msgs := append([]capturedMessage(nil), cbMock.messages...)
	cbMock.mu.Unlock()
	if len(msgs) != 2 {
		t.Fatalf("published %d messages, want 2", len(msgs))
	}
	want := map[string][]byte{urlA: stumpA, urlB: stumpB}
	refs := make(map[string]string, 2)
	for _, m := range msgs {
		decoded, err := kafka.DecodeCallbackTopicMessage(m.Value)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if decoded.Type != kafka.CallbackStump {
			t.Fatalf("type = %q, want STUMP", decoded.Type)
		}
		got, err := stumpStore.Get(decoded.StumpRef)
		if err != nil {
			t.Fatalf("stump store Get(%q): %v", decoded.StumpRef, err)
		}
		if !bytes.Equal(got, want[decoded.CallbackURL]) {
			t.Errorf("message for %s references STUMP %x, want %x", decoded.CallbackURL, got, want[decoded.CallbackURL])
		}
		refs[decoded.CallbackURL] = decoded.StumpRef
	}
	if refs[urlA] == refs[urlB] {
		t.Errorf("both URLs reference the same blob %q", refs[urlA])
	}
}

// TestPublishSubtreeCallbacks_MissingStumpForURLIsAnError: a callback group
// without a STUMP would publish a message nothing can be delivered for, so
// the worker must refuse and publish nothing.
func TestPublishSubtreeCallbacks_MissingStumpForURLIsAnError(t *testing.T) {
	cbMock := &callbackFailingProducer{}
	s := &SubtreeWorkerService{stumpStore: &stubStumpStore{}}
	s.InitBase("subtree-worker-test")
	s.Logger = testLogger()
	s.callbackProducer = kafka.NewTestProducer(cbMock, "callback-test", s.Logger)

	const urlA = "http://cb.example.test/a"
	const urlB = "http://cb.example.test/b"
	wm := &kafka.SubtreeWorkMessage{BlockHash: "blk-282", BlockHeight: 10}
	res := &SubtreeResult{
		Stumps:         map[string][]byte{urlA: {0x01}},
		CallbackGroups: map[string][]string{urlA: {"tx1"}, urlB: {"tx2"}},
	}
	if err := s.publishSubtreeCallbacks(context.Background(), wm, res); err == nil {
		t.Fatal("expected an error when a callback URL has no STUMP")
	}
	if n := cbMock.sentCount(); n != 0 {
		t.Errorf("published %d messages, want 0", n)
	}
}

// failSecondPutStore is a store.StumpStore whose second Put fails, so a
// two-URL publish sees one blob land and the other not.
type failSecondPutStore struct {
	mu   sync.Mutex
	puts int
}

func (s *failSecondPutStore) Put([]byte, uint64) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.puts++
	if s.puts == 2 {
		return "", errSecondPut
	}
	return fmt.Sprintf("ref-%d", s.puts), nil
}

func (s *failSecondPutStore) Get(string) ([]byte, error) { return nil, errors.New("not implemented") }
func (s *failSecondPutStore) Delete(string) error        { return nil }

var errSecondPut = errors.New("blob store: second put failed")

// TestPublishSubtreeCallbacks_PartialBlobWriteFailurePublishesNothing: every
// URL's blob must land before any message goes out, so one failed write
// publishes nothing and surfaces the error for the re-drive.
func TestPublishSubtreeCallbacks_PartialBlobWriteFailurePublishesNothing(t *testing.T) {
	cbMock := &callbackFailingProducer{}
	s := &SubtreeWorkerService{stumpStore: &failSecondPutStore{}}
	s.InitBase("subtree-worker-test")
	s.Logger = testLogger()
	s.callbackProducer = kafka.NewTestProducer(cbMock, "callback-test", s.Logger)

	const urlA = "http://cb.example.test/a"
	const urlB = "http://cb.example.test/b"
	wm := &kafka.SubtreeWorkMessage{BlockHash: "blk-282", BlockHeight: 10, SubtreeIndex: 2}
	res := &SubtreeResult{
		Stumps:         map[string][]byte{urlA: {0x01}, urlB: {0x02}},
		CallbackGroups: map[string][]string{urlA: {"tx1"}, urlB: {"tx2"}},
	}
	err := s.publishSubtreeCallbacks(context.Background(), wm, res)
	if !errors.Is(err, errSecondPut) {
		t.Fatalf("publishSubtreeCallbacks error = %v, want the blob write failure", err)
	}
	if n := cbMock.sentCount(); n != 0 {
		t.Errorf("published %d messages, want 0", n)
	}
}
