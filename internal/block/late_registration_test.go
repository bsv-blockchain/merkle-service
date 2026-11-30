package block

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	subtreepkg "github.com/bsv-blockchain/go-subtree"

	"github.com/bsv-blockchain/merkle-service/internal/datahub"
	"github.com/bsv-blockchain/merkle-service/internal/kafka"
	"github.com/bsv-blockchain/merkle-service/internal/store"
	"github.com/bsv-blockchain/merkle-service/internal/stump"
)

// lateRegStore is a RegistrationStore that records mined marks and can make
// a registration "land" between the first lookup and the post-mark re-read:
// entries in lateExtra are returned from the second BatchGet call onward.
type lateRegStore struct {
	mu        sync.Mutex
	byTxID    map[string][]store.CallbackEntry
	lateExtra map[string][]store.CallbackEntry
	gets      int
	marked    map[string]store.MinedMark
	markTTL   time.Duration
	ttlCalls  int
	failGetAt int // when > 0, the failGetAt-th BatchGet fails with errLateGet
}

func (r *lateRegStore) Add(string, string, string) error { return nil }
func (r *lateRegStore) AddServingLate(string, string, string, func(store.MinedMark) error) (bool, error) {
	return false, nil
}

func (r *lateRegStore) Get(txid string) ([]store.CallbackEntry, error) { return r.byTxID[txid], nil }

func (r *lateRegStore) BatchGet(txids []string) (map[string][]store.CallbackEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gets++
	if r.failGetAt > 0 && r.gets == r.failGetAt {
		return nil, errLateGet
	}
	out := make(map[string][]store.CallbackEntry, len(txids))
	for _, txid := range txids {
		entries := append([]store.CallbackEntry(nil), r.byTxID[txid]...)
		if r.gets > 1 {
			entries = append(entries, r.lateExtra[txid]...)
		}
		if len(entries) > 0 {
			out[txid] = entries
		}
	}
	return out, nil
}
func (r *lateRegStore) UpdateTTL(string, time.Duration) error { return nil }
func (r *lateRegStore) BatchUpdateTTL([]string, time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ttlCalls++
	return nil
}

func (r *lateRegStore) BatchMarkMined(marks map[string]store.MinedMark, ttl time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.marked = marks
	r.markTTL = ttl
	return nil
}

// singleTxStump builds, independently of ProcessBlockSubtree, the STUMP a
// mined mark must carry: the same tree, exactly one txid leaf.
func singleTxStump(t *testing.T, rawBytes []byte, blockHeight uint64, idx int, txid string) []byte {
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
	s := stump.Build(blockHeight, leaves, internal, map[int]string{idx: txid})
	if s == nil {
		t.Fatalf("stump.Build returned nil for index %d", idx)
	}
	return s.Encode()
}

type lateFixture struct {
	rawBytes    []byte
	txids       []string
	subtreeHash string
	server      *httptest.Server
	subtrees    store.SubtreeStore
}

func newLateFixture(t *testing.T) *lateFixture {
	t.Helper()
	rawBytes := buildRawSubtreeBytes(t, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rawBytes)
	}))
	t.Cleanup(server.Close)
	txids, err := datahub.ParseRawTxids(rawBytes)
	if err != nil {
		t.Fatalf("ParseRawTxids: %v", err)
	}
	return &lateFixture{
		rawBytes:    rawBytes,
		txids:       txids,
		subtreeHash: contentAddressOf(t, rawBytes),
		server:      server,
		subtrees:    store.NewSubtreeStore(store.NewMemoryBlobStore(), 1, testLogger()),
	}
}

func (f *lateFixture) process(t *testing.T, regStore store.RegistrationStore, markMined bool, filterURL string) *SubtreeResult {
	t.Helper()
	result, err := ProcessBlockSubtree(
		context.Background(),
		f.subtreeHash, 42, "blk-late", 7, f.server.URL,
		datahub.NewClient(5, 0, testLogger()),
		f.subtrees,
		regStore,
		nil, nil,
		1800, markMined,
		filterURL, "",
		nil,
		testLogger(),
	)
	if err != nil {
		t.Fatalf("ProcessBlockSubtree: %v", err)
	}
	return result
}

const (
	lateURLA = "https://arcade-a.example/cb"
	lateURLB = "https://arcade-b.example/cb"
	lateURLC = "https://arcade-c.example/cb"
)

// TestProcessBlockSubtree_MarksRegisteredTxidsMined: with recovery on, every
// registered txid's record gets the block, the subtree index and its own
// single-tx STUMP, in the write that carries the post-mine TTL.
func TestProcessBlockSubtree_MarksRegisteredTxidsMined(t *testing.T) {
	f := newLateFixture(t)
	regStore := &lateRegStore{byTxID: map[string][]store.CallbackEntry{
		f.txids[1]: {{URL: lateURLA, Token: "tok-a"}},
		f.txids[5]: {{URL: lateURLA, Token: "tok-a"}, {URL: lateURLB, Token: "tok-b"}},
	}}

	result := f.process(t, regStore, true, "")
	if result == nil || len(result.CallbackGroups) != 2 {
		t.Fatalf("expected callback groups for two URLs, got %+v", result)
	}
	if regStore.ttlCalls != 0 {
		t.Errorf("BatchUpdateTTL called %d times; the mark write must carry the TTL instead", regStore.ttlCalls)
	}
	if regStore.markTTL != 1800*time.Second {
		t.Errorf("mark TTL = %v, want 1800s", regStore.markTTL)
	}
	if len(regStore.marked) != 2 {
		t.Fatalf("marked %d txids, want 2", len(regStore.marked))
	}
	for _, idx := range []int{1, 5} {
		txid := f.txids[idx]
		m, ok := regStore.marked[txid]
		if !ok {
			t.Fatalf("txid at leaf %d not marked", idx)
		}
		if m.BlockHash != "blk-late" || m.BlockHeight != 42 || m.SubtreeIndex != 7 {
			t.Errorf("mark for leaf %d = %+v, want blk-late/42/7", idx, m)
		}
		if want := singleTxStump(t, f.rawBytes, 42, idx, txid); !bytes.Equal(m.Path, want) {
			t.Errorf("mark path for leaf %d differs from a single-tx STUMP built independently", idx)
		}
	}
	if len(result.LateRegistrations) != 0 {
		t.Errorf("no registration landed during processing, got %+v", result.LateRegistrations)
	}
}

// TestProcessBlockSubtree_ReReadFindsRegistrationThatLandedDuringProcessing:
// a URL that registered after the lookup and before the mark write is
// returned as a LateRegistration carrying that txid's mark; URLs already in
// the callback groups are not repeated.
func TestProcessBlockSubtree_ReReadFindsRegistrationThatLandedDuringProcessing(t *testing.T) {
	f := newLateFixture(t)
	regStore := &lateRegStore{
		byTxID: map[string][]store.CallbackEntry{
			f.txids[1]: {{URL: lateURLA, Token: "tok-a"}},
			f.txids[5]: {{URL: lateURLA, Token: "tok-a"}},
		},
		lateExtra: map[string][]store.CallbackEntry{
			f.txids[1]: {{URL: lateURLC, Token: "tok-c"}},
			f.txids[5]: {{URL: lateURLA, Token: "tok-a"}}, // already served — must not repeat
		},
	}

	result := f.process(t, regStore, true, "")
	if regStore.gets != 2 {
		t.Fatalf("BatchGet called %d times, want 2 (lookup + post-mark re-read)", regStore.gets)
	}
	if len(result.LateRegistrations) != 1 {
		t.Fatalf("LateRegistrations = %+v, want exactly the URL that landed mid-processing", result.LateRegistrations)
	}
	late := result.LateRegistrations[0]
	if late.URL != lateURLC || late.Token != "tok-c" || late.TxID != f.txids[1] {
		t.Errorf("late registration = %s/%s for %s, want %s/tok-c for %s", late.URL, late.Token, late.TxID, lateURLC, f.txids[1])
	}
	if want := regStore.marked[f.txids[1]]; !bytes.Equal(late.Mark.Path, want.Path) || late.Mark.BlockHash != want.BlockHash {
		t.Errorf("late registration carries a different mark than the one written for its txid")
	}
}

// TestProcessBlockSubtree_RecoveryOffKeepsTTLOnlyPath: with recovery off the
// pre-existing BatchUpdateTTL path runs and nothing is marked or re-read.
func TestProcessBlockSubtree_RecoveryOffKeepsTTLOnlyPath(t *testing.T) {
	f := newLateFixture(t)
	regStore := &lateRegStore{
		byTxID:    map[string][]store.CallbackEntry{f.txids[1]: {{URL: lateURLA}}},
		lateExtra: map[string][]store.CallbackEntry{f.txids[1]: {{URL: lateURLC}}},
	}

	result := f.process(t, regStore, false, "")
	if regStore.ttlCalls != 1 {
		t.Errorf("BatchUpdateTTL called %d times, want 1", regStore.ttlCalls)
	}
	if regStore.marked != nil {
		t.Errorf("marks written with recovery off: %+v", regStore.marked)
	}
	if regStore.gets != 1 || len(result.LateRegistrations) != 0 {
		t.Errorf("re-read ran with recovery off (gets=%d, late=%+v)", regStore.gets, result.LateRegistrations)
	}
}

// TestProcessBlockSubtree_ReprocessKeepsTTLOnlyPath: a /reprocess is a
// one-URL re-emit, so it must neither overwrite the mark (it may be replaying
// a block that lost a reorg) nor serve any other URL. The TTL is still set.
func TestProcessBlockSubtree_ReprocessKeepsTTLOnlyPath(t *testing.T) {
	f := newLateFixture(t)
	regStore := &lateRegStore{
		byTxID:    map[string][]store.CallbackEntry{f.txids[1]: {{URL: lateURLA}}},
		lateExtra: map[string][]store.CallbackEntry{f.txids[1]: {{URL: lateURLC}}},
	}

	result := f.process(t, regStore, true, lateURLA)
	if len(regStore.marked) != 0 {
		t.Errorf("reprocess wrote %d marks, want none", len(regStore.marked))
	}
	if regStore.ttlCalls != 1 {
		t.Errorf("BatchUpdateTTL called %d times on reprocess, want 1", regStore.ttlCalls)
	}
	if regStore.gets != 1 || len(result.LateRegistrations) != 0 {
		t.Errorf("reprocess must not re-read for other URLs (gets=%d, late=%+v)", regStore.gets, result.LateRegistrations)
	}
}

// TestProcessBlockSubtree_ReReadFailureIsAnError: a registration that landed
// mid-processing has already been told "not mined" by /watch, so a failed
// re-read must fail the work item (re-driven) instead of acking silently.
func TestProcessBlockSubtree_ReReadFailureIsAnError(t *testing.T) {
	f := newLateFixture(t)
	regStore := &lateRegStore{
		byTxID:    map[string][]store.CallbackEntry{f.txids[1]: {{URL: lateURLA}}},
		failGetAt: 2,
	}
	_, err := ProcessBlockSubtree(
		context.Background(),
		f.subtreeHash, 42, "blk-late", 7, f.server.URL,
		datahub.NewClient(5, 0, testLogger()),
		f.subtrees, regStore, nil, nil,
		1800, true, "", "", nil, testLogger(),
	)
	if !errors.Is(err, errLateGet) {
		t.Fatalf("ProcessBlockSubtree error = %v, want the re-read failure", err)
	}
}

// TestPublishLateRegistrations_EmitsStumpAndBlockProcessed: each late
// registration is served with its STUMP inline and a BLOCK_PROCESSED naming
// its subtree, both bypassing delivery-side dedup.
func TestPublishLateRegistrations_EmitsStumpAndBlockProcessed(t *testing.T) {
	cbMock := &callbackFailingProducer{}
	s := &SubtreeWorkerService{}
	s.InitBase("subtree-worker-test")
	s.Logger = testLogger()
	s.callbackProducer = kafka.NewTestProducer(cbMock, "callback-test", s.Logger)

	mark := store.MinedMark{BlockHash: "blk-late", BlockHeight: 42, SubtreeIndex: 7, Path: []byte{0x0a, 0x0b, 0x0c}}
	wm := &kafka.SubtreeWorkMessage{BlockHash: "blk-late", BlockHeight: 42, SubtreeIndex: 7}
	err := s.publishLateRegistrations(context.Background(), wm, []LateRegistration{{TxID: "tx-late", URL: lateURLC, Token: "tok-c", Mark: mark}})
	if err != nil {
		t.Fatalf("publishLateRegistrations: %v", err)
	}

	cbMock.mu.Lock()
	msgs := append([]capturedMessage(nil), cbMock.messages...)
	cbMock.mu.Unlock()
	if len(msgs) != 2 {
		t.Fatalf("published %d messages, want 2", len(msgs))
	}
	var sawStump, sawProcessed bool
	for _, m := range msgs {
		decoded, err := kafka.DecodeCallbackTopicMessage(m.Value)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if decoded.CallbackURL != lateURLC || decoded.CallbackToken != "tok-c" || !decoded.BypassDedup || decoded.BlockHash != "blk-late" ||
			decoded.TxIDSetHash != kafka.TxIDSetHash([]string{"tx-late"}) {
			t.Errorf("message %+v: wrong URL/token/dedup/block", decoded)
		}
		switch decoded.Type {
		case kafka.CallbackStump:
			sawStump = true
			if !bytes.Equal(decoded.StumpInline, mark.Path) || decoded.SubtreeIndex != 7 || decoded.StumpRef != "" {
				t.Errorf("STUMP message = %+v, want inline path at subtree 7 and no ref", decoded)
			}
		case kafka.CallbackBlockProcessed:
			sawProcessed = true
			if len(decoded.ExpectedSubtreeIndices) != 1 || decoded.ExpectedSubtreeIndices[0] != 7 {
				t.Errorf("BLOCK_PROCESSED expected set = %v, want [7]", decoded.ExpectedSubtreeIndices)
			}
		case kafka.CallbackSeenOnNetwork, kafka.CallbackSeenMultipleNodes:
			t.Errorf("unexpected SEEN message type %q", decoded.Type)
		default:
			t.Errorf("unexpected message type %q", decoded.Type)
		}
	}
	if !sawStump || !sawProcessed {
		t.Errorf("want one STUMP and one BLOCK_PROCESSED, got stump=%v processed=%v", sawStump, sawProcessed)
	}
}

// TestPublishLateRegistrations_PublishFailureIsAnError: the worker re-drives
// on a publish failure, so it must surface.
func TestPublishLateRegistrations_PublishFailureIsAnError(t *testing.T) {
	cbMock := &callbackFailingProducer{failAll: true, failErr: errMockLatePublish}
	s := &SubtreeWorkerService{}
	s.InitBase("subtree-worker-test")
	s.Logger = testLogger()
	s.callbackProducer = kafka.NewTestProducer(cbMock, "callback-test", s.Logger)

	wm := &kafka.SubtreeWorkMessage{BlockHash: "blk-late"}
	err := s.publishLateRegistrations(context.Background(), wm, []LateRegistration{{TxID: "tx-late", URL: lateURLC, Mark: store.MinedMark{BlockHash: "blk-late", Path: []byte{1}}}})
	if err == nil {
		t.Fatal("expected an error when the callback publish fails")
	}
}

type lateMockError string

func (e lateMockError) Error() string { return string(e) }

var (
	errMockLatePublish = lateMockError("kafka unavailable")
	errLateGet         = lateMockError("registration store unavailable")
)
