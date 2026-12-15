package block

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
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
	return stumpFor(t, rawBytes, blockHeight, map[int]string{idx: txid})
}

// stumpFor builds, independently of ProcessBlockSubtree, the STUMP for the
// given leaves of the subtree.
func stumpFor(t *testing.T, rawBytes []byte, blockHeight uint64, leavesByIndex map[int]string) []byte {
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
	s := stump.Build(blockHeight, leaves, internal, leavesByIndex)
	if s == nil {
		t.Fatalf("stump.Build returned nil for %v", leavesByIndex)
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
	lateTokA = "tok-a"
)

// TestProcessBlockSubtree_MarksRegisteredTxidsMined: with recovery on, every
// registered txid's record gets the block, the subtree index and its own
// single-tx STUMP, in the write that carries the post-mine TTL.
func TestProcessBlockSubtree_MarksRegisteredTxidsMined(t *testing.T) {
	f := newLateFixture(t)
	regStore := &lateRegStore{byTxID: map[string][]store.CallbackEntry{
		f.txids[1]: {{URL: lateURLA, Token: lateTokA}},
		f.txids[5]: {{URL: lateURLA, Token: lateTokA}, {URL: lateURLB, Token: "tok-b"}},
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
	if result.LateRegistrations != 0 {
		t.Errorf("no registration landed during processing, got %d", result.LateRegistrations)
	}
}

// TestProcessBlockSubtree_ReReadFoldsRegistrationsThatLandedDuringProcessing:
// registrations that landed after the lookup and before the mark write join
// the subtree's regular callback groups. A URL new to the subtree (C) gets a
// group, a STUMP and its token from the re-read; a URL that already had a
// group (A) gets its STUMP rebuilt over all of its txids, so the worker sends
// it one STUMP for the subtree, and keeps the token the lookup chose — the
// late entry carries a stale one; a pair the lookup already saw is not
// counted again.
func TestProcessBlockSubtree_ReReadFoldsRegistrationsThatLandedDuringProcessing(t *testing.T) {
	f := newLateFixture(t)
	regStore := &lateRegStore{
		byTxID: map[string][]store.CallbackEntry{
			f.txids[1]: {{URL: lateURLA, Token: lateTokA}},
			f.txids[3]: {{URL: lateURLB, Token: "tok-b"}},
			f.txids[5]: {{URL: lateURLA, Token: lateTokA}},
		},
		lateExtra: map[string][]store.CallbackEntry{
			f.txids[1]: {{URL: lateURLC, Token: "tok-c"}},
			f.txids[3]: {{URL: lateURLA, Token: "tok-a-revoked"}},
			f.txids[5]: {{URL: lateURLA, Token: lateTokA}}, // seen by the lookup — must not repeat
		},
	}

	result := f.process(t, regStore, true, "")
	if regStore.gets != 2 {
		t.Fatalf("BatchGet called %d times, want 2 (lookup + post-mark re-read)", regStore.gets)
	}
	if result.LateRegistrations != 2 {
		t.Fatalf("LateRegistrations = %d, want 2 (C for leaf 1, A for leaf 3)", result.LateRegistrations)
	}
	sorted := func(txids []string) []string {
		out := slices.Clone(txids)
		slices.Sort(out)
		return out
	}
	wantA := sorted([]string{f.txids[1], f.txids[3], f.txids[5]})
	if got := sorted(result.CallbackGroups[lateURLA]); !slices.Equal(got, wantA) {
		t.Errorf("group A = %v, want leaves 1, 3 and 5", got)
	}
	if got := result.CallbackTokens[lateURLA]; got != lateTokA {
		t.Errorf("token for A = %q, want %q (folding must not replace the token of a URL that already had a group)", got, lateTokA)
	}
	if got := result.CallbackGroups[lateURLC]; !slices.Equal(got, []string{f.txids[1]}) || result.CallbackTokens[lateURLC] != "tok-c" {
		t.Errorf("group C = %v (token %q), want leaf 1 with tok-c", got, result.CallbackTokens[lateURLC])
	}
	if got := result.CallbackGroups[lateURLB]; !slices.Equal(got, []string{f.txids[3]}) {
		t.Errorf("group B = %v, want leaf 3 only", got)
	}
	for url, leaves := range map[string]map[int]string{
		lateURLA: {1: f.txids[1], 3: f.txids[3], 5: f.txids[5]},
		lateURLB: {3: f.txids[3]},
		lateURLC: {1: f.txids[1]},
	} {
		if !bytes.Equal(result.Stumps[url], stumpFor(t, f.rawBytes, 42, leaves)) {
			t.Errorf("STUMP for %s differs from one built independently over %v", url, leaves)
		}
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
	if regStore.gets != 1 || result.LateRegistrations != 0 {
		t.Errorf("re-read ran with recovery off (gets=%d, late=%d)", regStore.gets, result.LateRegistrations)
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
	if regStore.gets != 1 || result.LateRegistrations != 0 {
		t.Errorf("reprocess must not re-read for other URLs (gets=%d, late=%d)", regStore.gets, result.LateRegistrations)
	}
}

// TestProcessBlockSubtree_ReReadFailureKeepsTheLookupsGroups: the post-mark
// re-read only serves registrations that landed during processing. When it
// fails, the URLs the lookup matched still get their STUMPs; only the
// in-between registrations go unserved (they need /reprocess, as before late
// registration recovery).
func TestProcessBlockSubtree_ReReadFailureKeepsTheLookupsGroups(t *testing.T) {
	f := newLateFixture(t)
	regStore := &lateRegStore{
		byTxID:    map[string][]store.CallbackEntry{f.txids[1]: {{URL: lateURLA, Token: lateTokA}}},
		lateExtra: map[string][]store.CallbackEntry{f.txids[1]: {{URL: lateURLC}}},
		failGetAt: 2,
	}
	result, err := ProcessBlockSubtree(
		context.Background(),
		f.subtreeHash, 42, "blk-late", 7, f.server.URL,
		datahub.NewClient(5, 0, testLogger()),
		f.subtrees, regStore, nil, nil,
		1800, true, "", "", nil, testLogger(),
	)
	if err != nil {
		t.Fatalf("ProcessBlockSubtree error = %v, want the lookup's groups despite the failed re-read", err)
	}
	if regStore.gets != 2 {
		t.Fatalf("BatchGet called %d times, want 2 (lookup + failed re-read)", regStore.gets)
	}
	if got := result.CallbackGroups[lateURLA]; !slices.Equal(got, []string{f.txids[1]}) || result.CallbackTokens[lateURLA] != lateTokA {
		t.Errorf("group A = %v (token %q), want leaf 1 with %q", got, result.CallbackTokens[lateURLA], lateTokA)
	}
	if !bytes.Equal(result.Stumps[lateURLA], stumpFor(t, f.rawBytes, 42, map[int]string{1: f.txids[1]})) {
		t.Error("STUMP for A differs from one built independently over leaf 1")
	}
	if _, ok := result.CallbackGroups[lateURLC]; ok || result.LateRegistrations != 0 {
		t.Errorf("C served without a re-read (late=%d)", result.LateRegistrations)
	}
}

// memExpectedStump is an ExpectedStumpStore that keeps what it is given.
type memExpectedStump struct {
	mu    sync.Mutex
	byURL map[string][]int
}

func (m *memExpectedStump) AddSubtreeIndex(_ string, idx int, urls []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.byURL == nil {
		m.byURL = map[string][]int{}
	}
	for _, u := range urls {
		if !slices.Contains(m.byURL[u], idx) {
			m.byURL[u] = append(m.byURL[u], idx)
		}
	}
	return nil
}

func (m *memExpectedStump) GetSubtreeIndices(_, url string) ([]int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := slices.Clone(m.byURL[url])
	slices.Sort(out)
	return out, nil
}

func decodeCallbacks(t *testing.T, p *callbackFailingProducer) []*kafka.CallbackTopicMessage {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*kafka.CallbackTopicMessage, 0, len(p.messages))
	for _, m := range p.messages {
		decoded, err := kafka.DecodeCallbackTopicMessage(m.Value)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		out = append(out, decoded)
	}
	return out
}

// TestHandleMessage_RaceWindowRegistration_JoinsTheSubtreesRegularCallbacks:
// URL C registers one of the subtree's txids while the subtree is being
// processed. The worker serves C like any registrant of the subtree: one
// regular STUMP, its URL in the subtree's expected-STUMP set, and the block's
// own BLOCK_PROCESSED — the only one C receives — naming the subtree.
func TestHandleMessage_RaceWindowRegistration_JoinsTheSubtreesRegularCallbacks(t *testing.T) {
	const blockHash = "blk-race"
	f := newLateFixture(t)
	cbMock := &callbackFailingProducer{}
	counter := newCountingSubtreeCounter()
	_ = counter.Init(blockHash, 1, nil)

	svc := newWorkerForHandleMessage(t, cbMock, &callbackFailingProducer{}, &callbackFailingProducer{}, &stubStumpStore{}, counter, 5)
	on := true
	svc.blockCfg.PostMineTTLSec = 1800
	svc.blockCfg.LateRegistrationRecovery = &on
	svc.regStore = &lateRegStore{
		byTxID:    map[string][]store.CallbackEntry{f.txids[1]: {{URL: lateURLA, Token: lateTokA}}},
		lateExtra: map[string][]store.CallbackEntry{f.txids[1]: {{URL: lateURLC, Token: "tok-c"}}},
	}
	expected := &memExpectedStump{}
	svc.expectedStumps = expected
	svc.urlRegistry = &fakeURLRegistry{
		urls:   []string{lateURLA, lateURLC},
		tokens: map[string]string{lateURLA: lateTokA, lateURLC: "tok-c"},
	}

	value := makeWorkMessageBytes(t, blockHash, f.subtreeHash, f.server.URL, 0)
	if err := svc.handleMessage(context.Background(), &kafka.Message{Value: value}); err != nil {
		t.Fatalf("handleMessage: %v", err)
	}

	for _, url := range []string{lateURLA, lateURLC} {
		if got, _ := expected.GetSubtreeIndices(blockHash, url); !slices.Equal(got, []int{0}) {
			t.Errorf("expected-STUMP set for %s = %v, want [0]", url, got)
		}
	}
	var stumpsC, processedC []*kafka.CallbackTopicMessage
	for _, m := range decodeCallbacks(t, cbMock) {
		if m.CallbackURL != lateURLC {
			continue
		}
		switch m.Type {
		case kafka.CallbackStump:
			stumpsC = append(stumpsC, m)
		case kafka.CallbackBlockProcessed:
			processedC = append(processedC, m)
		case kafka.CallbackSeenOnNetwork, kafka.CallbackSeenMultipleNodes:
			t.Errorf("unexpected SEEN message for the late URL: %+v", m)
		}
	}
	if len(stumpsC) != 1 || stumpsC[0].StumpRef == "" || len(stumpsC[0].StumpInline) != 0 || stumpsC[0].BypassDedup ||
		stumpsC[0].TxIDSetHash != kafka.TxIDSetHash([]string{f.txids[1]}) || stumpsC[0].CallbackToken != "tok-c" {
		t.Fatalf("STUMPs for the late URL = %+v, want one regular STUMP for its txid", stumpsC)
	}
	if len(processedC) != 1 {
		t.Fatalf("late URL received %d BLOCK_PROCESSED, want exactly the block's own", len(processedC))
	}
	if bp := processedC[0]; bp.BypassDedup || bp.TxIDSetHash != "" || !slices.Equal(bp.ExpectedSubtreeIndices, []int{0}) {
		t.Errorf("BLOCK_PROCESSED for the late URL = %+v, want the block-level message naming subtree 0", bp)
	}
}

// TestPublishSubtreeCallbacks_SetHashFollowsTheSwitch: a regular STUMP carries
// txidSetHash — which the delivery service appends to its dedup key and
// X-Idempotency-Key — only while late registration recovery is on. With it
// off the message is byte-for-byte what it was before the feature, so an
// upgrade changes no delivery key.
func TestPublishSubtreeCallbacks_SetHashFollowsTheSwitch(t *testing.T) {
	for _, on := range []bool{false, true} {
		cbMock := &callbackFailingProducer{}
		s := &SubtreeWorkerService{stumpStore: &stubStumpStore{}}
		s.InitBase("subtree-worker-test")
		s.Logger = testLogger()
		s.callbackProducer = kafka.NewTestProducer(cbMock, "callback-test", s.Logger)
		s.blockCfg.LateRegistrationRecovery = &on

		res := &SubtreeResult{
			Stumps:         map[string][]byte{lateURLA: {0x01}},
			CallbackGroups: map[string][]string{lateURLA: {"tx1", "tx2"}},
		}
		if err := s.publishSubtreeCallbacks(context.Background(), &kafka.SubtreeWorkMessage{BlockHash: "blk", BlockHeight: 10}, res); err != nil {
			t.Fatalf("recovery=%v: publishSubtreeCallbacks: %v", on, err)
		}
		msgs := decodeCallbacks(t, cbMock)
		if len(msgs) != 1 {
			t.Fatalf("recovery=%v: published %d messages, want 1", on, len(msgs))
		}
		want := ""
		if on {
			want = kafka.TxIDSetHash([]string{"tx1", "tx2"})
		}
		if msgs[0].TxIDSetHash != want {
			t.Errorf("recovery=%v: txidSetHash = %q, want %q", on, msgs[0].TxIDSetHash, want)
		}
		if raw := cbMock.messages[0].Value; !on && bytes.Contains(raw, []byte("txidSetHash")) {
			t.Errorf("recovery off: payload carries a txidSetHash key: %s", raw)
		}
	}
}

type lateMockError string

func (e lateMockError) Error() string { return string(e) }

var errLateGet = lateMockError("registration store unavailable")
