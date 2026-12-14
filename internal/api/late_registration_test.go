package api

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/bsv-blockchain/merkle-service/internal/config"
	"github.com/bsv-blockchain/merkle-service/internal/kafka"
	"github.com/bsv-blockchain/merkle-service/internal/metrics"
	"github.com/bsv-blockchain/merkle-service/internal/store"
)

// capturingPublisher records the callback-topic entries /watch publishes for
// late registrations, or fails every publish when err is set.
type capturingPublisher struct {
	mu      sync.Mutex
	entries []kafka.BatchEntry
	err     error
	// failAfter, when > 0, fails every publish after that many succeeded.
	failAfter int
	// failCall, when > 0, fails that publish call only (1-based).
	failCall int
	calls    int
	// deadlines are the context deadlines of the publish calls.
	deadlines []time.Time
}

func (c *capturingPublisher) PublishBatch(ctx context.Context, entries []kafka.BatchEntry) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d, ok := ctx.Deadline(); ok {
		c.deadlines = append(c.deadlines, d)
	}
	if err := ctx.Err(); err != nil {
		return err // like the Kafka client, which fails an unsent record whose context is done
	}
	if c.err != nil {
		return c.err
	}
	c.calls++
	if (c.failAfter > 0 && len(c.entries) >= c.failAfter) || c.calls == c.failCall {
		return errors.New("kafka unavailable")
	}
	c.entries = append(c.entries, entries...)
	return nil
}

func (c *capturingPublisher) decoded(t *testing.T) []*kafka.CallbackTopicMessage {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*kafka.CallbackTopicMessage, 0, len(c.entries))
	for _, e := range c.entries {
		m, err := kafka.DecodeCallbackTopicMessage(e.Value)
		if err != nil {
			t.Fatalf("decode published entry: %v", err)
		}
		out = append(out, m)
	}
	return out
}

func newLateRegRouter(rs store.RegistrationStore, pub *capturingPublisher, enabled bool) *chi.Mux {
	s := &Server{regStore: rs, lateRegistrationEnabled: enabled}
	if pub != nil {
		s.callbackProducer = pub
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)
	return router
}

const (
	lateTxid = "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2"
	lateURL  = "https://1.1.1.1/cb"
)

var lateMark = store.MinedMark{BlockHash: "blk-late", BlockHeight: 42, SubtreeIndex: 7, Path: []byte{0x0a, 0x0b, 0x0c}}

func lateWatchBody() string {
	return `{"txid":"` + lateTxid + `","callbackUrl":"` + lateURL + `","callbackToken":"tok-late"}`
}

// TestHandleWatch_MinedTxidServedFromMark: a /watch for a txid whose record
// carries a mined mark is answered 200 and the registering URL is sent one
// STUMP (the mark's path, inline) and, the block being done, one
// BLOCK_PROCESSED, both bypassing delivery dedup. Without an expected-STUMP
// set (block.emitExpectedStumpSet off) the BLOCK_PROCESSED names no subtrees.
func TestHandleWatch_MinedTxidServedFromMark(t *testing.T) {
	pub := &capturingPublisher{}
	router := newLateRegRouter(&fakeRegStore{mark: lateMark, mined: true}, pub, true)

	w := postWatch(router, lateWatchBody())
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	msgs := pub.decoded(t)
	if len(msgs) != 2 {
		t.Fatalf("published %d messages, want 2", len(msgs))
	}
	var sawStump, sawProcessed bool
	for _, m := range msgs {
		if m.CallbackURL != lateURL || m.CallbackToken != "tok-late" || m.BlockHash != "blk-late" || !m.BypassDedup {
			t.Errorf("message %+v: wrong URL/token/block/dedup", m)
		}
		switch m.Type {
		case kafka.CallbackStump:
			sawStump = true
			if !bytes.Equal(m.StumpInline, lateMark.Path) || m.SubtreeIndex != 7 || m.StumpRef != "" {
				t.Errorf("STUMP = %+v, want inline path at subtree 7", m)
			}
		case kafka.CallbackBlockProcessed:
			sawProcessed = true
			if m.ExpectedSubtreeIndices != nil {
				t.Errorf("BLOCK_PROCESSED expected set = %v, want none with the set off", m.ExpectedSubtreeIndices)
			}
		case kafka.CallbackSeenOnNetwork, kafka.CallbackSeenMultipleNodes:
			t.Errorf("unexpected SEEN message type %q", m.Type)
		default:
			t.Errorf("unexpected message type %q", m.Type)
		}
	}
	if !sawStump || !sawProcessed {
		t.Errorf("want one STUMP and one BLOCK_PROCESSED, got stump=%v processed=%v", sawStump, sawProcessed)
	}
}

// TestHandleWatch_UnminedTxidPublishesNothing: an ordinary, timely
// registration is unchanged.
func TestHandleWatch_UnminedTxidPublishesNothing(t *testing.T) {
	pub := &capturingPublisher{}
	router := newLateRegRouter(&fakeRegStore{}, pub, true)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	if n := len(pub.decoded(t)); n != 0 {
		t.Errorf("published %d messages for an unmined txid, want 0", n)
	}
}

// TestHandleWatch_RecoveryDisabledPublishesNothing covers both ways the
// serving half can be off: the switch, and a server with no producer.
func TestHandleWatch_RecoveryDisabledPublishesNothing(t *testing.T) {
	pub := &capturingPublisher{}
	router := newLateRegRouter(&fakeRegStore{mark: lateMark, mined: true}, pub, false)
	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK {
		t.Fatalf("switch off: expected 200, got %d", w.Code)
	}
	if n := len(pub.decoded(t)); n != 0 {
		t.Errorf("switch off: published %d messages, want 0", n)
	}

	router = newLateRegRouter(&fakeRegStore{mark: lateMark, mined: true}, nil, true)
	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK {
		t.Fatalf("no producer: expected 200, got %d", w.Code)
	}
}

// TestHandleWatch_PublishFailureIs503AndStoresNothing: the caller is told to
// retry and nothing is stored, so the retry is a late registration again (an
// already-registered URL is not served from the mark).
func TestHandleWatch_PublishFailureIs503AndStoresNothing(t *testing.T) {
	pub := &capturingPublisher{err: errors.New("kafka unavailable")}
	rs := &fakeRegStore{mark: lateMark, mined: true}
	router := newLateRegRouter(rs, pub, true)

	w := postWatch(router, lateWatchBody())
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on publish failure, got %d", w.Code)
	}
	if len(rs.added) != 0 {
		t.Errorf("registration stored despite the failed publish: %+v", rs.added)
	}
}

// lateExpected is an in-memory ExpectedStumpStore for the late URL.
type lateExpected struct {
	indices []int
	addErr  error
}

func (e *lateExpected) AddSubtreeIndex(_ string, idx int, _ []string) error {
	if e.addErr != nil {
		return e.addErr
	}
	if !slices.Contains(e.indices, idx) {
		e.indices = append(e.indices, idx)
		slices.Sort(e.indices)
	}
	return nil
}

func (e *lateExpected) GetSubtreeIndices(string, string) ([]int, error) {
	return slices.Clone(e.indices), nil
}

// lateCounter is a SubtreeCounterStore that only answers Remaining.
type lateCounter struct{ remaining int }

func (*lateCounter) Init(string, int, *store.BlockProcessedData) error { return nil }
func (*lateCounter) Decrement(string) (int, *store.BlockProcessedData, error) {
	return 0, nil, errors.New("not used")
}
func (c *lateCounter) Remaining(string) (int, bool, error) { return c.remaining, true, nil }

// TestHandleWatch_LateWhileBlockInFlight_StumpOnly: the URL already holds
// regular STUMPs for subtrees 3 and 9 of a block that is still being
// processed, and registers a txid of subtree 7 late. It gets the STUMP only —
// a BLOCK_PROCESSED now would name a partial set — and, once the registration
// is stored, subtree 7 joins its expected-STUMP set for the block's own
// BLOCK_PROCESSED.
func TestHandleWatch_LateWhileBlockInFlight_StumpOnly(t *testing.T) {
	pub := &capturingPublisher{}
	rs := &fakeRegStore{mark: lateMark, mined: true}
	expected := &lateExpected{indices: []int{3, 9}}
	s := &Server{
		regStore: rs, lateRegistrationEnabled: true, callbackProducer: pub,
		lateExpectedStumps: expected, lateCounter: &lateCounter{remaining: 1},
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	msgs := pub.decoded(t)
	if len(msgs) != 1 || msgs[0].Type != kafka.CallbackStump || !bytes.Equal(msgs[0].StumpInline, lateMark.Path) {
		t.Fatalf("published %+v, want the inline STUMP and no BLOCK_PROCESSED", msgs)
	}
	if !slices.Equal(expected.indices, []int{3, 7, 9}) {
		t.Errorf("expected-STUMP set = %v, want [3 7 9]", expected.indices)
	}
	if len(rs.added) != 1 {
		t.Errorf("registration not stored: %+v", rs.added)
	}
}

// TestHandleWatch_LateAfterBlockDone_BlockProcessedNamesTheFullSet: once the
// block is done the pair goes out, and the BLOCK_PROCESSED names the URL's
// regular subtrees together with the late one.
func TestHandleWatch_LateAfterBlockDone_BlockProcessedNamesTheFullSet(t *testing.T) {
	pub := &capturingPublisher{}
	expected := &lateExpected{indices: []int{3, 9}}
	s := &Server{
		regStore: &fakeRegStore{mark: lateMark, mined: true}, lateRegistrationEnabled: true, callbackProducer: pub,
		lateExpectedStumps: expected, lateCounter: &lateCounter{},
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	msgs := pub.decoded(t)
	if len(msgs) != 2 || msgs[0].Type != kafka.CallbackStump || msgs[1].Type != kafka.CallbackBlockProcessed {
		t.Fatalf("published %+v, want STUMP then BLOCK_PROCESSED", msgs)
	}
	if !slices.Equal(msgs[1].ExpectedSubtreeIndices, []int{3, 7, 9}) {
		t.Errorf("BLOCK_PROCESSED expected set = %v, want [3 7 9]", msgs[1].ExpectedSubtreeIndices)
	}
	if !slices.Equal(expected.indices, []int{3, 9}) {
		t.Errorf("expected-STUMP set = %v after a done block, want [3 9] unchanged", expected.indices)
	}
}

// stuckPublisher does not return until released, whatever happens to the
// context — like an idempotent Kafka producer waiting on a request it has
// already sent.
type stuckPublisher struct{ release chan struct{} }

func (p stuckPublisher) PublishBatch(context.Context, []kafka.BatchEntry) error {
	<-p.release
	return nil
}

// TestHandleWatch_SlowPublishIsBounded: a broker that does not answer cannot
// hold a late /watch open, even when the producer ignores the context. The
// handler stops waiting at its deadline, the caller is told to retry, and
// nothing is stored.
func TestHandleWatch_SlowPublishIsBounded(t *testing.T) {
	rs := &fakeRegStore{mark: lateMark, mined: true}
	pub := stuckPublisher{release: make(chan struct{})}
	defer close(pub.release)
	s := &Server{
		regStore: rs, lateRegistrationEnabled: true, callbackProducer: pub,
		lateServeTimeout: 20 * time.Millisecond,
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	start := time.Now()
	w := postWatch(router, lateWatchBody())
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("late /watch took %v with a 20ms serve deadline", elapsed)
	}
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when the serve deadline passes, got %d", w.Code)
	}
	if len(rs.added) != 0 {
		t.Errorf("registration stored despite the failed serve: %+v", rs.added)
	}
}

// TestHandleWatch_LateInFlightButNotStored_ExpectedSetUntouched: the serve
// succeeded but the registration was refused (the callback cap was reached
// meanwhile). Nothing may be added to the URL's expected-STUMP set: an index
// for a registration that does not exist could never be satisfied by a
// /reprocess, and would keep the subscriber from finalizing the block and
// its on-time transactions.
func TestHandleWatch_LateInFlightButNotStored_ExpectedSetUntouched(t *testing.T) {
	expected := &lateExpected{indices: []int{3, 9}}
	s := &Server{
		regStore:                &fakeRegStore{mark: lateMark, mined: true, storeErr: store.ErrMaxCallbacksPerTxIDExceeded},
		lateRegistrationEnabled: true, callbackProducer: &capturingPublisher{},
		lateExpectedStumps: expected, lateCounter: &lateCounter{remaining: 1},
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d: %s", w.Code, w.Body.String())
	}
	if !slices.Equal(expected.indices, []int{3, 9}) {
		t.Errorf("expected-STUMP set = %v after a refused registration, want [3 9] untouched", expected.indices)
	}
}

// TestHandleWatch_LateInFlight_ExpectedSetWriteFailureIsNotFatal: the
// registration is stored and served; failing to add the subtree to the
// expected-STUMP set only means the block's BLOCK_PROCESSED does not name it.
func TestHandleWatch_LateInFlight_ExpectedSetWriteFailureIsNotFatal(t *testing.T) {
	rs := &fakeRegStore{mark: lateMark, mined: true}
	s := &Server{
		regStore: rs, lateRegistrationEnabled: true, callbackProducer: &capturingPublisher{},
		lateExpectedStumps: &lateExpected{addErr: errors.New("store down")}, lateCounter: &lateCounter{remaining: 1},
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK || len(rs.added) != 1 {
		t.Fatalf("code %d, stored %d; want 200 and the registration stored", w.Code, len(rs.added))
	}
}

// TestHandleWatch_LateDoneButNotStored_OnlyTheStump: the block is done, the
// STUMP was queued, and the registration is then refused (the callback cap
// was reached meanwhile). Nothing that names the subtree may have gone out:
// a BLOCK_PROCESSED expecting it, for a URL with no registration there, could
// never be satisfied by a /reprocess if the STUMP went missing.
func TestHandleWatch_LateDoneButNotStored_OnlyTheStump(t *testing.T) {
	pub := &capturingPublisher{}
	expected := &lateExpected{indices: []int{3, 9}}
	s := &Server{
		regStore:                &fakeRegStore{mark: lateMark, mined: true, storeErr: store.ErrMaxCallbacksPerTxIDExceeded},
		lateRegistrationEnabled: true, callbackProducer: pub,
		lateExpectedStumps: expected, lateCounter: &lateCounter{},
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d: %s", w.Code, w.Body.String())
	}
	msgs := pub.decoded(t)
	if len(msgs) != 1 || msgs[0].Type != kafka.CallbackStump {
		t.Fatalf("published %+v for a refused registration, want the STUMP only", msgs)
	}
	if !slices.Equal(expected.indices, []int{3, 9}) {
		t.Errorf("expected-STUMP set = %v after a refused registration, want [3 9] untouched", expected.indices)
	}
}

// TestHandleWatch_LateStoredButHandOverFails_Is200: the registration is
// stored and its STUMP queued; the BLOCK_PROCESSED that follows cannot be
// queued. The caller is not asked to retry — a second /watch from this URL
// would no longer be late — and the registration stays.
func TestHandleWatch_LateStoredButHandOverFails_Is200(t *testing.T) {
	pub := &capturingPublisher{failAfter: 1}
	rs := &fakeRegStore{mark: lateMark, mined: true}
	s := &Server{regStore: rs, lateRegistrationEnabled: true, callbackProducer: pub, lateCounter: &lateCounter{}}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK || len(rs.added) != 1 {
		t.Fatalf("code %d, stored %d; want 200 and the registration stored", w.Code, len(rs.added))
	}
	if msgs := pub.decoded(t); len(msgs) != 1 || msgs[0].Type != kafka.CallbackStump {
		t.Fatalf("published %+v, want the STUMP only", msgs)
	}
}

// TestHandleWatch_MarkMovedDuringServe_EachBlockIsCompleted: the tx is mined
// in another block while the late STUMP is being queued, so the store serves
// both marks before it writes the URL. Each block then gets its hand-over;
// completing only the last one would leave the first STUMP without a
// BLOCK_PROCESSED.
func TestHandleWatch_MarkMovedDuringServe_EachBlockIsCompleted(t *testing.T) {
	pub := &capturingPublisher{}
	second := store.MinedMark{BlockHash: "blk-remined", BlockHeight: 43, SubtreeIndex: 2, Path: []byte{0x0d}}
	s := &Server{
		regStore:                &fakeRegStore{mark: lateMark, mined: true, movedTo: &second},
		lateRegistrationEnabled: true, callbackProducer: pub,
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	msgs := pub.decoded(t)
	got := make([]string, 0, len(msgs))
	for _, m := range msgs {
		got = append(got, string(m.Type)+" "+m.BlockHash)
	}
	want := []string{"STUMP blk-late", "STUMP blk-remined", "BLOCK_PROCESSED blk-late", "BLOCK_PROCESSED blk-remined"}
	if !slices.Equal(got, want) {
		t.Errorf("published %v, want %v", got, want)
	}
}

// TestHandleWatch_SameBlockRelaidOut_OnlyTheCurrentLayoutIsCompleted: the
// block is processed again with a different subtree layout while the late
// STUMP is being queued (two datahubs can partition one block differently),
// so the store serves both marks. Only the current layout's subtree is named
// afterwards: an entry for the old index would promise a STUMP that a
// /reprocess under the current layout cannot regenerate.
func TestHandleWatch_SameBlockRelaidOut_OnlyTheCurrentLayoutIsCompleted(t *testing.T) {
	pub := &capturingPublisher{}
	relaid := store.MinedMark{BlockHash: lateMark.BlockHash, BlockHeight: lateMark.BlockHeight, SubtreeIndex: 3, Path: []byte{0x0e}}
	expected := &lateExpected{}
	s := &Server{
		regStore:                &fakeRegStore{mark: lateMark, mined: true, movedTo: &relaid},
		lateRegistrationEnabled: true, callbackProducer: pub,
		lateExpectedStumps: expected, lateCounter: &lateCounter{remaining: 1},
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	if !slices.Equal(expected.indices, []int{3}) {
		t.Errorf("expected-STUMP set = %v, want [3]: only the current layout's subtree", expected.indices)
	}
}

// TestHandleWatch_ClientGoneAfterTheStore_StillCompletes: the caller hangs up
// once the registration is stored. The hand-over must still run — its retry
// would no longer be late, so nothing else would send the BLOCK_PROCESSED.
func TestHandleWatch_ClientGoneAfterTheStore_StillCompletes(t *testing.T) {
	pub := &capturingPublisher{}
	ctx, hangUp := context.WithCancel(context.Background())
	rs := &fakeRegStore{mark: lateMark, mined: true, beforeStore: hangUp}
	s := &Server{regStore: rs, lateRegistrationEnabled: true, callbackProducer: pub}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/watch", bytes.NewBufferString(lateWatchBody()))
	req.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(httptest.NewRecorder(), req)

	if len(rs.added) != 1 {
		t.Fatalf("registration not stored: %+v", rs.added)
	}
	msgs := pub.decoded(t)
	if len(msgs) != 2 || msgs[0].Type != kafka.CallbackStump || msgs[1].Type != kafka.CallbackBlockProcessed {
		t.Fatalf("published %+v, want the STUMP and, after the caller went away, the BLOCK_PROCESSED", msgs)
	}
}

// TestHandleWatch_RepeatPublishFailsForAStoredURL: while the late STUMP is
// being queued the mark moves and a concurrent identical /watch stores the
// URL; the repeat publish for the new mark then fails. The stores report
// success — the registration exists — and the handler must follow: 200, not a
// 503 whose retry would arrive as a re-watch and drop the mark.
func TestHandleWatch_RepeatPublishFailsForAStoredURL(t *testing.T) {
	newServer := func(movedTo store.MinedMark) (*Server, *capturingPublisher, *lateExpected) {
		pub := &capturingPublisher{failCall: 2} // the repeat STUMP publish
		expected := &lateExpected{indices: []int{9}}
		s := &Server{
			regStore:                &fakeRegStore{mark: lateMark, mined: true, movedTo: &movedTo, storedMeanwhile: true},
			lateRegistrationEnabled: true, callbackProducer: pub,
			lateExpectedStumps: expected, lateCounter: &lateCounter{remaining: 1},
		}
		s.InitBase("test")
		return s, pub, expected
	}
	watch := func(s *Server) int {
		router := chi.NewRouter()
		router.Post("/watch", s.handleWatch)
		return postWatch(router, lateWatchBody()).Code
	}

	// The mark moved to another block: the first block's STUMP was queued by
	// this request, so its hand-over still runs.
	t.Run("another block", func(t *testing.T) {
		s, pub, expected := newServer(store.MinedMark{BlockHash: "blk-remined", SubtreeIndex: 2, Path: []byte{0x0d}})
		if code := watch(s); code != http.StatusOK {
			t.Fatalf("expected 200, got %d", code)
		}
		if msgs := pub.decoded(t); len(msgs) != 1 || msgs[0].Type != kafka.CallbackStump || msgs[0].BlockHash != lateMark.BlockHash {
			t.Fatalf("published %+v, want the first block's STUMP only", msgs)
		}
		if !slices.Equal(expected.indices, []int{7, 9}) {
			t.Errorf("expected-STUMP set = %v, want [7 9]: the first block's hand-over", expected.indices)
		}
	})

	// The same block was laid out again: the index this request queued a
	// STUMP for is superseded and must not be named.
	t.Run("same block, new layout", func(t *testing.T) {
		s, _, expected := newServer(store.MinedMark{BlockHash: lateMark.BlockHash, SubtreeIndex: 3, Path: []byte{0x0e}})
		if code := watch(s); code != http.StatusOK {
			t.Fatalf("expected 200, got %d", code)
		}
		if !slices.Equal(expected.indices, []int{9}) {
			t.Errorf("expected-STUMP set = %v, want [9] untouched: the old layout's index is superseded", expected.indices)
		}
	})
}

// TestHandleWatch_SetOff_LateWhileBlockInFlight_StumpOnly:
// block.emitExpectedStumpSet off and the block still being processed. The
// URL gets the STUMP only: the block's own BLOCK_PROCESSED, which carries no
// expected set then, follows, and the subscriber builds from every STUMP it
// holds for the block. A BLOCK_PROCESSED now could let it finalize the block
// before its other STUMPs arrive.
func TestHandleWatch_SetOff_LateWhileBlockInFlight_StumpOnly(t *testing.T) {
	pub := &capturingPublisher{}
	rs := &fakeRegStore{mark: lateMark, mined: true}
	s := &Server{
		regStore: rs, lateRegistrationEnabled: true, callbackProducer: pub,
		lateCounter: &lateCounter{remaining: 1},
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK || len(rs.added) != 1 {
		t.Fatalf("code %d, stored %d; want 200 and the registration stored", w.Code, len(rs.added))
	}
	if msgs := pub.decoded(t); len(msgs) != 1 || msgs[0].Type != kafka.CallbackStump {
		t.Fatalf("published %+v, want the STUMP only while the block is in flight", msgs)
	}
}

// TestHandleWatch_SetOff_LateAfterBlockDone_BlockProcessedWithoutASet:
// block.emitExpectedStumpSet off and the block done. The URL gets the STUMP
// and a BLOCK_PROCESSED that, like every BLOCK_PROCESSED while the switch is
// off, carries no expected set.
func TestHandleWatch_SetOff_LateAfterBlockDone_BlockProcessedWithoutASet(t *testing.T) {
	pub := &capturingPublisher{}
	s := &Server{
		regStore: &fakeRegStore{mark: lateMark, mined: true}, lateRegistrationEnabled: true, callbackProducer: pub,
		lateCounter: &lateCounter{},
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	msgs := pub.decoded(t)
	if len(msgs) != 2 || msgs[0].Type != kafka.CallbackStump || msgs[1].Type != kafka.CallbackBlockProcessed {
		t.Fatalf("published %+v, want STUMP then BLOCK_PROCESSED", msgs)
	}
	if msgs[1].ExpectedSubtreeIndices != nil {
		t.Errorf("BLOCK_PROCESSED expected set = %v, want none with the set off", msgs[1].ExpectedSubtreeIndices)
	}
}

// lateURLRegistry is a CallbackURLRegistry whose adds return addErr.
type lateURLRegistry struct{ addErr error }

func (r *lateURLRegistry) Add(string, string) error              { return r.addErr }
func (*lateURLRegistry) GetAll() ([]store.CallbackEntry, error)  { return nil, nil }
func (*lateURLRegistry) RecordFailure(string, int) (bool, error) { return false, nil }

// TestHandleWatch_LateStepsShareOneDeadline: the STUMP before the store write
// and the hand-over after it run against one deadline counted from the start
// of the request, so together they stay within the server's WriteTimeout.
func TestHandleWatch_LateStepsShareOneDeadline(t *testing.T) {
	pub := &capturingPublisher{}
	s := &Server{
		regStore: &fakeRegStore{mark: lateMark, mined: true}, lateRegistrationEnabled: true, callbackProducer: pub,
		lateCounter: &lateCounter{},
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	start := time.Now()
	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	end := time.Now()
	if len(pub.deadlines) != 2 {
		t.Fatalf("saw %d publish deadlines, want 2 (STUMP and BLOCK_PROCESSED)", len(pub.deadlines))
	}
	if !pub.deadlines[0].Equal(pub.deadlines[1]) {
		t.Errorf("publish deadlines %v and %v differ, want one shared deadline", pub.deadlines[0], pub.deadlines[1])
	}
	if d := pub.deadlines[0]; d.Before(start.Add(defaultLateServeTimeout)) || d.After(end.Add(defaultLateServeTimeout)) {
		t.Errorf("deadline %v is not %v after the request (%v to %v)", d, defaultLateServeTimeout, start, end)
	}
}

// TestSetUpLateRegistration_OffCreatesNothing: with
// block.lateRegistrationRecovery off (the default) no callback producer is
// created, so the callback topic is not a startup dependency of the API.
func TestSetUpLateRegistration_OffCreatesNothing(t *testing.T) {
	s := &Server{}
	closeLate, err := s.SetUpLateRegistration(&config.Config{}, &store.Registry{}, nil)
	if err != nil {
		t.Fatalf("SetUpLateRegistration: %v", err)
	}
	closeLate()
	if s.callbackProducer != nil || s.lateRegistrationEnabled {
		t.Errorf("late registration wired with the flag off: producer %v, enabled %v", s.callbackProducer, s.lateRegistrationEnabled)
	}
}

// TestHandleWatch_LateInFlight_RegistryFailureIsReported: the registration is
// stored and served, but the URL could not be added to the callback URL
// registry, so the block's own BLOCK_PROCESSED may not reach it. The caller is
// not asked to retry (a second /watch would no longer be late); the hand-over
// still runs and the late registration is counted as publish_failed.
func TestHandleWatch_LateInFlight_RegistryFailureIsReported(t *testing.T) {
	pub := &capturingPublisher{}
	rs := &fakeRegStore{mark: lateMark, mined: true}
	expected := &lateExpected{indices: []int{3}}
	s := &Server{
		regStore: rs, urlRegistry: &lateURLRegistry{addErr: errors.New("registry down")},
		lateRegistrationEnabled: true, callbackProducer: pub,
		lateExpectedStumps: expected, lateCounter: &lateCounter{remaining: 1},
	}
	s.InitBase("test")
	router := chi.NewRouter()
	router.Post("/watch", s.handleWatch)

	failed := testutil.ToFloat64(metrics.LateRegistrationTotal.WithLabelValues(metrics.OutcomePublishFailed))
	if w := postWatch(router, lateWatchBody()); w.Code != http.StatusOK || len(rs.added) != 1 {
		t.Fatalf("code %d, stored %d; want 200 and the registration stored", w.Code, len(rs.added))
	}
	if msgs := pub.decoded(t); len(msgs) != 1 || msgs[0].Type != kafka.CallbackStump {
		t.Fatalf("published %+v, want the STUMP only while the block is in flight", msgs)
	}
	if !slices.Equal(expected.indices, []int{3, 7}) {
		t.Errorf("expected-STUMP set = %v, want [3 7]: the hand-over still runs", expected.indices)
	}
	if got := testutil.ToFloat64(metrics.LateRegistrationTotal.WithLabelValues(metrics.OutcomePublishFailed)); got != failed+1 {
		t.Errorf("publish_failed went from %v to %v, want one more", failed, got)
	}
}
