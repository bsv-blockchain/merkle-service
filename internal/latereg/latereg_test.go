package latereg

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/bsv-blockchain/merkle-service/internal/kafka"
	"github.com/bsv-blockchain/merkle-service/internal/store"
)

const (
	testTxid = "tx-late"
	testURL  = "https://arcade.example/cb"
)

var testMark = store.MinedMark{BlockHash: "blk", BlockHeight: 42, SubtreeIndex: 7, Path: []byte{1, 2, 3}}

// callLog records the order in which Serve touches its dependencies.
type callLog struct{ calls []string }

func (l *callLog) add(call string) {
	if l != nil {
		l.calls = append(l.calls, call)
	}
}

type fakePublisher struct {
	msgs []*kafka.CallbackTopicMessage
	err  error
	log  *callLog
}

func (f *fakePublisher) PublishBatch(_ context.Context, entries []kafka.BatchEntry) error {
	if f.err != nil {
		return f.err
	}
	for _, e := range entries {
		m, err := kafka.DecodeCallbackTopicMessage(e.Value)
		if err != nil {
			return err
		}
		if e.Key == "" {
			return errors.New("empty partition key")
		}
		f.msgs = append(f.msgs, m)
		f.log.add("publish " + string(m.Type))
	}
	return nil
}

// fakeExpected is an in-memory ExpectedStumpStore for one block.
type fakeExpected struct {
	byURL  map[string][]int
	addErr error
	// addFails, when > 0, is how many adds fail with addErr before they
	// succeed; 0 with addErr set fails every add.
	addFails int
	adds     int
	getErr   error
	log      *callLog
}

func (f *fakeExpected) AddSubtreeIndex(_ string, idx int, urls []string) error {
	f.log.add("record index")
	f.adds++
	if f.addErr != nil && (f.addFails == 0 || f.adds <= f.addFails) {
		return f.addErr
	}
	for _, u := range urls {
		if !slices.Contains(f.byURL[u], idx) {
			f.byURL[u] = append(f.byURL[u], idx)
		}
	}
	return nil
}

func (f *fakeExpected) GetSubtreeIndices(_, url string) ([]int, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	out := slices.Clone(f.byURL[url])
	slices.Sort(out)
	return out, nil
}

// fakeCounter reports a fixed remaining count; found=false models a counter
// that expired.
type fakeCounter struct {
	remaining int
	found     bool
	log       *callLog
	// then, when set, are the counts later reads return, one per read.
	then []int
	// failReads, when > 0, is how many reads fail before they succeed.
	failReads int
	reads     int
}

func (*fakeCounter) Init(string, int, *store.BlockProcessedData) error { return nil }
func (*fakeCounter) Decrement(string) (int, *store.BlockProcessedData, error) {
	return 0, nil, errors.New("not used")
}

func (c *fakeCounter) Remaining(string) (int, bool, error) {
	c.log.add("read counter")
	c.reads++
	if c.reads <= c.failReads {
		return 0, false, errors.New("counter unavailable")
	}
	remaining := c.remaining
	if len(c.then) > 0 {
		c.remaining, c.then = c.then[0], c.then[1:]
	}
	return remaining, c.found, nil
}

func newExpected(indices ...int) *fakeExpected {
	return &fakeExpected{byURL: map[string][]int{testURL: indices}}
}

func complete(d Deps) error {
	return Complete(context.Background(), d, testTxid, testURL, "tok", testMark)
}

func types(msgs []*kafka.CallbackTopicMessage) (out []kafka.CallbackType) {
	for _, m := range msgs {
		out = append(out, m.Type)
	}
	return out
}

func assertBlockProcessed(t *testing.T, m *kafka.CallbackTopicMessage, expected []int) {
	t.Helper()
	if m.Type != kafka.CallbackBlockProcessed || !slices.Equal(m.ExpectedSubtreeIndices, expected) ||
		(expected == nil) != (m.ExpectedSubtreeIndices == nil) ||
		m.BlockHash != "blk" || !m.BypassDedup || m.CallbackURL != testURL || m.CallbackToken != "tok" ||
		m.TxIDSetHash != kafka.TxIDSetHash([]string{testTxid}) {
		t.Errorf("BLOCK_PROCESSED message = %+v, want expected set %v", m, expected)
	}
}

// Before the registration is stored only the proof goes out: an inline STUMP
// for the one txid, bypassing delivery dedup.
func TestPublishStump_InlinePathOnly(t *testing.T) {
	p := &fakePublisher{}
	if err := PublishStump(context.Background(), p, testTxid, testURL, "tok", testMark); err != nil {
		t.Fatalf("PublishStump: %v", err)
	}
	if len(p.msgs) != 1 {
		t.Fatalf("published %d messages, want 1", len(p.msgs))
	}
	m := p.msgs[0]
	if m.Type != kafka.CallbackStump || !bytes.Equal(m.StumpInline, testMark.Path) || m.StumpRef != "" ||
		m.SubtreeIndex != 7 || m.BlockHash != "blk" || !m.BypassDedup ||
		m.CallbackURL != testURL || m.CallbackToken != "tok" ||
		m.TxIDSetHash != kafka.TxIDSetHash([]string{testTxid}) {
		t.Errorf("STUMP message = %+v", m)
	}
}

func TestPublishStump_PropagatesPublisherError(t *testing.T) {
	want := errors.New("kafka down")
	if err := PublishStump(context.Background(), &fakePublisher{err: want}, testTxid, testURL, "tok", testMark); !errors.Is(err, want) {
		t.Fatalf("PublishStump error = %v, want %v", err, want)
	}
}

// The block is still being processed: no message. The URL already holds
// regular STUMPs for subtrees 3 and 9; subtree 7 joins its expected-STUMP set
// so the block's own BLOCK_PROCESSED names it. The counter is read again
// after the add: only a block still in flight then is sure to read the set
// later.
func TestComplete_BlockInFlight_RecordsTheIndexAndSendsNothing(t *testing.T) {
	log := &callLog{}
	p, exp := &fakePublisher{log: log}, newExpected(3, 9)
	exp.log = log
	if err := complete(Deps{Publisher: p, ExpectedStumps: exp, Counter: &fakeCounter{remaining: 2, found: true, log: log}}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if len(p.msgs) != 0 {
		t.Fatalf("published %v, want nothing while the block is in flight", types(p.msgs))
	}
	if got, _ := exp.GetSubtreeIndices("blk", testURL); !slices.Equal(got, []int{3, 7, 9}) {
		t.Errorf("expected-STUMP set = %v, want [3 7 9]", got)
	}
	if want := []string{"read counter", "record index", "read counter"}; !slices.Equal(log.calls, want) {
		t.Errorf("call order = %v, want %v", log.calls, want)
	}
}

// The block's last subtree finishes while the index is being added: its
// BLOCK_PROCESSED may have been built from the old set, so the URL gets one
// of its own.
func TestComplete_BlockFinishesDuringTheAdd_SendsBlockProcessed(t *testing.T) {
	log := &callLog{}
	p, exp := &fakePublisher{log: log}, newExpected(3, 9)
	exp.log = log
	if err := complete(Deps{Publisher: p, ExpectedStumps: exp, Counter: &fakeCounter{remaining: 1, then: []int{0}, found: true, log: log}}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if len(p.msgs) != 1 {
		t.Fatalf("published %v, want one BLOCK_PROCESSED", types(p.msgs))
	}
	assertBlockProcessed(t, p.msgs[0], []int{3, 7, 9})
	if want := []string{"read counter", "record index", "read counter", "publish BLOCK_PROCESSED"}; !slices.Equal(log.calls, want) {
		t.Errorf("call order = %v, want %v", log.calls, want)
	}
}

// The block is done: the URL gets a BLOCK_PROCESSED naming every subtree
// recorded for it in that block and the mark's. Nothing is added to the
// expected-STUMP set — the message names the subtree itself, and an entry
// would stay behind for a later /reprocess to inherit.
func TestComplete_BlockDone_BlockProcessedWithFullExpectedSet(t *testing.T) {
	for name, counter := range map[string]store.SubtreeCounterStore{
		"drained": &fakeCounter{remaining: 0, found: true},
		"expired": &fakeCounter{found: false},
		"none":    nil,
	} {
		t.Run(name, func(t *testing.T) {
			p, exp := &fakePublisher{}, newExpected(3, 9)
			if err := complete(Deps{Publisher: p, ExpectedStumps: exp, Counter: counter}); err != nil {
				t.Fatalf("Complete: %v", err)
			}
			if len(p.msgs) != 1 {
				t.Fatalf("published %v, want one BLOCK_PROCESSED", types(p.msgs))
			}
			assertBlockProcessed(t, p.msgs[0], []int{3, 7, 9})
			if got, _ := exp.GetSubtreeIndices("blk", testURL); !slices.Equal(got, []int{3, 9}) {
				t.Errorf("expected-STUMP set = %v after a done block, want [3 9] unchanged", got)
			}
		})
	}
}

// block.emitExpectedStumpSet off, block still in flight: nothing is sent.
// The block's own BLOCK_PROCESSED reaches the URL (it is in the callback URL
// registry by now) without an expected set, and the subscriber builds from
// every STUMP it holds for the block, the late one included. A
// BLOCK_PROCESSED now could let it finalize the block early.
func TestComplete_NoExpectedStumpStore_BlockInFlight_SendsNothing(t *testing.T) {
	log := &callLog{}
	p := &fakePublisher{log: log}
	if err := complete(Deps{Publisher: p, Counter: &fakeCounter{remaining: 2, found: true, log: log}}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if len(p.msgs) != 0 {
		t.Fatalf("published %v, want nothing while the block is in flight", types(p.msgs))
	}
	if want := []string{"read counter"}; !slices.Equal(log.calls, want) {
		t.Errorf("calls = %v, want %v", log.calls, want)
	}
}

// block.emitExpectedStumpSet off, block done: the URL gets a BLOCK_PROCESSED
// with no expected set — the switch means no expectedSubtreeIndices ships —
// like the block's own.
func TestComplete_NoExpectedStumpStore_BlockDone_BlockProcessedWithoutASet(t *testing.T) {
	for name, counter := range map[string]store.SubtreeCounterStore{
		"drained": &fakeCounter{remaining: 0, found: true},
		"expired": &fakeCounter{found: false},
		"none":    nil,
	} {
		t.Run(name, func(t *testing.T) {
			p := &fakePublisher{}
			if err := complete(Deps{Publisher: p, Counter: counter}); err != nil {
				t.Fatalf("Complete: %v", err)
			}
			if len(p.msgs) != 1 {
				t.Fatalf("published %v, want one BLOCK_PROCESSED", types(p.msgs))
			}
			assertBlockProcessed(t, p.msgs[0], nil)
		})
	}
}

// The block finishes during an add that also fails: the failure is
// reported, and the URL still gets its BLOCK_PROCESSED — the mark's subtree
// is named explicitly.
func TestComplete_AddFailsAndBlockFinishes_StillSendsBlockProcessed(t *testing.T) {
	want := errors.New("add failed")
	exp := newExpected(3, 9)
	exp.addErr = want
	p := &fakePublisher{}
	if err := complete(Deps{Publisher: p, ExpectedStumps: exp, Counter: &fakeCounter{remaining: 1, then: []int{0}, found: true}}); !errors.Is(err, want) {
		t.Fatalf("Complete error = %v, want the add failure reported", err)
	}
	if len(p.msgs) != 1 {
		t.Fatalf("published %v, want the BLOCK_PROCESSED despite the failed add", types(p.msgs))
	}
	assertBlockProcessed(t, p.msgs[0], []int{3, 7, 9})
}

// When the URL's recorded subtrees cannot be read, no BLOCK_PROCESSED is
// sent: one naming the mark's subtree alone could let the subscriber finalize
// the block without the others.
func TestComplete_BlockDone_ReadFailureSendsNothing(t *testing.T) {
	want := errors.New("get failed")
	exp := newExpected(3, 9)
	exp.getErr = want
	p := &fakePublisher{}
	if err := complete(Deps{Publisher: p, ExpectedStumps: exp, Counter: &fakeCounter{found: true}}); !errors.Is(err, want) {
		t.Fatalf("Complete error = %v, want %v", err, want)
	}
	if len(p.msgs) != 0 {
		t.Fatalf("published %v after the expected set could not be read, want nothing", types(p.msgs))
	}
}

// In flight, a failed add is retried: the block's BLOCK_PROCESSED is the only
// message that will name the subtree.
func TestComplete_BlockInFlight_AddIsRetried(t *testing.T) {
	exp := newExpected(3)
	exp.addErr, exp.addFails = errors.New("add failed"), 2
	p := &fakePublisher{}
	if err := complete(Deps{Publisher: p, ExpectedStumps: exp, Counter: &fakeCounter{remaining: 1, found: true}}); err != nil {
		t.Fatalf("Complete: %v, want the third add to succeed", err)
	}
	if exp.adds != 3 {
		t.Errorf("adds = %d, want 3", exp.adds)
	}
	if got, _ := exp.GetSubtreeIndices("blk", testURL); !slices.Equal(got, []int{3, 7}) {
		t.Errorf("expected-STUMP set = %v, want [3 7]", got)
	}
	if len(p.msgs) != 0 {
		t.Errorf("published %v, want nothing while the block is in flight", types(p.msgs))
	}
}

// In flight, an add that keeps failing is reported after attempts tries:
// the block's BLOCK_PROCESSED will not name the subtree.
func TestComplete_BlockInFlight_AddFailureIsReported(t *testing.T) {
	want := errors.New("add failed")
	exp := newExpected()
	exp.addErr = want
	p := &fakePublisher{}
	if err := complete(Deps{Publisher: p, ExpectedStumps: exp, Counter: &fakeCounter{remaining: 1, found: true}}); !errors.Is(err, want) {
		t.Fatalf("Complete error = %v, want %v", err, want)
	}
	if exp.adds != attempts {
		t.Errorf("adds = %d, want %d", exp.adds, attempts)
	}
	if len(p.msgs) != 0 {
		t.Errorf("published %v, want nothing while the block is in flight", types(p.msgs))
	}
}

// The retries stop when the request's time is up.
func TestComplete_BlockInFlight_AddRetryStopsAtTheDeadline(t *testing.T) {
	want := errors.New("add failed")
	exp := newExpected()
	exp.addErr = want
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := Complete(ctx, Deps{Publisher: &fakePublisher{}, ExpectedStumps: exp, Counter: &fakeCounter{remaining: 1, found: true}}, testTxid, testURL, "tok", testMark)
	if !errors.Is(err, want) || !errors.Is(err, context.Canceled) {
		t.Fatalf("Complete error = %v, want the add failure and the context's", err)
	}
	if exp.adds != 1 {
		t.Errorf("adds = %d, want 1 once the context is done", exp.adds)
	}
}

func TestComplete_PublishFailureIsAnError(t *testing.T) {
	want := errors.New("kafka down")
	if err := complete(Deps{Publisher: &fakePublisher{err: want}, ExpectedStumps: newExpected(), Counter: &fakeCounter{found: true}}); !errors.Is(err, want) {
		t.Fatalf("Complete error = %v, want %v", err, want)
	}
}

// The block finishes during the wait between two tries: the counter is read
// again before the next add, so nothing is added to the set of a block that
// is done, and the URL gets its BLOCK_PROCESSED instead.
func TestComplete_BlockFinishesDuringTheRetryWait_NoLateAdd(t *testing.T) {
	want := errors.New("add failed")
	exp := newExpected(3, 9)
	exp.addErr = want
	p := &fakePublisher{}
	err := complete(Deps{Publisher: p, ExpectedStumps: exp, Counter: &fakeCounter{remaining: 1, then: []int{1, 0}, found: true}})
	if !errors.Is(err, want) {
		t.Fatalf("Complete error = %v, want the add failure reported", err)
	}
	if exp.adds != 1 {
		t.Errorf("adds = %d, want 1: no add after the block finished", exp.adds)
	}
	if len(p.msgs) != 1 {
		t.Fatalf("published %v, want one BLOCK_PROCESSED", types(p.msgs))
	}
	assertBlockProcessed(t, p.msgs[0], []int{3, 7, 9})
}

// A failed counter read is tried again: with the set off, a block that is
// done still gets its BLOCK_PROCESSED after a transient error.
func TestComplete_CounterReadIsRetried(t *testing.T) {
	counter := &fakeCounter{found: true, failReads: 2}
	p := &fakePublisher{}
	if err := complete(Deps{Publisher: p, Counter: counter}); err != nil {
		t.Fatalf("Complete: %v, want the third read to succeed", err)
	}
	if counter.reads != 3 {
		t.Errorf("reads = %d, want 3", counter.reads)
	}
	if len(p.msgs) != 1 {
		t.Fatalf("published %v, want one BLOCK_PROCESSED", types(p.msgs))
	}
	assertBlockProcessed(t, p.msgs[0], nil)
}

// A counter that cannot be read leaves the block's state unknown: nothing is
// sent, since a BLOCK_PROCESSED now could be the early one.
func TestComplete_CounterUnreadable_SendsNothing(t *testing.T) {
	counter := &fakeCounter{found: true, failReads: attempts}
	p := &fakePublisher{}
	if err := complete(Deps{Publisher: p, Counter: counter}); err == nil {
		t.Fatal("Complete returned nil, want the read failure")
	}
	if counter.reads != attempts || len(p.msgs) != 0 {
		t.Errorf("reads = %d, published %v; want %d reads and nothing sent", counter.reads, types(p.msgs), attempts)
	}
}
