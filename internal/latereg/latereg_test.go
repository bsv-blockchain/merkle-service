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
	getErr error
	log    *callLog
}

func (f *fakeExpected) AddSubtreeIndex(_ string, idx int, urls []string) error {
	f.log.add("record index")
	if f.addErr != nil {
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
}

func (*fakeCounter) Init(string, int, *store.BlockProcessedData) error { return nil }
func (*fakeCounter) Decrement(string) (int, *store.BlockProcessedData, error) {
	return 0, nil, errors.New("not used")
}

func (c *fakeCounter) Remaining(string) (int, bool, error) {
	c.log.add("read counter")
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

// block.emitExpectedStumpSet off: nothing is recorded or read, and the URL
// gets the BLOCK_PROCESSED naming the mark's subtree even while the block is
// in flight — without the set, the block's BLOCK_PROCESSED could not name the
// subtree, so the late STUMP cannot be handed over to it.
func TestComplete_NoExpectedStumpStore_AlwaysNamesTheMarkSubtree(t *testing.T) {
	for _, counter := range []*fakeCounter{{found: true}, {remaining: 2, found: true}} {
		log := &callLog{}
		counter.log = log
		p := &fakePublisher{}
		if err := complete(Deps{Publisher: p, Counter: counter}); err != nil {
			t.Fatalf("remaining=%d: Complete: %v", counter.remaining, err)
		}
		if len(p.msgs) != 1 {
			t.Fatalf("remaining=%d: published %v, want one BLOCK_PROCESSED", counter.remaining, types(p.msgs))
		}
		assertBlockProcessed(t, p.msgs[0], []int{7})
		if len(log.calls) != 0 {
			t.Errorf("remaining=%d: counter read without an expected-STUMP set: %v", counter.remaining, log.calls)
		}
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

// In flight, a failed add is reported: the block's BLOCK_PROCESSED will not
// name the subtree.
func TestComplete_BlockInFlight_AddFailureIsReported(t *testing.T) {
	want := errors.New("add failed")
	exp := newExpected()
	exp.addErr = want
	p := &fakePublisher{}
	if err := complete(Deps{Publisher: p, ExpectedStumps: exp, Counter: &fakeCounter{remaining: 1, found: true}}); !errors.Is(err, want) {
		t.Fatalf("Complete error = %v, want %v", err, want)
	}
	if len(p.msgs) != 0 {
		t.Errorf("published %v, want nothing while the block is in flight", types(p.msgs))
	}
}

func TestComplete_PublishFailureIsAnError(t *testing.T) {
	want := errors.New("kafka down")
	if err := complete(Deps{Publisher: &fakePublisher{err: want}, ExpectedStumps: newExpected(), Counter: &fakeCounter{found: true}}); !errors.Is(err, want) {
		t.Fatalf("Complete error = %v, want %v", err, want)
	}
}
