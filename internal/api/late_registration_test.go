package api

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/bsv-blockchain/merkle-service/internal/kafka"
	"github.com/bsv-blockchain/merkle-service/internal/store"
)

// capturingPublisher records the callback-topic entries /watch publishes for
// late registrations, or fails every publish when err is set.
type capturingPublisher struct {
	mu      sync.Mutex
	entries []kafka.BatchEntry
	err     error
}

func (c *capturingPublisher) PublishBatch(_ context.Context, entries []kafka.BatchEntry) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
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
// STUMP (the mark's path, inline) and one BLOCK_PROCESSED for that subtree,
// both bypassing delivery dedup.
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
			if len(m.ExpectedSubtreeIndices) != 1 || m.ExpectedSubtreeIndices[0] != 7 {
				t.Errorf("BLOCK_PROCESSED expected set = %v, want [7]", m.ExpectedSubtreeIndices)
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
