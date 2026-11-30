package latereg

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/bsv-blockchain/merkle-service/internal/kafka"
	"github.com/bsv-blockchain/merkle-service/internal/store"
)

type fakePublisher struct {
	entries []kafka.BatchEntry
	err     error
}

func (f *fakePublisher) PublishBatch(_ context.Context, entries []kafka.BatchEntry) error {
	if f.err != nil {
		return f.err
	}
	f.entries = append(f.entries, entries...)
	return nil
}

var testMark = store.MinedMark{BlockHash: "blk", BlockHeight: 42, SubtreeIndex: 3, Path: []byte{1, 2, 3}}

func TestMessages_StumpAndBlockProcessedForOneURL(t *testing.T) {
	entries, err := Messages("tx-late", "https://arcade.example/cb", "tok", testMark)
	if err != nil {
		t.Fatalf("Messages: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("got %d entries, want 2", len(entries))
	}
	stumpMsg, err := kafka.DecodeCallbackTopicMessage(entries[0].Value)
	if err != nil {
		t.Fatalf("decode STUMP: %v", err)
	}
	processed, err := kafka.DecodeCallbackTopicMessage(entries[1].Value)
	if err != nil {
		t.Fatalf("decode BLOCK_PROCESSED: %v", err)
	}
	if stumpMsg.Type != kafka.CallbackStump || !bytes.Equal(stumpMsg.StumpInline, testMark.Path) ||
		stumpMsg.SubtreeIndex != 3 || stumpMsg.BlockHash != "blk" || !stumpMsg.BypassDedup ||
		stumpMsg.CallbackURL != "https://arcade.example/cb" || stumpMsg.CallbackToken != "tok" {
		t.Errorf("STUMP message = %+v", stumpMsg)
	}
	if processed.Type != kafka.CallbackBlockProcessed || processed.BlockHash != "blk" || !processed.BypassDedup ||
		len(processed.ExpectedSubtreeIndices) != 1 || processed.ExpectedSubtreeIndices[0] != 3 {
		t.Errorf("BLOCK_PROCESSED message = %+v", processed)
	}
	if want := kafka.TxIDSetHash([]string{"tx-late"}); stumpMsg.TxIDSetHash != want || processed.TxIDSetHash != want {
		t.Errorf("TxIDSetHash = %q / %q, want %q (the one txid's set)", stumpMsg.TxIDSetHash, processed.TxIDSetHash, want)
	}
	for i, e := range entries {
		if e.Key == "" {
			t.Errorf("entry %d has an empty partition key", i)
		}
	}
	if entries[0].Key == entries[1].Key {
		t.Logf("note: STUMP and BLOCK_PROCESSED share partition key %q", entries[0].Key)
	}
}

func TestPublish_SendsBothEntries(t *testing.T) {
	p := &fakePublisher{}
	if err := Publish(context.Background(), p, "tx-late", "https://arcade.example/cb", "", testMark); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(p.entries) != 2 {
		t.Errorf("published %d entries, want 2", len(p.entries))
	}
}

func TestPublish_PropagatesPublisherError(t *testing.T) {
	want := errors.New("kafka down")
	err := Publish(context.Background(), &fakePublisher{err: want}, "tx-late", "https://arcade.example/cb", "", testMark)
	if !errors.Is(err, want) {
		t.Fatalf("Publish error = %v, want %v", err, want)
	}
}
