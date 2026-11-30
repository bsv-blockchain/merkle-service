// Package latereg serves registrations that arrive after their txid's block
// was processed (late registration recovery). The block path leaves a mined
// mark — block, subtree index and a single-tx STUMP — on every registered
// txid's record; this package turns a mark into the two callback messages a
// subscriber would have received had it registered in time, so neither the
// api-server nor the subtree worker needs to reprocess the block.
package latereg

import (
	"context"
	"fmt"

	"github.com/bsv-blockchain/merkle-service/internal/kafka"
	"github.com/bsv-blockchain/merkle-service/internal/store"
)

// Publisher is the kafka.Producer surface Publish needs.
type Publisher interface {
	PublishBatch(ctx context.Context, entries []kafka.BatchEntry) error
}

// Messages returns the callback-topic entries that serve one late
// registration: a STUMP carrying the txid's single-tx path inline, and a
// BLOCK_PROCESSED whose expected set names just that subtree. Both carry the
// TxIDSetHash of {txid}, so their dedup keys never collide with the subtree's
// regular callbacks to the same URL (which would otherwise suppress whichever
// arrived second), and both bypass the delivery-side dedup check so a retry
// after a failed publish (nothing was stored, so the retry is late again)
// is served again, like /reprocess output. A /watch from a URL already on the
// record is not late and is not served from the mark.
//
// No block enrichment (merkle root, coinbase BUMP) is attached: the api-server
// has no block metadata. The consumer falls back to a datahub for it, exactly
// as it does for BLOCK_PROCESSED from a producer that could not build it.
func Messages(txid, callbackURL, callbackToken string, mark store.MinedMark) ([]kafka.BatchEntry, error) {
	setHash := kafka.TxIDSetHash([]string{txid})
	stumpMsg := &kafka.CallbackTopicMessage{
		CallbackURL:   callbackURL,
		CallbackToken: callbackToken,
		Type:          kafka.CallbackStump,
		BlockHash:     mark.BlockHash,
		SubtreeIndex:  mark.SubtreeIndex,
		StumpInline:   mark.Path,
		TxIDSetHash:   setHash,
		BypassDedup:   true,
	}
	processedMsg := &kafka.CallbackTopicMessage{
		CallbackURL:            callbackURL,
		CallbackToken:          callbackToken,
		Type:                   kafka.CallbackBlockProcessed,
		BlockHash:              mark.BlockHash,
		ExpectedSubtreeIndices: []int{mark.SubtreeIndex},
		TxIDSetHash:            setHash,
		BypassDedup:            true,
	}
	entries := make([]kafka.BatchEntry, 0, 2)
	for _, m := range []*kafka.CallbackTopicMessage{stumpMsg, processedMsg} {
		data, err := m.Encode()
		if err != nil {
			return nil, fmt.Errorf("encoding %s for late registration %s: %w", m.Type, callbackURL, err)
		}
		entries = append(entries, kafka.HashBatchEntry(m.PartitionKey(), data))
	}
	return entries, nil
}

// Publish sends the messages from Messages in one batch.
func Publish(ctx context.Context, p Publisher, txid, callbackURL, callbackToken string, mark store.MinedMark) error {
	entries, err := Messages(txid, callbackURL, callbackToken, mark)
	if err != nil {
		return err
	}
	return p.PublishBatch(ctx, entries)
}
