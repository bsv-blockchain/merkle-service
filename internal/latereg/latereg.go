// Package latereg serves registrations that arrive after their txid's block
// was processed (late registration recovery). The block path leaves a mined
// mark — block, subtree index and a single-tx STUMP — on every registered
// txid's record; this package turns a mark into the callbacks a subscriber
// would have received had it registered in time, so the block is not
// reprocessed.
//
// A late /watch is served in two steps around the write that stores the
// registration. Before it, PublishStump sends the proof, which promises
// nothing. After it, Complete does everything that names the subtree — the
// expected-STUMP entry and the BLOCK_PROCESSED. A subscriber told to expect a
// subtree keeps waiting for its STUMP, and only a stored registration lets a
// /reprocess regenerate one (queuing the STUMP does not mean the subscriber
// received it), so nothing may name the subtree for a registration that
// might still be refused.
package latereg

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/bsv-blockchain/merkle-service/internal/kafka"
	"github.com/bsv-blockchain/merkle-service/internal/store"
)

// Publisher is the kafka.Producer surface this package needs.
type Publisher interface {
	PublishBatch(ctx context.Context, entries []kafka.BatchEntry) error
}

// Deps is what Complete needs. Publisher is required.
type Deps struct {
	Publisher Publisher
	// ExpectedStumps is the per-(block, URL) expected-STUMP set. Leave it nil
	// when block.emitExpectedStumpSet is off: nothing is recorded or read,
	// and Complete always sends a BLOCK_PROCESSED naming the mark's subtree.
	ExpectedStumps store.ExpectedStumpStore
	// Counter tells whether the mark's block is still being processed. A nil
	// Counter is read as "the block is done".
	Counter store.SubtreeCounterStore
}

// message builds one late-registration callback. Both types carry the
// TxIDSetHash of {txid}, so their dedup keys differ from those of the regular
// callbacks to the same URL unless one of those serves exactly this txid
// (bare keys would suppress whichever arrived second), and both bypass the
// delivery-side dedup check so a retry after a
// failed serve (nothing was stored, so the retry is late again) is served
// again, like /reprocess output.
func message(typ kafka.CallbackType, txid, callbackURL, callbackToken string, mark store.MinedMark) *kafka.CallbackTopicMessage {
	return &kafka.CallbackTopicMessage{
		CallbackURL:   callbackURL,
		CallbackToken: callbackToken,
		Type:          typ,
		BlockHash:     mark.BlockHash,
		TxIDSetHash:   kafka.TxIDSetHash([]string{txid}),
		BypassDedup:   true,
	}
}

func publish(ctx context.Context, p Publisher, m *kafka.CallbackTopicMessage) error {
	data, err := m.Encode()
	if err != nil {
		return fmt.Errorf("encoding %s for late registration %s: %w", m.Type, m.CallbackURL, err)
	}
	return p.PublishBatch(ctx, []kafka.BatchEntry{kafka.HashBatchEntry(m.PartitionKey(), data)})
}

// PublishStump sends callbackURL a STUMP carrying the txid's single-tx path
// inline. It is the step that runs before the registration is stored: if it
// fails nothing is stored and the caller's retry is late again, and if the
// registration is then refused the subscriber merely holds a proof it asked
// for.
func PublishStump(ctx context.Context, p Publisher, txid, callbackURL, callbackToken string, mark store.MinedMark) error {
	m := message(kafka.CallbackStump, txid, callbackURL, callbackToken, mark)
	m.SubtreeIndex = mark.SubtreeIndex
	m.StumpInline = mark.Path
	return publish(ctx, p, m)
}

// Complete finishes serving a late /watch once its registration is stored
// and PublishStump has queued the proof. What it does depends on the mark's
// block:
//
//   - Still being processed (its subtree counter is above zero): the mark's
//     subtree is added to the URL's expected-STUMP set, and if the counter is
//     still above zero after that, nothing is sent — the block's own
//     BLOCK_PROCESSED is emitted after the last subtree, reads the set later
//     and names the subtree. A BLOCK_PROCESSED sent now would name a partial
//     set and let the subscriber finalize the block early.
//   - Otherwise (also when the block finished during the add): a
//     BLOCK_PROCESSED to this URL only, naming the subtrees recorded for the
//     URL in that block and the mark's. Nothing is added to the set for a
//     block that is done: the message names the subtree itself, and an entry
//     would outlive it for a later /reprocess to inherit. No block enrichment
//     (merkle root, coinbase BUMP) is attached: the api-server has no block
//     metadata, and the consumer falls back to a datahub as it does for any
//     BLOCK_PROCESSED without it.
//
// An error means the hand-over is incomplete — the subtree could not be
// recorded, or the BLOCK_PROCESSED was not queued (it is not sent at all when
// the counter or the URL's recorded subtrees cannot be read). The
// registration stays stored; a subscriber that received the STUMP builds on
// the next BLOCK_PROCESSED it receives for the block.
//
// Limits. A counter that is gone reads as "done"; a block that stalled for
// longer than the counter's TTL has lost its counter too and is not told
// apart (it needs /reprocess either way). The block's BLOCK_PROCESSED goes to
// the URLs in the callback URL registry and passes the delivery dedup check
// like any live callback. A URL that is not in the registry when the block
// finishes, or one that already received a BLOCK_PROCESSED for the block from
// a /reprocess, therefore gets the STUMP without a BLOCK_PROCESSED.
func Complete(ctx context.Context, d Deps, txid, callbackURL, callbackToken string, mark store.MinedMark) error {
	expected := []int{mark.SubtreeIndex}
	// setErr is a failed add to the expected-STUMP set. It is reported, but
	// it does not stop the hand-over: the mark's subtree is named explicitly
	// below.
	var setErr error
	// Without the expected-STUMP set the block's BLOCK_PROCESSED cannot name
	// this subtree, so there is nothing to hand the late STUMP over to: send
	// the BLOCK_PROCESSED here, as for a block that is done.
	if d.ExpectedStumps != nil {
		inFlight, err := blockInFlight(d.Counter, mark.BlockHash)
		if err != nil {
			return err
		}
		if inFlight {
			if addErr := d.ExpectedStumps.AddSubtreeIndex(mark.BlockHash, mark.SubtreeIndex, []string{callbackURL}); addErr != nil {
				setErr = fmt.Errorf("recording expected-STUMP index for late registration %s: %w", callbackURL, addErr)
			}
			// Read again: only a block still in flight after the add is
			// sure to read the set later.
			if inFlight, err = blockInFlight(d.Counter, mark.BlockHash); err != nil {
				return errors.Join(setErr, err)
			}
			if inFlight {
				return setErr
			}
		}
		recorded, err := d.ExpectedStumps.GetSubtreeIndices(mark.BlockHash, callbackURL)
		if err != nil {
			// The URL's other subtrees are unknown: naming the mark's alone
			// could let the subscriber finalize the block without them.
			return errors.Join(setErr, fmt.Errorf("reading expected-STUMP indices for late registration %s: %w", callbackURL, err))
		}
		expected = append(expected, recorded...)
		slices.Sort(expected)
		expected = slices.Compact(expected)
	}
	m := message(kafka.CallbackBlockProcessed, txid, callbackURL, callbackToken, mark)
	m.ExpectedSubtreeIndices = expected
	return errors.Join(setErr, publish(ctx, d.Publisher, m))
}

// blockInFlight reports whether the block's subtree counter is above zero. A
// nil counter, or one with no record for the block, reads as "done". On a
// read error the answer is unknown, and the caller sends nothing: a
// BLOCK_PROCESSED now could be the early, partial one.
func blockInFlight(counter store.SubtreeCounterStore, blockHash string) (bool, error) {
	if counter == nil {
		return false, nil
	}
	remaining, found, err := counter.Remaining(blockHash)
	if err != nil {
		return false, fmt.Errorf("reading subtree counter for late registration in block %s: %w", blockHash, err)
	}
	return found && remaining > 0, nil
}
