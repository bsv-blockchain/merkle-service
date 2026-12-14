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
	"time"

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
	// and no BLOCK_PROCESSED from Complete carries an expected set.
	ExpectedStumps store.ExpectedStumpStore
	// Counter tells whether the mark's block is still being processed. A nil
	// Counter is read as "the block is done".
	Counter store.SubtreeCounterStore
}

// attempts bounds how often Complete tries a store call that failed,
// retryDelay apart: reading the subtree counter, and adding the mark's
// subtree to the expected-STUMP set of a block still in flight. Nothing
// re-drives a /watch, so the tries cover a short outage within the request's
// time budget.
const (
	attempts   = 3
	retryDelay = 100 * time.Millisecond
)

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
//   - Still being processed (its subtree counter is above zero): the block's
//     own BLOCK_PROCESSED is still to come, and it goes to every URL in the
//     callback URL registry, where /watch lists this one after storing the
//     registration. Nothing is sent from here: a
//     BLOCK_PROCESSED now could let the subscriber finalize the block before
//     its other STUMPs arrive. With the expected-STUMP set on, the mark's
//     subtree is first added to the URL's set (up to attempts tries), so
//     the block's message names it; the counter is read again after the add,
//     and only a block still in flight then is sure to read the set later.
//     With the set off the block's message names no subtrees, and the
//     subscriber builds from every STUMP it holds for the block, the late one
//     included.
//   - Otherwise (also when the block finished during the add): a
//     BLOCK_PROCESSED to this URL only. With the set on it names the subtrees
//     recorded for the URL in that block and the mark's; with the set off it
//     names none, like every BLOCK_PROCESSED then. Nothing is added to the
//     set of a block read as done: the message names the subtree itself, and
//     an entry would outlive it for a later /reprocess to inherit. (An add
//     can still race the block's last subtree, as any add can.) No block
//     enrichment (merkle root, coinbase BUMP) is attached: the api-server has
//     no block metadata, and the consumer falls back to a datahub as it does
//     for any BLOCK_PROCESSED without it.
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
// like any live callback. A URL that is not listed when the block finishes
// (its listing failed, or the registry disabled it because its callbacks keep
// failing), or one that already received a BLOCK_PROCESSED for the block from
// a /reprocess, therefore gets the STUMP without a BLOCK_PROCESSED.
func Complete(ctx context.Context, d Deps, txid, callbackURL, callbackToken string, mark store.MinedMark) error {
	inFlight, err := blockInFlight(ctx, d.Counter, mark.BlockHash)
	if err != nil {
		return err
	}
	// setErr is the last failed add to the expected-STUMP set. It is
	// reported, but when the block turns out to be done it does not stop the
	// hand-over: the mark's subtree is named explicitly below.
	var setErr error
	for attempt := 1; inFlight; attempt++ {
		if d.ExpectedStumps == nil {
			return nil
		}
		if attempt > 1 {
			if waitErr := wait(ctx); waitErr != nil {
				return errors.Join(setErr, waitErr)
			}
			// The block may have finished during the wait, and nothing is
			// added to the set of a block read as done.
			if inFlight, err = blockInFlight(ctx, d.Counter, mark.BlockHash); err != nil {
				return errors.Join(setErr, err)
			}
			if !inFlight {
				break
			}
		}
		setErr = nil
		if addErr := d.ExpectedStumps.AddSubtreeIndex(mark.BlockHash, mark.SubtreeIndex, []string{callbackURL}); addErr != nil {
			setErr = fmt.Errorf("recording expected-STUMP index for late registration %s: %w", callbackURL, addErr)
		}
		if inFlight, err = blockInFlight(ctx, d.Counter, mark.BlockHash); err != nil {
			return errors.Join(setErr, err)
		}
		if inFlight && (setErr == nil || attempt == attempts) {
			return setErr
		}
	}
	m := message(kafka.CallbackBlockProcessed, txid, callbackURL, callbackToken, mark)
	if d.ExpectedStumps != nil {
		recorded, err := d.ExpectedStumps.GetSubtreeIndices(mark.BlockHash, callbackURL)
		if err != nil {
			// The URL's other subtrees are unknown: naming the mark's alone
			// could let the subscriber finalize the block without them.
			return errors.Join(setErr, fmt.Errorf("reading expected-STUMP indices for late registration %s: %w", callbackURL, err))
		}
		expected := append([]int{mark.SubtreeIndex}, recorded...)
		slices.Sort(expected)
		m.ExpectedSubtreeIndices = slices.Compact(expected)
	}
	return errors.Join(setErr, publish(ctx, d.Publisher, m))
}

// blockInFlight reports whether the block's subtree counter is above zero. A
// nil counter, or one with no record for the block, reads as "done". A failed
// read is tried up to attempts times; after that the answer is unknown, and
// the caller sends nothing: a BLOCK_PROCESSED now could be the early, partial
// one.
func blockInFlight(ctx context.Context, counter store.SubtreeCounterStore, blockHash string) (bool, error) {
	if counter == nil {
		return false, nil
	}
	for attempt := 1; ; attempt++ {
		remaining, found, err := counter.Remaining(blockHash)
		if err == nil {
			return found && remaining > 0, nil
		}
		err = fmt.Errorf("reading subtree counter for late registration in block %s: %w", blockHash, err)
		if attempt == attempts {
			return false, err
		}
		if waitErr := wait(ctx); waitErr != nil {
			return false, errors.Join(err, waitErr)
		}
	}
}

// wait sleeps retryDelay, or until ctx is done.
func wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(retryDelay):
		return nil
	}
}
