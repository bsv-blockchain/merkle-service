package block

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	subtreepkg "github.com/bsv-blockchain/go-subtree"

	"github.com/bsv-blockchain/merkle-service/internal/datahub"
	"github.com/bsv-blockchain/merkle-service/internal/logfields"
	"github.com/bsv-blockchain/merkle-service/internal/metrics"
	"github.com/bsv-blockchain/merkle-service/internal/store"
	"github.com/bsv-blockchain/merkle-service/internal/stump"
)

// RegCache is the registration deduplication cache abstraction used by
// block-time subtree processing. Mirrors the shape used by the subtree-fetcher
// so a future cross-process cache implementation can be substituted.
//
// Only positive lookups are cached. Negatives are not cached so that a
// /watch registration arriving after an earlier "not registered"
// observation is not masked until cache eviction (F-020).
type RegCache interface {
	FilterUncached(txids []string) (uncached, cachedRegistered []string)
	SetMultiRegistered(txids []string) error
}

// SubtreeResult holds the callback groups produced by processing a subtree.
// The caller uses this to publish STUMP callback messages.
type SubtreeResult struct {
	// CallbackGroups maps callbackURL → list of matched txids.
	CallbackGroups map[string][]string
	// CallbackTokens maps callbackURL → the bearer token registered for that
	// URL on /watch. The publisher attaches the token to each
	// CallbackTopicMessage so deliveries to arcade carry the
	// `Authorization: Bearer <token>` header arcade requires. URLs without a
	// configured token map to "" (no Authorization header) which preserves
	// pre-token-rollout behavior.
	CallbackTokens map[string]string
	// SubtreeHash is the hash of the processed subtree.
	SubtreeHash string
	// Stumps maps callbackURL → the serialized STUMP (BRC-0074 binary) built
	// from that URL's txids only. One STUMP per callback URL, never a shared
	// one: a subscriber's STUMP must not grow with other subscribers' load or
	// disclose which txids they watch (issue #282). Every key of
	// CallbackGroups has an entry here.
	Stumps map[string][]byte
	// LateRegistrations counts the (txid, URL) registrations that landed
	// while this subtree was being processed — after the registration lookup
	// and before the mined mark was written, so their /watch saw no mark —
	// and were found by the post-mark re-read. They are already folded into
	// CallbackGroups and Stumps; the count is for metrics.
	LateRegistrations int
}

// ProcessBlockSubtree processes a single subtree within a block: retrieves the
// subtree data, checks registrations, builds a STUMP, and returns callback groups.
// Returns (result, error) where result is nil if no registered txids were found.
//
// regCache, when non-nil, is consulted before hitting Aerospike — txids known
// to be unregistered (typically the bulk of mempool, populated during the
// SEEN_ON_NETWORK pass in subtree-fetcher) skip the BatchGet entirely.
//
// batchSem, when non-nil, gates the registration BatchGet so only N calls are
// in flight per process (avoids exhausting the Aerospike connection pool when
// a block fans out 14+ subtrees in parallel).
//
// filterURL, when non-empty, scopes the result to a single callback URL
// (used by the /reprocess flow to deliver only to the requesting arcade).
// Registrations whose URL doesn't match are dropped before STUMP build, so
// the resulting CallbackGroups contains at most one URL key. If filterURL is
// set and overrideToken is non-empty, overrideToken replaces whatever token
// regStore had on file for that URL — the request token is the source of
// truth for this delivery (token rotation hasn't reached /watch yet).
//
// seenCounter, when non-nil, has its records for the subtree's registered
// txids batch-deleted: a seen counter tracks pre-mine propagation, so the
// mined event makes it dead weight. Best-effort like the TTL update above it.
//
// markMined, when true (and postMineTTLSec > 0), stamps each registered txid's
// record with a mined mark — subtreeIndex, the block, and a STUMP for just
// that txid — in the same batched write as the TTL, and re-reads the marked
// txids once so registrations that landed during processing join the
// callback groups. This is late registration recovery; see
// BlockConfig.LateRegistrationRecovery. Ignored on a /reprocess (filterURL
// set): a one-URL re-emit must not overwrite a live mark.
func ProcessBlockSubtree(
	ctx context.Context,
	subtreeHash string,
	blockHeight uint64,
	blockHash string,
	subtreeIndex int,
	dataHubURL string,
	dhClient *datahub.Client,
	subtreeStore store.SubtreeStore,
	regStore store.RegistrationStore,
	regCache RegCache,
	batchSem chan struct{},
	postMineTTLSec int,
	markMined bool,
	filterURL string,
	overrideToken string,
	seenCounter store.SeenCounterStore,
	logger *slog.Logger,
) (*SubtreeResult, error) {
	// 6.2: Retrieve subtree data from blob store, falling back to DataHub.
	rawData, err := subtreeStore.GetSubtree(subtreeHash)
	if err != nil || rawData == nil {
		logger.Debug(
			"subtree not in blob store, fetching from DataHub",
			logfields.SubtreeHash(subtreeHash),
			logfields.BlockHash(blockHash),
		)
		rawData, err = dhClient.FetchSubtreeRaw(ctx, dataHubURL, subtreeHash)
		if err != nil {
			return nil, fmt.Errorf("fetching subtree %s from DataHub: %w", subtreeHash, err)
		}
		// Content-address guard: STUMPs built from wrong leaves produce
		// proofs the canonical chain rejects. Surface a mismatch as a fetch
		// error so the normal retry/DLQ path handles it.
		if vErr := verifySubtreeContentAddress(rawData, subtreeHash); vErr != nil {
			return nil, fmt.Errorf("verifying subtree %s from DataHub: %w", subtreeHash, vErr)
		}
		// Store for potential future use.
		if storeErr := subtreeStore.StoreSubtree(subtreeHash, rawData, blockHeight); storeErr != nil {
			logger.Warn("failed to store fetched subtree", logfields.SubtreeHash(subtreeHash), "error", storeErr)
		}
	} else {
		// The blob was stored at announcement time, when the height was
		// unknown, so it carries no delete-at-height. This is the first
		// moment its height IS known — schedule the same blockHeight+offset
		// deletion StoreSubtree would have set on the refetch path. Without
		// this, blobs on the healthy (already-fetched) path are never pruned
		// and the shared volume grows until it fills. Best-effort like the
		// re-store above: the age sweeper catches anything missed here.
		if schedErr := subtreeStore.ScheduleDelete(subtreeHash, blockHeight); schedErr != nil {
			logger.Warn("failed to schedule subtree prune", logfields.SubtreeHash(subtreeHash), "error", schedErr)
		}
	}

	// 6.3: Parse raw binary data into nodes.
	// DataHub returns concatenated 32-byte hashes, not full go-subtree Serialize() format.
	nodes, err := datahub.ParseRawNodes(rawData)
	if err != nil {
		return nil, fmt.Errorf("parsing subtree %s: %w", subtreeHash, err)
	}

	if len(nodes) == 0 {
		return nil, nil
	}

	// 6.4: Extract TxIDs and batch-lookup registrations.
	txids := make([]string, len(nodes))
	txidToIndex := make(map[string]int, len(nodes))
	for i, node := range nodes {
		txid := node.Hash.String()
		txids[i] = txid
		txidToIndex[txid] = i
	}

	registrations, err := lookupRegistrations(ctx, txids, regStore, regCache, batchSem)
	if err != nil {
		return nil, fmt.Errorf("batch get registrations for subtree %s: %w", subtreeHash, err)
	}

	if len(registrations) == 0 {
		return nil, nil
	}

	// /reprocess scope: drop entries whose URL ≠ filterURL so the requester
	// only receives STUMPs for txids it has registered. Privacy: never leak
	// merkle paths covering another arcade's watched txids.
	if filterURL != "" {
		filtered := make(map[string][]store.CallbackEntry, len(registrations))
		for txid, entries := range registrations {
			for _, e := range entries {
				if e.URL == filterURL {
					token := e.Token
					if overrideToken != "" {
						token = overrideToken
					}
					filtered[txid] = []store.CallbackEntry{{URL: filterURL, Token: token}}
					break
				}
			}
		}
		registrations = filtered
		if len(registrations) == 0 {
			return nil, nil
		}
	}

	// Reduce CallbackEntry tuples back into the (txid → urls) shape that
	// the STUMP grouping logic expects, while capturing the latest token
	// per URL on the side. If multiple txids have the same callbackURL with
	// different tokens (e.g. mid-rotation), the last token observed wins —
	// in practice every txid registered against a given URL went through
	// the same /watch payload, so they will agree.
	registrationsByTxID := make(map[string][]string, len(registrations))
	urlTokens := make(map[string]string)
	for txid, entries := range registrations {
		urls := make([]string, 0, len(entries))
		for _, e := range entries {
			urls = append(urls, e.URL)
			if _, ok := urlTokens[e.URL]; !ok || e.Token != "" {
				urlTokens[e.URL] = e.Token
			}
		}
		registrationsByTxID[txid] = urls
	}

	// 6.5: Build full merkle tree from subtree nodes.
	merkleTreeStore, err := subtreepkg.BuildMerkleTreeStoreFromBytes(nodes)
	if err != nil {
		return nil, fmt.Errorf("building merkle tree for subtree %s: %w", subtreeHash, err)
	}

	// Expose leaf and internal-node hashes to stump.Build as [][]byte WITHOUT
	// copying. stump.Build only reads these, and the resulting STUMP is fully
	// serialized by s.Encode() below (which copies into the wire buffer) before
	// this function returns — so a []byte view into each [32]byte hash is safe
	// and avoids ~2*nLeaves small allocations per subtree (~64MB of churn at a
	// teranode-default 1M-leaf subtree, on the block-time fan-out hot path).
	// Index the backing slices directly: h[:] on a range *copy* would alias the
	// loop variable.
	leaves := make([][]byte, len(nodes))
	for i := range nodes {
		leaves[i] = nodes[i].Hash[:]
	}
	internalNodes := make([][]byte, len(*merkleTreeStore))
	mts := *merkleTreeStore
	for i := range mts {
		internalNodes[i] = mts[i][:]
	}

	// 6.6: Group txids by callback URL first. One STUMP is built per URL from
	// that URL's txids only (spec: "STUMP built for multiple registered
	// txids"). Building a single STUMP from every registration and delivering
	// it to every URL made a subscriber's STUMP grow with the whole service's
	// load and disclosed other subscribers' watched txids (issue #282). The
	// expensive part — the merkle tree above — stays shared; only Build and
	// Encode run per URL, each proportional to that URL's txids × tree height.
	callbackGroups := stump.GroupByCallback(registrationsByTxID)

	// 6.7: Build and encode one STUMP per callback URL.
	buildStump := func(urlTxids []string) []byte {
		registeredIndices := make(map[int]string, len(urlTxids))
		for _, txid := range urlTxids {
			if idx, ok := txidToIndex[txid]; ok {
				registeredIndices[idx] = txid
			}
		}
		buildStart := time.Now()
		s := stump.Build(blockHeight, leaves, internalNodes, registeredIndices)
		if s == nil {
			metrics.ObserveBumpBuild(time.Since(buildStart), len(leaves), len(registeredIndices), 0, true)
			return nil
		}
		metrics.ObserveBumpBuild(time.Since(buildStart), len(leaves), len(registeredIndices), int(s.TreeHeight), false)

		// 6.8: Encode STUMP to BRC-0074 binary.
		encodeStart := time.Now()
		stumpData := s.Encode()
		metrics.ObserveBumpEncode(time.Since(encodeStart), len(stumpData))
		return stumpData
	}
	stumps := make(map[string][]byte, len(callbackGroups))
	for callbackURL, urlTxids := range callbackGroups {
		if stumpData := buildStump(urlTxids); stumpData != nil {
			stumps[callbackURL] = stumpData
		}
	}
	// Keep CallbackGroups and Stumps in step: a URL that produced no STUMP
	// (only possible if none of its txids mapped to a leaf, which the lookup
	// above rules out) must not be published to.
	for callbackURL := range callbackGroups {
		if _, ok := stumps[callbackURL]; !ok {
			delete(callbackGroups, callbackURL)
		}
	}
	if len(stumps) == 0 {
		return nil, nil
	}

	// 6.11: Post-mine TTL, and the mined mark when late registration recovery
	// is on (skip both if postMineTTLSec is 0). The mark — this block and
	// subtree plus a STUMP for just that txid — rides on the same batched
	// write the TTL already needed, so a /watch that arrives after this block
	// was processed can be served from the record instead of reprocessing the
	// block. Building the single-tx STUMP reuses the tree above: one Build per
	// registered txid, each proportional to the tree height.
	// A /reprocess is a one-URL re-emit, not a statement of where the txid was
	// mined: it must not overwrite a live mark (e.g. with a block that lost a
	// reorg). Reprocess keeps the pre-existing TTL-only path.
	markMined = markMined && filterURL == ""
	var marks map[string]store.MinedMark
	if postMineTTLSec > 0 {
		ttl := time.Duration(postMineTTLSec) * time.Second
		if markMined {
			marks = make(map[string]store.MinedMark, len(registrations))
			for txid := range registrations {
				idx, ok := txidToIndex[txid]
				if !ok {
					continue
				}
				single := stump.Build(blockHeight, leaves, internalNodes, map[int]string{idx: txid})
				if single == nil {
					continue
				}
				marks[txid] = store.MinedMark{
					BlockHash:    blockHash,
					BlockHeight:  blockHeight,
					SubtreeIndex: subtreeIndex,
					Path:         single.Encode(),
				}
			}
			// Best-effort, like the TTL path below: failing the work item
			// here would turn a store misconfiguration (e.g. no nsup-period)
			// into a DLQ for every subtree before any STUMP is published. A
			// txid left unmarked is served by the subscriber's own recovery
			// (/reprocess), as before this feature; log at ERROR so it is
			// visible in production.
			if err := regStore.BatchMarkMined(marks, ttl); err != nil {
				logger.Error("failed to write mined marks; late /watch for these txids will not be served from the record (ensure Aerospike namespace has nsup-period configured)",
					logfields.SubtreeHash(subtreeHash), logfields.BlockHash(blockHash), logfields.TxIDCount(len(marks)), "error", err)
			}
		} else {
			registeredTxids := make([]string, 0, len(registrations))
			for txid := range registrations {
				registeredTxids = append(registeredTxids, txid)
			}
			if err := regStore.BatchUpdateTTL(registeredTxids, ttl); err != nil {
				logger.Warn("failed to batch update TTLs (ensure Aerospike namespace has nsup-period configured)", "error", err)
			}
		}
	}

	// 6.12: Delete seen counters for the mined registered txids. Counters
	// exist to track pre-mine propagation (SEEN_MULTIPLE_NODES), so the mined
	// event ends their life. Without this cleanup the set grows forever —
	// nothing else ever removes a counter. Best-effort: a failed delete is
	// logged and the counter lingers until a later mined-path pass; not worth
	// re-driving the work item over.
	if seenCounter != nil && len(registrations) > 0 {
		minedTxids := make([]string, 0, len(registrations))
		for txid := range registrations {
			minedTxids = append(minedTxids, txid)
		}
		if err := seenCounter.BatchDelete(minedTxids); err != nil {
			logger.Warn("failed to batch delete seen counters for mined txids",
				logfields.SubtreeHash(subtreeHash), logfields.TxIDCount(len(minedTxids)), "error", err)
		}
	}

	// 6.13: Registrations that landed between the lookup in 6.4 and the mark
	// write in 6.11 are in neither the callback groups nor the mark-based
	// /watch recovery (their Add read the record before the mark existed).
	// Read the marked txids once more and fold any URL the groups don't
	// already cover into them: nothing has been published yet, so such a URL
	// simply gets this subtree's regular STUMP, rebuilt over all of its txids
	// here, and the block's BLOCK_PROCESSED like any other registrant. Live
	// path only: a /reprocess is scoped to one URL and must not deliver to
	// anyone else.
	late := 0
	if filterURL == "" && len(marks) > 0 {
		markedTxids := make([]string, 0, len(marks))
		for txid := range marks {
			markedTxids = append(markedTxids, txid)
		}
		current, err := batchGetWithSem(ctx, markedTxids, regStore, batchSem)
		if err != nil {
			// Publish what the lookup found: the URLs it matched must not
			// lose their STUMPs over a read that only serves the
			// registrations that landed between the lookup and the mark
			// write. Those fall back to /reprocess, as they did before late
			// registration recovery.
			logger.Warn("could not re-read registrations after the mined mark; registrations that landed during processing are not served",
				logfields.SubtreeHash(subtreeHash), logfields.BlockHash(blockHash), logfields.TxIDCount(len(markedTxids)), "error", err)
			current = nil
		}
		grown := make(map[string]struct{})
		for txid, entries := range current {
			known := make(map[string]struct{}, len(registrationsByTxID[txid]))
			for _, u := range registrationsByTxID[txid] {
				known[u] = struct{}{}
			}
			for _, e := range entries {
				if _, ok := known[e.URL]; ok {
					continue
				}
				known[e.URL] = struct{}{}
				callbackGroups[e.URL] = append(callbackGroups[e.URL], txid)
				// A URL that already had a group keeps the token the lookup
				// chose for it: folding must not change the credential of a
				// proof that was going out anyway. Only a URL new to the
				// subtree takes its token from the re-read.
				if _, regular := stumps[e.URL]; !regular {
					if _, ok := urlTokens[e.URL]; !ok || e.Token != "" {
						urlTokens[e.URL] = e.Token
					}
				}
				grown[e.URL] = struct{}{}
				late++
			}
		}
		for callbackURL := range grown {
			if stumpData := buildStump(callbackGroups[callbackURL]); stumpData != nil {
				stumps[callbackURL] = stumpData
			} else {
				delete(callbackGroups, callbackURL)
				delete(stumps, callbackURL)
			}
		}
	}

	logger.Info(
		"processed block subtree",
		logfields.SubtreeHash(subtreeHash),
		logfields.BlockHash(blockHash),
		"registeredTxids", len(registrations),
		"lateRegistrations", late,
	)

	return &SubtreeResult{
		CallbackGroups:    callbackGroups,
		CallbackTokens:    urlTokens,
		SubtreeHash:       subtreeHash,
		Stumps:            stumps,
		LateRegistrations: late,
	}, nil
}

// lookupRegistrations resolves txid → []CallbackEntry using the in-process
// registration cache (when set) to filter out the unregistered majority before
// issuing a single bounded BatchGet against Aerospike. The semaphore caps the
// number of concurrent BatchGets across all callers in the process.
func lookupRegistrations(
	ctx context.Context,
	txids []string,
	regStore store.RegistrationStore,
	regCache RegCache,
	batchSem chan struct{},
) (map[string][]store.CallbackEntry, error) {
	if len(txids) == 0 {
		return map[string][]store.CallbackEntry{}, nil
	}

	uncached := txids
	var cachedRegistered []string
	if regCache != nil {
		uncached, cachedRegistered = regCache.FilterUncached(txids)
	}

	// Build the union of txids we need URLs for: uncached (need to discover
	// registration status) + cachedRegistered (status known, but URL list still
	// lives in Aerospike). Combining into one BatchGet is cheaper than two.
	lookup := uncached
	if len(cachedRegistered) > 0 {
		lookup = make([]string, 0, len(uncached)+len(cachedRegistered))
		lookup = append(lookup, uncached...)
		lookup = append(lookup, cachedRegistered...)
	}

	if len(lookup) == 0 {
		return map[string][]store.CallbackEntry{}, nil
	}

	registered, err := batchGetWithSem(ctx, lookup, regStore, batchSem)
	if err != nil {
		return nil, err
	}

	// Update cache with discoveries from the uncached portion. Only
	// positive results are cached; negatives are intentionally not
	// cached so a later /watch registration is not hidden by a stale
	// negative entry (F-020).
	if regCache != nil && len(uncached) > 0 && len(registered) > 0 {
		foundTxids := make([]string, 0, len(registered))
		for _, txid := range uncached {
			if _, found := registered[txid]; found {
				foundTxids = append(foundTxids, txid)
			}
		}
		if len(foundTxids) > 0 {
			_ = regCache.SetMultiRegistered(foundTxids)
		}
	}

	return registered, nil
}

// batchGetWithSem runs RegistrationStore.BatchGet under the optional semaphore.
// Returns ctx.Err() if the context is canceled while waiting for a slot.
func batchGetWithSem(
	ctx context.Context,
	txids []string,
	regStore store.RegistrationStore,
	batchSem chan struct{},
) (map[string][]store.CallbackEntry, error) {
	if batchSem != nil {
		select {
		case batchSem <- struct{}{}:
			defer func() { <-batchSem }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return regStore.BatchGet(txids)
}
