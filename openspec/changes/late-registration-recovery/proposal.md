# Serve late /watch registrations from a mined mark on the registration record

## Why

A `/watch` that arrives after the block containing its txid has been processed
receives nothing: registrations are resolved per subtree at processing time
(`internal/block/subtree_processor.go`), and `/watch` only stores. The
subscriber's arcade is left with a transaction it cannot progress (it stays
`ACCEPTED_BY_NETWORK`; Teranode answers a rebroadcast with TX_EXISTS), and the
only recovery is `/reprocess`, which re-runs the whole block for one URL —
8-47 s per ≥1M-tx block on the public instance during the 2026-10-31 stress
test. The window is real for any flow where a second party registers a txid
moments after the first (a payment receiver broadcasts, the sender submits the
same tx to its own arcade a second later, a block lands in between): measured
on mainnet 2026-11-07, MINED follows the block header by ~1.1 s, so the chance
of missing is roughly delay / 600 s.

Yet the block path already writes to every registered txid's record after
mining — `BatchUpdateTTL` sets the post-mine TTL with a batched TouchOp — while
the txid's merkle path is in memory, and `/watch`'s `Add` already reads the
record before its CAS write. All the information a late registrant needs is at
hand at zero additional round trips.

## What Changes

- `RegistrationStore` gains `BatchMarkMined(marks, ttl)` — the post-mine TTL
  plus a mined mark (block hash, height, subtree index, single-tx STUMP) in the
  same batched write — and `AddServingLate(txid, url, token, serveLate)` —
  `Add` that, for a late registration, calls `serveLate(mark)` before writing
  the URL and writes only if it succeeded. Existing method signatures are
  unchanged; `Add` delegates. Aerospike stores the mark in four bins; the SQL backend adds
  four nullable columns (migration 0010).
- The subtree worker builds a single-tx STUMP per registered txid (one
  `stump.Build` with a one-entry index map over the tree it already built),
  writes the marks, and re-reads the marked txids once: a URL that registered
  between the lookup and the write joins the subtree's regular callback
  groups.
- `/watch` on a record with a mark publishes, to the registering URL only, a
  `STUMP` carrying the path inline (new `CallbackTopicMessage.StumpInline`),
  before the URL is written. After the write, if the block is still being
  processed (new `SubtreeCounterStore.Remaining`), the block's own
  `BLOCK_PROCESSED` follows, and with `block.emitExpectedStumpSet` on the
  subtree first joins the URL's expected-STUMP set; otherwise the URL is
  sent a `BLOCK_PROCESSED` whose `expectedSubtreeIndices`, with the set on,
  are its subtrees in that block.
  The late messages set `BypassDedup`. callback-delivery prefers `StumpInline`
  over `StumpRef`.
- Only a URL the record does not yet hold counts as late: a URL watching the
  txid again (e.g. a subscriber re-watching an orphaned block's txs) gets no
  recovery callbacks, drops the mark (it may name an orphaned block) and, on
  Aerospike, re-arms the record as before.
- The late STUMP is published before the URL is written. If it cannot be
  queued, nothing is stored and `/watch` answers 503, so the retry is late
  again. On SQL the publish runs between two transactions, not inside one.
- A late `Add` served from the mark keeps the record's TTL
  (`TTLDontUpdate`). Otherwise the update path's Expiration 0 = namespace
  default-ttl = never expire in the shipped `aerospike.conf` would make every
  late-registered record permanent.
- Config `block.lateRegistrationRecovery` (env
  `BLOCK_LATE_REGISTRATION_RECOVERY`), default false (opt-in: upgrade
  callback-delivery first), gating stamping, re-read and serving together.
  Metric `merkle_late_registration_total{outcome}`.
- Late-registration messages, and regular STUMPs while the flag is on, carry
  `txidSetHash`; the delivery service appends it to the dedup key so
  late-registration callbacks and regular callbacks never suppress each other,
  and a re-driven work item whose registrant set grew is delivered. With the
  flag off no delivery key changes.
- `/watch` answers 503 when a late registration's STUMP cannot be queued; `/reprocess` does not write marks; a failed post-mark
  re-read is logged and the lookup's groups are published; on Postgres the
  mark is read under the row lock when the call can serve or the cap is on,
  and marks are written set-wise.

## Capabilities

### New Capabilities

- `late-registration-recovery`: a `/watch` for an already-mined txid whose
  record carries a mined mark is served from the mark without reprocessing the
  block; registrations that land during subtree processing are picked up by
  the worker's post-write re-read.

### Modified Capabilities

- `block-processing`: "Update registration TTL after block processing" becomes
  "Mark registrations mined after block processing" — TTL and mark in one
  write, with the post-write re-read.

## Impact

- `internal/store/{interfaces,registration}.go`,
  `internal/store/sql/{registration.go,migrations/0010_registration_mined_mark.sql}`
- `internal/block/{subtree_processor,subtree_worker}.go`
- `internal/kafka/messages.go` (`StumpInline`), `internal/callback/delivery.go`
- `internal/latereg` (new: serves a registration from its mark), `internal/metrics/latereg.go`
- `internal/store/{subtree_counter.go,sql/subtree_counter.go}` (`Remaining`)
- `internal/api/{server,handlers}.go`, `cmd/api-server/main.go`,
  `cmd/merkle-service/main.go` (callback producer, expected-STUMP and counter
  stores for the api-server)
- `internal/config/config.go`, `config.yaml`
- Rollout: api-server and callback-delivery must be upgraded together — an
  older callback-delivery cannot resolve a message that has `StumpInline` and
  no `StumpRef`. Storage: about 1 KB per registered txid for postMineTTLSec.
