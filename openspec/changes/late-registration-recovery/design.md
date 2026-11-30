# Design: late-registration-recovery

## Context

Registrations are resolved per subtree when the block is processed
(`ProcessBlockSubtree`, step 6.4 `lookupRegistrations`). A `/watch` stored after
that point is never matched: no STUMP, no BLOCK_PROCESSED for that URL, and the
record keeps the URL until the post-mine TTL (or forever — see decision 6).
The existing escape is `/reprocess`, a whole-block re-run scoped to one URL.

Two facts make a cheaper path possible. The block path already touches every
registered txid's record after mining (`BatchUpdateTTL`, one batched TouchOp
per 5,000 keys) at the moment the subtree's leaves and internal nodes are in
memory. And `/watch`'s `Add` reads the record (CAS loop) before writing.

## Goals / Non-Goals

**Goals:**

- Serve a late registration with the same STUMP + BLOCK_PROCESSED pair it
  would have received in time, at a cost independent of block size.
- Zero additional round trips on the block path; zero on `/watch`.
- No change required in arcade: the pair to a single URL is the shape
  `/reprocess` already delivers.
- Close the race between the registration lookup and the mark write.

**Non-Goals:**

- Serving txids nobody registered before the block (there is no record to
  carry a mark). `/reprocess` remains for those.
- Serving beyond the post-mine TTL (the mark lives on the record).
- Replacing `/reprocess` for reorg recovery or the watchdog.

## Decisions

### 1. Inline single-tx STUMP on the record, not a reference to the group STUMP

The mark stores the txid's own BRC-0074 path (0.6-0.8 KB for a 32k- to
1M-leaf subtree) rather than a `StumpRef`. A ref would be smaller, but the
api-server runs as its own deployment without a blob store, STUMP blobs are
pruned at `subtree.stumpDahOffset` (6 blocks) while registrations live
`postMineTTLSec` (1800 s), and the group STUMP flags every registered txid in
the subtree — handing it to another URL would disclose other subscribers'
txids (`subtree_processor.go` "Privacy: never leak merkle paths covering
another arcade's watched txids"). Building the single-tx path costs one
`stump.Build` with a one-entry index map over the already-built tree: height
steps per registered txid.

### 2. Piggyback on the post-mine TTL write

`BatchMarkMined` replaces `BatchUpdateTTL` on the block path: the same
`BatchOperate` per chunk, with four `PutOp`s added to the `TouchOp`. SQL does
one set-wise `UPDATE` per chunk of rows, joining a derived table built with
`SELECT ... UNION ALL SELECT ...` (with `$N::type` casts on Postgres), so a large registrant set is a few statements, not one
round trip per row. Both stay best-effort, like the TTL write they extend: a failed
mark means the record simply carries none.

### 3. Read the mark inside Add

`AddServingLate` uses what the CAS loop's `Get` already fetched (four extra
bins on the same read) to tell a late registration, and calls the caller's
`serveLate(mark)` between that `Get` and the `Put` (SQL: inside the
transaction, before the URL insert), writing only if it succeeded. A CAS retry
does not serve the same proof twice. `Add` keeps its signature and delegates, so every other
caller and both backends are unchanged except for the new method.

### 4. STUMP inline on the callback topic; BypassDedup on both messages

`CallbackTopicMessage.StumpInline` carries the path; callback-delivery uses it
when non-empty and otherwise falls back to `StumpRef`. Both the STUMP and the
BLOCK_PROCESSED set `BypassDedup`, as `/reprocess` output does: the URL may
already hold this block's dedup keys from other txids, and the
`(block, subtree, URL, type)` key would otherwise swallow the late pair.
The BLOCK_PROCESSED carries `expectedSubtreeIndices = [subtreeIndex]` and no
block enrichment (the api-server has no block metadata); the consumer falls
back to a datahub exactly as for a producer that could not build it. STUMP and
BLOCK_PROCESSED partition on different keys, so ordering between them is not
guaranteed — the consumer already tolerates BLOCK_PROCESSED-before-STUMP via
the expected set.

### 5. One post-write re-read closes the race

A `/watch` that lands after the subtree's registration lookup and before the
mark write is in neither the callback groups nor the `/watch` recovery (its
`Add` saw no mark). After writing the marks the worker re-reads the marked
txids (a small BatchGet) and serves any URL the groups did not cover with the
same pair. A `/watch` that lands after the mark write is served by `/watch`
itself. The re-read is skipped on `/reprocess`, which is scoped to one URL.

### 6. Late means a new URL; only a late Add keeps the TTL

A mark says the block was processed, not that this URL missed it. A URL the
record already holds was in the registrant set when the block path ran, so a
second `/watch` from it is not late: it returns no mark and publishes nothing.
This matters after a reorg, when a subscriber re-watches an orphaned block's
txs: serving it from the mark would hand back the orphaned block's proof. The
re-watch also drops the mark, since it may name the orphaned block; the next
mine stamps a fresh one. A later new URL is then not served until that mine,
which is the pre-change behavior.

Because a URL already present is not late, a failed publish must not leave
the URL behind, so the pair is published before the URL is written: if the
publish fails nothing is stored and `/watch` answers 503, and the client's
retry is late again. On Aerospike a CAS retry serves again only if the mark
changed in between — another block (a re-mine), or the same block split into
subtrees differently — since that block path ran before this URL was written
and so did not serve it; on SQL the parent-row lock makes the
block path wait for the commit and serve the URL from its re-read. (An undo
after the write was tried and dropped: a
concurrent /watch by the same URL could make the undo delete a registration
it no longer owned.) If the publish succeeds but the write fails, `/watch`
answers 500 and the retry publishes the pair again; both messages bypass
dedup, so the subscriber sees a duplicate it already handles idempotently.
On Postgres the publish runs under the parent-row lock for that one txid.

`Add`'s update path writes `Expiration 0`, which Aerospike reads as "namespace
default-ttl"; the shipped `aerospike.conf` sets `default-ttl 0`, never expire.
For a re-watch that re-arm is wanted — the record must outlive the post-mine
TTL until the tx is mined again — and is kept as is. A late `Add` (new URL on
a marked record) instead uses `TTLDontUpdate`, so serving late registrations
does not turn their records permanent. Record creation keeps the namespace
default. The SQL backend never touches `expires_at` in `Add` (re-arming there
is bsv-blockchain/merkle-service#281); it probes the URL when the row is
mined so the late/not-late rule and the mark drop hold the same way.

### 7. One flag, default off

`block.lateRegistrationRecovery` gates stamping, re-read and serving together.
Half states are harmless (marks nobody reads, or a reader that finds no marks),
but one switch is simpler to operate. Default false: the producers emit
`stumpInline` and `txidSetHash`, which every callback-delivery replica must
understand first (an older one would POST a STUMP without proof bytes and key
dedup the old way), so the rollout order is callback-delivery, then enable the
flag on api-server and subtree-worker. The all-in-one binary upgrades
atomically and can enable it at once.

## Risks / Trade-offs

- Storage: about 1 KB per registered txid for the post-mine TTL (the path
  plus block hash, height and subtree index), so 100,000 registered txids in
  the window hold about 0.1 GB of marks.
- Rollout order: api-server and callback-delivery together (an old delivery
  cannot resolve `StumpInline`-only messages).
- `/watch` is unauthenticated by default; the mark exposes only the registered
  txid's own merkle path, which is public chain data and was already obtainable
  by registering in time.

### 8. Dedup identity, retries and failure handling (review fixes)

Delivery-side dedup keyed STUMPs on (block, subtree, URL, type) and
BLOCK_PROCESSED on (block, URL, type). A late callback bypassed the check but
still recorded that key, so if it was delivered before the regular callback
to the same URL the regular one was dropped — and a re-driven work item that
picked up a new registrant lost it the same way. STUMP and BLOCK_PROCESSED
now carry `txidSetHash`, the order-independent hash of the registrant txids
they serve, and the delivery service appends it to the key: late callbacks
(set = one txid) and regular callbacks (set = every registrant at lookup)
never collide, identical retries still dedup, and a retry whose set grew is
delivered.

With retries safe, a failed post-mark re-read fails the work item instead of
being logged, and `/watch` answers 503 when the recovery pair cannot be
queued (arcade retries non-permanent failures; `Add` is idempotent).
`/reprocess` no longer writes marks: a one-URL re-emit must not overwrite a
live mark with a block that lost a reorg. On Postgres the mark is read under
`SELECT ... FOR UPDATE` so a worker's mark write cannot slip between the mark
read and the URL insert, and marks are written set-wise in chunks rather than
one row per round trip.

The mark write itself stays best-effort, like the TTL write it rides on:
failing the work item on a mark-write error would turn a store
misconfiguration (an Aerospike namespace without nsup-period, which rejects
TTL writes) into a DLQ for every subtree before any STUMP is published. A txid
left unmarked — including the tail of a partially written SQL chunk series —
is served by the subscriber's own recovery, exactly as before this change;
the failure is logged at ERROR.
