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

- Serve a late registration with the STUMP and BLOCK_PROCESSED it would have
  received in time, at a cost independent of block size.
- No additional write round trip on the block path (one extra BatchGet per
  subtree for the re-read in 5), and no additional round trip on a `/watch`
  that is not late on Aerospike (the mark comes with the `Get` the CAS loop
  already does). On SQL `Add` reads the mark columns by primary key, under
  the Postgres row lock only when the call can serve or the per-txid cap is
  on; with the flag off on the subtree worker nothing writes new marks.
- No change required in arcade: a STUMP and a BLOCK_PROCESSED to a single URL
  are the shapes `/reprocess` already delivers.
- Close the race between the registration lookup and the mark write.

**Non-Goals:**

- Serving txids nobody had registered when their subtree was looked up (marks
  are written only on records the lookup found, so a txid whose first
  registrant arrives late carries none). `/reprocess` remains for those.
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
`serveLate(mark)` between that `Get` and the `Put` (SQL: between two
transactions, see 6), writing only if it succeeded. A retry of the write
does not serve the same proof twice. `Add` keeps its signature and delegates, so every other
caller and both backends are unchanged except for the new method.

### 4. STUMP inline on the callback topic; BypassDedup on the late messages

`CallbackTopicMessage.StumpInline` carries the path; callback-delivery uses it
when non-empty and otherwise falls back to `StumpRef`. The late STUMP and the
late BLOCK_PROCESSED set `BypassDedup`, as `/reprocess` output does: the URL
may already hold this block's dedup keys from other txids, and the
`(block, subtree, URL, type)` key would otherwise swallow them. A late
BLOCK_PROCESSED carries no block enrichment (the api-server has no block
metadata); the consumer falls back to a datahub exactly as for a producer that
could not build it. STUMP and BLOCK_PROCESSED partition on different keys, so
ordering between them is not guaranteed.

### 4a. No BLOCK_PROCESSED for a late registration ahead of the block's own

`expectedSubtreeIndices` is the set of subtrees that produced a STUMP for a
URL in a block, and a subscriber may finalize the block once it holds them
all. A BLOCK_PROCESSED that names only the late subtree, sent while other
subtrees of the block are still being processed, announces a set smaller than
the URL's real one. So a late registration gets a BLOCK_PROCESSED of its own
only when the block's last subtree has been counted:

- **Race window (subtree worker).** Nothing has been published when the
  re-read in 5 runs, so the registrations it finds are folded into the
  subtree's regular callback groups. No late message is produced on this path.
- **`/watch`.** Before the registration is stored, send the inline STUMP
  only (`latereg.PublishStump`). After it is stored (`latereg.Complete`):
  read the block's subtree counter (`SubtreeCounterStore.Remaining`, which
  does not change the count). Above zero, add the subtree index to the URL's
  expected-STUMP set (up to three tries: the block's message is then the only
  one that names the subtree) and read the counter again; if it is still
  above zero,
  the block's BLOCK_PROCESSED is still to come and reads the set after the
  add, so nothing more is sent. Otherwise (drained — also during the add —
  or gone) the URL gets a BLOCK_PROCESSED naming the indices recorded for it
  in that block and the mark's. For a block read as done nothing is added to
  the set (an add can still race the block's last subtree, as any add can): the message names the subtree itself, and an entry would stay
  behind for a later `/reprocess` to inherit — possibly under another
  subtree layout, where no STUMP could ever satisfy it.

Everything that names the subtree for the URL — the expected-STUMP entry and
the BLOCK_PROCESSED — comes after the registration is stored. A subscriber
told to expect a subtree keeps waiting for its STUMP, and only a stored
registration lets a `/reprocess` regenerate one. An index or a
BLOCK_PROCESSED sent for a registration that is then refused (the callback
cap, a store error) could leave the subscriber unable to finalize the block,
its on-time txids included. The STUMP alone promises nothing, so it is the
one thing sent before the write, which keeps a failed publish from storing
anything (see 6).

The price is that a failure after the write cannot be retried by the caller:
a second `/watch` from the same URL is no longer late. `/watch` then answers
200, logs the incomplete hand-over and counts it as `publish_failed`; a
subscriber that received the STUMP builds on the next BLOCK_PROCESSED it
receives for the block. For the same reason the step after the write is not
canceled when the caller disconnects. It runs at most once per block the
request queued a STUMP for: the mark can change during the publish (see 6),
and a mark in another block needs its own hand-over, while a mark in the same
block — teranode partitions a legacy block by the receiving node's setting,
so one block can be processed under two subtree layouts — replaces the
earlier one, whose index a `/reprocess` under the current layout could not
regenerate (if the replacement's STUMP could not be queued, that block gets
no hand-over from this request). If the
counter or the URL's recorded subtrees cannot be read, no BLOCK_PROCESSED is
sent: one naming the mark's subtree alone could let the subscriber finalize
the block without the others. With `block.emitExpectedStumpSet` off nothing
is recorded or read and no BLOCK_PROCESSED from `/watch` carries an expected
set. The timing is the same: while the block is in flight only the STUMP
goes out, and the block's own BLOCK_PROCESSED, which then carries no set
either, lets the subscriber build from every STUMP it holds for the block;
once the block is done the URL gets a BLOCK_PROCESSED without a set.

Limits of the hand-over to the block's BLOCK_PROCESSED:

- A counter that is gone reads as "done". A block that stalled for longer
  than the counter's TTL has lost its counter too and is not told apart; it
  needs `/reprocess` either way, but a late registration served in that state
  gets a BLOCK_PROCESSED naming only what was recorded so far.
- The block's BLOCK_PROCESSED goes to the URLs in the callback URL registry,
  where `/watch` lists a URL only after storing its registration, and it is
  subject to the delivery dedup check. A URL that is not in the registry when
  the block finishes (its listing failed, which a late `/watch` counts as
  `publish_failed`, or the registry disabled it because its callbacks keep
  failing), or one that already received a BLOCK_PROCESSED for the
  block from a `/reprocess`, gets the STUMP without a BLOCK_PROCESSED — for
  the late txid, the outcome without this change.
- Two overlapping `/watch` calls for the same txid and URL (a client retry
  racing its original): if one of them read the record before the other
  stored the URL and then fails to queue its STUMP, it answers 503 and its
  retry arrives as a re-watch, which drops the mark. The URL was served by
  the other call; later new URLs are not served from the mark until the next
  mine (the pre-change behavior).
- A subscriber judges completeness per subtree index. A late STUMP for a
  subtree in which the URL also has a regular STUMP that has not been
  delivered yet can therefore stand in for it when the BLOCK_PROCESSED
  arrives, and a late STUMP that arrives after a BLOCK_PROCESSED naming an
  index the subscriber already holds is stored without a new build.

### 5. One post-write re-read closes the race

A `/watch` that lands after the subtree's registration lookup and before the
mark write is in neither the callback groups nor the `/watch` recovery (its
`Add` saw no mark). After writing the marks the worker re-reads the marked
txids (a small BatchGet) and folds any URL the groups did not cover into
them: that URL's STUMP for the subtree is built (or rebuilt) over all of its
txids, and it is served like any other registrant of the subtree — regular
STUMP, expected-STUMP set, the block's BLOCK_PROCESSED. A URL that already
had a group keeps the token the lookup chose for it. (A `/watch` that lands
between the mark write and the re-read is served from the mark and folded as
well, so that URL can receive the inline STUMP and the regular one.) A `/watch` that lands after the mark write is served by `/watch`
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

Because a URL already present is not late, a failed serve must not leave the
URL behind, so the late STUMP is published before the URL is written: if that
publish fails nothing is stored and `/watch` answers 503, and the client's
retry is late again. The late steps of one `/watch` — this publish, a
repeat one if the mark changes, and the hand-over after the write — share
one deadline, 8 s from the start of the request, so a broker that does not
answer cannot by itself hold the request past the server's 10 s write
timeout. The registration's own store calls are not part of the budget; when
they are slow, less of it is left for the hand-over, and a hand-over cut
short is counted as `publish_failed`. A publish that still lands after the
deadline is the "served but not stored" case below.

On Aerospike the serve runs between the CAS loop's `Get` and `Put`. On SQL it
runs between two transactions: the one that reads the mark ends without
writing, and a second one re-checks the row and inserts the URL. No row lock
(on SQLite, the global write lock) is held across the Kafka publish, and the
publish cannot outlive the transaction that stores the URL. On both backends
the write that follows a serve re-reads the record and serves again only if
the mark changed in between — another block (a re-mine), or the same block
split into subtrees differently — since that block path ran before this URL
was written and so did not serve it. If it finds the URL already stored (an
identical `/watch` ran concurrently), it keeps the mark and the TTL — this
call is the late registration, not a re-watch — and still serves a mark that
changed in between, so the caller ends with the mark that is current. If
that repeat serve fails the call succeeds all the same: the registration
exists, and an error would send the caller back as a re-watch. (An undo after the write was tried and
dropped: a concurrent /watch by the same URL could make the undo delete a
registration it no longer owned.)

If the STUMP is published but the write fails, `/watch` answers 500 and the
retry publishes it again; the late messages bypass dedup, so the subscriber
sees a duplicate it already handles idempotently. The same holds when another
subscriber takes the last `registry.maxCallbacksPerTxID` slot during the
publish: `/watch` answers 429 although the STUMP was queued. A record already
at the cap is refused before anything is published.

`Add`'s update path writes `Expiration 0`, which Aerospike reads as "namespace
default-ttl"; the shipped `aerospike.conf` sets `default-ttl 0`, never expire.
For a re-watch that re-arm is wanted — the record must outlive the post-mine
TTL until the tx is mined again — and is kept as is. A late `Add` served
from the mark instead uses `TTLDontUpdate`, so serving late registrations
does not turn their records permanent. A new URL on a marked record that is
not served (serving off on that api-server) re-arms like any other update,
since only its stored registration lets a later `/reprocess` find it, and
drops the mark, which would otherwise outlive its post-mine TTL. Record
creation keeps the namespace default. The SQL backend re-arms only a
re-watch, by clearing `expires_at` (bsv-blockchain/merkle-service#281); it
probes the URL when the row is mined or expiring, after locking the row, and
decides the late/not-late rule, the re-watch's re-arm and its mark drop from
that one probe, so a re-watch never drops the mark and keeps the post-mine
TTL or the reverse. A new URL, served or not, leaves the
row's expiry as it is, and one that is not served also leaves the mark:
without a re-arm the mark still ends with the row.

### 7. One flag, default off

`block.lateRegistrationRecovery` gates stamping, re-read and serving together.
Half states are harmless (marks nobody reads, or a reader that finds no marks),
but one switch is simpler to operate. Default false: the producers emit
`stumpInline` and `txidSetHash`, which every callback-delivery replica must
understand first (an older one would POST a STUMP without proof bytes and key
dedup the old way), so the rollout order is callback-delivery, then enable the
flag on api-server and subtree-worker. The all-in-one binary upgrades
atomically and can enable it at once. With the flag off nothing changes on the
wire: regular STUMPs carry no `txidSetHash`, so delivery dedup keys and
`X-Idempotency-Key` are what they were before this change. The API creates no
callback producer then either, so the callback topic is not a new startup
dependency.

## Risks / Trade-offs

- Storage: about 1 KB per registered txid for the post-mine TTL (the path
  plus block hash, height and subtree index), so 100,000 registered txids in
  the window hold about 0.1 GB of marks.
- Rollout order: api-server and callback-delivery together (an old delivery
  cannot resolve `StumpInline`-only messages).
- `/watch` is unauthenticated by default; the mark exposes only the registered
  txid's own merkle path, which is public chain data and was already obtainable
  by registering in time. With the flag on, a `/watch` for a recently mined,
  marked txid makes callbacks go out at once (before, nothing went out until
  the next block), so `config.yaml` suggests `api.requireWatchAuth` alongside
  it.

### 8. Dedup identity, retries and failure handling (review fixes)

Delivery-side dedup keyed STUMPs on (block, subtree, URL, type) and
BLOCK_PROCESSED on (block, URL, type). A late callback bypassed the check but
still recorded that key, so if it was delivered before the regular callback
to the same URL the regular one was dropped — and a re-driven work item that
picked up a new registrant lost it the same way. Late callbacks, and regular
STUMPs while the flag is on, now carry `txidSetHash`, the order-independent
hash of the registrant txids they serve, and the delivery service appends it
to the key: late callbacks (set = one txid) and regular callbacks (set = the
URL's registrant txids at lookup) share a key only when they serve the same
txid set, identical retries still dedup, and a retry whose set grew is
delivered.

A failed post-mark re-read is logged and the groups from the lookup are
published: the URLs the lookup matched must not lose their STUMPs over a read
that only serves the in-between registrations, which fall back to
`/reprocess`. `/watch` answers 503 when a late registration's STUMP cannot be
queued (arcade retries non-permanent failures; `Add` is idempotent).
`/reprocess` no longer writes marks: a one-URL re-emit must not overwrite a
live mark with a block that lost a reorg. On Postgres the mark is read under
`SELECT ... FOR UPDATE` so a worker's mark write cannot slip between the mark
read and the URL insert of one transaction (only when the call can serve or
the per-txid cap is on; otherwise `Add` takes no lock, as before), and marks
are written set-wise in chunks rather than one row per round trip.

The mark write itself stays best-effort, like the TTL write it rides on:
failing the work item on a mark-write error would turn a store
misconfiguration (an Aerospike namespace without nsup-period, which rejects
TTL writes) into a DLQ for every subtree before any STUMP is published. A txid
left unmarked — including the tail of a partially written SQL chunk series —
is served by the subscriber's own recovery, exactly as before this change;
the failure is logged at ERROR.
