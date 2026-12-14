# late-registration-recovery Specification

## Purpose
Serve a /watch that arrives after its txid's block was processed, using the
mined mark left on the registration record, without reprocessing the block.
Traces to requirements.md "arcade receives callback with STUMP in block".

## ADDED Requirements

### Requirement: Serve late registrations from the mined mark
When `/watch` adds a URL that the record does not yet hold, the record carries
a mined mark, and `block.lateRegistrationRecovery` is enabled, the api-server SHALL publish to
the registering URL only a `STUMP` message with `blockHash`, `subtreeIndex`
and the mark's single-tx STUMP bytes inline (`stumpInline`), before the
registration is stored and outside any store transaction. If that publish
fails, or does not finish within the request's deadline (one deadline for all
late steps of a `/watch`), nothing SHALL be stored and `/watch` SHALL answer
503 and count the failure, so a retry is a late registration again and
re-runs the recovery. If the publish succeeds but
storing fails, `/watch` SHALL answer an error (500, or 429 when the per-txid
callback cap was reached meanwhile); a retry that succeeds publishes again (a
duplicate the subscriber handles idempotently). A record already at the cap
SHALL be refused with 429 before anything is published.

Only after the registration is stored SHALL the api-server name the subtree
for that URL. It SHALL read the block's subtree counter. If the count is above
zero, the block is still being processed: it SHALL add the mark's
`subtreeIndex` to the URL's expected-STUMP set, retrying a failed add a
bounded number of times, and read the counter again, and if the count is
still above zero it SHALL NOT publish a `BLOCK_PROCESSED`: the block's own
names the subtree. If either read finds zero or less, or no counter, it SHALL
publish to that URL only a `BLOCK_PROCESSED` message with `blockHash` and
`expectedSubtreeIndices` equal to the union of the subtree
indices read for the URL in that block and the mark's `subtreeIndex` (a block
whose last subtree finishes during the add therefore yields both this message
and the block's own). It SHALL NOT add to the expected-STUMP set of a block
it has read as done. If the counter (after a bounded number of tries) or
the recorded indices cannot be read it SHALL publish none. If the
mark changed while the STUMP was being published and more than one mark was
served, it SHALL do this once per block: for each block a mark was served
for, with the mark served last for that block. When `block.emitExpectedStumpSet` is
off, nothing is recorded or read: while the count is above zero the
api-server SHALL NOT publish a `BLOCK_PROCESSED`, and otherwise it SHALL
publish one without `expectedSubtreeIndices`. For a registration
that was not stored it SHALL do none of this. A failure in this step SHALL
NOT fail `/watch`: it SHALL answer 200, since the registration is stored and
a retry would no longer be late, and SHALL log and count the failure. For the
same reason the step SHALL NOT be canceled when the caller disconnects.

The late messages SHALL set `bypassDedup` and carry `txidSetHash`.

#### Scenario: Mined txid registered late
- **WHEN** /watch is called for a txid whose record has a mined mark, after the
  block was processed
- **THEN** the response is 200 and the registering URL receives one STUMP
  containing exactly that txid as a txid leaf and one BLOCK_PROCESSED for the
  block, delivered even if the URL already received callbacks for that block

#### Scenario: Registered late while the block is still being processed
- **WHEN** /watch is called for a txid whose record has a mined mark, by a URL
  that holds regular STUMPs for other subtrees of the block, before the
  block's last subtree has finished
- **THEN** the URL receives the inline STUMP
- **AND** once the registration is stored and the counter is read above
  zero, the late subtree is added to the URL's expected-STUMP set; if that add
  succeeds and the counter is again read above zero, the URL receives no
  BLOCK_PROCESSED of its own and the block's BLOCK_PROCESSED to that URL names
  the late subtree together with its regular ones

#### Scenario: Registered late with the expected-STUMP set off
- **WHEN** `block.emitExpectedStumpSet` is off and /watch is called for a txid
  whose record has a mined mark
- **THEN** the URL receives the inline STUMP and, while the block is still
  being processed, no BLOCK_PROCESSED of its own; once the block is done it
  receives a BLOCK_PROCESSED without `expectedSubtreeIndices`

#### Scenario: Published but not stored
- **WHEN** the late STUMP is published and storing the registration then
  fails (e.g. the callback cap was reached meanwhile)
- **THEN** no BLOCK_PROCESSED is published for it and the URL's expected-STUMP
  set is unchanged

#### Scenario: Stored but the hand-over fails
- **WHEN** the registration is stored and the BLOCK_PROCESSED that follows
  cannot be queued
- **THEN** /watch answers 200 and the failure is logged and counted

#### Scenario: First registrant arrives late
- **WHEN** /watch is called for a txid that had no registration when its
  subtree was processed
- **THEN** the record has no mined mark and nothing is published; the
  subscriber recovers with /reprocess, as before this change

#### Scenario: Record at the callback cap
- **WHEN** /watch adds a new URL to a marked record that already holds
  `registry.maxCallbacksPerTxID` URLs
- **THEN** /watch answers 429 and nothing is published

#### Scenario: Same URL watches again
- **WHEN** /watch is called by a URL the record already holds, after the
  txid's block was processed (e.g. a subscriber re-watching an orphaned
  block's txs)
- **THEN** the token is refreshed, nothing is published, and the record's
  mined mark is dropped (it may name an orphaned block), so a later new URL is
  not served from it; the next mine stamps a fresh mark
- **AND** on Aerospike the record is re-armed as by any re-registration
  (namespace default TTL), so a re-mine after the post-mine TTL is still seen;
  the SQL backend leaves `expires_at` as it is

#### Scenario: Not yet mined
- **WHEN** /watch is called for a txid whose record has no mined mark
- **THEN** behavior is unchanged and nothing is published

#### Scenario: Recovery disabled or no producer
- **WHEN** `block.lateRegistrationRecovery` is false, or the api-server has no
  callback producer
- **THEN** /watch stores the registration and publishes nothing

#### Scenario: Publish failure
- **WHEN** the STUMP publish fails or does not complete in time
- **THEN** nothing is stored and /watch answers 503, so a retrying client
  re-submits as a late registration and the recovery runs again; the failure
  is counted as
  `merkle_late_registration_total{outcome="publish_failed"}`

### Requirement: Recovery callbacks carry their own dedup identity
Late-registration STUMP and BLOCK_PROCESSED messages SHALL carry `txidSetHash`
(the registrant-set hash of the one txid), so their delivery dedup keys differ
from those of the subtree's regular callbacks to the same URL unless a regular
callback serves exactly that one txid. Regular STUMP
messages SHALL carry `txidSetHash` only while `block.lateRegistrationRecovery`
is enabled.

#### Scenario: Late STUMP delivered before the regular one
- **WHEN** a late-registration STUMP for txid T to URL U is delivered before the subtree's regular STUMP to U, which serves other txids
- **THEN** the regular STUMP is still delivered

#### Scenario: Recovery disabled leaves delivery keys alone
- **WHEN** `block.lateRegistrationRecovery` is false
- **THEN** regular STUMP messages carry no `txidSetHash`, and their dedup key and `X-Idempotency-Key` are unchanged

### Requirement: Late /watch keeps the post-mine TTL
`Add` of a new URL that is served from the record's mined mark SHALL NOT
change the record's TTL. Every other `Add` keeps its existing TTL behavior,
including one that adds a new URL to a marked record without serving it.

#### Scenario: Add after mining
- **WHEN** a record carries a mined mark and a post-mine TTL and /watch adds a
  new URL to it, served from the mark
- **THEN** the record's remaining TTL is unchanged

### Requirement: Inline STUMP delivery
callback-delivery SHALL use `CallbackTopicMessage.StumpInline` as the STUMP
payload when it is non-empty and SHALL fall back to `StumpRef` otherwise.

#### Scenario: Inline bytes present
- **WHEN** a STUMP message carries `stumpInline`
- **THEN** the delivered `stump` field is the hex encoding of those bytes and
  the stump store is not consulted

### Requirement: No cross-registrant disclosure
A STUMP served to a late registrant SHALL contain only that registrant's txid
as a txid-flagged leaf.

#### Scenario: Two registrants in one subtree
- **WHEN** URL A registers late for txid T and URL B had registered other
  txids in the same subtree
- **THEN** the STUMP sent to A flags only T
