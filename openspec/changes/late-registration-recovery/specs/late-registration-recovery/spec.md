# late-registration-recovery Specification

## Purpose
Serve a /watch that arrives after its txid's block was processed, using the
mined mark left on the registration record, without reprocessing the block.
Traces to requirements.md "arcade receives callback with STUMP in block".

## ADDED Requirements

### Requirement: Serve late registrations from the mined mark
When `/watch` adds a URL that the record does not yet hold, the record carries
a mined mark, and `block.lateRegistrationRecovery` is enabled, the api-server SHALL publish to
the registering URL only: a `STUMP` message with `blockHash`, `subtreeIndex`
and the mark's single-tx STUMP bytes inline (`stumpInline`), and a
`BLOCK_PROCESSED` message with `blockHash` and `expectedSubtreeIndices` equal
to `[subtreeIndex]`. Both SHALL set `bypassDedup` and carry `txidSetHash`.
The api-server SHALL publish before the registration is stored. If the
publish fails, nothing SHALL be stored and `/watch` SHALL answer 503 and count
the failure, so a retry is a late registration again and re-runs the
recovery. If the publish succeeds but storing fails, `/watch` SHALL answer
500; the retry publishes the pair again (a duplicate the subscriber handles
idempotently). `/watch` SHALL answer 200 only once the registration is
stored.

#### Scenario: Mined txid registered late
- **WHEN** /watch is called for a txid whose record has a mined mark
- **THEN** the response is 200 and the registering URL receives one STUMP
  containing exactly that txid as a txid leaf and one BLOCK_PROCESSED for the
  block, delivered even if the URL already received callbacks for that block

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
- **WHEN** the callback-topic publish fails
- **THEN** nothing is stored and /watch answers 503, so a retrying client
  re-submits as a late registration and the recovery runs again; the failure
  is counted as
  `merkle_late_registration_total{outcome="publish_failed"}`

### Requirement: Recovery callbacks carry their own dedup identity
Late-registration STUMP and BLOCK_PROCESSED messages SHALL carry `txidSetHash`
(the registrant-set hash of the one txid), so their delivery dedup keys never
equal those of the subtree's regular callbacks to the same URL.

#### Scenario: Late STUMP delivered before the regular one
- **WHEN** a late-registration STUMP for txid T to URL U is delivered before the subtree's regular STUMP to U
- **THEN** the regular STUMP is still delivered

### Requirement: Late /watch keeps the post-mine TTL
`Add` of a new URL on a record that carries a mined mark SHALL NOT change the
record's TTL. Every other `Add` keeps its existing TTL behavior.

#### Scenario: Add after mining
- **WHEN** a record carries a mined mark and a post-mine TTL and /watch adds a
  new URL to it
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
