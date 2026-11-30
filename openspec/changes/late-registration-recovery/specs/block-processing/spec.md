# block-processing (delta)

## MODIFIED Requirements

### Requirement: Update registration TTL after block processing
When registered txids are found in a block's subtree and `postMineTTLSec` is
greater than zero, the block subtree processor SHALL set the post-mine TTL on
each txid's registration record. When `block.lateRegistrationRecovery` is
enabled and the run is a live announcement, it SHALL, in that same batched
write, record a mined mark on each record consisting of the block hash, block
height, subtree index and a BRC-0074 STUMP containing exactly that txid as a
txid leaf. After the write it SHALL read the marked txids' registrations once
more and SHALL serve any callback URL absent from the subtree's callback groups
with the STUMP and BLOCK_PROCESSED pair defined by late-registration-recovery.
If that re-read fails the work item SHALL fail so it is re-driven. A
`/reprocess` (URL-scoped) run SHALL only set the TTL: it SHALL NOT write marks
and SHALL NOT re-read.

#### Scenario: Registration TTL updated
- **WHEN** registered txids are found in a block's subtrees
- **THEN** the processor updates their TTL to the configured postMineTTLSec value

#### Scenario: Mark written with the TTL
- **WHEN** recovery is enabled and a registered txid is found in a live block's subtree
- **THEN** its record carries the block hash, height, subtree index and a single-tx STUMP, written together with the TTL

#### Scenario: Registration landed during processing
- **WHEN** a URL registers a marked txid between the registration lookup and the mark write
- **THEN** the post-mark re-read finds it and the URL receives the STUMP and BLOCK_PROCESSED pair

#### Scenario: Re-read failure
- **WHEN** the post-mark re-read fails
- **THEN** the work item fails and is re-driven; nothing is acknowledged

#### Scenario: Reprocess leaves marks alone
- **WHEN** a `/reprocess` run finds registered txids
- **THEN** only the TTL is updated; no mark is written and no re-read runs

#### Scenario: Recovery disabled
- **WHEN** `block.lateRegistrationRecovery` is false
- **THEN** only the TTL is updated, exactly as before this change
