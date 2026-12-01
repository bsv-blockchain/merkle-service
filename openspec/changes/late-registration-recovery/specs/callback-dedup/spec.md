# callback-dedup (delta)

## MODIFIED Requirements

### Requirement: Callback delivery deduplication
The callback delivery system SHALL check whether a specific txid/callbackURL/type combination has already been successfully delivered before attempting HTTP delivery. The dedup key SHALL use the `CallbackType` values (`SEEN_ON_NETWORK`, `SEEN_MULTIPLE_NODES`, `STUMP`, `BLOCK_PROCESSED`) from the `CallbackTopicMessage.Type` field. For `STUMP` and `BLOCK_PROCESSED` the key SHALL additionally include the message's `txidSetHash` (a stable, order-independent hash of the registrant txids the message serves) when present, so callbacks built for different registrant sets of the same block or subtree never dedup against each other.

#### Scenario: First delivery of a callback
- **WHEN** a callback message arrives for txid T, callbackURL U, and type S AND no prior successful delivery exists for (T, U, S)
- **THEN** the system SHALL deliver the HTTP POST to the callback URL AND record the successful delivery in Aerospike

#### Scenario: Duplicate callback message
- **WHEN** a callback message arrives for txid T, callbackURL U, and type S AND a prior successful delivery exists for (T, U, S)
- **THEN** the system SHALL skip the HTTP POST AND acknowledge the Kafka message

#### Scenario: BLOCK_PROCESSED dedup uses blockHash
- **WHEN** a `BLOCK_PROCESSED` callback message arrives with no txid and no `txidSetHash`
- **THEN** the dedup key SHALL be computed from `blockHash:callbackURL:BLOCK_PROCESSED`

#### Scenario: STUMP for a grown registrant set
- **WHEN** `block.lateRegistrationRecovery` is enabled and a re-driven subtree work item publishes a STUMP for URL U whose registrant set differs from the set already delivered to U for that block and subtree
- **THEN** the dedup keys differ and the new STUMP SHALL be delivered

#### Scenario: Multi-instance dedup correctness
- **WHEN** two delivery service instances consume the same callback message due to Kafka rebalance AND instance A successfully delivers and records dedup
- **THEN** instance B SHALL detect the existing dedup record and skip delivery
