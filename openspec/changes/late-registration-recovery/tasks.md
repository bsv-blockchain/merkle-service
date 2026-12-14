# Tasks: late-registration-recovery

## 1. Store

- [x] 1.1 `store.MinedMark`; `RegistrationStore.AddServingLate` and
      `BatchMarkMined` (existing signatures unchanged, `Add` delegates)
- [x] 1.2 Aerospike: mark bins `mb`/`mh`/`ms`/`mp`; `BatchMarkMined` as
      TouchOp + 4 PutOps per chunk; `AddServingLate` reads the bins in the
      CAS loop's Get; a late Add (new URL on a marked record) uses `TTLDontUpdate`
- [x] 1.3 SQL: migration `0010_registration_mined_mark.sql` (four nullable
      columns); `readMinedMark`; `BatchMarkMined` as a set-wise UPDATE per
      chunk of rows

## 2. Block path

- [x] 2.1 `ProcessBlockSubtree(subtreeIndex, markMined)`: build one single-tx
      STUMP per registered txid, `BatchMarkMined` instead of `BatchUpdateTTL`
      when enabled; re-read marked txids and return `LateRegistrations`
- [x] 2.2 Worker: pass index and flag; publish late registrations after the
      subtree's own callbacks (re-drive on publish failure)

## 3. Transport and delivery

- [x] 3.1 `CallbackTopicMessage.StumpInline` (omitempty)
- [x] 3.2 callback-delivery prefers `StumpInline` over `StumpRef`
- [x] 3.3 `internal/latereg`: `PublishStump` and `Complete` build the late
      STUMP and BLOCK_PROCESSED (`BypassDedup`; see 7.1 for the expected set)

## 4. API and wiring

- [x] 4.1 `handleWatch` uses `AddServingLate`; when a mark is present and
      recovery is on it publishes the STUMP before the write (503 when it
      cannot be queued) and completes the hand-over after it (see 7.1)
- [x] 4.2 `Server.SetLateRegistrationDeps`; callback producer in
      `cmd/api-server` and `cmd/merkle-service`
- [x] 4.3 `block.lateRegistrationRecovery` (default false, env
      `BLOCK_LATE_REGISTRATION_RECOVERY`); `config.yaml` documentation
- [x] 4.4 `merkle_late_registration_total{outcome}`

## 5. Tests

- [x] 5.1 store: SQLite round trip and TTL preservation; Aerospike integration
      round trip with record TTL check
- [x] 5.2 block: marks match independently built single-tx STUMPs; re-read
      finds a mid-processing registration; recovery off keeps the TTL-only
      path; reprocess does not re-read; worker publishes the pair
- [x] 5.3 api: mined → pair published; unmined / disabled / no producer →
      nothing; publish failure → 503
- [x] 5.4 callback: inline preferred over ref; kafka: field round trip and
      omitempty; latereg: message shape; config: default and env override

## 6. Review fixes

- [x] 6.1 kafka/callback: `txidSetHash` on STUMP and BLOCK_PROCESSED; dedup key
      appends it; latereg and the subtree worker set it
- [x] 6.2 store/sql: mark read under `FOR UPDATE`; set-wise chunked mark writes
- [x] 6.3 block: re-read failure fails the work item; `/reprocess` TTL-only
- [x] 6.4 api: 503 on recovery publish failure
- [x] 6.5 config: default false; rollout order documented
- [x] 6.6 specs: delta headings match the base specs; callback-dedup delta
- [x] 6.7 store: a URL already on the record is not late (not served),
      drops the mark, and on Aerospike re-arms the record
      as before; SQLite, Aerospike and Postgres tests for the re-watch
- [x] 6.8 store/api: the late STUMP is published before the URL is written
      (`AddServingLate`); a failed publish stores nothing, so the retry is
      late again

## 7. Upstream review fixes

- [x] 7.1 No BLOCK_PROCESSED for a late registration ahead of the block's own:
      registrations found by the worker's re-read are folded into the
      subtree's regular callback groups; `/watch` sends the inline STUMP
      before the registration is stored and, after it, adds the subtree to
      the URL's expected-STUMP set while the block's subtree counter is above
      zero (`SubtreeCounterStore.Remaining`, both backends) and, unless the
      counter is still above zero after that add, sends a BLOCK_PROCESSED
      naming the URL's recorded subtrees and the mark's
- [x] 7.2 store/sql: `serveLate` runs between two transactions, not inside
      one; the second re-checks the row (mark changed, URL present, cap)
- [x] 7.3 api: `/watch` bounds its wait for each late step (one shared
      deadline since 8.2); the step after
      the write runs at most once per block served (with the latest mark for a
      block that was laid out again, and not at all for a block whose
      replacement STUMP could not be queued) and is not canceled by a client
      disconnect
- [x] 7.3a store: a late registration whose URL was stored by a concurrent
      identical `/watch` keeps the mark and the TTL (Aerospike CAS retry, SQL
      second pass)
- [x] 7.4 block: regular STUMPs carry `txidSetHash` only while the flag is on
- [x] 7.5 tests: worker `handleMessage` race path; late `/watch` while the
      block is in flight and after it is done; record at the callback cap
      (SQLite, Aerospike) and cap reached during the serve; serve outside the
      row lock (SQLite, Postgres); bounded serve; `Remaining` (SQLite,
      Aerospike)
- [x] 7.6 docs: a txid whose first registrant arrives late carries no mark

## 8. Second upstream review

- [x] 8.1 latereg: with `block.emitExpectedStumpSet` off, the counter check
      runs too: no BLOCK_PROCESSED while the block is in flight, and one
      without `expectedSubtreeIndices` once it is done; a failed add to an
      in-flight block's expected-STUMP set is tried up to three times
- [x] 8.2 api: a late URL that could not be listed in the callback URL
      registry is counted as `publish_failed`; the late steps of a `/watch`
      share one 8 s deadline from the start of the request; a failed counter
      read is tried up to three times
- [x] 8.3 api/cmd: the callback producer is created only with the flag on,
      by one `Server.SetUpLateRegistration` used by both binaries
- [x] 8.4 block: a failed post-mark re-read is logged and the lookup's
      groups are published
- [x] 8.5 store: on Aerospike only a served late `Add` keeps the post-mine
      TTL; on Postgres `Add` takes the parent-row lock only when it can serve
      or the cap is on
- [x] 8.6 callback: `hashTxIDs` removed in favor of `kafka.TxIDSetHash`
- [x] 8.7 config: suggest `api.requireWatchAuth` with the flag on
