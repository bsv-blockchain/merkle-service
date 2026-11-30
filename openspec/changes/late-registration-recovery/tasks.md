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
- [x] 3.3 `internal/latereg`: `Messages` / `Publish` build the STUMP +
      BLOCK_PROCESSED pair (`BypassDedup`, `expectedSubtreeIndices=[idx]`)

## 4. API and wiring

- [x] 4.1 `handleWatch` uses `AddServingLate`; publishes the pair when a
      mark is present and recovery is on; 503 when the pair cannot be queued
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
- [x] 6.8 store/api: the recovery pair is published before the URL is
      written (`AddServingLate`); a failed publish stores nothing, so the
      retry is late again
