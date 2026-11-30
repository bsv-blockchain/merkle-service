-- 0010: Mined mark on registrations (late registration recovery).
--
-- The block path already rewrites each registered txid's row after mining to
-- set the post-mine expires_at. It now also records which block and subtree
-- the txid landed in and a BRC-0074 STUMP for just that txid, so a /watch
-- that arrives after the block was processed can be served from the row
-- instead of reprocessing the block. All columns are nullable: rows written
-- before this migration, and rows of txids not yet mined, carry no mark.

ALTER TABLE registrations ADD COLUMN mined_block_hash TEXT;
ALTER TABLE registrations ADD COLUMN mined_block_height BIGINT;
ALTER TABLE registrations ADD COLUMN mined_subtree_index INTEGER;
ALTER TABLE registrations ADD COLUMN mined_path ${BYTEA};
