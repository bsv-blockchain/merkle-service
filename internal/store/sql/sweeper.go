package sql

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/bsv-blockchain/merkle-service/internal/metrics"
)

// ttlTable describes a single TTL-bearing parent table, plus any child tables
// whose rows must be deleted alongside the parent. Children are matched by a
// foreign-key column referencing the parent's primary key.
//
// The schema (0001_init.sql) does not declare ON DELETE CASCADE on child
// tables — adding that constraint to SQLite requires a full table-recreate
// dance which is operationally awkward to apply to existing data. Instead we
// enforce the relationship at the application level: every sweep deletes
// orphan-eligible child rows in the same transaction as the parent. See
// F-055 / issue #17.
type ttlTable struct {
	parent    string
	parentKey string // primary key column on parent (also referenced by children)
	children  []ttlChild
}

type ttlChild struct {
	table string
	fk    string // column on child referencing parent.parentKey
}

// ttlTables lists every table with an expires_at column. The sweeper deletes
// expired rows from each on every tick, plus any child rows whose parent is
// expiring in this batch.
var ttlTables = []ttlTable{
	{
		parent:    "registrations",
		parentKey: "txid",
		children:  []ttlChild{{table: "registration_urls", fk: "txid"}},
	},
	{parent: "callback_dedup"},
	{parent: "subtree_counters"},
	{
		parent:    "seen_counters",
		parentKey: "txid",
		children:  []ttlChild{{table: "seen_counter_subtrees", fk: "txid"}},
	},
	{parent: "expected_stumps"},
	{
		parent:    "callback_accumulator",
		parentKey: "block_hash",
		children:  []ttlChild{{table: "callback_accumulator_entries", fk: "block_hash"}},
	},
}

// sweeper runs a periodic DELETE pass over TTL-bearing tables. One goroutine
// for the whole registry; stops when its context is canceled.
type sweeper struct {
	db       *sql.DB
	d        *dialect
	interval time.Duration
	// urlRetention bounds the callback_urls registry: rows whose last_seen_at
	// is older than now() - urlRetention are evicted on every tick. Zero or
	// negative disables the eviction (don't do that in prod — F-037).
	urlRetention time.Duration
	logger       *slog.Logger
	done         chan struct{}
	once         sync.Once

	// afterParentDelete, when set, runs inside a child-cascading batch after
	// its parents are deleted and before their children are. Tests only — it
	// is how a concurrent re-registration is interleaved with a batch that
	// holds its rows.
	afterParentDelete func(table string)
}

func newSweeper(db *sql.DB, d *dialect, interval, urlRetention time.Duration, logger *slog.Logger) *sweeper {
	return &sweeper{
		db:           db,
		d:            d,
		interval:     interval,
		urlRetention: urlRetention,
		logger:       logger,
		done:         make(chan struct{}),
	}
}

func (s *sweeper) run(ctx context.Context) {
	defer s.once.Do(func() { close(s.done) })

	t := time.NewTicker(s.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.sweepOnce(ctx)
		}
	}
}

// waitStopped blocks until run has returned. Called by Close() so shutdown is
// deterministic (callers don't see a sweeper DELETE race with db.Close).
func (s *sweeper) waitStopped() {
	<-s.done
}

func (s *sweeper) sweepOnce(ctx context.Context) {
	for _, t := range ttlTables {
		start := time.Now()
		rows, err := s.sweepTable(ctx, t)
		metrics.ObserveSweep(t.parent, time.Since(start), int(rows))
		if err != nil {
			if s.logger != nil {
				s.logger.Warn("ttl sweeper: delete failed", "table", t.parent, "error", err)
			}
			continue
		}
		if rows > 0 && s.logger != nil {
			s.logger.Debug("ttl sweeper: expired rows deleted", "table", t.parent, "rows", rows)
		}
	}
	// callback_urls uses a different recency model (last_seen_at refreshed on
	// every Add) so it doesn't fit the expires_at-driven ttlTable shape.
	// Sweep it separately, gated on a positive retention.
	if s.urlRetention > 0 {
		start := time.Now()
		rows, err := s.sweepCallbackURLs(ctx)
		metrics.ObserveSweep("callback_urls", time.Since(start), int(rows))
		if err != nil {
			if s.logger != nil {
				s.logger.Warn("ttl sweeper: callback_urls delete failed", "error", err)
			}
		} else if rows > 0 && s.logger != nil {
			s.logger.Debug("ttl sweeper: expired callback URLs deleted", "rows", rows)
		}
		start = time.Now()
		rows, err = s.sweepDataHubURLs(ctx)
		metrics.ObserveSweep("datahub_urls", time.Since(start), int(rows))
		if err != nil {
			if s.logger != nil {
				s.logger.Warn("ttl sweeper: datahub_urls delete failed", "error", err)
			}
		} else if rows > 0 && s.logger != nil {
			s.logger.Debug("ttl sweeper: expired DataHub URLs deleted", "rows", rows)
		}
	}
}

// sweepDataHubURLs deletes DataHub URLs whose last_seen_at is older than the
// configured retention. Same recency model as sweepCallbackURLs.
func (s *sweeper) sweepDataHubURLs(ctx context.Context) (int64, error) {
	cutoff := -int(s.urlRetention / time.Second)
	q := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
		"DELETE FROM datahub_urls WHERE last_seen_at IS NOT NULL AND last_seen_at < %s",
		s.d.intervalSeconds(cutoff),
	)
	res, err := s.db.ExecContext(ctx, q)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// sweepCallbackURLs deletes URLs whose last_seen_at is older than the
// configured retention. Rows with NULL last_seen_at (legacy rows from before
// migration 0002) are left alone — the next Add() stamps last_seen_at and
// brings them under the eviction window.
func (s *sweeper) sweepCallbackURLs(ctx context.Context) (int64, error) {
	cutoff := -int(s.urlRetention / time.Second)
	q := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
		"DELETE FROM callback_urls WHERE last_seen_at IS NOT NULL AND last_seen_at < %s",
		s.d.intervalSeconds(cutoff),
	)
	res, err := s.db.ExecContext(ctx, q)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// sweepTable deletes up to 1000 parent rows per call to keep locks short.
// Repeats until no more rows or a small batch cap is reached. When the parent
// has child tables (see ttlTable.children) each batch runs in a single
// transaction that deletes the matching child rows before the parents — this
// prevents the orphaned-child rows that F-055 / issue #17 reported.
func (s *sweeper) sweepTable(ctx context.Context, t ttlTable) (int64, error) {
	const batch = 1000
	var total int64
	// Small cap to avoid pathological long sweeps blocking shutdown.
	for i := 0; i < 10; i++ {
		n, err := s.sweepTableBatch(ctx, t, batch)
		if err != nil {
			return total, err
		}
		total += n
		if n < int64(batch) {
			break
		}
	}
	return total, nil
}

// sweepTableBatch deletes a single batch of expired parent rows (and any
// matching child rows) inside one transaction, returning the number of parent
// rows deleted.
//
// For tables without children we delete by rowid/ctid in a single statement.
// When children are present we must delete the matching child rows in the
// same transaction, for exactly the parents this batch deleted (otherwise
// the parent and child DELETEs could race against the LIMIT and leave
// orphans). So the parents go first, in one statement that re-checks expiry
// on every row it deletes and returns the keys it removed, and the children
// follow for those keys only.
//
// The re-check is what keeps a concurrent re-registration safe. A /watch that
// re-arms an expired registration (expires_at = NULL) and the sweep meet on
// the parent row: if the re-arm commits first, the DELETE — waiting for its
// row lock on Postgres — re-evaluates `expires_at` on the committed row and
// leaves it alone; if the DELETE gets the row first, the re-arm's upsert
// waits for this batch to commit and then inserts the row afresh, together
// with its callback rows, none of which this batch can see or delete. There
// is no window between choosing the keys and deleting them for a writer to
// fall into, on either dialect: SQLite runs the single DELETE under its
// database write lock.
//
// Lock order: a batch locks parent rows, then their children. Every other
// transaction that writes both must lock the parent first too (registration
// Add, seenCounter Increment and BatchDelete, callbackAccumulator
// ReadAndDelete). One that locks a child first and then waits for a parent
// this batch holds deadlocks with it on Postgres, and if the batch is the
// side aborted, every expiry in it is rolled back until the next tick.
func (s *sweeper) sweepTableBatch(ctx context.Context, t ttlTable, batch int) (int64, error) {
	if len(t.children) == 0 {
		return s.sweepParentByPhysicalRowID(ctx, t.parent, batch)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	// 1. Delete up to `batch` expired parents, returning their keys. The
	//    expiry predicate sits on the DELETE itself, not only in the key
	//    subquery: Postgres re-evaluates the DELETE's own conditions on a
	//    row that changed while it waited for the row lock, but not the
	//    subquery's snapshot.
	expired := "expires_at IS NOT NULL AND expires_at < " + s.d.now
	if isPostgres(s.d) {
		expired = "expires_at IS NOT NULL AND expires_at < now()"
	}
	deleteParents := fmt.Sprintf( //nolint:gosec // internal table/column names, no user input
		"DELETE FROM %[1]s WHERE %[2]s IN (SELECT %[2]s FROM %[1]s WHERE %[3]s LIMIT %[4]d) AND %[3]s RETURNING %[2]s",
		t.parent, t.parentKey, expired, batch,
	)
	rows, err := tx.QueryContext(ctx, deleteParents)
	if err != nil {
		return 0, fmt.Errorf("delete expired %s: %w", t.parent, err)
	}
	defer func() { _ = rows.Close() }()
	var keys []interface{}
	for rows.Next() {
		var k string
		if err = rows.Scan(&k); err != nil {
			return 0, err
		}
		keys = append(keys, k)
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	_ = rows.Close()
	if len(keys) == 0 {
		return 0, nil
	}
	if s.afterParentDelete != nil {
		s.afterParentDelete(t.parent)
	}

	// 2. Delete the child rows of exactly those parents.
	placeholders := make([]string, len(keys))
	for i := range keys {
		placeholders[i] = s.d.placeholder(i + 1)
	}
	inList := strings.Join(placeholders, ", ")
	for _, c := range t.children {
		q := fmt.Sprintf("DELETE FROM %s WHERE %s IN (%s)", c.table, c.fk, inList) //nolint:gosec // internal table/column names, no user input
		if _, err = tx.ExecContext(ctx, q, keys...); err != nil {
			return 0, fmt.Errorf("delete children %s: %w", c.table, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return int64(len(keys)), nil
}

// sweepParentByPhysicalRowID deletes a batch of expired rows from a
// childless table using the driver's physical row identifier (ctid/rowid).
// This is the historical fast path retained for tables that have no children.
func (s *sweeper) sweepParentByPhysicalRowID(ctx context.Context, table string, batch int) (int64, error) {
	var q string
	if isPostgres(s.d) {
		q = fmt.Sprintf(
			"DELETE FROM %s WHERE ctid IN (SELECT ctid FROM %s WHERE expires_at IS NOT NULL AND expires_at < now() LIMIT %d)",
			table, table, batch,
		)
	} else {
		q = fmt.Sprintf(
			"DELETE FROM %s WHERE rowid IN (SELECT rowid FROM %s WHERE expires_at IS NOT NULL AND expires_at < %s LIMIT %d)",
			table, table, s.d.now, batch,
		)
	}
	res, err := s.db.ExecContext(ctx, q)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}
