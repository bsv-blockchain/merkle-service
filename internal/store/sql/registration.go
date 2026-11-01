package sql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	storepkg "github.com/bsv-blockchain/merkle-service/internal/store"
)

type registrationStore struct {
	db *sql.DB
	d  *dialect
	// maxCallbacksPerTxID caps the number of distinct callback URLs allowed
	// per txid. 0 disables the cap (legacy unbounded behavior — F-050).
	maxCallbacksPerTxID int
}

var _ storepkg.RegistrationStore = (*registrationStore)(nil)

func newRegistrationStore(db *sql.DB, d *dialect, maxCallbacksPerTxID int) *registrationStore {
	if maxCallbacksPerTxID < 0 {
		maxCallbacksPerTxID = 0
	}
	return &registrationStore{db: db, d: d, maxCallbacksPerTxID: maxCallbacksPerTxID}
}

// Add registers callbackURL + callbackToken for txid. It is
// AddServingLate without a serve callback.
func (s *registrationStore) Add(txid, callbackURL, callbackToken string) error {
	_, err := s.AddServingLate(txid, callbackURL, callbackToken, nil)
	return err
}

// addServeMaxAttempts bounds how often AddServingLate re-runs its transaction
// after serving a late registration; see there.
const addServeMaxAttempts = 5

// AddServingLate registers callbackURL + callbackToken for txid. When the row
// carries a mined mark (see BatchMarkMined) and this call adds the URL, it is
// a late registration, served before the URL is stored. Re-adding an
// already-known URL refreshes the token (set semantics on URL, idempotent on
// the row), is not late, and drops the mark (see the interface). When
// maxCallbacksPerTxID > 0, exceeding the cap returns
// store.ErrMaxCallbacksPerTxIDExceeded — the API layer maps this to HTTP 429.
//
// TTL: a URL already on the row watching again re-arms it — expires_at is
// cleared, so the post-mine TTL no longer applies and the tx is watched until
// its next mine. That is how a subscriber follows its tx after a reorg: the
// re-mine can land well after the post-mine TTL (mainnet 973522, 2026-10-31),
// and the Aerospike store re-arms the same way. Every other write leaves the
// TTL alone: a late registration served from the mark keeps it, as on
// Aerospike, and so does a new URL on a mined row.
//
// serveLate (a Kafka publish) never runs inside a transaction: holding the
// parent-row lock — on SQLite the global write lock — across a slow publish
// would stall the subtree worker's mark write and every other /watch for the
// txid, and a publish that outlived the transaction's deadline would roll the
// insert back after the callbacks were queued. Instead the transaction that
// finds a late registration ends without writing, serveLate runs, and a
// second transaction re-checks the row and inserts the URL. That second pass
// sees whatever changed meanwhile: the same mark (insert), a different mark
// (serve again, like the Aerospike CAS retry — also when a concurrent
// identical /watch stored the URL in between), the URL already present under
// the same mark (nothing more to do), or the cap reached
// (ErrMaxCallbacksPerTxIDExceeded although the STUMP was queued). A served
// URL ends up not registered in that case, when the write itself fails, and
// when the mark keeps changing for addServeMaxAttempts passes.
//
// Concurrency: on Postgres, when the cap is on or serveLate is set,
// readMinedMark takes a SELECT ... FOR UPDATE on the parent `registrations`
// row, held to commit, so two concurrent Add calls for the same txid can't
// both observe count == max-1 and both succeed, and a subtree worker's
// mined-mark write cannot slip between the mark read and the URL insert of
// one transaction (it either waits for this commit, so its post-mark re-read
// sees the URL, or committed first, so the mark read sees it). On SQLite the database serializes writers globally (BEGIN IMMEDIATE in
// the driver), so the count-then-insert pair is already atomic without an
// explicit lock.
func (s *registrationStore) AddServingLate(txid, callbackURL, callbackToken string, serveLate func(storepkg.MinedMark) error) (bool, error) {
	var served *storepkg.MinedMark
	for attempt := 0; attempt < addServeMaxAttempts; attempt++ {
		late, toServe, stored, err := s.addOnce(txid, callbackURL, callbackToken, serveLate != nil, served)
		if err != nil {
			return false, err
		}
		if toServe == nil {
			return late || served != nil, nil
		}
		switch err := serveLate(*toServe); {
		case err == nil:
			served = toServe
		case !stored:
			return false, err
		default:
			// A failed repeat serve for a URL that is already stored is not
			// an error: the registration exists, and asking the caller to
			// retry would turn it into a re-watch that drops the mark. One
			// more pass, serving nothing, refreshes the URL's token as any
			// pass that finds the URL stored does.
			if _, _, _, err := s.addOnce(txid, callbackURL, callbackToken, false, served); err != nil {
				return false, err
			}
			return true, nil
		}
	}
	return false, fmt.Errorf("failed to add registration: mined mark kept changing over %d attempts", addServeMaxAttempts)
}

// addOnce is one AddServingLate transaction. It returns toServe != nil, with
// nothing written, when the row carries a mark the caller has not served yet
// (served is the mark it already served, if any) and canServe is set; the
// caller serves that mark and calls again. stored reports that the URL was
// already on the row then (a concurrent identical /watch stored it).
func (s *registrationStore) addOnce(txid, callbackURL, callbackToken string, canServe bool, served *storepkg.MinedMark) (late bool, toServe *storepkg.MinedMark, stored bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, nil, false, err
	}
	defer func() { _ = tx.Rollback() }()

	// Create the row, or re-arm it when this URL is already on it (see TTL on
	// AddServingLate) — never after a serve: a URL found stored then was put
	// there by a concurrent identical /watch while this call served the mark,
	// and the late registration keeps the post-mine TTL.
	//
	// On Postgres the DO UPDATE locks an existing row whether or not its WHERE
	// lets it change anything, and the lock is held to commit. That
	// serializes the whole Add with the sweeper, which locks the expired rows
	// it is about to delete (sweepTableBatch): a sweep that selected this row
	// first makes the insert wait, and once the row is gone it is inserted
	// afresh — no URL is stored under a parent the sweep then deletes.
	rearm := 0
	if served == nil {
		rearm = 1
	}
	insertReg := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
		"INSERT INTO registrations (txid) VALUES (%s) ON CONFLICT (txid) DO UPDATE SET expires_at = NULL "+
			"WHERE %s = 1 AND registrations.expires_at IS NOT NULL AND EXISTS "+
			"(SELECT 1 FROM registration_urls u WHERE u.txid = registrations.txid AND u.callback_url = %s)",
		s.d.placeholder(1), s.d.placeholder(2), s.d.placeholder(3),
	)
	if _, err := tx.ExecContext(ctx, insertReg, txid, rearm, callbackURL); err != nil {
		return false, nil, false, fmt.Errorf("insert registration: %w", err)
	}

	// The explicit parent-row lock (Postgres) is only needed for the cap's
	// count + insert and, when this call can serve, against the subtree
	// worker's mark write (see the concurrency note on AddServingLate). An
	// existing row is already locked by the upsert above; the FOR UPDATE
	// below matters for a row this transaction just created. Without it, an
	// insert that straddles a worker's mark write and post-mark re-read is
	// not folded by the worker either; with serving off it then needs
	// /reprocess, as before.
	mark, mined, markErr := s.readMinedMark(ctx, tx, txid, canServe || s.maxCallbacksPerTxID > 0)
	if markErr != nil {
		return false, nil, false, markErr
	}

	// The probe runs when the cap needs it or when the row is mined: a URL
	// that is already registered is not a late registration,
	// e.g. a subscriber watching its tx again after a reorg.
	if s.maxCallbacksPerTxID > 0 || mined {
		// With the cap on (or when this call can serve) the parent row is
		// already locked on Postgres (readMinedMark above), so the count +
		// insert below race safely against concurrent registrations for the
		// same txid.

		// Idempotency probe: if the URL is already registered, re-adding is
		// a no-op for the count check (regardless of the cap). The token is
		// still refreshed via the ON CONFLICT DO UPDATE in the INSERT below.
		probeQ := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
			"SELECT 1 FROM registration_urls WHERE txid = %s AND callback_url = %s",
			s.d.placeholder(1), s.d.placeholder(2),
		)
		var exists int
		switch err := tx.QueryRowContext(ctx, probeQ, txid, callbackURL).Scan(&exists); err {
		case nil:
			// This call already served a mark, a concurrent identical
			// /watch stored the URL, and the mark has changed since: serve
			// the current one too, so the caller learns it (see the
			// Aerospike store for when a mark changes).
			if mined && canServe && served != nil && !served.Same(mark) {
				return false, &mark, true, nil
			}
			// URL already present — refresh its token and commit. Without
			// this UPDATE a token rotation would never propagate.
			updateTokenQ := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
				"UPDATE registration_urls SET callback_token = %s WHERE txid = %s AND callback_url = %s",
				s.d.placeholder(1), s.d.placeholder(2), s.d.placeholder(3),
			)
			if _, updateErr := tx.ExecContext(ctx, updateTokenQ, callbackToken, txid, callbackURL); updateErr != nil {
				return false, nil, false, fmt.Errorf("refresh callback token: %w", updateErr)
			}
			if mined && served == nil {
				// A URL already on a mined row watching again is following its
				// tx after a reorg, so the mark may name an orphaned block.
				// Drop it; the next mine stamps a fresh one. Not after a serve:
				// then this call is the late registration, and a concurrent
				// identical /watch stored the URL first.
				clearQ := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
					"UPDATE registrations SET mined_block_hash = NULL, mined_block_height = NULL, mined_subtree_index = NULL, mined_path = NULL WHERE txid = %s",
					s.d.placeholder(1),
				)
				if _, clearErr := tx.ExecContext(ctx, clearQ, txid); clearErr != nil {
					return false, nil, false, fmt.Errorf("clear mined mark: %w", clearErr)
				}
			}
			return false, nil, false, tx.Commit()
		case sql.ErrNoRows:
			// fall through to count + insert
		default:
			return false, nil, false, fmt.Errorf("probe registration url: %w", err)
		}
	}

	if s.maxCallbacksPerTxID > 0 {
		countQ := fmt.Sprintf("SELECT COUNT(*) FROM registration_urls WHERE txid = %s", s.d.placeholder(1)) //nolint:gosec // placeholder from internal function
		var count int
		if err := tx.QueryRowContext(ctx, countQ, txid).Scan(&count); err != nil {
			return false, nil, false, fmt.Errorf("count registration urls: %w", err)
		}
		if count >= s.maxCallbacksPerTxID {
			return false, nil, false, storepkg.ErrMaxCallbacksPerTxIDExceeded
		}
	}

	// Cap-disabled / new-row path: upsert the (txid, callback_url) row,
	// refreshing callback_token on conflict so a token rotation lands.
	insertURL := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
		"INSERT INTO registration_urls (txid, callback_url, callback_token) VALUES (%s, %s, %s) "+
			"ON CONFLICT (txid, callback_url) DO UPDATE SET callback_token = EXCLUDED.callback_token",
		s.d.placeholder(1), s.d.placeholder(2), s.d.placeholder(3),
	)
	// Here the URL is new to the row, so a mark makes this a late
	// registration. Hand an unserved mark back to the caller, which serves it
	// outside this transaction (the deferred rollback discards nothing: a
	// marked row already existed) and calls again to insert.
	if mined && canServe && (served == nil || !served.Same(mark)) {
		return false, &mark, false, nil
	}
	if _, err := tx.ExecContext(ctx, insertURL, txid, callbackURL, callbackToken); err != nil {
		return false, nil, false, fmt.Errorf("insert registration url: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, nil, false, err
	}
	return mined, nil, false, nil
}

// readMinedMark reads the mined mark columns of a registrations row inside
// the caller's transaction. mined is false when the row has no mark. With
// lock set, Postgres locks the row for the rest of the transaction (see the
// concurrency note on AddServingLate); SQLite serializes writers globally, so
// no lock is needed there.
func (s *registrationStore) readMinedMark(ctx context.Context, tx *sql.Tx, txid string, lock bool) (storepkg.MinedMark, bool, error) {
	forUpdate := ""
	if lock && isPostgres(s.d) {
		forUpdate = " FOR UPDATE"
	}
	q := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
		"SELECT mined_block_hash, mined_block_height, mined_subtree_index, mined_path FROM registrations WHERE txid = %s%s",
		s.d.placeholder(1), forUpdate,
	)
	var (
		blockHash sql.NullString
		height    sql.NullInt64
		index     sql.NullInt64
		path      []byte
	)
	if err := tx.QueryRowContext(ctx, q, txid).Scan(&blockHash, &height, &index, &path); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return storepkg.MinedMark{}, false, nil
		}
		return storepkg.MinedMark{}, false, fmt.Errorf("read mined mark: %w", err)
	}
	if !blockHash.Valid || blockHash.String == "" || len(path) == 0 {
		return storepkg.MinedMark{}, false, nil
	}
	h := height.Int64
	if h < 0 {
		h = 0
	}
	return storepkg.MinedMark{
		BlockHash:    blockHash.String,
		BlockHeight:  uint64(h),
		SubtreeIndex: int(index.Int64),
		Path:         path,
	}, true, nil
}

func (s *registrationStore) Get(txid string) ([]storepkg.CallbackEntry, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	q := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
		"SELECT callback_url, callback_token FROM registration_urls WHERE txid = %s ORDER BY callback_url",
		s.d.placeholder(1),
	)
	rows, err := s.db.QueryContext(ctx, q, txid)
	if err != nil {
		return nil, err
	}
	defer ensureRowsClosed(rows)
	var out []storepkg.CallbackEntry
	for rows.Next() {
		var entry storepkg.CallbackEntry
		if err := rows.Scan(&entry.URL, &entry.Token); err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, rows.Err()
}

// batchParamChunkSize bounds how many txids we bind per query. The Postgres
// extended wire protocol caps bind parameters at 65535 per statement, and a
// single block subtree can carry 2^17+ txids (issue surfaced when a 131k-leaf
// subtree was DLQ'd with "extended protocol limited to 65535 parameters").
// 10000 leaves comfortable headroom and still amortizes round-trip cost.
const batchParamChunkSize = 10000

func (s *registrationStore) BatchGet(txids []string) (map[string][]storepkg.CallbackEntry, error) {
	if len(txids) == 0 {
		return map[string][]storepkg.CallbackEntry{}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	result := map[string][]storepkg.CallbackEntry{}
	for start := 0; start < len(txids); start += batchParamChunkSize {
		end := start + batchParamChunkSize
		if end > len(txids) {
			end = len(txids)
		}
		chunk := txids[start:end]

		placeholders := make([]string, len(chunk))
		args := make([]interface{}, len(chunk))
		for i, t := range chunk {
			placeholders[i] = s.d.placeholder(i + 1)
			args[i] = t
		}
		q := fmt.Sprintf(
			"SELECT txid, callback_url, callback_token FROM registration_urls WHERE txid IN (%s)",
			strings.Join(placeholders, ", "),
		)
		if err := s.batchGetChunk(ctx, q, args, result); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (s *registrationStore) batchGetChunk(ctx context.Context, q string, args []interface{}, result map[string][]storepkg.CallbackEntry) error {
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer ensureRowsClosed(rows)
	for rows.Next() {
		var txid string
		var entry storepkg.CallbackEntry
		if err := rows.Scan(&txid, &entry.URL, &entry.Token); err != nil {
			return err
		}
		result[txid] = append(result[txid], entry)
	}
	return rows.Err()
}

func (s *registrationStore) UpdateTTL(txid string, ttl time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	q := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
		"UPDATE registrations SET expires_at = %s WHERE txid = %s",
		s.d.intervalSeconds(int(ttl.Seconds())), s.d.placeholder(1),
	)
	_, err := s.db.ExecContext(ctx, q, txid)
	return err
}

func (s *registrationStore) BatchUpdateTTL(txids []string, ttl time.Duration) error {
	if len(txids) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	intervalExpr := s.d.intervalSeconds(int(ttl.Seconds()))
	for start := 0; start < len(txids); start += batchParamChunkSize {
		end := start + batchParamChunkSize
		if end > len(txids) {
			end = len(txids)
		}
		chunk := txids[start:end]

		placeholders := make([]string, len(chunk))
		args := make([]interface{}, len(chunk))
		for i, t := range chunk {
			placeholders[i] = s.d.placeholder(i + 1)
			args[i] = t
		}
		q := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
			"UPDATE registrations SET expires_at = %s WHERE txid IN (%s)",
			intervalExpr, strings.Join(placeholders, ", "),
		)
		if _, err := s.db.ExecContext(ctx, q, args...); err != nil {
			return err
		}
	}
	return nil
}

// markChunk bounds one BatchMarkMined statement. The derived table is a
// compound SELECT, which SQLite caps at 500 terms (SQLITE_MAX_COMPOUND_SELECT);
// five parameters per row also stays far below both drivers' bound-parameter
// limits.
const markChunk = 400

// BatchMarkMined sets the post-mine TTL and the mined mark on each txid's row.
// Rows are updated set-wise from a derived table, markChunk rows per
// statement, so a subtree with many registrants costs a handful of round
// trips rather than one per row. Each chunk is its own statement, so a
// failure leaves earlier chunks marked and later ones not; the caller treats
// the write as best-effort (see ProcessBlockSubtree), and a txid left
// unmarked falls back to the subscriber's own recovery.
func (s *registrationStore) BatchMarkMined(marks map[string]storepkg.MinedMark, ttl time.Duration) error {
	if len(marks) == 0 {
		return nil
	}
	txids := make([]string, 0, len(marks))
	for txid := range marks {
		txids = append(txids, txid)
	}
	sort.Strings(txids)
	for start := 0; start < len(txids); start += markChunk {
		end := min(start+markChunk, len(txids))
		if err := s.markChunk(txids[start:end], marks, ttl); err != nil {
			return err
		}
	}
	return nil
}

// markChunk runs one UPDATE ... FROM (SELECT ... UNION ALL SELECT ...) for the
// given txids. Column names come from the first SELECT; every row carries the
// Postgres casts so the derived table's types never depend on inference from
// an untyped parameter.
func (s *registrationStore) markChunk(txids []string, marks map[string]storepkg.MinedMark, ttl time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var rows strings.Builder
	args := make([]any, 0, len(txids)*5)
	for i, txid := range txids {
		m := marks[txid]
		n := i * 5
		if i > 0 {
			rows.WriteString(" UNION ALL ")
		}
		fmt.Fprintf(&rows, "SELECT %s AS txid, %s AS block_hash, %s AS block_height, %s AS subtree_index, %s AS path",
			s.d.typed(n+1, "text"), s.d.typed(n+2, "text"), s.d.typed(n+3, "bigint"), s.d.typed(n+4, "integer"), s.d.typed(n+5, "bytea"))
		args = append(args, txid, m.BlockHash, int64(m.BlockHeight), m.SubtreeIndex, m.Path) //nolint:gosec // block heights are far below the int64 range
	}
	q := fmt.Sprintf( //nolint:gosec // SQL built from internal placeholder functions, no user input
		"UPDATE registrations AS r SET expires_at = %s, mined_block_hash = v.block_hash, mined_block_height = v.block_height, "+
			"mined_subtree_index = v.subtree_index, mined_path = v.path FROM (%s) AS v WHERE r.txid = v.txid",
		s.d.intervalSeconds(int(ttl.Seconds())), rows.String(),
	)
	if _, err := s.db.ExecContext(ctx, q, args...); err != nil {
		return fmt.Errorf("write mined marks (%d rows): %w", len(txids), err)
	}
	return nil
}
