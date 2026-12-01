//go:build e2e_postgres

package e2e

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/bsv-blockchain/merkle-service/internal/config"
	"github.com/bsv-blockchain/merkle-service/internal/store"
	_ "github.com/bsv-blockchain/merkle-service/internal/store/sql" // register SQL backend
)

// startPostgres boots a disposable PostgreSQL container and returns a DSN the
// store package can use. Tests invoking this require Docker on the host.
func startPostgres(ctx context.Context, t *testing.T) (dsn string) {
	t.Helper()
	container, err := tcpostgres.Run(
		ctx,
		"postgres:16-alpine",
		tcpostgres.WithDatabase("merkle"),
		tcpostgres.WithUsername("merkle"),
		tcpostgres.WithPassword("merkle"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		if strings.Contains(err.Error(), "get provider") || strings.Contains(err.Error(), "Docker") {
			t.Skipf("Docker not available; skipping: %v", err)
		}
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Logf("terminate postgres: %v", err)
		}
	})

	dsn, err = container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}
	return dsn
}

// newSQLConfig returns a config.Config pointing at the given DSN with the SQL
// backend selected. BlobStore is in-memory (file:/// on a temp dir) so stump
// and subtree payload storage is isolated per test.
func newSQLConfig(t *testing.T, dsn string) *config.Config {
	t.Helper()
	return &config.Config{
		Store: config.StoreConfig{
			Backend: config.BackendSQL,
			SQL: config.StoreSQLConfig{
				Driver:          "postgres",
				DSN:             dsn,
				SweeperInterval: "200ms",
				MaxOpenConns:    10,
				MaxIdleConns:    2,
			},
		},
		BlobStore: config.BlobStoreConfig{
			URL: "file://" + t.TempDir(),
		},
		Subtree: config.SubtreeConfig{
			DAHOffset:      1,
			StumpDAHOffset: 6,
		},
		Callback: config.CallbackConfig{
			SeenThreshold: 3,
			DedupTTLSec:   3600,
		},
		Aerospike: config.AerospikeConfig{
			SubtreeCounterTTLSec:      600,
			CallbackAccumulatorTTLSec: 600,
		},
	}
}

func TestPostgres_RegistrySmoke(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL e2e in short mode")
	}
	ctx := context.Background()
	dsn := startPostgres(ctx, t)
	cfg := newSQLConfig(t, dsn)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	registry, err := store.NewFromConfig(ctx, cfg, logger)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })

	if registry.Health == nil || !registry.Health.Healthy() {
		t.Fatal("backend should be healthy right after migrations")
	}
}

func TestPostgres_RegistrationRoundTrip(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL e2e in short mode")
	}
	ctx := context.Background()
	dsn := startPostgres(ctx, t)
	cfg := newSQLConfig(t, dsn)

	reg1, err := store.NewFromConfig(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewFromConfig #1: %v", err)
	}

	// Register 100 txids, each with 2 URLs. Duplicates on every Add test idempotency.
	txids := make([]string, 100)
	for i := range txids {
		txids[i] = fmt.Sprintf("tx%064d", i)
		if err := reg1.Registration.Add(txids[i], "http://cb-one", ""); err != nil {
			t.Fatalf("Add: %v", err)
		}
		if err := reg1.Registration.Add(txids[i], "http://cb-two", ""); err != nil {
			t.Fatalf("Add: %v", err)
		}
		if err := reg1.Registration.Add(txids[i], "http://cb-one", ""); err != nil { // duplicate
			t.Fatalf("Add dup: %v", err)
		}
	}

	got, err := reg1.Registration.BatchGet(txids)
	if err != nil {
		t.Fatalf("BatchGet: %v", err)
	}
	if len(got) != len(txids) {
		t.Fatalf("BatchGet returned %d txids, want %d", len(got), len(txids))
	}
	for _, txid := range txids {
		urls := got[txid]
		if len(urls) != 2 {
			t.Fatalf("%s: urls=%v, want 2", txid, urls)
		}
	}

	// Close and reopen — durable state survives restart.
	if err := reg1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reg2, err := store.NewFromConfig(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewFromConfig #2 (reopen): %v", err)
	}
	t.Cleanup(func() { _ = reg2.Close() })

	got2, err := reg2.Registration.BatchGet(txids)
	if err != nil {
		t.Fatalf("BatchGet after reopen: %v", err)
	}
	for _, txid := range txids {
		urls := got2[txid]
		if len(urls) != 2 {
			t.Fatalf("after reopen, %s: urls=%v, want 2", txid, urls)
		}
	}
}

func TestPostgres_SeenCounterThreshold(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL e2e in short mode")
	}
	ctx := context.Background()
	dsn := startPostgres(ctx, t)
	cfg := newSQLConfig(t, dsn)

	registry, err := store.NewFromConfig(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })

	txid := "tx" + fmt.Sprintf("%064d", 1)

	firedCount := 0
	for i := 0; i < 6; i++ {
		res, err := registry.SeenCounter.Increment(txid, fmt.Sprintf("st-%d", i))
		if err != nil {
			t.Fatalf("Increment: %v", err)
		}
		if res.ThresholdReached {
			firedCount++
		}
	}
	if firedCount != 1 {
		t.Fatalf("ThresholdReached fired %d times, want exactly 1", firedCount)
	}
}

func TestPostgres_SubtreeCounterConcurrent(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL e2e in short mode")
	}
	ctx := context.Background()
	dsn := startPostgres(ctx, t)
	cfg := newSQLConfig(t, dsn)

	registry, err := store.NewFromConfig(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })

	const initial = 100
	blockHash := "block-001"
	if err := registry.SubtreeCounter.Init(blockHash, initial, nil); err != nil {
		t.Fatalf("Init: %v", err)
	}

	type outcome struct {
		val int
		err error
	}
	results := make(chan outcome, initial)
	for i := 0; i < initial; i++ {
		go func() {
			v, _, err := registry.SubtreeCounter.Decrement(blockHash)
			results <- outcome{v, err}
		}()
	}

	seen := map[int]bool{}
	for i := 0; i < initial; i++ {
		r := <-results
		if r.err != nil {
			t.Fatalf("Decrement: %v", r.err)
		}
		if seen[r.val] {
			t.Fatalf("duplicate decrement result %d", r.val)
		}
		seen[r.val] = true
	}
	for want := 0; want < initial; want++ {
		if !seen[want] {
			t.Fatalf("missing result %d", want)
		}
	}
}

func TestPostgres_CallbackDedupTTL(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL e2e in short mode")
	}
	ctx := context.Background()
	dsn := startPostgres(ctx, t)
	cfg := newSQLConfig(t, dsn)

	registry, err := store.NewFromConfig(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })

	// 1s TTL. The expiry filter inside Exists should observe it as gone after 2s.
	if err := registry.CallbackDedup.Record("tx-x", "u", "MINED", 1*time.Second); err != nil {
		t.Fatalf("Record: %v", err)
	}
	ok, err := registry.CallbackDedup.Exists("tx-x", "u", "MINED")
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("Exists=false immediately after Record")
	}
	time.Sleep(2 * time.Second)
	ok, err = registry.CallbackDedup.Exists("tx-x", "u", "MINED")
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("Exists=true after TTL elapsed")
	}

	// Sweeper runs every 200ms per our cfg — give it a window to physically delete.
	time.Sleep(500 * time.Millisecond)
	// No direct assertion on row count here (the Registry doesn't expose raw
	// db access); the sweeper test in internal/store/sql verifies physical
	// deletion at the row level.
}

func TestPostgres_AccumulatorReadAndDelete(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL e2e in short mode")
	}
	ctx := context.Background()
	dsn := startPostgres(ctx, t)
	cfg := newSQLConfig(t, dsn)

	registry, err := store.NewFromConfig(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })

	blockHash := "blk-accum"
	if err := registry.CallbackAccumulator.Append(blockHash, "http://u1", []string{"a", "b"}, 0, []byte{0x01}); err != nil {
		t.Fatal(err)
	}
	if err := registry.CallbackAccumulator.Append(blockHash, "http://u1", []string{"c"}, 1, []byte{0x02}); err != nil {
		t.Fatal(err)
	}
	if err := registry.CallbackAccumulator.Append(blockHash, "http://u2", []string{"d"}, 0, []byte{0x03}); err != nil {
		t.Fatal(err)
	}

	got, err := registry.CallbackAccumulator.ReadAndDelete(blockHash)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d URLs, want 2", len(got))
	}
	if len(got["http://u1"].Entries) != 2 {
		t.Fatalf("u1 entries = %d, want 2", len(got["http://u1"].Entries))
	}

	// Second call returns nil — entries were deleted.
	got2, err := registry.CallbackAccumulator.ReadAndDelete(blockHash)
	if err != nil {
		t.Fatal(err)
	}
	if got2 != nil {
		t.Fatalf("second ReadAndDelete should be nil, got %v", got2)
	}
}

// TestPostgres_MinedMark runs the late-registration SQL on Postgres: the
// chunked set-wise mark write with its $N::type casts, the mark read under
// FOR UPDATE racing a mark write and the per-txid cap, and a re-watch by a
// URL already on the row.
func TestPostgres_MinedMark(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping PostgreSQL e2e in short mode")
	}
	ctx := context.Background()
	cfg := newSQLConfig(t, startPostgres(ctx, t))
	cfg.Registry.MaxCallbacksPerTxID = 3
	registry, err := store.NewFromConfig(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	r := registry.Registration

	t.Run("chunked mark write and re-watch", func(t *testing.T) {
		const n = 1000 // more rows than one mark statement's chunk
		marks := make(map[string]store.MinedMark, n+1)
		for i := 0; i < n; i++ {
			txid := fmt.Sprintf("mk%062d", i)
			if err := r.Add(txid, "http://cb-one", ""); err != nil {
				t.Fatalf("Add: %v", err)
			}
			marks[txid] = store.MinedMark{
				BlockHash:    fmt.Sprintf("%064x", i),
				BlockHeight:  uint64(900000 + i),
				SubtreeIndex: i % 7,
				Path:         []byte{byte(i), byte(i >> 8), 0xff},
			}
		}
		unknown := fmt.Sprintf("uk%062d", 0)
		marks[unknown] = store.MinedMark{BlockHash: "x", Path: []byte{1}}
		if err := r.BatchMarkMined(marks, 30*time.Minute); err != nil {
			t.Fatalf("BatchMarkMined: %v", err)
		}
		for txid, want := range marks {
			if txid == unknown {
				continue
			}
			var got store.MinedMark
			mined, err := r.AddServingLate(txid, "http://cb-two", "tok", func(m store.MinedMark) error { got = m; return nil })
			if err != nil || !mined {
				t.Fatalf("%s new URL: mined %v, err %v; want true, nil", txid, mined, err)
			}
			if got.BlockHash != want.BlockHash || got.BlockHeight != want.BlockHeight ||
				got.SubtreeIndex != want.SubtreeIndex || !bytes.Equal(got.Path, want.Path) {
				t.Fatalf("%s mark = %+v, want %+v", txid, got, want)
			}
			if mined, err := r.AddServingLate(txid, "http://cb-one", "tok", nil); err != nil || mined {
				t.Fatalf("%s same URL again: mined %v, err %v; want false, nil", txid, mined, err)
			}
			if mined, err := r.AddServingLate(txid, "http://cb-three", "", nil); err != nil || mined {
				t.Fatalf("%s new URL after the re-watch: mined %v, err %v; want false (mark dropped), nil", txid, mined, err)
			}
		}
		if entries, err := r.Get(unknown); err != nil || len(entries) != 0 {
			t.Fatalf("unknown txid: %v, %v; BatchMarkMined must not create rows", entries, err)
		}
	})

	t.Run("failed serve stores nothing", func(t *testing.T) {
		txid := fmt.Sprintf("fs%062d", 0)
		if err := r.Add(txid, "http://cb-one", ""); err != nil {
			t.Fatalf("Add: %v", err)
		}
		if err := r.BatchMarkMined(map[string]store.MinedMark{txid: {BlockHash: "b", Path: []byte{1}}}, time.Hour); err != nil {
			t.Fatalf("BatchMarkMined: %v", err)
		}
		errPublish := errors.New("kafka unavailable")
		if _, err := r.AddServingLate(txid, "http://cb-late", "", func(store.MinedMark) error { return errPublish }); !errors.Is(err, errPublish) {
			t.Fatalf("failed serve: err %v; want the serve error", err)
		}
		if entries, err := r.Get(txid); err != nil || len(entries) != 1 {
			t.Fatalf("Get after a failed serve = %+v, %v; want only cb-one", entries, err)
		}
		if late, err := r.AddServingLate(txid, "http://cb-late", "", func(store.MinedMark) error { return nil }); err != nil || !late {
			t.Fatalf("retry: late %v, err %v; want true, nil", late, err)
		}
	})

	t.Run("mark write races a late watch", func(t *testing.T) {
		// Either the late /watch reads the mark, or the block path's re-read
		// after its mark write sees the new URL. Losing both is the bug the
		// row lock prevents.
		for i := 0; i < 300; i++ {
			txid := fmt.Sprintf("rc%062d", i)
			if err := r.Add(txid, "http://cb-one", ""); err != nil {
				t.Fatalf("Add: %v", err)
			}
			var (
				wg               sync.WaitGroup
				reread           []store.CallbackEntry
				lateMined        bool
				markErr, readErr error
				lateErr          error
			)
			start := make(chan struct{})
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				if markErr = r.BatchMarkMined(map[string]store.MinedMark{txid: {BlockHash: "b", Path: []byte{1}}}, time.Hour); markErr == nil {
					reread, readErr = r.Get(txid)
				}
			}()
			go func() {
				defer wg.Done()
				<-start
				// Odd rounds pass a serve callback, which moves the URL insert
				// into a second transaction after the mark was read; a late
				// registration then counts only if the callback really ran.
				if i%2 == 0 {
					lateMined, lateErr = r.AddServingLate(txid, "http://cb-late", "", nil)
					return
				}
				served := false
				_, lateErr = r.AddServingLate(txid, "http://cb-late", "", func(store.MinedMark) error { served = true; return nil })
				lateMined = served
			}()
			close(start)
			wg.Wait()
			if markErr != nil || readErr != nil || lateErr != nil {
				t.Fatalf("errors: mark %v, re-read %v, late %v", markErr, readErr, lateErr)
			}
			seen := false
			for _, e := range reread {
				seen = seen || e.URL == "http://cb-late"
			}
			if !lateMined && !seen {
				t.Fatalf("%s: the late URL was neither served from the mark nor seen by the re-read", txid)
			}
		}
	})

	t.Run("serve runs outside the row lock", func(t *testing.T) {
		// While a late registration's serve (the API's Kafka publish) is in
		// progress, the block path can stamp the same row and another
		// subscriber can register; afterwards the late URL is stored.
		txid := fmt.Sprintf("sl%062d", 0)
		mark := store.MinedMark{BlockHash: "b", Path: []byte{1}}
		if err := r.Add(txid, "http://cb-one", ""); err != nil {
			t.Fatalf("Add: %v", err)
		}
		if err := r.BatchMarkMined(map[string]store.MinedMark{txid: mark}, time.Hour); err != nil {
			t.Fatalf("BatchMarkMined: %v", err)
		}
		serving, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			late, err := r.AddServingLate(txid, "http://cb-late", "", func(store.MinedMark) error {
				close(serving)
				<-release
				return nil
			})
			if err == nil && !late {
				err = errors.New("not reported late")
			}
			done <- err
		}()
		<-serving
		other := make(chan error, 2)
		go func() { other <- r.Add(txid, "http://cb-two", "") }()
		go func() { other <- r.BatchMarkMined(map[string]store.MinedMark{txid: mark}, time.Hour) }()
		for i := 0; i < 2; i++ {
			select {
			case err := <-other:
				if err != nil {
					t.Fatalf("write during the serve: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("a write for the txid blocked while the late registration was being served")
			}
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatalf("AddServingLate: %v", err)
		}
		if entries, err := r.Get(txid); err != nil || len(entries) != 3 {
			t.Fatalf("Get = %+v, %v; want cb-one, cb-two and cb-late", entries, err)
		}
	})

	t.Run("cap holds under concurrent adds", func(t *testing.T) {
		for i := 0; i < 50; i++ {
			txid := fmt.Sprintf("cp%062d", i)
			var wg sync.WaitGroup
			errs := make([]error, 10)
			for j := range errs {
				wg.Add(1)
				go func(j int) {
					defer wg.Done()
					_, errs[j] = r.AddServingLate(txid, fmt.Sprintf("http://cb-%d", j), "", nil)
				}(j)
			}
			wg.Wait()
			ok := 0
			for _, err := range errs {
				switch {
				case err == nil:
					ok++
				case !errors.Is(err, store.ErrMaxCallbacksPerTxIDExceeded):
					t.Fatalf("Add: %v", err)
				}
			}
			entries, err := r.Get(txid)
			if err != nil || ok != 3 || len(entries) != 3 {
				t.Fatalf("%s: %d adds succeeded, %d URLs stored (err %v); want 3 and 3", txid, ok, len(entries), err)
			}
		}
	})
}
