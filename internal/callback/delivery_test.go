package callback

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/merkle-service/internal/config"
	"github.com/bsv-blockchain/merkle-service/internal/kafka"
	"github.com/bsv-blockchain/merkle-service/internal/logfields"
	"github.com/bsv-blockchain/merkle-service/internal/metrics"
	"github.com/bsv-blockchain/merkle-service/internal/store"
)

const testBlockHash = "blockhash"

// capturedMessage records a single (key, value) pair published through the
// mock producer, replacing the old sarama.ProducerMessage capture.
type capturedMessage struct {
	Key   string
	Value []byte
}

// mockSyncProducer implements kafka.Publisher for testing.
type mockSyncProducer struct {
	mu       sync.Mutex
	messages []capturedMessage
	// failNext, when > 0, makes the next N Produce calls fail with sendErr.
	// Test-only knob for asserting the durability contract on publish failure.
	failNext int
	sendErr  error
}

func (m *mockSyncProducer) Produce(_ context.Context, key string, value []byte) (partition int32, offset int64, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failNext > 0 {
		m.failNext--
		err := m.sendErr
		if err == nil {
			err = errMockSendFailure
		}
		return 0, 0, err
	}
	m.messages = append(m.messages, capturedMessage{Key: key, Value: value})
	return 0, int64(len(m.messages)), nil
}

func (m *mockSyncProducer) Close() error { return nil }

func (m *mockSyncProducer) getMessages() []capturedMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]capturedMessage, len(m.messages))
	copy(result, m.messages)
	return result
}

// errMockSendFailure is the default error returned by mockSyncProducer when
// failNext is set and sendErr is nil — expressive enough for tests that just
// want to assert the durability contract without crafting a custom error.
var errMockSendFailure = mockSendError("mock send failure")

type mockSendError string

func (e mockSendError) Error() string { return string(e) }

// decodePublishedCallbackMessage extracts the CallbackTopicMessage from a captured message.
func decodePublishedCallbackMessage(t *testing.T, pm capturedMessage) *kafka.CallbackTopicMessage {
	t.Helper()
	msg, err := kafka.DecodeCallbackTopicMessage(pm.Value)
	if err != nil {
		t.Fatalf("failed to decode callback message from producer: %v", err)
	}
	return msg
}

// newTestDeliveryService creates a DeliveryService wired with mock producers and a custom HTTP client.
// The returned tuple is (service, retryProducer mock, dlqProducer mock).
func newTestDeliveryService(t *testing.T, cfg *config.Config, httpClient *http.Client) (*DeliveryService, *mockSyncProducer, *mockSyncProducer) {
	ds, retry, dlq, _ := newTestDeliveryServiceWithStumps(t, cfg, httpClient)
	return ds, retry, dlq
}

// newTestDeliveryServiceWithStumps returns a DeliveryService plus two
// mockSyncProducers (retry, dlq) and a StumpStore. The retry producer is the
// one used by handleMessage to republish not-yet-delivered messages back to
// the callback topic — it is the durable side-effect that has to succeed
// before handleMessage returns nil.
func newTestDeliveryServiceWithStumps(t *testing.T, cfg *config.Config, httpClient *http.Client) (*DeliveryService, *mockSyncProducer, *mockSyncProducer, store.StumpStore) {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	mockRetryProducer := &mockSyncProducer{}
	mockDLQProducer := &mockSyncProducer{}
	stumpStore := store.NewStumpStore(store.NewMemoryBlobStore(), 0, logger)

	ds := &DeliveryService{
		cfg:         cfg,
		httpClient:  httpClient,
		dlqProducer: kafka.NewTestProducer(mockDLQProducer, cfg.Kafka.CallbackDLQTopic, logger),
		// Keyed by SOURCE topic, mirroring Init. Messages built by
		// encodeConsumerMessage carry no Topic, which retryProducerFor resolves
		// to this 'callback' entry — the pre-split behavior every existing test
		// asserts against.
		retryProducers: map[string]*kafka.Producer{
			cfg.Kafka.CallbackTopic: kafka.NewTestProducer(mockRetryProducer, cfg.Kafka.CallbackTopic, logger),
		},
		stumpStore: stumpStore,
	}
	ds.InitBase("callback-delivery-test")
	ds.Logger = logger

	return ds, mockRetryProducer, mockDLQProducer, stumpStore
}

// defaultTestConfig returns a config suitable for testing.
func defaultTestConfig() *config.Config {
	return &config.Config{
		Kafka: config.KafkaConfig{
			CallbackTopic:    "callback-test",
			CallbackDLQTopic: "callback-dlq-test",
		},
		Callback: config.CallbackConfig{
			MaxRetries:     3,
			BackoffBaseSec: 10,
			TimeoutSec:     5,
		},
	}
}

func TestDeliverCallback_StumpSuccess(t *testing.T) {
	var receivedBody []byte
	var receivedContentType string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedContentType = r.Header.Get("Content-Type")
		var err error
		receivedBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("failed to read request body: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, _, _, stumpStore := newTestDeliveryServiceWithStumps(t, cfg, server.Client())

	stumpData := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	stumpRef, err := stumpStore.Put(stumpData, 0)
	if err != nil {
		t.Fatalf("failed to put stump: %v", err)
	}
	msg := &kafka.CallbackTopicMessage{
		CallbackURL:  server.URL + "/callback",
		Type:         kafka.CallbackStump,
		BlockHash:    "blockhash456",
		SubtreeIndex: 3,
		StumpRef:     stumpRef,
	}

	if err := ds.deliverCallback(context.Background(), msg); err != nil {
		t.Fatalf("expected successful delivery, got error: %v", err)
	}

	if receivedContentType != "application/json" {
		t.Errorf("expected Content-Type application/json, got %q", receivedContentType)
	}

	var payload callbackPayload
	if err := json.Unmarshal(receivedBody, &payload); err != nil {
		t.Fatalf("failed to unmarshal received payload: %v", err)
	}

	if payload.TxID != "" {
		t.Errorf("expected empty txid, got %q", payload.TxID)
	}
	if payload.Type != "STUMP" {
		t.Errorf("expected type 'STUMP', got %q", payload.Type)
	}
	if payload.BlockHash != "blockhash456" {
		t.Errorf("expected blockHash 'blockhash456', got %q", payload.BlockHash)
	}
	if payload.SubtreeIndex != 3 {
		t.Errorf("expected subtreeIndex 3, got %d", payload.SubtreeIndex)
	}

	expectedStump := hex.EncodeToString(stumpData)
	if payload.Stump != expectedStump {
		t.Errorf("expected stump %q, got %q", expectedStump, payload.Stump)
	}
}

func TestDeliverCallback_SeenOnNetwork(t *testing.T) {
	var receivedBody []byte

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var err error
		receivedBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("failed to read request body: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

	msg := &kafka.CallbackTopicMessage{
		CallbackURL: server.URL + "/callback",
		Type:        kafka.CallbackSeenOnNetwork,
		TxIDs:       []string{"tx-1", "tx-2", "tx-3"},
	}

	err := ds.deliverCallback(context.Background(), msg)
	if err != nil {
		t.Fatalf("expected successful delivery, got error: %v", err)
	}

	var payload callbackPayload
	if err := json.Unmarshal(receivedBody, &payload); err != nil {
		t.Fatalf("failed to unmarshal received payload: %v", err)
	}

	if payload.Stump != "" {
		t.Errorf("expected empty stump for SEEN_ON_NETWORK, got %q", payload.Stump)
	}
	if payload.Type != "SEEN_ON_NETWORK" {
		t.Errorf("expected type 'SEEN_ON_NETWORK', got %q", payload.Type)
	}
	if len(payload.TxIDs) != 3 {
		t.Errorf("expected 3 txids, got %d", len(payload.TxIDs))
	}
	if payload.TxID != "" {
		t.Errorf("expected empty scalar txid, got %q", payload.TxID)
	}
}

func TestDeliverCallback_Non2xxReturnsError(t *testing.T) {
	statusCodes := []int{
		http.StatusBadRequest,
		http.StatusInternalServerError,
		http.StatusServiceUnavailable,
		http.StatusForbidden,
	}

	for _, code := range statusCodes {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(code)
			}))
			defer server.Close()

			cfg := defaultTestConfig()
			ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

			msg := &kafka.CallbackTopicMessage{
				CallbackURL:  server.URL + "/callback",
				Type:         kafka.CallbackStump,
				BlockHash:    testBlockHash,
				SubtreeIndex: 1,
			}

			err := ds.deliverCallback(context.Background(), msg)
			if err == nil {
				t.Fatalf("expected error for status code %d, got nil", code)
			}
		})
	}
}

func TestDeliverCallback_2xxStatusesSucceed(t *testing.T) {
	statusCodes := []int{200, 201, 202, 204}

	for _, code := range statusCodes {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(code)
			}))
			defer server.Close()

			cfg := defaultTestConfig()
			ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

			msg := &kafka.CallbackTopicMessage{
				CallbackURL:  server.URL + "/callback",
				Type:         kafka.CallbackStump,
				BlockHash:    testBlockHash,
				SubtreeIndex: 1,
			}

			err := ds.deliverCallback(context.Background(), msg)
			if err != nil {
				t.Fatalf("expected success for status code %d, got error: %v", code, err)
			}
		})
	}
}

// TestDeliverCallback_NonRetryable4xxIsPermanent verifies that 4xx
// responses other than 408/429 are wrapped in errPermanentDelivery so a
// misconfigured arcade (wrong URL, missing/invalid auth token) drops to
// DLQ on the first failure instead of burning the full retry budget on
// every block.
func TestDeliverCallback_NonRetryable4xxIsPermanent(t *testing.T) {
	statusCodes := []int{
		http.StatusBadRequest,       // 400
		http.StatusUnauthorized,     // 401
		http.StatusForbidden,        // 403
		http.StatusNotFound,         // 404
		http.StatusMethodNotAllowed, // 405
		http.StatusGone,             // 410
		http.StatusUnsupportedMediaType,
		http.StatusUnprocessableEntity,
	}

	for _, code := range statusCodes {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(code)
			}))
			defer server.Close()

			cfg := defaultTestConfig()
			ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

			msg := &kafka.CallbackTopicMessage{
				CallbackURL:  server.URL + "/callback",
				Type:         kafka.CallbackStump,
				BlockHash:    testBlockHash,
				SubtreeIndex: 1,
			}

			err := ds.deliverCallback(context.Background(), msg)
			if err == nil {
				t.Fatalf("expected error for status %d", code)
			}
			if !isPermanentDeliveryError(err) {
				t.Fatalf("expected permanent delivery error for status %d, got: %v", code, err)
			}
		})
	}
}

// TestDeliverCallback_RetryableStatusesNotPermanent verifies that 408,
// 429, and 5xx remain retryable — they are explicit "try again later"
// signals (408/429) or server-side transient failures (5xx).
func TestDeliverCallback_RetryableStatusesNotPermanent(t *testing.T) {
	statusCodes := []int{
		http.StatusRequestTimeout,      // 408
		http.StatusTooManyRequests,     // 429
		http.StatusInternalServerError, // 500
		http.StatusBadGateway,          // 502
		http.StatusServiceUnavailable,  // 503
		http.StatusGatewayTimeout,      // 504
	}

	for _, code := range statusCodes {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(code)
			}))
			defer server.Close()

			cfg := defaultTestConfig()
			ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

			msg := &kafka.CallbackTopicMessage{
				CallbackURL:  server.URL + "/callback",
				Type:         kafka.CallbackStump,
				BlockHash:    testBlockHash,
				SubtreeIndex: 1,
			}

			err := ds.deliverCallback(context.Background(), msg)
			if err == nil {
				t.Fatalf("expected error for status %d", code)
			}
			if isPermanentDeliveryError(err) {
				t.Fatalf("status %d should remain retryable, but was marked permanent: %v",
					code, err)
			}
		})
	}
}

// TestDeliverCallback_BlockProcessedEnrichmentInPayload verifies the new
// BLOCK_PROCESSED enrichment fields (merkle root, subtree count, subtree
// hashes, coinbase BUMP) are serialized into the outbound HTTP JSON body with
// the exact keys arcade reads.
func TestDeliverCallback_BlockProcessedEnrichmentInPayload(t *testing.T) {
	var gotBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

	subtreeCount := 16
	msg := &kafka.CallbackTopicMessage{
		CallbackURL:   server.URL + "/callback",
		Type:          kafka.CallbackBlockProcessed,
		BlockHash:     testBlockHash,
		MerkleRoot:    "aabbccdd",
		SubtreeCount:  &subtreeCount,
		SubtreeHashes: []string{"deadbeef", "feedface"},
		CoinbaseBUMP:  "0102030405",
	}

	if err := ds.deliverCallback(context.Background(), msg); err != nil {
		t.Fatalf("deliverCallback returned error: %v", err)
	}

	var payload struct {
		Type          string   `json:"type"`
		BlockHash     string   `json:"blockHash"`
		MerkleRoot    string   `json:"merkleRoot"`
		SubtreeCount  int      `json:"subtreeCount"`
		SubtreeHashes []string `json:"subtreeHashes"`
		CoinbaseBUMP  string   `json:"coinbaseBump"`
	}
	if err := json.Unmarshal(gotBody, &payload); err != nil {
		t.Fatalf("decode body: %v\nraw: %s", err, gotBody)
	}
	if payload.MerkleRoot != "aabbccdd" {
		t.Errorf("merkleRoot = %q, want aabbccdd", payload.MerkleRoot)
	}
	if payload.SubtreeCount != 16 {
		t.Errorf("subtreeCount = %d, want 16", payload.SubtreeCount)
	}
	if len(payload.SubtreeHashes) != 2 || payload.SubtreeHashes[1] != "feedface" {
		t.Errorf("subtreeHashes = %v", payload.SubtreeHashes)
	}
	if payload.CoinbaseBUMP != "0102030405" {
		t.Errorf("coinbaseBump = %q", payload.CoinbaseBUMP)
	}
}

// TestProcessDelivery_NonRetryable4xxRoutesStraightToDLQ verifies the
// integration: a 401 response causes processDelivery to bypass the retry
// budget and publish directly to DLQ, even though MaxRetries=5 is set.
func TestProcessDelivery_NonRetryable4xxRoutesStraightToDLQ(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	cfg.Callback.MaxRetries = 5 // plenty of retry budget — should not be used
	ds, retryMock, dlqMock := newTestDeliveryService(t, cfg, server.Client())

	msg := &kafka.CallbackTopicMessage{
		CallbackURL:  server.URL + "/callback",
		Type:         kafka.CallbackBlockProcessed,
		BlockHash:    testBlockHash,
		SubtreeIndex: 0,
	}

	if err := ds.processDelivery(context.Background(), "", msg); err != nil {
		t.Fatalf("processDelivery returned error: %v", err)
	}

	if got := len(retryMock.getMessages()); got != 0 {
		t.Errorf("non-retryable 4xx must not republish for retry, got %d retry messages", got)
	}
	if got := len(dlqMock.getMessages()); got != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", got)
	}
}

// TestProcessDelivery_RetriesViaKafkaRepublish asserts that an HTTP failure
// with retries available causes the message to be republished to the
// callback topic (the durable side-effect) before processDelivery returns
// nil. The original behavior parked retries in a time.AfterFunc — that's
// what F-021 is fixing.
func TestProcessDelivery_RetriesViaKafkaRepublish(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, retryMock, _ := newTestDeliveryService(t, cfg, server.Client())

	msg := &kafka.CallbackTopicMessage{
		CallbackURL:  server.URL + "/callback",
		Type:         kafka.CallbackStump,
		BlockHash:    testBlockHash,
		SubtreeIndex: 1,
		RetryCount:   0,
	}

	retriedBefore := callbackCount(metrics.OutcomeRetryScheduled)
	if err := ds.processDelivery(context.Background(), "", msg); err != nil {
		t.Fatalf("processDelivery returned error: %v", err)
	}

	retryMsgs := retryMock.getMessages()
	if len(retryMsgs) != 1 {
		t.Fatalf("expected 1 retry republish, got %d", len(retryMsgs))
	}
	republished := decodePublishedCallbackMessage(t, retryMsgs[0])
	if republished.RetryCount != 1 {
		t.Errorf("expected republished RetryCount=1, got %d", republished.RetryCount)
	}
	if republished.NextRetryAt.IsZero() {
		t.Error("expected republished NextRetryAt to be set")
	}
	if delta := callbackCount(metrics.OutcomeRetryScheduled) - retriedBefore; delta != 1 {
		t.Errorf("expected retry counter delta=1, got %d", delta)
	}
}

// TestProcessDelivery_RetryRepublishFailureSurfacesError ensures that when
// the durable side-effect (retry republish) fails, processDelivery returns a
// non-nil error so the caller (handleMessage → consumer-group loop) leaves
// the Kafka offset uncommitted. This is the core F-021 contract.
func TestProcessDelivery_RetryRepublishFailureSurfacesError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, retryMock, _ := newTestDeliveryService(t, cfg, server.Client())
	retryMock.failNext = 1 // first retry republish fails

	msg := &kafka.CallbackTopicMessage{
		CallbackURL:  server.URL + "/callback",
		Type:         kafka.CallbackStump,
		BlockHash:    testBlockHash,
		SubtreeIndex: 1,
	}

	before := callbackCount(metrics.OutcomeRetryScheduled)
	err := ds.processDelivery(context.Background(), "", msg)
	if err == nil {
		t.Fatal("expected error from processDelivery when retry republish fails")
	}
	if got := len(retryMock.getMessages()); got != 0 {
		t.Errorf("expected 0 retry messages captured (mock failed), got %d", got)
	}
	if delta := callbackCount(metrics.OutcomeRetryScheduled) - before; delta != 0 {
		t.Errorf("expected retry counter delta=0 when republish fails, got %d", delta)
	}
}

func TestProcessDelivery_PublishesToDLQAfterMaxRetries(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	cfg.Callback.MaxRetries = 3
	ds, retryMock, dlqMock := newTestDeliveryService(t, cfg, server.Client())

	msg := &kafka.CallbackTopicMessage{
		CallbackURL:  server.URL + "/callback",
		Type:         kafka.CallbackStump,
		BlockHash:    testBlockHash,
		SubtreeIndex: 1,
		RetryCount:   3, // Already at max retries.
	}

	before := callbackCount(metrics.OutcomeDLQ)
	if err := ds.processDelivery(context.Background(), "", msg); err != nil {
		t.Fatalf("processDelivery returned error: %v", err)
	}

	retryMsgs := retryMock.getMessages()
	if len(retryMsgs) != 0 {
		t.Errorf("expected 0 retry messages after max retries, got %d", len(retryMsgs))
	}

	dlqMsgs := dlqMock.getMessages()
	if len(dlqMsgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(dlqMsgs))
	}
	if delta := callbackCount(metrics.OutcomeDLQ) - before; delta != 1 {
		t.Errorf("expected DLQ counter delta=1, got %d", delta)
	}
}

// TestProcessDelivery_DLQPublishFailureSurfacesError asserts that when the
// DLQ publish exhausts its in-call retries, processDelivery returns a
// non-nil error so the offset stays put — preferring redelivery on next
// session over silent loss.
func TestProcessDelivery_DLQPublishFailureSurfacesError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	cfg.Callback.MaxRetries = 0 // any failure goes straight to DLQ
	ds, _, dlqMock := newTestDeliveryService(t, cfg, server.Client())
	dlqMock.failNext = 100 // fail every DLQ attempt within the in-call retry budget

	msg := &kafka.CallbackTopicMessage{
		CallbackURL:  server.URL + "/callback",
		Type:         kafka.CallbackStump,
		BlockHash:    testBlockHash,
		SubtreeIndex: 1,
	}

	before := callbackCount(metrics.OutcomeDLQ)
	start := time.Now()
	err := ds.processDelivery(context.Background(), "", msg)
	if err == nil {
		t.Fatal("expected error from processDelivery when DLQ publish fails")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("DLQ retries took too long: %v", elapsed)
	}
	if delta := callbackCount(metrics.OutcomeDLQ) - before; delta != 0 {
		t.Errorf("expected DLQ counter delta=0 when DLQ publish never succeeded, got %d", delta)
	}
}

// TestProcessDelivery_MissingStumpBlobGoesStraightToDLQ asserts that when a
// STUMP message's StumpRef resolves to no blob (e.g. pruned past DAH), the
// delivery is marked permanent and routed to the DLQ without consuming the
// retry budget — retrying cannot recover a missing blob.
func TestProcessDelivery_MissingStumpBlobGoesStraightToDLQ(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("callback URL should never be hit when STUMP blob is missing")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, retryMock, dlqMock, _ := newTestDeliveryServiceWithStumps(t, cfg, server.Client())

	msg := &kafka.CallbackTopicMessage{
		CallbackURL:  server.URL + "/callback",
		Type:         kafka.CallbackStump,
		BlockHash:    "blockhash-missing",
		SubtreeIndex: 7,
		StumpRef:     "ref-that-was-never-stored",
		RetryCount:   0,
	}

	before := callbackCount(metrics.OutcomeDLQ)
	if err := ds.processDelivery(context.Background(), "", msg); err != nil {
		t.Fatalf("processDelivery returned error: %v", err)
	}

	if got := len(retryMock.getMessages()); got != 0 {
		t.Errorf("expected 0 retry messages for missing blob, got %d", got)
	}
	dlqMsgs := dlqMock.getMessages()
	if len(dlqMsgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(dlqMsgs))
	}
	if delta := callbackCount(metrics.OutcomeDLQ) - before; delta != 1 {
		t.Errorf("expected DLQ counter delta=1, got %d", delta)
	}
}

func TestProcessDelivery_SuccessIncrementsCounter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

	msg := &kafka.CallbackTopicMessage{
		CallbackURL: server.URL + "/callback",
		Type:        kafka.CallbackSeenOnNetwork,
		TxID:        "tx-counter",
	}

	before := callbackCount(metrics.OutcomeDelivered)
	if err := ds.processDelivery(context.Background(), "", msg); err != nil {
		t.Fatalf("processDelivery returned error: %v", err)
	}

	if delta := callbackCount(metrics.OutcomeDelivered) - before; delta != 1 {
		t.Errorf("expected delivered counter delta=1, got %d", delta)
	}
}

func TestProcessDelivery_DedupSkipsDuplicate(t *testing.T) {
	var requestCount atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, _, _ := newTestDeliveryService(t, cfg, server.Client())
	ds.dedupStore = &mockDedupStore{exists: true}

	msg := &kafka.CallbackTopicMessage{
		CallbackURL:  server.URL + "/callback",
		Type:         kafka.CallbackStump,
		BlockHash:    testBlockHash,
		SubtreeIndex: 3,
	}

	before := callbackCount(metrics.OutcomeDedupHit)
	if err := ds.processDelivery(context.Background(), "", msg); err != nil {
		t.Fatalf("processDelivery returned error: %v", err)
	}

	if requestCount.Load() != 0 {
		t.Errorf("expected no HTTP requests for dedup hit, got %d", requestCount.Load())
	}
	if delta := callbackCount(metrics.OutcomeDedupHit) - before; delta != 1 {
		t.Errorf("expected dedup_hit counter delta=1, got %d", delta)
	}
}

// TestProcessDelivery_DedupSkipLogsInfo pins issue #122 mitigation: the
// per-message dedup-skip log is at INFO level (not DEBUG) so production
// operators can grep by callback_url and immediately see when a
// subscriber's deliveries are being silently suppressed. Includes the
// structured fields needed for diagnosis: block_hash, callback_url,
// type, subtree_index, dedupKey.
func TestProcessDelivery_DedupSkipLogsInfo(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg := defaultTestConfig()
	ds, _, _ := newTestDeliveryService(t, cfg, server.Client())
	ds.Logger = logger
	ds.dedupStore = &mockDedupStore{exists: true}

	msg := &kafka.CallbackTopicMessage{
		CallbackURL:  "https://subscriber.example/cb",
		Type:         kafka.CallbackBlockProcessed,
		BlockHash:    "blockhash-xyz",
		SubtreeIndex: 0,
	}

	if err := ds.processDelivery(context.Background(), "", msg); err != nil {
		t.Fatalf("processDelivery returned error: %v", err)
	}

	out := buf.String()
	if out == "" {
		t.Fatalf("expected an info log entry for dedup skip; got nothing")
	}

	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry); err != nil {
		t.Fatalf("decode log entry: %v\nraw: %s", err, out)
	}
	if entry["level"] != "INFO" {
		t.Errorf("expected level=INFO, got %v", entry["level"])
	}
	if entry["msg"] != "skipping duplicate callback delivery" {
		t.Errorf("unexpected msg: %v", entry["msg"])
	}
	if entry[logfields.KeyCallbackURL] != "https://subscriber.example/cb" {
		t.Errorf("missing/wrong %s: %v", logfields.KeyCallbackURL, entry[logfields.KeyCallbackURL])
	}
	if entry[logfields.KeyBlockHash] != "blockhash-xyz" {
		t.Errorf("missing/wrong %s: %v", logfields.KeyBlockHash, entry[logfields.KeyBlockHash])
	}
	if entry["type"] != "BLOCK_PROCESSED" {
		t.Errorf("missing/wrong type: %v", entry["type"])
	}
	if _, ok := entry["dedupKey"]; !ok {
		t.Errorf("missing dedupKey field")
	}
}

// TestProcessDelivery_BypassDedupForcesReDelivery pins issue #208: a
// /reprocess-originated callback (BypassDedup=true) must be delivered even
// when the dedup set already holds its key — otherwise a post-reorg re-run
// is silently suppressed and arcade never rebuilds the block's BUMP. A normal
// duplicate (BypassDedup=false) with the same key present must still be
// skipped. The forced delivery must also re-record the key so subsequent
// normal duplicates stay suppressed.
func TestProcessDelivery_BypassDedupForcesReDelivery(t *testing.T) {
	var requestCount atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requestCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()

	// Baseline: a normal duplicate (dedup key present) is still skipped — no
	// HTTP request, no new record.
	dsNormal, _, _ := newTestDeliveryService(t, cfg, server.Client())
	normalStore := &mockDedupStore{exists: true}
	dsNormal.dedupStore = normalStore
	normalMsg := &kafka.CallbackTopicMessage{
		CallbackURL: server.URL + "/callback",
		Type:        kafka.CallbackBlockProcessed,
		BlockHash:   testBlockHash,
	}
	if err := dsNormal.processDelivery(context.Background(), "", normalMsg); err != nil {
		t.Fatalf("processDelivery (normal) returned error: %v", err)
	}
	if got := requestCount.Load(); got != 0 {
		t.Fatalf("normal duplicate: expected 0 HTTP requests (skipped), got %d", got)
	}
	if normalStore.recordCalls != 0 {
		t.Errorf("normal duplicate: expected 0 Record calls, got %d", normalStore.recordCalls)
	}

	// Reprocess: same key present, but BypassDedup=true forces delivery and
	// still records the key on success.
	dsForce, _, _ := newTestDeliveryService(t, cfg, server.Client())
	forceStore := &mockDedupStore{exists: true}
	dsForce.dedupStore = forceStore
	forceMsg := &kafka.CallbackTopicMessage{
		CallbackURL: server.URL + "/callback",
		Type:        kafka.CallbackBlockProcessed,
		BlockHash:   testBlockHash,
		BypassDedup: true,
	}
	before := callbackCount(metrics.OutcomeDelivered)
	if err := dsForce.processDelivery(context.Background(), "", forceMsg); err != nil {
		t.Fatalf("processDelivery (bypass) returned error: %v", err)
	}
	if got := requestCount.Load(); got != 1 {
		t.Fatalf("reprocess: expected 1 HTTP request (forced delivery), got %d", got)
	}
	if delta := callbackCount(metrics.OutcomeDelivered) - before; delta != 1 {
		t.Errorf("reprocess: expected delivered counter delta=1, got %d", delta)
	}
	if forceStore.recordCalls != 1 {
		t.Errorf("reprocess: expected the forced delivery to re-record the dedup key (1 Record call), got %d", forceStore.recordCalls)
	}
}

func TestBuildIdempotencyKey(t *testing.T) {
	tests := []struct {
		name     string
		msg      *kafka.CallbackTopicMessage
		expected string
	}{
		{
			name: "BLOCK_PROCESSED uses blockHash",
			msg: &kafka.CallbackTopicMessage{
				Type:      kafka.CallbackBlockProcessed,
				BlockHash: "blockhash123",
			},
			expected: "blockhash123:BLOCK_PROCESSED",
		},
		{
			name: "STUMP uses blockHash and subtreeIndex",
			msg: &kafka.CallbackTopicMessage{
				Type:         kafka.CallbackStump,
				BlockHash:    testBlockHash,
				SubtreeIndex: 3,
			},
			expected: "blockhash:3:STUMP",
		},
		{
			name: "STUMP with a registrant set hash is scoped to that set",
			msg: &kafka.CallbackTopicMessage{
				Type:         kafka.CallbackStump,
				BlockHash:    testBlockHash,
				SubtreeIndex: 3,
				TxIDSetHash:  "abcd",
			},
			expected: "blockhash:3:abcd:STUMP",
		},
		{
			name: "BLOCK_PROCESSED with a registrant set hash is scoped to that set",
			msg: &kafka.CallbackTopicMessage{
				Type:        kafka.CallbackBlockProcessed,
				BlockHash:   "blockhash123",
				TxIDSetHash: "abcd",
			},
			expected: "blockhash123:abcd:BLOCK_PROCESSED",
		},
		{
			name: "batched SEEN_ON_NETWORK uses TxIDs hash",
			msg: &kafka.CallbackTopicMessage{
				Type:  kafka.CallbackSeenOnNetwork,
				TxIDs: []string{"tx1", "tx2"},
			},
			expected: kafka.TxIDSetHash([]string{"tx1", "tx2"}) + ":SEEN_ON_NETWORK",
		},
		{
			name: "batched TxIDs hash is order-independent",
			msg: &kafka.CallbackTopicMessage{
				Type:  kafka.CallbackSeenOnNetwork,
				TxIDs: []string{"tx2", "tx1"},
			},
			expected: kafka.TxIDSetHash([]string{"tx1", "tx2"}) + ":SEEN_ON_NETWORK",
		},
		{
			name: "scalar SEEN_ON_NETWORK uses txid",
			msg: &kafka.CallbackTopicMessage{
				Type: kafka.CallbackSeenOnNetwork,
				TxID: "txid789",
			},
			expected: "txid789:SEEN_ON_NETWORK",
		},
		{
			name: "empty txid returns empty for non-STUMP",
			msg: &kafka.CallbackTopicMessage{
				Type: kafka.CallbackSeenOnNetwork,
			},
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := buildIdempotencyKey(tt.msg)
			if got != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, got)
			}
		})
	}
}

func TestDedupKeyForMessage(t *testing.T) {
	tests := []struct {
		name     string
		msg      *kafka.CallbackTopicMessage
		expected string
	}{
		{
			name: "BLOCK_PROCESSED uses blockHash",
			msg: &kafka.CallbackTopicMessage{
				Type:      kafka.CallbackBlockProcessed,
				BlockHash: "block123",
			},
			expected: "block123",
		},
		{
			name: "STUMP uses blockHash and subtreeIndex",
			msg: &kafka.CallbackTopicMessage{
				Type:         kafka.CallbackStump,
				BlockHash:    testBlockHash,
				SubtreeIndex: 3,
			},
			expected: "blockhash:3",
		},
		{
			name: "STUMP with a registrant set hash is scoped to that set",
			msg: &kafka.CallbackTopicMessage{
				Type:         kafka.CallbackStump,
				BlockHash:    testBlockHash,
				SubtreeIndex: 3,
				TxIDSetHash:  "abcd",
			},
			expected: "blockhash:3:abcd",
		},
		{
			name: "BLOCK_PROCESSED with a registrant set hash is scoped to that set",
			msg: &kafka.CallbackTopicMessage{
				Type:        kafka.CallbackBlockProcessed,
				BlockHash:   "block123",
				TxIDSetHash: "abcd",
			},
			expected: "block123:abcd",
		},
		{
			name: "batched SEEN uses TxIDs hash",
			msg: &kafka.CallbackTopicMessage{
				Type:  kafka.CallbackSeenOnNetwork,
				TxIDs: []string{"tx1", "tx2"},
			},
			expected: kafka.TxIDSetHash([]string{"tx1", "tx2"}),
		},
		{
			name: "empty txid and txids returns empty",
			msg: &kafka.CallbackTopicMessage{
				Type: kafka.CallbackSeenOnNetwork,
			},
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := dedupKeyForMessage(tt.msg)
			if got != tt.expected {
				t.Errorf("expected %q, got %q", tt.expected, got)
			}
		})
	}
}

// TestDeliverCallback_AuthorizationHeaderWhenTokenSet asserts the new
// callback-token plumbing: a non-empty CallbackTopicMessage.CallbackToken
// produces an `Authorization: Bearer <token>` header on the outbound POST.
// arcade's callback endpoint requires this header — without it every
// callback would 401.
func TestDeliverCallback_AuthorizationHeaderWhenTokenSet(t *testing.T) {
	var receivedAuth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

	const token = "tok-arcade-mainnet" //nolint:gosec // test fixture, not a real credential
	msg := &kafka.CallbackTopicMessage{
		CallbackURL:   server.URL + "/callback",
		CallbackToken: token,
		Type:          kafka.CallbackSeenOnNetwork,
		TxID:          "tx-auth",
	}
	if err := ds.deliverCallback(context.Background(), msg); err != nil {
		t.Fatalf("expected successful delivery, got error: %v", err)
	}
	if got, want := receivedAuth, "Bearer "+token; got != want {
		t.Errorf("expected Authorization=%q, got %q", want, got)
	}
}

// TestDeliverCallback_NoAuthorizationHeaderWhenTokenEmpty asserts the
// back-compat invariant: when CallbackToken is empty, NO Authorization
// header is set. This preserves today's behavior for arcade deployments
// that haven't shipped the matching token-passing change.
func TestDeliverCallback_NoAuthorizationHeaderWhenTokenEmpty(t *testing.T) {
	var hadAuth bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, hadAuth = r.Header["Authorization"]
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

	msg := &kafka.CallbackTopicMessage{
		CallbackURL: server.URL + "/callback",
		Type:        kafka.CallbackSeenOnNetwork,
		TxID:        "tx-no-auth",
		// CallbackToken intentionally left empty.
	}
	if err := ds.deliverCallback(context.Background(), msg); err != nil {
		t.Fatalf("expected successful delivery, got error: %v", err)
	}
	if hadAuth {
		t.Errorf("expected NO Authorization header for empty token, got one")
	}
}

func TestDeliverCallback_BlockProcessedPayload(t *testing.T) {
	var receivedBody []byte

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var err error
		receivedBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("failed to read request body: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

	msg := &kafka.CallbackTopicMessage{
		CallbackURL: server.URL + "/callback",
		Type:        kafka.CallbackBlockProcessed,
		BlockHash:   "block-abc",
	}

	err := ds.deliverCallback(context.Background(), msg)
	if err != nil {
		t.Fatalf("expected successful delivery, got error: %v", err)
	}

	var payload callbackPayload
	if err := json.Unmarshal(receivedBody, &payload); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if payload.Type != "BLOCK_PROCESSED" {
		t.Errorf("expected type BLOCK_PROCESSED, got %q", payload.Type)
	}
	if payload.BlockHash != "block-abc" {
		t.Errorf("expected blockHash block-abc, got %q", payload.BlockHash)
	}
	if payload.TxID != "" {
		t.Errorf("expected empty txid, got %q", payload.TxID)
	}
}

// mockDedupStore implements CallbackDeduper for testing.
type mockDedupStore struct {
	exists bool
	// recordCalls counts Record invocations so a test can assert that a
	// forced (BypassDedup) delivery still records its dedup key on success.
	recordCalls int
}

func (m *mockDedupStore) Exists(txid, callbackURL, statusType string) (bool, error) {
	return m.exists, nil
}

func (m *mockDedupStore) Record(txid, callbackURL, statusType string, ttl time.Duration) error {
	m.recordCalls++
	return nil
}
