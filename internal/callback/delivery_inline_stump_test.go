package callback

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/bsv-blockchain/merkle-service/internal/kafka"
)

// TestDeliverCallback_StumpInline: a STUMP message carrying its bytes inline
// (late registration recovery) is delivered without touching the stump
// store, and the inline bytes win over a StumpRef that could never resolve.
func TestDeliverCallback_StumpInline(t *testing.T) {
	var receivedBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		receivedBody = b
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	cfg := defaultTestConfig()
	ds, _, _ := newTestDeliveryService(t, cfg, server.Client())

	inline := []byte{0x01, 0x02, 0x03, 0x04}
	msg := &kafka.CallbackTopicMessage{
		CallbackURL:  server.URL + "/callback",
		Type:         kafka.CallbackStump,
		BlockHash:    "blk-inline",
		SubtreeIndex: 2,
		StumpInline:  inline,
		StumpRef:     "ref-that-was-never-stored",
		BypassDedup:  true,
	}
	if err := ds.deliverCallback(context.Background(), msg); err != nil {
		t.Fatalf("expected successful delivery, got: %v", err)
	}

	var payload callbackPayload
	if err := json.Unmarshal(receivedBody, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload.Type != "STUMP" || payload.BlockHash != "blk-inline" || payload.SubtreeIndex != 2 {
		t.Errorf("payload = %+v", payload)
	}
	if payload.Stump != hex.EncodeToString(inline) {
		t.Errorf("stump = %q, want hex of the inline bytes", payload.Stump)
	}
}
