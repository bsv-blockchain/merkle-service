package kafka

import (
	"strings"
	"testing"
	"time"
)

func TestSubtreeMessage_EncodeDecode(t *testing.T) {
	msg := &SubtreeMessage{
		Hash:       "subtree-hash-123",
		DataHubURL: "https://datahub.example.com/subtree/123",
		PeerID:     "peer1",
		ClientName: "teranode-v1",
	}

	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	decoded, err := DecodeSubtreeMessage(data)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if decoded.Hash != msg.Hash {
		t.Errorf("hash mismatch")
	}
	if decoded.DataHubURL != msg.DataHubURL {
		t.Errorf("dataHubUrl mismatch")
	}
	if decoded.PeerID != msg.PeerID {
		t.Errorf("peerId mismatch")
	}
	if decoded.ClientName != msg.ClientName {
		t.Errorf("clientName mismatch")
	}
}

// TestSubtreeMessage_AnnouncedAtRoundTrip pins the announcement-time stamp
// the subtree-fetcher uses for stale-404 peer-health attribution: the field
// must survive an encode/decode round trip (including through the retry
// republish path, which re-encodes the same struct).
func TestSubtreeMessage_AnnouncedAtRoundTrip(t *testing.T) {
	announced := time.Now().Add(-2 * time.Hour).UnixMilli()
	msg := &SubtreeMessage{
		Hash:              "subtree-hash-123",
		DataHubURL:        "https://datahub.example.com/subtree/123",
		AnnouncedAtUnixMs: announced,
	}

	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}
	decoded, err := DecodeSubtreeMessage(data)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if decoded.AnnouncedAtUnixMs != announced {
		t.Errorf("announcedAtUnixMs: expected %d, got %d", announced, decoded.AnnouncedAtUnixMs)
	}
}

// TestSubtreeMessage_AnnouncedAtBackwardCompatible pins wire compatibility
// with in-flight messages produced before the stamp existed: decoding JSON
// without the field yields zero ("age unknown"), and encoding a zero stamp
// omits the field entirely so older consumers see an unchanged payload.
func TestSubtreeMessage_AnnouncedAtBackwardCompatible(t *testing.T) {
	legacy := []byte(`{"hash":"h1","dataHubUrl":"https://dh.example/api","peerId":"p","clientName":"c"}`)
	decoded, err := DecodeSubtreeMessage(legacy)
	if err != nil {
		t.Fatalf("decode legacy payload failed: %v", err)
	}
	if decoded.AnnouncedAtUnixMs != 0 {
		t.Errorf("legacy payload should decode with zero announcedAtUnixMs, got %d", decoded.AnnouncedAtUnixMs)
	}

	msg := &SubtreeMessage{Hash: "h1", DataHubURL: "https://dh.example/api"}
	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}
	if strings.Contains(string(data), "announcedAtUnixMs") {
		t.Errorf("zero announcedAtUnixMs must be omitted from JSON, got %s", data)
	}
}

func TestBlockMessage_EncodeDecode(t *testing.T) {
	msg := &BlockMessage{
		Hash:       "blockhash123",
		Height:     200,
		Header:     "0100000000000000",
		Coinbase:   "01000000010000",
		DataHubURL: "https://datahub.example.com/block/123",
		PeerID:     "peer2",
		ClientName: "teranode-v1",
	}

	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	decoded, err := DecodeBlockMessage(data)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if decoded.Hash != msg.Hash {
		t.Errorf("hash mismatch")
	}
	if decoded.Height != 200 {
		t.Errorf("height mismatch")
	}
	if decoded.Header != msg.Header {
		t.Errorf("header mismatch")
	}
	if decoded.Coinbase != msg.Coinbase {
		t.Errorf("coinbase mismatch")
	}
	if decoded.DataHubURL != msg.DataHubURL {
		t.Errorf("dataHubUrl mismatch")
	}
}

func TestSubtreeWorkMessage_EncodeDecode(t *testing.T) {
	msg := &SubtreeWorkMessage{
		BlockHash:    "blockhash789",
		BlockHeight:  850000,
		SubtreeHash:  "subtree-hash-456",
		SubtreeIndex: 2,
		DataHubURL:   "https://datahub.example.com/subtree/456",
	}

	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	decoded, err := DecodeSubtreeWorkMessage(data)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if decoded.BlockHash != msg.BlockHash {
		t.Errorf("blockHash mismatch: got %s", decoded.BlockHash)
	}
	if decoded.BlockHeight != msg.BlockHeight {
		t.Errorf("blockHeight mismatch: got %d", decoded.BlockHeight)
	}
	if decoded.SubtreeHash != msg.SubtreeHash {
		t.Errorf("subtreeHash mismatch: got %s", decoded.SubtreeHash)
	}
	if decoded.SubtreeIndex != 2 {
		t.Errorf("subtreeIndex mismatch: got %d", decoded.SubtreeIndex)
	}
	if decoded.DataHubURL != msg.DataHubURL {
		t.Errorf("dataHubUrl mismatch: got %s", decoded.DataHubURL)
	}
}

func TestCallbackTopicMessage_SeenOnNetwork(t *testing.T) {
	msg := &CallbackTopicMessage{
		CallbackURL: "https://example.com/cb",
		Type:        CallbackSeenOnNetwork,
		TxID:        "txid1",
		RetryCount:  2,
		NextRetryAt: time.Now().Add(30 * time.Second).Truncate(time.Millisecond),
	}

	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	decoded, err := DecodeCallbackTopicMessage(data)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if decoded.CallbackURL != msg.CallbackURL {
		t.Errorf("callback URL mismatch")
	}
	if decoded.Type != CallbackSeenOnNetwork {
		t.Errorf("type mismatch: got %s", decoded.Type)
	}
	if decoded.RetryCount != 2 {
		t.Errorf("retry count mismatch")
	}
}

func TestCallbackTopicMessage_Stump(t *testing.T) {
	stumpRef := "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	msg := &CallbackTopicMessage{
		CallbackURL:  "https://example.com/cb",
		Type:         CallbackStump,
		TxID:         "txid1",
		BlockHash:    "blockhash123",
		SubtreeIndex: 5,
		StumpRef:     stumpRef,
	}

	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	decoded, err := DecodeCallbackTopicMessage(data)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if decoded.Type != CallbackStump {
		t.Errorf("expected STUMP, got %s", decoded.Type)
	}
	if decoded.TxID != "txid1" {
		t.Errorf("txid mismatch: got %s", decoded.TxID)
	}
	if decoded.BlockHash != "blockhash123" {
		t.Errorf("blockHash mismatch: got %s", decoded.BlockHash)
	}
	if decoded.SubtreeIndex != 5 {
		t.Errorf("subtreeIndex mismatch: got %d", decoded.SubtreeIndex)
	}
	if decoded.StumpRef != stumpRef {
		t.Errorf("stumpRef mismatch: got %s", decoded.StumpRef)
	}
	// Verify the old "stump" JSON field is gone — ensures Kafka messages are
	// small (claim-check) rather than inlining the STUMP.
	if bytesContains(data, []byte(`"stump":`)) {
		t.Errorf("encoded message still contains raw stump field: %s", string(data))
	}
}

func bytesContains(haystack, needle []byte) bool {
	if len(needle) == 0 {
		return true
	}
	for i := 0; i+len(needle) <= len(haystack); i++ {
		match := true
		for j := 0; j < len(needle); j++ {
			if haystack[i+j] != needle[j] {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func TestCallbackTopicMessage_BatchedSeenOnNetwork(t *testing.T) {
	msg := &CallbackTopicMessage{
		CallbackURL: "https://example.com/cb",
		Type:        CallbackSeenOnNetwork,
		TxIDs:       []string{"txid1", "txid2", "txid3"},
	}

	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	decoded, err := DecodeCallbackTopicMessage(data)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if decoded.Type != CallbackSeenOnNetwork {
		t.Errorf("type mismatch: got %s", decoded.Type)
	}
	if len(decoded.TxIDs) != 3 {
		t.Fatalf("expected 3 TxIDs, got %d", len(decoded.TxIDs))
	}
	for i, expected := range []string{"txid1", "txid2", "txid3"} {
		if decoded.TxIDs[i] != expected {
			t.Errorf("TxIDs[%d]: expected %s, got %s", i, expected, decoded.TxIDs[i])
		}
	}
	if decoded.TxID != "" {
		t.Errorf("expected empty TxID for batched message, got %s", decoded.TxID)
	}
}

func TestCallbackTopicMessage_BlockProcessed(t *testing.T) {
	msg := &CallbackTopicMessage{
		CallbackURL: "https://arcade.example.com/callback",
		Type:        CallbackBlockProcessed,
		BlockHash:   "000000000000000003a2d78e5f7c9012",
	}

	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}

	decoded, err := DecodeCallbackTopicMessage(data)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if decoded.Type != CallbackBlockProcessed {
		t.Errorf("expected BLOCK_PROCESSED, got %s", decoded.Type)
	}
	if decoded.BlockHash != msg.BlockHash {
		t.Errorf("blockHash mismatch: got %s", decoded.BlockHash)
	}
	if decoded.CallbackURL != msg.CallbackURL {
		t.Errorf("callbackURL mismatch: got %s", decoded.CallbackURL)
	}
	if decoded.TxID != "" {
		t.Errorf("expected empty txid, got %s", decoded.TxID)
	}
	if decoded.StumpRef != "" {
		t.Errorf("expected empty stumpRef, got %v", decoded.StumpRef)
	}
	// The enrichment fields are absent on this message, so they must be omitted
	// from the JSON (backwards compatible) and decode to zero values.
	if strings.Contains(string(data), "merkleRoot") || strings.Contains(string(data), "coinbaseBump") {
		t.Errorf("enrichment fields should be omitted when unset: %s", data)
	}
	if decoded.SubtreeCount != nil || decoded.MerkleRoot != "" || decoded.CoinbaseBUMP != "" || decoded.SubtreeHashes != nil {
		t.Errorf("expected zero-value enrichment fields, got %+v", decoded)
	}
	// subtreeCount is a pointer, so an unset value must also be omitted from the
	// JSON for non-BLOCK_PROCESSED messages.
	if strings.Contains(string(data), "subtreeCount") {
		t.Errorf("subtreeCount should be omitted when unset: %s", data)
	}
}

func TestCallbackTopicMessage_BlockProcessed_Enriched(t *testing.T) {
	subtreeCount := 16
	msg := &CallbackTopicMessage{
		CallbackURL:   "https://arcade.example.com/callback",
		Type:          CallbackBlockProcessed,
		BlockHash:     "000000000000000003a2d78e5f7c9012",
		MerkleRoot:    "aabbcc",
		SubtreeCount:  &subtreeCount,
		SubtreeHashes: []string{"deadbeef", "feedface"},
		CoinbaseBUMP:  "0102030405",
	}

	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}
	decoded, err := DecodeCallbackTopicMessage(data)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}

	if decoded.MerkleRoot != msg.MerkleRoot {
		t.Errorf("merkleRoot mismatch: got %q", decoded.MerkleRoot)
	}
	if decoded.SubtreeCount == nil || *decoded.SubtreeCount != *msg.SubtreeCount {
		t.Errorf("subtreeCount mismatch: got %v", decoded.SubtreeCount)
	}
	if len(decoded.SubtreeHashes) != 2 || decoded.SubtreeHashes[0] != "deadbeef" {
		t.Errorf("subtreeHashes mismatch: got %v", decoded.SubtreeHashes)
	}
	if decoded.CoinbaseBUMP != msg.CoinbaseBUMP {
		t.Errorf("coinbaseBump mismatch: got %q", decoded.CoinbaseBUMP)
	}
	// JSON tag sanity — arcade reads these exact keys.
	for _, key := range []string{`"merkleRoot"`, `"subtreeCount"`, `"subtreeHashes"`, `"coinbaseBump"`} {
		if !strings.Contains(string(data), key) {
			t.Errorf("expected JSON to contain %s: %s", key, data)
		}
	}
}

// TestCallbackTopicMessage_BlockProcessed_ZeroSubtreeCount locks in the
// coinbase-only-block contract (issue #124): subtreeCount is a *int so a
// legitimate value of 0 is emitted on the wire rather than dropped by omitempty.
func TestCallbackTopicMessage_BlockProcessed_ZeroSubtreeCount(t *testing.T) {
	zero := 0
	msg := &CallbackTopicMessage{
		CallbackURL:  "https://arcade.example.com/callback",
		Type:         CallbackBlockProcessed,
		BlockHash:    "000000000000000003a2d78e5f7c9012",
		MerkleRoot:   "aabbcc",
		SubtreeCount: &zero,
	}

	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("encode failed: %v", err)
	}
	if !strings.Contains(string(data), `"subtreeCount":0`) {
		t.Errorf("expected subtreeCount:0 to be present for coinbase-only block: %s", data)
	}

	decoded, err := DecodeCallbackTopicMessage(data)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if decoded.SubtreeCount == nil || *decoded.SubtreeCount != 0 {
		t.Errorf("expected decoded subtreeCount 0, got %v", decoded.SubtreeCount)
	}
}

// TestCallbackTopicMessage_PartitionKey is the F-059 regression test. The
// previous PublishWithHashKey(callbackURL) strategy collapsed every callback
// for a deployment with a single registered URL onto one Kafka partition,
// leaving N-1 callback-delivery pods idle. PartitionKey() now scatters
// callbacks across partitions by message scope (subtree or block) while
// preserving (scope, URL) co-location for downstream ordering.
//
// The test asserts:
//   - Same SubtreeHash + same URL → same key (co-located)
//   - Different SubtreeHash, same URL → different keys (scattered)
//   - Same URL across SEEN / SEEN_MULTIPLE_NODES / STUMP for one subtree → all same key
//   - BLOCK_PROCESSED uses BlockHash, not SubtreeHash
//   - Pre-fix message shape (only CallbackURL set) still produces a non-empty key
func TestCallbackTopicMessage_PartitionKey(t *testing.T) {
	const url = "https://arcade.example.com/callback"
	const otherURL = "https://other.example.com/callback"

	seenA := &CallbackTopicMessage{
		CallbackURL: url, Type: CallbackSeenOnNetwork, SubtreeHash: "subtree-A", TxIDs: []string{"tx1"},
	}
	seenB := &CallbackTopicMessage{
		CallbackURL: url, Type: CallbackSeenOnNetwork, SubtreeHash: "subtree-B", TxIDs: []string{"tx2"},
	}
	multipleA := &CallbackTopicMessage{
		CallbackURL: url, Type: CallbackSeenMultipleNodes, SubtreeHash: "subtree-A", TxIDs: []string{"tx1"},
	}
	stumpA := &CallbackTopicMessage{
		CallbackURL: url, Type: CallbackStump, SubtreeHash: "subtree-A", BlockHash: "blk-1", SubtreeIndex: 3,
	}
	blockProc := &CallbackTopicMessage{
		CallbackURL: url, Type: CallbackBlockProcessed, BlockHash: "blk-1",
	}

	if k := seenA.PartitionKey(); k == seenB.PartitionKey() {
		t.Errorf("F-059 regression: different subtrees produced the same partition key %q — would collapse onto one partition with a single registered URL", k)
	}
	if seenA.PartitionKey() != multipleA.PartitionKey() {
		t.Errorf("same subtree, different SEEN type produced different keys: %q vs %q — breaks per-(subtree,URL) ordering", seenA.PartitionKey(), multipleA.PartitionKey())
	}
	if seenA.PartitionKey() != stumpA.PartitionKey() {
		t.Errorf("same subtree, different type produced different keys: %q vs %q", seenA.PartitionKey(), stumpA.PartitionKey())
	}
	if blockProc.PartitionKey() == seenA.PartitionKey() {
		t.Errorf("BLOCK_PROCESSED reused a subtree-scoped key %q; expected block-level scope", blockProc.PartitionKey())
	}
	// Different URL must produce a different key even with the same scope.
	seenAOther := &CallbackTopicMessage{
		CallbackURL: otherURL, Type: CallbackSeenOnNetwork, SubtreeHash: "subtree-A", TxIDs: []string{"tx1"},
	}
	if seenAOther.PartitionKey() == seenA.PartitionKey() {
		t.Errorf("same subtree, different URL produced the same key %q — would route to the same partition for unrelated targets", seenA.PartitionKey())
	}
	// Pre-fix shape: only CallbackURL set. Must not produce empty.
	prefix := &CallbackTopicMessage{CallbackURL: url, Type: CallbackSeenOnNetwork}
	if k := prefix.PartitionKey(); k == "" {
		t.Errorf("PartitionKey on pre-fix message returned empty; producer requires a non-empty key for hash partitioning")
	}
	// STUMP fallback (no SubtreeHash, only BlockHash + SubtreeIndex) must
	// still scatter when SubtreeIndex differs.
	stump1 := &CallbackTopicMessage{CallbackURL: url, Type: CallbackStump, BlockHash: "blk-1", SubtreeIndex: 0}
	stump2 := &CallbackTopicMessage{CallbackURL: url, Type: CallbackStump, BlockHash: "blk-1", SubtreeIndex: 1}
	if stump1.PartitionKey() == stump2.PartitionKey() {
		t.Errorf("STUMP fallback path: BlockHash+SubtreeIndex 0 and 1 produced the same key %q", stump1.PartitionKey())
	}
}

// TestTxIDSetHash_OrderIndependent: the registrant-set hash is a property of
// the set, not of the order the txids were collected in.
func TestTxIDSetHash_OrderIndependent(t *testing.T) {
	a := TxIDSetHash([]string{"tx1", "tx2", "tx3"})
	b := TxIDSetHash([]string{"tx3", "tx1", "tx2"})
	if a != b {
		t.Errorf("hash depends on order: %q vs %q", a, b)
	}
	if len(a) != 16 {
		t.Errorf("hash length = %d, want 16 hex chars", len(a))
	}
	if TxIDSetHash([]string{"tx1"}) == a {
		t.Error("different sets hash equal")
	}
}
