package kafka

import (
	"bytes"
	"strings"
	"testing"
)

// TestCallbackTopicMessage_StumpInlineRoundTrip: the inline STUMP survives
// encode/decode and is omitted from the wire when empty, so older consumers
// see an unchanged payload for ordinary STUMP messages.
func TestCallbackTopicMessage_StumpInlineRoundTrip(t *testing.T) {
	msg := &CallbackTopicMessage{
		CallbackURL:  "https://arcade.example/cb",
		Type:         CallbackStump,
		BlockHash:    "blk",
		SubtreeIndex: 4,
		StumpInline:  []byte{0x01, 0x02, 0x03},
		BypassDedup:  true,
	}
	data, err := msg.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	decoded, err := DecodeCallbackTopicMessage(data)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(decoded.StumpInline, msg.StumpInline) {
		t.Errorf("StumpInline = %x, want %x", decoded.StumpInline, msg.StumpInline)
	}

	plain := &CallbackTopicMessage{CallbackURL: "https://arcade.example/cb", Type: CallbackStump, BlockHash: "blk", StumpRef: "ref"}
	data, err = plain.Encode()
	if err != nil {
		t.Fatalf("Encode plain: %v", err)
	}
	if strings.Contains(string(data), "stumpInline") {
		t.Errorf("empty StumpInline must be omitted from the wire: %s", data)
	}
}
