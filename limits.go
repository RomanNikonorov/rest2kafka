package main

import "fmt"

// maxMessageBytes is the largest single message accepted. It is shared with
// Producer.MaxMessageBytes so sarama's limit and the pre-send validation
// cannot drift apart.
const maxMessageBytes = 1 << 20 // 1 MiB

// validateBatchLimits rejects non-positive batch limits at startup; both are
// compared against request data on every send.
func validateBatchLimits(maxMsgs, maxKey int) error {
	if maxMsgs <= 0 {
		return fmt.Errorf("max-messages-per-request must be positive, got %d", maxMsgs)
	}
	if maxKey <= 0 {
		return fmt.Errorf("max-key-bytes must be positive, got %d", maxKey)
	}
	return nil
}

// validateBatch checks per-request limits before anything reaches sarama.
// Sizes are counted in bytes (len of string / json.RawMessage), not runes.
func validateBatch(msgs []MessageStructure) error {
	if len(msgs) > *maxMessages {
		return fmt.Errorf("too many messages: %d, max %d", len(msgs), *maxMessages)
	}
	for i, m := range msgs {
		if len(m.Key) > *maxKeyBytes {
			return fmt.Errorf("message %d: key exceeds %d bytes", i, *maxKeyBytes)
		}
		if len(m.Message) > maxMessageBytes {
			return fmt.Errorf("message %d: message exceeds %d bytes", i, maxMessageBytes)
		}
	}
	return nil
}
