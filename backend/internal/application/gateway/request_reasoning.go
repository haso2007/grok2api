package gateway

import (
	"encoding/json"
	"strings"
)

// sanitizeClientReasoningItems removes client-replayed reasoning items from a
// Build Responses or Compaction request. Build encrypted reasoning is scoped to
// the account that produced it: a foreign item is silently ignored upstream,
// and its summary is not a portable substitute. The account-scoped reasoning
// replay cache injects the current account's own items, so the client copy is
// dropped instead of rewritten. Converting the summary into an assistant
// message was tried and removed because grok-4.6 imitates that message and
// emits "Prior model reasoning summary:" as its answer.
func sanitizeClientReasoningItems(body []byte) (sanitized []byte, dropped int) {
	var payload map[string]json.RawMessage
	if json.Unmarshal(body, &payload) != nil {
		return body, 0
	}
	rawInput, ok := payload["input"]
	if !ok {
		return body, 0
	}
	var input []json.RawMessage
	if json.Unmarshal(rawInput, &input) != nil {
		return body, 0
	}
	filtered := make([]json.RawMessage, 0, len(input))
	for _, item := range input {
		var typed struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(item, &typed) == nil && strings.EqualFold(strings.TrimSpace(typed.Type), "reasoning") {
			dropped++
			continue
		}
		filtered = append(filtered, item)
	}
	if dropped == 0 {
		return body, 0
	}
	encoded, err := json.Marshal(filtered)
	if err != nil {
		return body, 0
	}
	payload["input"] = encoded
	updated, err := json.Marshal(payload)
	if err != nil {
		return body, 0
	}
	return updated, dropped
}
