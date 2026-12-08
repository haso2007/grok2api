package gateway

import (
	"encoding/json"
	"testing"
)

func TestSanitizeClientReasoningItems(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		body         string
		wantDropped  int
		wantInputLen int
	}{
		{
			name:         "reasoning among other items is dropped",
			body:         `{"model":"grok-4.6","input":[{"role":"user","content":[{"type":"input_text","text":"hi"}]},{"type":"reasoning","id":"rs_1","encrypted_content":"cipher","content":null,"summary":[{"type":"summary_text","text":"plan the next step"}]},{"type":"function_call","call_id":"c1","name":"shell","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"ok"}]}`,
			wantDropped:  1,
			wantInputLen: 3,
		},
		{
			name:         "reasoning only is dropped",
			body:         `{"model":"grok-4.6","input":[{"type":"reasoning","id":"rs_1","encrypted_content":"cipher","summary":[{"type":"summary_text","text":"keep me"}]}]}`,
			wantDropped:  1,
			wantInputLen: 0,
		},
		{
			name:         "reasoning with user message keeps the message",
			body:         `{"model":"grok-4.6","input":[{"type":"reasoning","encrypted_content":"cipher"},{"role":"user","content":"hi"}]}`,
			wantDropped:  1,
			wantInputLen: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			sanitized, dropped := sanitizeClientReasoningItems([]byte(test.body))
			if dropped != test.wantDropped {
				t.Fatalf("dropped=%d, want %d", dropped, test.wantDropped)
			}
			input := decodeReasoningInput(t, sanitized)
			if len(input) != test.wantInputLen {
				t.Fatalf("input len = %d, want %d", len(input), test.wantInputLen)
			}
			for _, item := range input {
				if item["type"] == "reasoning" {
					t.Fatalf("reasoning item survived: %#v", item)
				}
			}
		})
	}
}

func TestSanitizeClientReasoningItemsNoop(t *testing.T) {
	t.Parallel()
	body := []byte(`{"model":"grok-4.6","input":[{"role":"user","content":[{"type":"input_text","text":"hi"}]}]}`)
	sanitized, dropped := sanitizeClientReasoningItems(body)
	if dropped != 0 {
		t.Fatalf("dropped=%d, want 0", dropped)
	}
	if string(sanitized) != string(body) {
		t.Fatal("body changed without reasoning items")
	}
}

func TestSanitizeClientReasoningItemsMalformedBody(t *testing.T) {
	t.Parallel()
	body := []byte(`not-json`)
	sanitized, dropped := sanitizeClientReasoningItems(body)
	if dropped != 0 || string(sanitized) != string(body) {
		t.Fatalf("dropped=%d body=%q", dropped, string(sanitized))
	}
}

func decodeReasoningInput(t *testing.T, body []byte) []map[string]any {
	t.Helper()
	var payload struct {
		Input []map[string]any `json:"input"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	return payload.Input
}
