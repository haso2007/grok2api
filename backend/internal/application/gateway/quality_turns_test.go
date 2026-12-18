package gateway

import (
	"encoding/json"
	"testing"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
)

func TestQualityRequestIsFirstTurnResponses(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		body  string
		first bool
	}{
		{name: "string input", body: `{"input":"write a short answer"}`, first: true},
		{name: "user content array", body: `{"input":[{"role":"user","content":[{"type":"input_text","text":"hello"}]}]}`, first: true},
		{name: "system developer user messages", body: `{"input":[{"type":"message","role":"system","content":"rules"},{"type":"message","role":"developer","content":"style"},{"type":"message","role":"user","content":"question"}]}`, first: true},
		{name: "assistant message", body: `{"input":[{"type":"message","role":"assistant","content":"previous answer"}]}`},
		{name: "previous response id", body: `{"previous_response_id":"resp_previous","input":"continue"}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := qualityRequestIsFirstTurn(audit.OperationResponses, []byte(test.body)); got != test.first {
				t.Fatalf("qualityRequestIsFirstTurn() = %t, want %t", got, test.first)
			}
		})
	}

	for _, itemType := range []string{
		"function_call", "function_call_output", "custom_tool_call", "custom_tool_call_output",
		"mcp_call", "mcp_list_tools", "reasoning", "local_shell_call", "local_shell_call_output",
		"computer_call", "computer_call_output", "web_search_call", "file_search_call",
		"image_generation_call", "code_interpreter_call", "item_reference",
	} {
		t.Run(itemType, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{"input": []any{map[string]string{"type": itemType}}})
			if err != nil {
				t.Fatal(err)
			}
			if qualityRequestIsFirstTurn(audit.OperationResponses, body) {
				t.Fatalf("%s input item was treated as first-turn", itemType)
			}
		})
	}
}

func TestQualityRequestIsFirstTurnChat(t *testing.T) {
	t.Parallel()
	for _, role := range []string{"system", "developer", "user"} {
		t.Run(role, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{"messages": []any{map[string]any{"role": role, "content": []any{map[string]string{"type": "text", "text": "hello"}}}}})
			if err != nil {
				t.Fatal(err)
			}
			if !qualityRequestIsFirstTurn(audit.OperationChat, body) {
				t.Fatalf("%s-only request was not treated as first-turn", role)
			}
		})
	}
	for _, role := range []string{"assistant", "tool", "function"} {
		t.Run(role, func(t *testing.T) {
			body, err := json.Marshal(map[string]any{"messages": []any{map[string]string{"role": role, "content": "previous turn"}}})
			if err != nil {
				t.Fatal(err)
			}
			if qualityRequestIsFirstTurn(audit.OperationChat, body) {
				t.Fatalf("%s message was treated as first-turn", role)
			}
		})
	}
	if !qualityRequestIsFirstTurn(audit.OperationChat, []byte(`{"messages":[{"role":"user","content":"write a short answer"}]}`)) {
		t.Fatal("string user content was not treated as first-turn")
	}
}

func TestQualityRequestIsFirstTurnMessages(t *testing.T) {
	t.Parallel()
	if !qualityRequestIsFirstTurn(audit.OperationMessages, []byte(`{"system":"rules","messages":[{"role":"user","content":"hello"}]}`)) {
		t.Fatal("string system and user content were not treated as first-turn")
	}
	if !qualityRequestIsFirstTurn(audit.OperationMessages, []byte(`{"system":[{"type":"text","text":"rules"}],"messages":[{"role":"user","content":[{"type":"text","text":"hello"}]}]}`)) {
		t.Fatal("system and user-only content arrays were not treated as first-turn")
	}
	if qualityRequestIsFirstTurn(audit.OperationMessages, []byte(`{"messages":[{"role":"assistant","content":"previous answer"},{"role":"user","content":"continue"}]}`)) {
		t.Fatal("assistant message was treated as first-turn")
	}
	if qualityRequestIsFirstTurn(audit.OperationMessages, []byte(`{"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":"result"}]}]}`)) {
		t.Fatal("tool_result block was treated as first-turn")
	}
	if qualityRequestIsFirstTurn(audit.OperationMessages, []byte(`{"messages":[{"role":"user","content":"hello"},{"role":"future","content":"style"}]}`)) {
		t.Fatal("unknown Messages role was treated as first-turn")
	}
}

func TestQualityRequestIsFirstTurnRejectsMalformedAndUnknownBodies(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		operation audit.Operation
		body      string
	}{
		{name: "malformed json", operation: audit.OperationResponses, body: `{"input":`},
		{name: "missing input", operation: audit.OperationResponses, body: `{"model":"grok-4.7"}`},
		{name: "unknown input item", operation: audit.OperationResponses, body: `{"input":[{"type":"future_call"}]}`},
		{name: "unknown operation", operation: audit.Operation("unknown"), body: `{"input":"hello"}`},
		{name: "unknown chat role", operation: audit.OperationChat, body: `{"messages":[{"role":"future","content":"hello"}]}`},
		{name: "malformed chat content", operation: audit.OperationChat, body: `{"messages":[{"role":"user","content":[{"type":"text"}]}]}`},
		{name: "unknown messages block", operation: audit.OperationMessages, body: `{"messages":[{"role":"user","content":[{"type":"future_block"}]}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			if qualityRequestIsFirstTurn(test.operation, []byte(test.body)) {
				t.Fatal("unknown or malformed request was treated as first-turn")
			}
		})
	}
}
