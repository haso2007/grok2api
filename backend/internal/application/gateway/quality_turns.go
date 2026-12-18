package gateway

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
)

var qualityResponsesMultiTurnTypes = map[string]struct{}{
	"function_call": {}, "function_call_output": {},
	"custom_tool_call": {}, "custom_tool_call_output": {},
	"mcp_call": {}, "mcp_list_tools": {}, "reasoning": {},
	"local_shell_call": {}, "local_shell_call_output": {},
	"computer_call": {}, "computer_call_output": {},
	"web_search_call": {}, "file_search_call": {},
	"image_generation_call": {}, "code_interpreter_call": {},
	"item_reference": {},
}

var qualityResponsesContentTypes = map[string]struct{}{
	"input_text": {}, "input_image": {}, "input_file": {},
	"input_audio": {}, "input_video": {},
}

var qualityChatContentTypes = map[string]struct{}{
	"text": {}, "image_url": {}, "input_audio": {}, "audio": {}, "video_url": {},
}

var qualityMessagesContentTypes = map[string]struct{}{
	"text": {}, "image": {}, "document": {},
}

func qualityRequestIsFirstTurn(operation audit.Operation, body []byte) bool {
	var request map[string]json.RawMessage
	if len(body) == 0 || json.Unmarshal(body, &request) != nil || request == nil {
		return false
	}

	switch operation {
	case audit.OperationResponses:
		return qualityResponsesRequestIsFirstTurn(request)
	case audit.OperationChat:
		return qualityChatRequestIsFirstTurn(request)
	case audit.OperationMessages:
		return qualityMessagesRequestIsFirstTurn(request)
	default:
		return false
	}
}

func qualityResponsesRequestIsFirstTurn(request map[string]json.RawMessage) bool {
	if rawPrevious, exists := request["previous_response_id"]; exists {
		var previous string
		if json.Unmarshal(rawPrevious, &previous) != nil || previous != "" {
			return false
		}
	}

	rawInput, exists := request["input"]
	if !exists {
		return false
	}
	rawInput = bytes.TrimSpace(rawInput)
	var text string
	if json.Unmarshal(rawInput, &text) == nil && len(rawInput) > 0 && rawInput[0] == '"' {
		return true
	}
	var items []json.RawMessage
	if json.Unmarshal(rawInput, &items) != nil || len(items) == 0 {
		return false
	}
	for _, rawItem := range items {
		var item struct {
			Type    string          `json:"type"`
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		}
		if json.Unmarshal(rawItem, &item) != nil {
			return false
		}
		role := strings.ToLower(strings.TrimSpace(item.Role))
		if role != "" && !qualityIsFirstTurnRole(role) {
			return false
		}
		itemType := strings.ToLower(strings.TrimSpace(item.Type))
		if _, multiTurn := qualityResponsesMultiTurnTypes[itemType]; multiTurn {
			return false
		}
		if itemType != "" && itemType != "message" {
			return false
		}
		if role == "" || itemType == "message" {
			if role == "" || len(item.Content) == 0 || !qualityContentIsKnown(item.Content, qualityResponsesContentTypes) {
				return false
			}
		} else if len(item.Content) > 0 && !qualityContentIsKnown(item.Content, qualityResponsesContentTypes) {
			return false
		}
	}
	return true
}

func qualityChatRequestIsFirstTurn(request map[string]json.RawMessage) bool {
	var messages []json.RawMessage
	if json.Unmarshal(request["messages"], &messages) != nil || len(messages) == 0 {
		return false
	}
	for _, rawMessage := range messages {
		var message struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		}
		if json.Unmarshal(rawMessage, &message) != nil {
			return false
		}
		role := strings.ToLower(strings.TrimSpace(message.Role))
		if !qualityIsFirstTurnRole(role) || len(message.Content) == 0 || !qualityContentIsKnown(message.Content, qualityChatContentTypes) {
			return false
		}
	}
	return true
}

func qualityMessagesRequestIsFirstTurn(request map[string]json.RawMessage) bool {
	if rawSystem, exists := request["system"]; exists && !qualityContentIsKnown(rawSystem, qualityMessagesContentTypes) {
		return false
	}
	var messages []json.RawMessage
	if json.Unmarshal(request["messages"], &messages) != nil || len(messages) == 0 {
		return false
	}
	for _, rawMessage := range messages {
		var message struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		}
		if json.Unmarshal(rawMessage, &message) != nil {
			return false
		}
		role := strings.ToLower(strings.TrimSpace(message.Role))
		if !qualityIsFirstTurnRole(role) || len(message.Content) == 0 || !qualityContentIsKnown(message.Content, qualityMessagesContentTypes) {
			return false
		}
	}
	return true
}

func qualityIsFirstTurnRole(role string) bool {
	switch role {
	case "user", "system", "developer":
		return true
	default:
		return false
	}
}

func qualityContentIsKnown(raw json.RawMessage, allowedTypes map[string]struct{}) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return false
	}
	if raw[0] == '"' {
		var text string
		return json.Unmarshal(raw, &text) == nil
	}
	var blocks []json.RawMessage
	if json.Unmarshal(raw, &blocks) != nil || len(blocks) == 0 {
		return false
	}
	for _, rawBlock := range blocks {
		var block map[string]json.RawMessage
		if json.Unmarshal(rawBlock, &block) != nil || len(block) < 2 {
			return false
		}
		var blockType string
		if json.Unmarshal(block["type"], &blockType) != nil {
			return false
		}
		if _, allowed := allowedTypes[strings.ToLower(strings.TrimSpace(blockType))]; !allowed {
			return false
		}
	}
	return true
}
