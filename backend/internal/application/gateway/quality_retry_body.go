package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
)

const qualityBodyMaxBytes = 8 << 20

type qualityBodyInspection struct {
	verdict    QualityVerdict
	signals    QualityStreamSignals
	usage      Usage
	responseID string
}

func inspectQualityBody(body []byte, operation audit.Operation, minOutputTokens int64) qualityBodyInspection {
	result := qualityBodyInspection{}
	switch operation {
	case audit.OperationChat:
		var response struct {
			ID      string `json:"id"`
			Choices []struct {
				Message struct {
					ReasoningContent string            `json:"reasoning_content"`
					Reasoning        string            `json:"reasoning"`
					Content          json.RawMessage   `json:"content"`
					ToolCalls        []json.RawMessage `json:"tool_calls"`
					FunctionCall     json.RawMessage   `json:"function_call"`
				} `json:"message"`
			} `json:"choices"`
			Usage json.RawMessage `json:"usage"`
		}
		if json.Unmarshal(body, &response) == nil {
			result.responseID = response.ID
			var usage struct {
				PromptTokens            int64 `json:"prompt_tokens"`
				CompletionTokens        int64 `json:"completion_tokens"`
				TotalTokens             int64 `json:"total_tokens"`
				CompletionTokensDetails struct {
					ReasoningTokens int64 `json:"reasoning_tokens"`
				} `json:"completion_tokens_details"`
			}
			_ = json.Unmarshal(response.Usage, &usage)
			result.usage = Usage{
				Reported:    len(response.Usage) > 0 && !bytes.Equal(bytes.TrimSpace(response.Usage), []byte("null")),
				InputTokens: usage.PromptTokens, OutputTokens: usage.CompletionTokens,
				TotalTokens: usage.TotalTokens, ReasoningTokens: usage.CompletionTokensDetails.ReasoningTokens,
			}
			for _, choice := range response.Choices {
				message := choice.Message
				if strings.TrimSpace(message.ReasoningContent) != "" || strings.TrimSpace(message.Reasoning) != "" {
					result.signals.HasThinking = true
					result.signals.HasReasoningDelta = true
				}
				result.signals.VisibleTokens += qualityEstimatedTokens(qualityTextFromRaw(message.Content))
				if len(message.ToolCalls) > 0 || len(message.FunctionCall) > 0 && !bytes.Equal(bytes.TrimSpace(message.FunctionCall), []byte("null")) {
					result.signals.ToolOutput = true
				}
			}
		}
	case audit.OperationMessages:
		var response struct {
			ID      string `json:"id"`
			Content []struct {
				Type     string `json:"type"`
				Thinking string `json:"thinking"`
				Text     string `json:"text"`
			} `json:"content"`
			Usage struct {
				InputTokens  int64 `json:"input_tokens"`
				OutputTokens int64 `json:"output_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(body, &response) == nil {
			result.responseID = response.ID
			result.usage = Usage{Reported: response.Usage.InputTokens != 0 || response.Usage.OutputTokens != 0, InputTokens: response.Usage.InputTokens, OutputTokens: response.Usage.OutputTokens}
			for _, block := range response.Content {
				switch block.Type {
				case "thinking":
					if strings.TrimSpace(block.Thinking) != "" {
						result.signals.HasThinking = true
						result.signals.HasReasoningDelta = true
					}
				case "text":
					result.signals.VisibleTokens += qualityEstimatedTokens(block.Text)
				case "tool_use", "server_tool_use":
					result.signals.ToolOutput = true
				}
			}
		}
	default:
		var response struct {
			ID     string `json:"id"`
			Output []struct {
				Type             string `json:"type"`
				OutputText       string `json:"output_text"`
				EncryptedContent string `json:"encrypted_content"`
				Summary          []struct {
					Text string `json:"text"`
				} `json:"summary"`
				Content json.RawMessage `json:"content"`
			} `json:"output"`
			Usage json.RawMessage `json:"usage"`
		}
		var usage struct {
			InputTokens         int64 `json:"input_tokens"`
			OutputTokens        int64 `json:"output_tokens"`
			TotalTokens         int64 `json:"total_tokens"`
			OutputTokensDetails struct {
				ReasoningTokens int64 `json:"reasoning_tokens"`
			} `json:"output_tokens_details"`
		}
		if json.Unmarshal(body, &response) == nil {
			result.responseID = response.ID
			_ = json.Unmarshal(response.Usage, &usage)
			result.usage = Usage{
				Reported:    len(response.Usage) > 0 && !bytes.Equal(bytes.TrimSpace(response.Usage), []byte("null")),
				InputTokens: usage.InputTokens, OutputTokens: usage.OutputTokens,
				TotalTokens: usage.TotalTokens, ReasoningTokens: usage.OutputTokensDetails.ReasoningTokens,
			}
			visibleTokens := int64(0)
			for _, item := range response.Output {
				if item.Type == "reasoning" {
					if encrypted := len(strings.TrimSpace(item.EncryptedContent)); encrypted > result.signals.EncryptedBytes {
						result.signals.EncryptedBytes = encrypted
					}
					for _, summary := range item.Summary {
						if strings.TrimSpace(summary.Text) != "" {
							result.signals.HasThinking = true
							result.signals.HasReasoningDelta = true
						}
					}
					if strings.TrimSpace(qualityTextFromRaw(item.Content)) != "" {
						result.signals.HasThinking = true
						result.signals.HasReasoningDelta = true
					}
					continue
				}
				if item.Type == "message" {
					visible := item.OutputText
					if strings.TrimSpace(visible) == "" {
						visible = qualityTextFromRaw(item.Content)
					}
					visibleTokens += qualityEstimatedTokens(visible)
					continue
				}
				if item.Type != "" {
					result.signals.ToolOutput = true
				}
			}
			result.signals.VisibleTokens += visibleTokens
		}
	}
	result.signals.OutputTokens = result.usage.OutputTokens
	result.signals.ReasoningTokens = result.usage.ReasoningTokens
	if result.signals.ToolOutput || result.signals.HasReasoningDelta {
		result.verdict = QualityDeliver
	} else if qualityBodyHasNoReasoningEvidence(result.signals, result.usage, operation) {
		result.verdict = QualityDeliver
	} else if result.signals.VisibleTokens >= minOutputTokens {
		result.verdict = QualityWithhold
	} else {
		result.verdict = QualityDeliver
	}
	return result
}

func qualityBodyHasNoReasoningEvidence(signals QualityStreamSignals, usage Usage, operation audit.Operation) bool {
	if signals.HasReasoningDelta {
		return false
	}
	switch operation {
	case audit.OperationResponses:
		return signals.EncryptedBytes == 0 && usage.Reported && usage.ReasoningTokens == 0
	case audit.OperationChat:
		return usage.ReasoningTokens == 0
	default:
		return false
	}
}

func qualityTextFromRaw(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	var parts []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &parts) == nil {
		var result strings.Builder
		for _, part := range parts {
			result.WriteString(part.Text)
		}
		return result.String()
	}
	return ""
}

func qualityEstimatedTokens(text string) int64 {
	runes := utf8.RuneCountInString(text)
	if runes == 0 {
		return 0
	}
	return int64((runes + 3) / 4)
}

func peekQualityBody(body io.ReadCloser, operation audit.Operation, minOutputTokens int64) (io.ReadCloser, qualityBodyInspection, bool, error) {
	if body == nil {
		return io.NopCloser(bytes.NewReader(nil)), qualityBodyInspection{}, false, nil
	}
	raw, err := io.ReadAll(io.LimitReader(body, qualityBodyMaxBytes+1))
	if err != nil {
		return &replayReadCloser{Reader: io.MultiReader(bytes.NewReader(raw), body), source: body}, qualityBodyInspection{}, false, err
	}
	if len(raw) > qualityBodyMaxBytes {
		return &replayReadCloser{Reader: io.MultiReader(bytes.NewReader(raw), body), source: body}, qualityBodyInspection{}, false, nil
	}
	_ = body.Close()
	return io.NopCloser(bytes.NewReader(raw)), inspectQualityBody(raw, operation, minOutputTokens), true, nil
}
