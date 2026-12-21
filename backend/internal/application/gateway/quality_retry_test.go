package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	accountapp "github.com/chenyme/grok2api/backend/internal/application/account"
	clientkeyapp "github.com/chenyme/grok2api/backend/internal/application/clientkey"
	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	inferencedomain "github.com/chenyme/grok2api/backend/internal/domain/inference"
	modeldomain "github.com/chenyme/grok2api/backend/internal/domain/model"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/provider/conversation"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
	neterrorpkg "github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

func TestClassifyQualityHold(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		sig  QualityStreamSignals
		want QualityVerdict
	}{
		{name: "thinking delivers", sig: QualityStreamSignals{HasThinking: true, HasReasoningDelta: true, VisibleTokens: 10}, want: QualityDeliver},
		{name: "terminal cipher-only reasoning evidence withholds", sig: QualityStreamSignals{HasThinking: true, VisibleTokens: 64, ReasoningTokens: 1429, EncryptedBytes: 6688, Terminal: true}, want: QualityWithhold},
		{name: "terminal reasoning delta delivers", sig: QualityStreamSignals{HasThinking: true, HasReasoningDelta: true, VisibleTokens: 64, ReasoningTokens: 89, EncryptedBytes: 342, Terminal: true}, want: QualityDeliver},
		{name: "usage reasoning tokens alone withhold", sig: QualityStreamSignals{ReasoningTokens: 40, VisibleTokens: 80, Terminal: true}, want: QualityWithhold},
		{name: "visible 32 no think withhold", sig: QualityStreamSignals{VisibleTokens: 32, Terminal: true}, want: QualityWithhold},
		{name: "tool output delivers at completion", sig: QualityStreamSignals{ToolOutput: true, Terminal: true}, want: QualityDeliver},
		{name: "tool output waits for completion", sig: QualityStreamSignals{ToolOutput: true}, want: QualityWait},
		{name: "tool output delivers at timeout", sig: QualityStreamSignals{ToolOutput: true, HoldExpired: true}, want: QualityDeliver},
		{name: "thinking and tool output delivers", sig: QualityStreamSignals{HasThinking: true, HasReasoningDelta: true, ToolOutput: true, Terminal: true}, want: QualityDeliver},
		{name: "tool output ignores reasoning and visible counts", sig: QualityStreamSignals{ToolOutput: true, ReasoningTokens: 400, EncryptedBytes: 1024, VisibleTokens: 400, Terminal: true}, want: QualityDeliver},
		{name: "Responses terminal with no reasoning evidence delivers", sig: QualityStreamSignals{Protocol: qualityProtocolResponses, UsageReported: true, Terminal: true, VisibleTokens: 80}, want: QualityDeliver},
		{name: "Anthropic terminal without encrypted evidence delivers", sig: QualityStreamSignals{Protocol: qualityProtocolAnthropic, Terminal: true, VisibleTokens: 80}, want: QualityDeliver},
		{name: "no evidence before terminal waits", sig: QualityStreamSignals{Protocol: qualityProtocolResponses, UsageReported: true, VisibleTokens: 64}, want: QualityWait},
		{name: "no evidence at hold expiry delivers", sig: QualityStreamSignals{Protocol: qualityProtocolResponses, UsageReported: true, VisibleTokens: 64, HoldExpired: true}, want: QualityDeliver},
		{name: "reasoning usage is evidence", sig: QualityStreamSignals{Protocol: qualityProtocolResponses, UsageReported: true, ReasoningTokens: 12, VisibleTokens: 64, Terminal: true}, want: QualityWithhold},
		{name: "encrypted content is evidence", sig: QualityStreamSignals{Protocol: qualityProtocolResponses, UsageReported: true, EncryptedBytes: 12, VisibleTokens: 64, Terminal: true}, want: QualityWithhold},
		{name: "output 40 no think withhold", sig: QualityStreamSignals{OutputTokens: 40, Terminal: true}, want: QualityWithhold},
		{name: "short visible output ignores inflated total", sig: QualityStreamSignals{VisibleTokens: 1, OutputTokens: 80, Terminal: true}, want: QualityDeliver},
		{name: "short no think delivers", sig: QualityStreamSignals{VisibleTokens: 10, Terminal: true}, want: QualityDeliver},
		{name: "empty terminal waits for transport handling", sig: QualityStreamSignals{Terminal: true}, want: QualityWait},
		{name: "midstream enough content waits for terminal evidence", sig: QualityStreamSignals{VisibleTokens: 64}, want: QualityWait},
		{name: "stub midstream waits even with enough visible", sig: QualityStreamSignals{ReasoningStarted: true, VisibleTokens: 64}, want: QualityWait},
		{name: "stub hold expiry without evidence delivers", sig: QualityStreamSignals{ReasoningStarted: true, VisibleTokens: 64, HoldExpired: true}, want: QualityDeliver},
		{name: "stub-only hold expiry keeps waiting", sig: QualityStreamSignals{ReasoningStarted: true, HoldExpired: true}, want: QualityWait},
		{name: "stub terminal without evidence delivers", sig: QualityStreamSignals{Protocol: qualityProtocolChat, ReasoningStarted: true, VisibleTokens: 64, Terminal: true, UsageReported: true}, want: QualityDeliver},
		{name: "wait for more", sig: QualityStreamSignals{VisibleTokens: 8}, want: QualityWait},
		{name: "hold expired short delivers", sig: QualityStreamSignals{VisibleTokens: 8, HoldExpired: true}, want: QualityDeliver},
		{name: "hold expired empty waits", sig: QualityStreamSignals{HoldExpired: true}, want: QualityWait},
		{name: "hold expired zero tokens waits", sig: QualityStreamSignals{VisibleTokens: 0, OutputTokens: 0, HoldExpired: true}, want: QualityWait},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := ClassifyQualityHold(test.sig, 32); got != test.want {
				t.Fatalf("ClassifyQualityHold() = %s, want %s", got, test.want)
			}
		})
	}
}

func TestRecordQualityInspectionLogsRetryDiagnostics(t *testing.T) {
	var output strings.Builder
	service := &Service{logger: slog.New(slog.NewTextHandler(&output, nil))}

	service.recordQualityInspection(
		context.Background(),
		Input{RequestID: "request-123"},
		audit.Operation("responses.create"),
		accountdomain.Credential{ID: 42},
		QualityDeliver,
		QualityStreamSignals{},
		Usage{},
		0,
		true,
		qualityRetryDiag{
			CrossAccountReplay: false,
			RoutingHasNext:     true,
			HasCandidate:       false,
			Pinned:             true,
		},
		0,
		QualityRetryRuntime{MaxAttempts: 1},
		audit.Record{},
		time.Now(),
		nil,
		"",
	)

	for _, field := range []string{
		"has_next_account=true",
		"cross_account_replay=false",
		"routing_has_next=true",
		"has_candidate=false",
		"pinned=true",
	} {
		if !strings.Contains(output.String(), field) {
			t.Errorf("quality_hold_result log missing %q: %s", field, output.String())
		}
	}
}

func TestClassifyQualityHoldBeforeTerminalWaitsForRealReasoning(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		sig  QualityStreamSignals
		want QualityVerdict
	}{
		{
			name: "dump detectors cannot withhold midstream",
			sig: QualityStreamSignals{
				HasThinking: true, VisibleTokens: 400, ReasoningTokens: 400,
				EncryptedBytes: 2048, FirstVisible: true, VisibleFlushMS: 1,
			},
			want: QualityWait,
		},
		{
			name: "missing-thinking output waits midstream",
			sig: QualityStreamSignals{
				Protocol: qualityProtocolResponses, UsageReported: true,
				VisibleTokens: 64, OutputTokens: 64,
			},
			want: QualityWait,
		},
		{
			name: "real reasoning delta may deliver",
			sig: QualityStreamSignals{
				HasThinking: true, HasReasoningDelta: true, VisibleTokens: 400,
				ReasoningTokens: 400, EncryptedBytes: 2048, FirstVisible: true, VisibleFlushMS: 1,
			},
			want: QualityDeliver,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := ClassifyQualityHold(test.sig, 32); got != test.want {
				t.Fatalf("ClassifyQualityHold() = %s, want %s", got, test.want)
			}
		})
	}
}

func TestClassifyQualityHoldAtExpiry(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		sig  QualityStreamSignals
		want QualityVerdict
	}{
		{
			name: "tool output delivers",
			sig:  QualityStreamSignals{ToolOutput: true, HoldExpired: true, VisibleTokens: 64},
			want: QualityDeliver,
		},
		{
			name: "no reasoning evidence delivers",
			sig:  QualityStreamSignals{HoldExpired: true, VisibleTokens: 64, OutputTokens: 64},
			want: QualityDeliver,
		},
		{
			name: "evidence and visible output withholds",
			sig: QualityStreamSignals{
				HoldExpired: true, EncryptedBytes: 300, VisibleTokens: 32,
			},
			want: QualityWithhold,
		},
		{
			name: "evidence without enough visible output waits",
			sig:  QualityStreamSignals{HoldExpired: true, EncryptedBytes: 300},
			want: QualityWait,
		},
		{
			name: "evidence with a real reasoning delta delivers",
			sig: QualityStreamSignals{
				HoldExpired: true, HasReasoningDelta: true, ReasoningTokens: 40,
				EncryptedBytes: 300, VisibleTokens: 32,
			},
			want: QualityDeliver,
		},
		{
			name: "evidence-backed burst detector withholds",
			sig: QualityStreamSignals{
				HoldExpired: true, ReasoningTokens: 954, VisibleTokens: 2,
				EncryptedBytes: 4000, EncryptedFloor: 3816,
			},
			want: QualityWithhold,
		},
		{
			name: "empty stream stays available to transport handling",
			sig:  QualityStreamSignals{HoldExpired: true},
			want: QualityWait,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := ClassifyQualityHold(test.sig, 32); got != test.want {
				t.Fatalf("ClassifyQualityHold() = %s, want %s", got, test.want)
			}
		})
	}
}

func TestPeekQualityStreamToolCallsDeliverForEachProtocol(t *testing.T) {
	tests := []struct {
		name     string
		protocol string
		stream   string
	}{
		{
			name:     "Responses function call",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.output_item.added","item":{"id":"fc_1","type":"function_call","name":"lookup"}}`,
				`data: {"type":"response.completed","response":{"id":"resp_1","status":"completed"}}`,
			),
		},
		{
			name:     "Chat tool calls",
			protocol: qualityProtocolChat,
			stream: sse(
				`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]}}]}`,
				"data: [DONE]",
			),
		},
		{
			name:     "Anthropic tool use",
			protocol: qualityProtocolAnthropic,
			stream: sse(
				`event: content_block_start`,
				`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tool_1","name":"lookup","input":{}}}`,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
			),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			replay, verdict, _, _, err := peekQualityStream(context.Background(), io.NopCloser(strings.NewReader(test.stream)), test.protocol, QualityRetryRuntime{MinOutputTokens: 32})
			if err != nil {
				t.Fatal(err)
			}
			defer replay.Close()
			if verdict != QualityDeliver {
				t.Fatalf("verdict = %s, want deliver", verdict)
			}
		})
	}
}

func TestObserveQualityReasoningEvidenceMarkerForEachProtocol(t *testing.T) {
	for _, protocol := range []string{qualityProtocolResponses, qualityProtocolChat, qualityProtocolAnthropic} {
		t.Run(protocol, func(t *testing.T) {
			state := qualityScanState{protocol: protocol}
			ObserveQualityChunk(&state, []byte(qualityReasoningEvidenceSSEComment+" 982\n\n"))
			signals := state.signals()
			if signals.EncryptedBytes != 982 {
				t.Fatalf("encrypted bytes = %d, want 982", signals.EncryptedBytes)
			}
		})
	}
}

func TestInspectQualityBodyClassifiesProtocols(t *testing.T) {
	tests := []struct {
		name      string
		operation audit.Operation
		body      string
		want      QualityVerdict
		thinking  bool
		tool      bool
	}{
		{"Responses tool call", audit.OperationResponses, `{"output":[{"type":"function_call","name":"lookup"}]}`, QualityDeliver, false, true},
		{"Responses reasoning", audit.OperationResponses, `{"output":[{"type":"reasoning","summary":[{"text":"considering"}]},{"type":"message","content":[{"type":"output_text","text":"answer"}]}]}`, QualityDeliver, true, false},
		{"Responses no evidence", audit.OperationResponses, `{"output":[{"type":"message","content":[{"type":"output_text","text":"` + strings.Repeat("visible answer ", 8) + `"}]}],"usage":{"output_tokens":32,"output_tokens_details":{"reasoning_tokens":0}}}`, QualityDeliver, false, false},
		{"Responses encrypted evidence", audit.OperationResponses, `{"output":[{"type":"reasoning","encrypted_content":"cipher"},{"type":"message","content":[{"type":"output_text","text":"` + strings.Repeat("visible answer ", 8) + `"}]}],"usage":{"output_tokens":32,"output_tokens_details":{"reasoning_tokens":0}}}`, QualityWithhold, false, false},
		{"Responses reasoning usage", audit.OperationResponses, `{"output":[{"type":"message","content":[{"type":"output_text","text":"` + strings.Repeat("visible answer ", 8) + `"}]}],"usage":{"output_tokens":32,"output_tokens_details":{"reasoning_tokens":12}}}`, QualityWithhold, false, false},
		{"Chat tool call", audit.OperationChat, `{"choices":[{"message":{"tool_calls":[{"id":"call_1"}]}}]}`, QualityDeliver, false, true},
		{"Chat no reasoning evidence", audit.OperationChat, `{"choices":[{"message":{"content":"` + strings.Repeat("visible answer ", 8) + `"}}],"usage":{"completion_tokens":32,"completion_tokens_details":{"reasoning_tokens":0}}}`, QualityDeliver, false, false},
		{"Chat reasoning usage", audit.OperationChat, `{"choices":[{"message":{"content":"` + strings.Repeat("visible answer ", 8) + `"}}],"usage":{"completion_tokens":32,"completion_tokens_details":{"reasoning_tokens":12}}}`, QualityWithhold, false, false},
		{"Chat reasoning", audit.OperationChat, `{"choices":[{"message":{"reasoning_content":"considering","content":"answer"}}]}`, QualityDeliver, true, false},
		{"Chat multimodal text without reasoning evidence", audit.OperationChat, `{"choices":[{"message":{"content":[{"type":"text","text":"` + strings.Repeat("visible answer ", 8) + `"}]}}]}`, QualityDeliver, false, false},
		{"Messages tool use", audit.OperationMessages, `{"content":[{"type":"tool_use","id":"tool_1","name":"lookup"}]}`, QualityDeliver, false, true},
		{"Messages thinking", audit.OperationMessages, `{"content":[{"type":"thinking","thinking":"considering"}]}`, QualityDeliver, true, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := inspectQualityBody([]byte(test.body), test.operation, 8)
			if got.verdict != test.want || got.signals.HasThinking != test.thinking || got.signals.ToolOutput != test.tool {
				t.Fatalf("inspection = %#v, want verdict %s thinking=%t tool=%t", got, test.want, test.thinking, test.tool)
			}
		})
	}
}

func TestPeekQualityBodyPassesThroughBodiesOverLimit(t *testing.T) {
	original := strings.Repeat("x", qualityBodyMaxBytes+4096)
	body, _, checked, err := peekQualityBody(io.NopCloser(strings.NewReader(original)), audit.OperationResponses, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	if checked {
		t.Fatal("oversized body was inspected")
	}
	replayed, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	if string(replayed) != original {
		t.Fatalf("replayed body length = %d, want %d", len(replayed), len(original))
	}
}

func TestClassifyQualityHoldBurst(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		sig  QualityStreamSignals
		want QualityVerdict
	}{
		{
			name: "hold-expired hello dump withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 2, ReasoningTokens: 954, EncryptedBytes: 4000, EncryptedFloor: 3816, HoldExpired: true},
			want: QualityWithhold,
		},
		{
			name: "hold-expired evidence-backed long answer withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 200, ReasoningTokens: 954, EncryptedBytes: 8000, EncryptedFloor: 3816, HoldExpired: true},
			want: QualityWithhold,
		},
		{
			name: "cipher-only visible streamed 2s still waits",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 200, ReasoningTokens: 954, EncryptedBytes: 8000, EncryptedFloor: 3816, FirstVisible: true, VisibleFlushMS: 2500},
			want: QualityWait,
		},
		{
			name: "barely-over-floor terminal flush withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 50, ReasoningTokens: 60, EncryptedBytes: 300, EncryptedFloor: 256, FirstVisible: true, VisibleFlushMS: 100, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "large cipher terminal flush without plaintext withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 50, ReasoningTokens: 60, EncryptedBytes: 2000, EncryptedFloor: 256, FirstVisible: true, VisibleFlushMS: 100, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "floor-met short visible terminal dump withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 3, ReasoningTokens: 1371, EncryptedBytes: 8000, EncryptedFloor: 5484, FirstVisible: true, VisibleFlushMS: 200, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "floor-met 8 visible terminal dump withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 8, ReasoningTokens: 140, EncryptedBytes: 2000, EncryptedFloor: 560, FirstVisible: true, VisibleFlushMS: 660, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "floor-met long visible terminal fast flush withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 80, ReasoningTokens: 140, EncryptedBytes: 2000, EncryptedFloor: 560, FirstVisible: true, VisibleFlushMS: 200, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "18190 fake enc 11s first-token dump withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 1425, ReasoningTokens: 1416, EncryptedBytes: 8000, EncryptedFloor: 5664, FirstVisible: true, VisibleFlushMS: 4, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "18190 fake enc 1.8s 1962-token dump withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 1962, ReasoningTokens: 1813, EncryptedBytes: 8000, EncryptedFloor: 7252, FirstVisible: true, VisibleFlushMS: 1776, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "plaintext thinking EOS dump withholds on reasoning ratio",
			sig:  QualityStreamSignals{HasThinking: true, HasReasoningDelta: true, VisibleTokens: 9, OutputTokens: 1425, ReasoningTokens: 1416, EncryptedBytes: 8000, FirstVisible: true, VisibleFlushMS: 4, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "18183 vis7 chat dump withholds without minOutput",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 7, OutputTokens: 3812, ReasoningTokens: 3805, EncryptedBytes: 8000, EncryptedFloor: 15220, FirstVisible: true, VisibleFlushMS: 1, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "18183 vis1 chat dump withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 1, OutputTokens: 2313, ReasoningTokens: 2312, EncryptedBytes: 4000, EncryptedFloor: 9248, FirstVisible: true, VisibleFlushMS: 1, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "plaintext thinking slow stream still delivers",
			sig:  QualityStreamSignals{HasThinking: true, HasReasoningDelta: true, VisibleTokens: 400, OutputTokens: 900, ReasoningTokens: 500, FirstVisible: true, VisibleFlushMS: 8000, Terminal: true},
			want: QualityDeliver,
		},
		{
			name: "cipher stub 128k drool withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 128000, ReasoningTokens: 0, EncryptedBytes: 800, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "cipher stub hold-expired short answer withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 64, ReasoningTokens: 0, EncryptedBytes: 400, HoldExpired: true},
			want: QualityWithhold,
		},
		{
			name: "cipher stub hold-expired 1024 visible withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 1024, ReasoningTokens: 0, EncryptedBytes: 400, HoldExpired: true},
			want: QualityWithhold,
		},
		{
			name: "plaintext thinking with visible still delivers",
			sig:  QualityStreamSignals{HasThinking: true, HasReasoningDelta: true, VisibleTokens: 64, ReasoningTokens: 0, EncryptedBytes: 400, HoldExpired: true},
			want: QualityDeliver,
		},
		{
			name: "cipher-only no visible waits at expiry",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 0, EncryptedBytes: 800, HoldExpired: true},
			want: QualityWait,
		},
		{
			name: "18190 smoke 107ms 1798-token dump withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 1798, ReasoningTokens: 1730, EncryptedBytes: 8000, EncryptedFloor: 6920, FirstVisible: true, VisibleFlushMS: 107, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "cipher-only terminal dump withholds",
			sig:  QualityStreamSignals{HasThinking: true, VisibleTokens: 50, ReasoningTokens: 1730, EncryptedBytes: 8000, EncryptedFloor: 6920, FirstVisible: true, VisibleFlushMS: 50, Terminal: true},
			want: QualityWithhold,
		},
		{
			name: "usage-only vis7 heavy reasoning 1ms flush withholds",
			sig:  QualityStreamSignals{VisibleTokens: 7, OutputTokens: 3812, ReasoningTokens: 3805, FirstVisible: true, VisibleFlushMS: 1, Terminal: true, UsageReported: true},
			want: QualityWithhold,
		},
		{
			name: "usage-only vis1 heavy reasoning 1ms flush withholds",
			sig:  QualityStreamSignals{VisibleTokens: 1, OutputTokens: 2313, ReasoningTokens: 2312, FirstVisible: true, VisibleFlushMS: 1, Terminal: true, UsageReported: true},
			want: QualityWithhold,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := ClassifyQualityHold(test.sig, 8); got != test.want {
				t.Fatalf("ClassifyQualityHold() = %s, want %s (%#v)", got, test.want, test.sig)
			}
		})
	}
}

func TestClassifyQualityHoldBurstUsesConfiguredFloor(t *testing.T) {
	t.Parallel()
	configuredHigh := QualityStreamSignals{
		HasThinking: true, VisibleTokens: 40, ReasoningTokens: 100,
		EncryptedBytes: 1100, EncryptedFloor: 1024, UsageReported: true,
		FirstVisible: true, VisibleFlushMS: 100, Terminal: true,
	}
	if got := ClassifyQualityHold(configuredHigh, 8); got != QualityWithhold {
		t.Fatalf("configured high floor verdict = %s, want withhold", got)
	}
	configuredMiss := QualityStreamSignals{
		HasThinking: true, VisibleTokens: 40, ReasoningTokens: 60,
		EncryptedBytes: 300, EncryptedFloor: 4096, UsageReported: true,
		FirstVisible: true, VisibleFlushMS: 100, Terminal: true,
	}
	if got := ClassifyQualityHold(configuredMiss, 8); got != QualityWithhold {
		t.Fatalf("terminal reasoning evidence without a delta must withhold: %s", got)
	}
}

func TestEncryptedThinkingFloorSaturates(t *testing.T) {
	t.Parallel()
	if got := encryptedThinkingFloor(256, 16, math.MaxInt64); got != math.MaxInt64 {
		t.Fatalf("overflowing floor = %d, want %d", got, int64(math.MaxInt64))
	}
}

func TestAutoDisableFirstOutputSpeedHit(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "output-speed-disable.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accounts := relational.NewAccountRepository(database)
	credential, _, err := accounts.UpsertByIdentity(ctx, accountdomain.Credential{
		Provider: accountdomain.ProviderBuild, Name: "degraded-speed", SourceKey: "degraded-speed", EncryptedAccessToken: "encrypted",
		Enabled: true, AuthStatus: accountdomain.AuthStatusActive, Priority: 10, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	selector := NewSelector(accounts, memory.NewConcurrencyLimiter(), memory.NewStickyStore(), nil, time.Hour, time.Second, time.Minute)
	service := &Service{selector: selector, logger: slog.Default()}
	firstTokenMS := int64(1_000)
	record := audit.Record{
		RequestID: "degraded-speed", Provider: string(accountdomain.ProviderBuild), Streaming: true, StatusCode: http.StatusOK,
		OutputTokens: 120, FirstTokenMS: &firstTokenMS, DurationMS: 1_300,
	}
	cfg := normalizeQualityRetry(QualityRetryRuntime{Enabled: true, AutoDisable: true, MinOutputTokens: 32})
	if err := service.applyOutputSpeedPenalty(ctx, record, credential, cfg, false); err != nil {
		t.Fatal(err)
	}
	healthy, err := accounts.Get(ctx, credential.ID)
	if err != nil || !healthy.Enabled {
		t.Fatalf("below-threshold hit must remain scheduled: %#v, err=%v", healthy, err)
	}
	record.DurationMS = 1_200
	record.Operation = audit.OperationCompaction
	if err := service.applyOutputSpeedPenalty(ctx, record, credential, cfg, false); err != nil {
		t.Fatal(err)
	}
	compacted, err := accounts.Get(ctx, credential.ID)
	if err != nil || !compacted.Enabled {
		t.Fatalf("compaction must remain exempt from speed penalties: %#v, err=%v", compacted, err)
	}
	record.Operation = audit.OperationResponses
	if err := service.applyOutputSpeedPenalty(ctx, record, credential, cfg, false); err != nil {
		t.Fatal(err)
	}
	disabled, err := accounts.Get(ctx, credential.ID)
	if err != nil || disabled.Enabled {
		t.Fatalf("first degraded-speed hit must disable: %#v, err=%v", disabled, err)
	}
}

func TestDecideQualityRetry(t *testing.T) {
	t.Parallel()
	if got := DecideQualityRetry(QualityDeliver, 0, 2, qualityRetryFailOpen); got != QualityActionDeliver {
		t.Fatalf("deliver verdict: %s", got)
	}
	if got := DecideQualityRetry(QualityWithhold, 0, 2, qualityRetryFailOpen); got != QualityActionRetry {
		t.Fatalf("first withhold: %s", got)
	}
	if got := DecideQualityRetry(QualityWithhold, 1, 2, qualityRetryFailOpen); got != QualityActionDeliverLast {
		t.Fatalf("last fail-open: %s", got)
	}
	if got := DecideQualityRetry(QualityWithhold, 1, 2, qualityRetryFailClosed); got != QualityActionReject {
		t.Fatalf("last fail-closed: %s", got)
	}
	if got := DecideQualityRetry(QualityWithhold, 0, 1, qualityRetryFailOpen); got != QualityActionDeliverLast {
		t.Fatalf("max 1 fail-open: %s", got)
	}
	if got := DecideQualityRetry(QualityWithhold, 5, 0, ""); got != QualityActionReject {
		t.Fatalf("zero-value policy must use fail-closed default: %s", got)
	}
}

func TestDecideQualityRetryLastWithholdIsMaxAttemptsMinusOne(t *testing.T) {
	t.Parallel()
	for _, maxAttempts := range []int{1, 2, 3, 6} {
		last := maxAttempts - 1
		if got := DecideQualityRetry(QualityWithhold, last, maxAttempts, qualityRetryFailOpen); got != QualityActionDeliverLast {
			t.Fatalf("fail-open last withhold max=%d index=%d got %s", maxAttempts, last, got)
		}
		if got := DecideQualityRetry(QualityWithhold, last, maxAttempts, qualityRetryFailClosed); got != QualityActionReject {
			t.Fatalf("fail-closed last withhold max=%d index=%d got %s", maxAttempts, last, got)
		}
		if last > 0 {
			if got := DecideQualityRetry(QualityWithhold, last-1, maxAttempts, qualityRetryFailOpen); got != QualityActionRetry {
				t.Fatalf("pre-last should retry max=%d index=%d got %s", maxAttempts, last-1, got)
			}
		}
	}
}

func TestCommitQualityHold(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		verdict        QualityVerdict
		qualityAttempt int
		maxAttempts    int
		hasNext        bool
		onExhausted    string
		wantAction     QualityRetryAction
		wantAudit      bool
		wantKeep       bool
	}{
		{
			name:    "first withhold + hasNext → Retry+Audit",
			verdict: QualityWithhold, qualityAttempt: 0, maxAttempts: 2, hasNext: true, onExhausted: qualityRetryFailOpen,
			wantAction: QualityActionRetry, wantAudit: true, wantKeep: false,
		},
		{
			name:    "last withhold fail-open → DeliverLast+KeepBody",
			verdict: QualityWithhold, qualityAttempt: 1, maxAttempts: 2, hasNext: true, onExhausted: qualityRetryFailOpen,
			wantAction: QualityActionDeliverLast, wantAudit: false, wantKeep: true,
		},
		{
			name:    "last withhold fail-closed → Reject+Audit",
			verdict: QualityWithhold, qualityAttempt: 1, maxAttempts: 2, hasNext: true, onExhausted: qualityRetryFailClosed,
			wantAction: QualityActionReject, wantAudit: true, wantKeep: false,
		},
		{
			name:    "routing exhausted even at qualityAttempt=0 → not Retry",
			verdict: QualityWithhold, qualityAttempt: 0, maxAttempts: 2, hasNext: false, onExhausted: qualityRetryFailOpen,
			wantAction: QualityActionDeliverLast, wantAudit: false, wantKeep: true,
		},
		{
			name:    "thinking delivers keep body",
			verdict: QualityDeliver, qualityAttempt: 0, maxAttempts: 2, hasNext: true, onExhausted: qualityRetryFailOpen,
			wantAction: QualityActionDeliver, wantAudit: false, wantKeep: true,
		},
		{
			name:    "switch 5 times: attempt 4 of 6 still retries",
			verdict: QualityWithhold, qualityAttempt: 4, maxAttempts: 6, hasNext: true, onExhausted: qualityRetryFailClosed,
			wantAction: QualityActionRetry, wantAudit: true, wantKeep: false,
		},
		{
			name:    "switch 5 times: attempt 5 of 6 fail-closed rejects no body",
			verdict: QualityWithhold, qualityAttempt: 5, maxAttempts: 6, hasNext: true, onExhausted: qualityRetryFailClosed,
			wantAction: QualityActionReject, wantAudit: true, wantKeep: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got := CommitQualityHold(test.verdict, test.qualityAttempt, test.maxAttempts, test.hasNext, test.onExhausted)
			if got.Action != test.wantAction || got.Audit != test.wantAudit || got.KeepBody != test.wantKeep {
				t.Fatalf("CommitQualityHold() = %+v, want action=%s audit=%t keep=%t", got, test.wantAction, test.wantAudit, test.wantKeep)
			}
			if got.Action == QualityActionRetry && !test.hasNext {
				t.Fatal("routing exhausted must not Retry")
			}
		})
	}
}

func TestBoundQualityRetryWhenRoutingExhausted(t *testing.T) {
	t.Parallel()
	if got := BoundQualityRetry(QualityActionRetry, true, qualityRetryFailOpen); got != QualityActionRetry {
		t.Fatalf("has next: %s", got)
	}
	if got := BoundQualityRetry(QualityActionRetry, false, qualityRetryFailOpen); got != QualityActionDeliverLast {
		t.Fatalf("no next fail-open: %s", got)
	}
	if got := BoundQualityRetry(QualityActionRetry, false, qualityRetryFailClosed); got != QualityActionReject {
		t.Fatalf("no next fail-closed: %s", got)
	}
	if got := BoundQualityRetry(QualityActionDeliverLast, false, qualityRetryFailOpen); got != QualityActionDeliverLast {
		t.Fatalf("already last: %s", got)
	}
}

func TestSelectionSessionHasAvailableCandidate(t *testing.T) {
	t.Parallel()
	session := &selectionSession{
		values: []accountdomain.RoutingCandidate{
			{Credential: accountdomain.Credential{ID: 1}},
			{Credential: accountdomain.Credential{ID: 2}},
			{Credential: accountdomain.Credential{ID: 3}},
		},
		normalCandidates: []int{0, 1},
		probeCandidates:  []int{2},
		staleCandidates:  make(map[uint64]bool),
	}
	if !session.hasAvailableCandidate(map[uint64]bool{1: true}, false) {
		t.Fatal("second normal account should be available")
	}
	if session.hasAvailableCandidate(map[uint64]bool{1: true, 2: true}, false) {
		t.Fatal("routing attempt budget must not invent another normal account")
	}
	if !session.hasAvailableCandidate(map[uint64]bool{1: true, 2: true}, true) {
		t.Fatal("quota probe should be available when allowed")
	}
	if session.hasAvailableCandidate(map[uint64]bool{1: true, 2: true, 3: true}, true) {
		t.Fatal("fully excluded session should be exhausted")
	}
}

func sse(frames ...string) string {
	var b strings.Builder
	for _, frame := range frames {
		b.WriteString(frame)
		if !strings.HasSuffix(frame, "\n") {
			b.WriteByte('\n')
		}
		if !strings.HasSuffix(frame, "\n\n") {
			b.WriteByte('\n')
		}
	}
	return b.String()
}

func TestObserveQualityChunkThinkingChat(t *testing.T) {
	t.Parallel()
	state := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&state, []byte(sse(
		": grok2api-reasoning-start",
		`data: {"choices":[{"delta":{"thinking_content":"plan the game"}}]}`,
		`data: {"choices":[{"delta":{"content":"here is a game"}}]}`,
		`data: {"usage":{"completion_tokens":80,"completion_tokens_details":{"reasoning_tokens":40}}}`,
		"data: [DONE]",
	)))
	sig := state.signals()
	if !sig.HasThinking || !sig.Terminal || sig.ReasoningTokens != 40 {
		t.Fatalf("thinking fixture signals = %#v", sig)
	}
	if ClassifyQualityHold(sig, 32) != QualityDeliver {
		t.Fatalf("thinking fixture withheld")
	}
}

func TestObserveQualityChunkNoThinkEnoughChat(t *testing.T) {
	t.Parallel()
	state := qualityScanState{protocol: qualityProtocolChat}
	content := strings.Repeat("word ", 40) // 200 runes → 50 tokens
	ObserveQualityChunk(&state, []byte(sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}`,
		`data: {"usage":{"completion_tokens":50,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)))
	sig := state.signals()
	if sig.HasThinking || !sig.Terminal || sig.VisibleTokens < 32 {
		t.Fatalf("no-think fixture signals = %#v", sig)
	}
	if ClassifyQualityHold(sig, 32) != QualityDeliver {
		t.Fatalf("no-think without reasoning evidence should deliver, got %s (%#v)", ClassifyQualityHold(sig, 32), sig)
	}
}

func TestObserveQualityChunkShortNoThink(t *testing.T) {
	t.Parallel()
	state := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&state, []byte(sse(
		`data: {"choices":[{"delta":{"content":"ok"}}]}`,
		"data: [DONE]",
	)))
	sig := state.signals()
	if ClassifyQualityHold(sig, 32) != QualityDeliver {
		t.Fatalf("short no-think should deliver, got %s (%#v)", ClassifyQualityHold(sig, 32), sig)
	}
}

func TestObserveQualityChunkShortNoThinkIgnoresFakeReasoningUsage(t *testing.T) {
	t.Parallel()
	state := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&state, []byte(sse(
		": grok2api-reasoning-start",
		`data: {"choices":[{"delta":{"content":"OK"}}]}`,
		`data: {"usage":{"completion_tokens":80,"completion_tokens_details":{"reasoning_tokens":79}}}`,
		"data: [DONE]",
	)))
	sig := state.signals()
	if sig.VisibleTokens >= 32 || sig.OutputTokens != 80 || sig.ReasoningTokens != 79 {
		t.Fatalf("fake-usage short reply signals = %#v", sig)
	}
	if got := ClassifyQualityHold(sig, 32); got != QualityDeliver {
		t.Fatalf("short visible reply must not be withheld by inflated usage: %s (%#v)", got, sig)
	}
}

func TestSignalsVisibleIgnoresUsageCompletion(t *testing.T) {
	t.Parallel()
	content := "Hi"
	chat := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&chat, []byte(sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":2000,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)))
	chatSig := chat.signals()
	if chatSig.VisibleTokens > 4 || chatSig.OutputTokens != 2000 {
		t.Fatalf("chat must not treat usage completion as visible: %#v", chatSig)
	}

	resp := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&resp, []byte(sse(
		`data: {"type":"response.output_text.delta","delta":"`+content+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":2000,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)))
	respSig := resp.signals()
	if respSig.VisibleTokens != chatSig.VisibleTokens {
		t.Fatalf("chat/responses visible mismatch: chat=%#v responses=%#v", chatSig, respSig)
	}
	if respSig.VisibleTokens > 4 || respSig.OutputTokens != 2000 {
		t.Fatalf("responses must not treat usage output as visible: %#v", respSig)
	}
}

func TestObserveQualityChunkChatTinyVisibleHugeReasoningWithholds(t *testing.T) {
	t.Parallel()
	state := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&state, []byte(sse(
		": grok2api-reasoning-start",
		`data: {"choices":[{"delta":{"content":"你好"}}]}`,
		`data: {"usage":{"completion_tokens":3812,"completion_tokens_details":{"reasoning_tokens":3805}}}`,
		"data: [DONE]",
	)))
	sig := state.signals()
	if sig.HasReasoningDelta {
		t.Fatalf("stub+content must not count as reasoning delta: %#v", sig)
	}
	if sig.VisibleTokens >= 8 {
		t.Fatalf("tiny chat dump visible inflated: %#v", sig)
	}
	if got := ClassifyQualityHold(sig, 8); got != QualityWithhold {
		t.Fatalf("vis<8 reasoning dump must withhold: %s (%#v)", got, sig)
	}
}

func TestObserveQualityConvertedEncryptedThinking(t *testing.T) {
	t.Parallel()
	cipher := strings.Repeat("A", defaultMinEncryptedBytes*8)
	source := sse(
		`data: {"type":"response.created","response":{"id":"resp_1","model":"grok-4.6"}}`,
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"`+cipher+`"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","model":"grok-4.6","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)
	tests := []struct {
		name      string
		operation string
		protocol  string
		options   conversation.ResponseOptions
	}{
		{name: "chat", operation: conversation.OperationChat, protocol: qualityProtocolChat},
		{name: "messages", operation: conversation.OperationMessages, protocol: qualityProtocolAnthropic, options: conversation.ResponseOptions{AnthropicThinking: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			converted, err := io.ReadAll(conversation.ConvertResponseStreamWithOptions(
				io.NopCloser(strings.NewReader(source)), test.operation, test.options,
			))
			if err != nil {
				t.Fatal(err)
			}
			state := qualityScanState{protocol: test.protocol}
			ObserveQualityChunk(&state, converted)
			sig := state.signals()
			if !sig.HasThinking {
				t.Fatalf("converted encrypted thinking evidence was lost:\n%s", converted)
			}
			if got := ClassifyQualityHold(sig, 32); got != QualityWithhold {
				t.Fatalf("converted cipher dump without plaintext deltas must withhold: %s (%#v)", got, sig)
			}
		})
	}
}

func TestObserveQualityConvertedShortEncryptedStubDoesNotBypassFloor(t *testing.T) {
	t.Parallel()
	const stub = "gAAAA-cipher"
	source := sse(
		`data: {"type":"response.created","response":{"id":"resp_1","model":"grok-4.6"}}`,
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"`+stub+`"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","model":"grok-4.6","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)
	for _, test := range []struct {
		name      string
		operation string
		protocol  string
		options   conversation.ResponseOptions
	}{
		{name: "chat", operation: conversation.OperationChat, protocol: qualityProtocolChat},
		{name: "messages", operation: conversation.OperationMessages, protocol: qualityProtocolAnthropic, options: conversation.ResponseOptions{AnthropicThinking: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			converted, err := io.ReadAll(conversation.ConvertResponseStreamWithOptions(
				io.NopCloser(strings.NewReader(source)), test.operation, test.options,
			))
			if err != nil {
				t.Fatal(err)
			}
			state := qualityScanState{protocol: test.protocol}
			ObserveQualityChunk(&state, converted)
			sig := state.signals()
			if sig.HasThinking || sig.EncryptedBytes != len(stub) || !sig.ReasoningStarted {
				t.Fatalf("converted short stub signals = %#v\n%s", sig, converted)
			}
			if got := ClassifyQualityHold(sig, 32); got != QualityWithhold {
				t.Fatalf("converted short stub verdict = %s, want withhold", got)
			}
		})
	}
}

func TestObserveQualityChunkWhitespaceIsNotThinking(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		protocol string
		fixture  string
	}{
		{name: "chat", protocol: qualityProtocolChat, fixture: sse(`data: {"choices":[{"delta":{"reasoning_content":" \n\t"}}]}`)},
		{name: "responses", protocol: qualityProtocolResponses, fixture: sse(`data: {"type":"response.reasoning_summary_text.delta","delta":" \n\t"}`)},
		{name: "messages", protocol: qualityProtocolAnthropic, fixture: sse(`data: {"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":" \n\t"}}`)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := qualityScanState{protocol: test.protocol}
			ObserveQualityChunk(&state, []byte(test.fixture))
			if sig := state.signals(); sig.HasThinking {
				t.Fatalf("whitespace-only reasoning counted as thinking: %#v", sig)
			}
		})
	}
}

func TestObserveQualityChunkAnthropicSignatureIsThinking(t *testing.T) {
	t.Parallel()
	short := qualityScanState{protocol: qualityProtocolAnthropic}
	ObserveQualityChunk(&short, []byte(sse(
		`data: {"type":"content_block_delta","delta":{"type":"signature_delta","signature":"gAAAA-cipher"}}`,
	)))
	if sig := short.signals(); sig.HasThinking || !sig.ReasoningStarted || sig.EncryptedBytes == 0 {
		t.Fatalf("short Anthropic signature stub must not count as thinking: %#v", sig)
	}

	cipher := strings.Repeat("A", defaultMinEncryptedBytes)
	state := qualityScanState{protocol: qualityProtocolAnthropic}
	ObserveQualityChunk(&state, []byte(sse(
		`data: {"type":"content_block_delta","delta":{"type":"signature_delta","signature":"`+cipher+`"}}`,
	)))
	if sig := state.signals(); !sig.HasThinking || !sig.ReasoningStarted {
		t.Fatalf("floor-sized Anthropic signature must count as encrypted thinking: %#v", sig)
	}
}

func TestObserveQualityChunkResponsesReasoningItem(t *testing.T) {
	t.Parallel()
	fake := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&fake, []byte(sse(
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("hello ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)))
	fakeSig := fake.signals()
	if fakeSig.HasThinking {
		t.Fatalf("usage-only reasoning tokens must not count as thinking: %#v", fakeSig)
	}
	if !fakeSig.ReasoningStarted || fakeSig.ReasoningTokens != 60 {
		t.Fatalf("usage-only signals = %#v", fakeSig)
	}
	if ClassifyQualityHold(fakeSig, 32) != QualityWithhold {
		t.Fatalf("usage-only reasoning with no deltas must withhold: %#v", fakeSig)
	}

	real := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&real, []byte(sse(
		`data: {"type":"response.reasoning_summary_text.delta","delta":"plan the fix"}`,
		`data: {"type":"response.output_text.delta","delta":"hello"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)))
	realSig := real.signals()
	if !realSig.HasThinking || realSig.ReasoningTokens != 60 {
		t.Fatalf("streamed summary must count as thinking: %#v", realSig)
	}
	if ClassifyQualityHold(realSig, 32) != QualityDeliver {
		t.Fatalf("streamed reasoning summary should deliver: %#v", realSig)
	}

	short := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&short, []byte(sse(
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"gAAAA-cipher"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)))
	shortSig := short.signals()
	if shortSig.HasThinking {
		t.Fatalf("short encrypted stub must not count as thinking: %#v", shortSig)
	}
	if shortSig.EncryptedBytes == 0 || !shortSig.ReasoningStarted || shortSig.ReasoningTokens != 60 {
		t.Fatalf("short encrypted stub signals = %#v", shortSig)
	}
	if ClassifyQualityHold(shortSig, 32) != QualityWithhold {
		t.Fatalf("short encrypted stub must withhold: %#v", shortSig)
	}

	cipher := strings.Repeat("A", defaultMinEncryptedBytes*8)
	encrypted := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&encrypted, []byte(sse(
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"`+cipher+`"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":90,"output_tokens_details":{"reasoning_tokens":60}}}}`,
	)))
	encSig := encrypted.signals()
	if !encSig.HasThinking || encSig.ReasoningTokens != 60 || encSig.EncryptedBytes < defaultMinEncryptedBytes {
		t.Fatalf("encrypted reasoning item must count as thinking: %#v", encSig)
	}
	if ClassifyQualityHold(encSig, 32) != QualityWithhold {
		t.Fatalf("encrypted thinking without plaintext deltas must withhold: %#v", encSig)
	}

	floorCipher := strings.Repeat("A", defaultMinEncryptedBytes)
	undersized := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&undersized, []byte(sse(
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"`+floorCipher+`"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("word ", 40)+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":1200,"output_tokens_details":{"reasoning_tokens":1000}}}}`,
	)))
	underSig := undersized.signals()
	if underSig.HasThinking {
		t.Fatalf("256B cipher must not satisfy 1000 reasoning tokens: %#v", underSig)
	}
	if ClassifyQualityHold(underSig, 32) != QualityWithhold {
		t.Fatalf("undersized cipher vs usage must withhold: %#v", underSig)
	}
}

func TestObserveQualityChunkEmptyReasoningStubIsNotThinking(t *testing.T) {
	t.Parallel()
	content := strings.Repeat("word ", 40)
	chat := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&chat, []byte(sse(
		": grok2api-reasoning-start",
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":45,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)))
	chatSig := chat.signals()
	if chatSig.HasThinking {
		t.Fatalf("chat SSE stub must not count as thinking: %#v", chatSig)
	}
	if !chatSig.ReasoningStarted || !chatSig.Terminal || chatSig.ReasoningTokens != 0 {
		t.Fatalf("chat stub signals = %#v", chatSig)
	}
	if ClassifyQualityHold(chatSig, 32) != QualityDeliver {
		t.Fatalf("chat stub + 0 reasoning must deliver, got %s (%#v)", ClassifyQualityHold(chatSig, 32), chatSig)
	}

	mid := qualityScanState{protocol: qualityProtocolChat}
	ObserveQualityChunk(&mid, []byte(sse(
		": grok2api-reasoning-start",
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
	)))
	midSig := mid.signals()
	if midSig.HasThinking || !midSig.ReasoningStarted || midSig.Terminal {
		t.Fatalf("midstream stub signals = %#v", midSig)
	}
	if ClassifyQualityHold(midSig, 32) != QualityWait {
		t.Fatalf("midstream stub must wait for usage, got %s (%#v)", ClassifyQualityHold(midSig, 32), midSig)
	}

	responses := qualityScanState{protocol: qualityProtocolResponses}
	ObserveQualityChunk(&responses, []byte(sse(
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+content+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":45,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)))
	respSig := responses.signals()
	if respSig.HasThinking {
		t.Fatalf("empty responses reasoning item must not count as thinking: %#v", respSig)
	}
	if ClassifyQualityHold(respSig, 32) != QualityDeliver {
		t.Fatalf("empty reasoning item + 0 tokens must deliver, got %s (%#v)", ClassifyQualityHold(respSig, 32), respSig)
	}
}

func TestPeekQualityStreamThinkingDeliversRemainder(t *testing.T) {
	t.Parallel()
	body := io.NopCloser(strings.NewReader(sse(
		`data: {"choices":[{"delta":{"thinking_content":"think"}}]}`,
		`data: {"choices":[{"delta":{"content":"answer after think"}}]}`,
		"data: [DONE]",
	)))
	replay, verdict, _, _, err := peekQualityStream(context.Background(), body, qualityProtocolChat, QualityRetryRuntime{MinOutputTokens: 32, HoldTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityDeliver {
		t.Fatalf("verdict=%s", verdict)
	}
	got, _ := io.ReadAll(replay)
	if !strings.Contains(string(got), "answer after think") || !strings.Contains(string(got), "thinking_content") {
		t.Fatalf("replay lost frames: %s", got)
	}
}

func TestPeekQualityStreamCipherBurstWaitsAcrossEventSplits(t *testing.T) {
	t.Parallel()
	cipher := strings.Repeat("A", 400)
	createdAndCipher := sse(
		`data: {"type":"response.created","response":{"id":"resp_1","model":"grok-4.6","usage":{"output_tokens":80,"output_tokens_details":{"reasoning_tokens":80}}}}`,
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"`+cipher+`"}}`,
	)
	visible := sse(`data: {"type":"response.output_text.delta","delta":"你好"}`)
	completed := sse(`data: {"type":"response.completed","response":{"id":"resp_1","model":"grok-4.6","usage":{"output_tokens":82,"output_tokens_details":{"reasoning_tokens":80}}}}`)
	cfg := QualityRetryRuntime{MinOutputTokens: 8, HoldTimeout: 500 * time.Millisecond}

	coalesced, coalescedVerdict, _, _, err := peekQualityStream(
		context.Background(), io.NopCloser(strings.NewReader(createdAndCipher+visible+completed)), qualityProtocolResponses, cfg,
	)
	if err != nil {
		t.Fatal(err)
	}
	_ = coalesced.Close()
	if coalescedVerdict != QualityWithhold {
		t.Fatalf("coalesced verdict = %s, want withhold", coalescedVerdict)
	}

	reader, writer := io.Pipe()
	type peekResult struct {
		replay  io.ReadCloser
		verdict QualityVerdict
		err     error
	}
	done := make(chan peekResult, 1)
	go func() {
		replay, verdict, _, _, peekErr := peekQualityStream(context.Background(), reader, qualityProtocolResponses, cfg)
		done <- peekResult{replay: replay, verdict: verdict, err: peekErr}
	}()
	if _, err := io.WriteString(writer, createdAndCipher); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-done:
		if result.replay != nil {
			_ = result.replay.Close()
		}
		t.Fatalf("ciphertext-only partial stream returned early: verdict=%s err=%v", result.verdict, result.err)
	case <-time.After(40 * time.Millisecond):
	}
	if _, err := io.WriteString(writer, visible); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-done:
		if result.replay != nil {
			_ = result.replay.Close()
		}
		if result.err != nil || result.verdict != QualityWithhold {
			t.Fatalf("visible dump must withhold at hold expiry: verdict=%s err=%v", result.verdict, result.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("split visible dump did not withhold")
	}
	_ = writer.Close()
}

func TestPeekQualityStreamWithholdsNoThinkEnough(t *testing.T) {
	t.Parallel()
	content := strings.Repeat("abcd", 16) // 64 runes → 16 tokens... need 32 tokens = 128 runes
	content = strings.Repeat("abcd", 40)  // 160 runes → 40 tokens
	body := io.NopCloser(strings.NewReader(sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":40,"completion_tokens_details":{"reasoning_tokens":0}}}`,
		"data: [DONE]",
	)))
	replay, verdict, usage, _, err := peekQualityStream(context.Background(), body, qualityProtocolChat, QualityRetryRuntime{MinOutputTokens: 32, HoldTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityDeliver {
		t.Fatalf("verdict=%s usage=%#v", verdict, usage)
	}
	if usage.ReasoningTokens != 0 || usage.OutputTokens < 32 {
		t.Fatalf("usage=%#v", usage)
	}
}

func TestPeekThenDecideQualityRetryBounded(t *testing.T) {
	t.Parallel()
	content := strings.Repeat("abcd", 40)
	fixture := sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":40,"completion_tokens_details":{"reasoning_tokens":40}}}`,
		"data: [DONE]",
	)
	cfg := QualityRetryRuntime{MinOutputTokens: 32, MaxAttempts: 2, OnExhausted: qualityRetryFailOpen, HoldTimeout: time.Second}

	replay, verdict, usage, _, err := peekQualityStream(context.Background(), io.NopCloser(strings.NewReader(fixture)), qualityProtocolChat, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityWithhold {
		t.Fatalf("first peek verdict=%s usage=%#v", verdict, usage)
	}
	if got := DecideQualityRetry(verdict, 0, cfg.MaxAttempts, cfg.OnExhausted); got != QualityActionRetry {
		t.Fatalf("first withhold action=%s", got)
	}

	replay2, verdict2, _, _, err := peekQualityStream(context.Background(), io.NopCloser(strings.NewReader(fixture)), qualityProtocolChat, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer replay2.Close()
	if verdict2 != QualityWithhold {
		t.Fatalf("second peek verdict=%s", verdict2)
	}
	action2 := DecideQualityRetry(verdict2, 1, cfg.MaxAttempts, cfg.OnExhausted)
	action2 = BoundQualityRetry(action2, false, cfg.OnExhausted)
	if action2 != QualityActionDeliverLast {
		t.Fatalf("second withhold fail-open action=%s", action2)
	}
	got, _ := io.ReadAll(replay2)
	if !strings.Contains(string(got), content) {
		t.Fatalf("fail-open must still deliver the last body, got %q", got)
	}
}

func TestPeekQualityStreamShortDelivers(t *testing.T) {
	t.Parallel()
	body := io.NopCloser(strings.NewReader(sse(
		`data: {"choices":[{"delta":{"content":"hi"}}]}`,
		"data: [DONE]",
	)))
	replay, verdict, _, _, err := peekQualityStream(context.Background(), body, qualityProtocolChat, QualityRetryRuntime{MinOutputTokens: 32})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityDeliver {
		t.Fatalf("short verdict=%s", verdict)
	}
}

func TestPeekQualityStreamHoldTimeoutInterruptsBlockedReadAndPreservesRemainder(t *testing.T) {
	t.Parallel()
	reader, writer := io.Pipe()
	first := sse(`data: {"choices":[{"delta":{"content":"hi"}}]}`)
	second := sse(`data: {"choices":[{"delta":{"content":" after timeout"}}]}`, "data: [DONE]")
	writeErr := make(chan error, 1)
	continueWrite := make(chan struct{})
	go func() {
		if _, err := io.WriteString(writer, first); err != nil {
			writeErr <- err
			return
		}
		select {
		case <-continueWrite:
		case <-time.After(500 * time.Millisecond):
		}
		if _, err := io.WriteString(writer, second); err != nil {
			writeErr <- err
			return
		}
		writeErr <- writer.Close()
	}()

	started := time.Now()
	replay, verdict, _, _, err := peekQualityStream(context.Background(), reader, qualityProtocolChat, QualityRetryRuntime{
		MinOutputTokens: 32,
		HoldTimeout:     30 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	close(continueWrite)
	if elapsed := time.Since(started); elapsed < 20*time.Millisecond || elapsed > 200*time.Millisecond {
		t.Fatalf("peek returned after %s, want the 30ms hold timeout", elapsed)
	}
	if verdict != QualityDeliver {
		t.Fatalf("short timed-out response verdict = %s", verdict)
	}
	body, err := io.ReadAll(replay)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
	if got := string(body); !strings.Contains(got, "hi") || !strings.Contains(got, "after timeout") {
		t.Fatalf("replay lost streamed bytes: %q", got)
	}
}

func TestPeekQualityStreamKeepsWaitingForLateEvidenceBackedText(t *testing.T) {
	reader, writer := io.Pipe()
	defer writer.Close()
	type result struct {
		replay  io.ReadCloser
		verdict QualityVerdict
		err     error
	}
	done := make(chan result, 1)
	go func() {
		replay, verdict, _, _, err := peekQualityStream(context.Background(), reader, qualityProtocolResponses, QualityRetryRuntime{
			MinOutputTokens: 8,
			HoldTimeout:     25 * time.Millisecond,
		})
		done <- result{replay: replay, verdict: verdict, err: err}
	}()

	if _, err := io.WriteString(writer, sse(`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"cipher"}}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-done:
		if result.replay != nil {
			_ = result.replay.Close()
		}
		t.Fatalf("peek returned at hold expiry before late text: verdict=%s err=%v", result.verdict, result.err)
	case <-time.After(60 * time.Millisecond):
	}

	lateText := strings.Repeat("abcd", 32)
	if _, err := io.WriteString(writer, sse(
		`data: {"type":"response.output_text.delta","delta":"`+lateText+`"}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":32,"output_tokens_details":{"reasoning_tokens":0}}}}`,
	)); err != nil {
		t.Fatal(err)
	}
	select {
	case result := <-done:
		if result.replay != nil {
			_ = result.replay.Close()
		}
		if result.err != nil || result.verdict != QualityWithhold {
			t.Fatalf("late reasoningless text verdict=%s err=%v, want withhold", result.verdict, result.err)
		}
	case <-time.After(time.Second):
		t.Fatal("peek did not classify late output")
	}
}

func TestPeekQualityStreamSilentPastMaxHoldWaitsForUpstreamTermination(t *testing.T) {
	originalMaxHold := qualityMaxHoldDuration
	qualityMaxHoldDuration = 20 * time.Millisecond
	defer func() {
		qualityMaxHoldDuration = originalMaxHold
	}()

	upstreamErr := errors.New("upstream read failed")
	for _, test := range []struct {
		name      string
		closeWith error
		wantErr   error
	}{
		{name: "upstream error", closeWith: upstreamErr, wantErr: upstreamErr},
		{name: "upstream eof", wantErr: errQualityEmptyStream},
	} {
		t.Run(test.name, func(t *testing.T) {
			reader, writer := io.Pipe()
			defer writer.Close()
			type result struct {
				replay  io.ReadCloser
				verdict QualityVerdict
				err     error
			}
			done := make(chan result, 1)
			go func() {
				replay, verdict, _, _, err := peekQualityStream(context.Background(), reader, qualityProtocolResponses, QualityRetryRuntime{
					HoldTimeout: 5 * time.Millisecond,
				})
				done <- result{replay: replay, verdict: verdict, err: err}
			}()

			select {
			case result := <-done:
				if result.replay != nil {
					_ = result.replay.Close()
				}
				t.Fatalf("silent stream was handed off before upstream termination: verdict=%s err=%v", result.verdict, result.err)
			case <-time.After(60 * time.Millisecond):
			}

			var closeErr error
			if test.closeWith != nil {
				closeErr = writer.CloseWithError(test.closeWith)
			} else {
				closeErr = writer.Close()
			}
			if closeErr != nil {
				t.Fatal(closeErr)
			}

			select {
			case result := <-done:
				if result.replay != nil {
					_ = result.replay.Close()
				}
				if result.verdict != QualityWait || !errors.Is(result.err, test.wantErr) {
					t.Fatalf("silent stream result = verdict %s, err %v; want wait with %v", result.verdict, result.err, test.wantErr)
				}
			case <-time.After(time.Second):
				t.Fatal("peek did not return after upstream termination")
			}
		})
	}
}

func TestPeekQualityStreamHoldTimeoutDeliversStartedReasoningAndPreservesLateEvidence(t *testing.T) {
	t.Parallel()
	reader, writer := io.Pipe()
	content := strings.Repeat("abcd", 40)
	first := sse(
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		`data: {"type":"response.output_text.delta","delta":"`+content+`"}`,
	)
	second := sse(
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","encrypted_content":"late-proof"}}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":40,"output_tokens_details":{"reasoning_tokens":20}}}}`,
	)
	writeErr := make(chan error, 1)
	continueWrite := make(chan struct{})
	go func() {
		if _, err := io.WriteString(writer, first); err != nil {
			writeErr <- err
			return
		}
		select {
		case <-continueWrite:
		case <-time.After(500 * time.Millisecond):
		}
		if _, err := io.WriteString(writer, second); err != nil {
			writeErr <- err
			return
		}
		writeErr <- writer.Close()
	}()

	started := time.Now()
	replay, verdict, _, _, err := peekQualityStream(context.Background(), reader, qualityProtocolResponses, QualityRetryRuntime{
		MinOutputTokens: 8,
		HoldTimeout:     30 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if elapsed := time.Since(started); elapsed < 20*time.Millisecond || elapsed > 200*time.Millisecond {
		t.Fatalf("peek returned after %s, want the 30ms hold timeout", elapsed)
	}
	if verdict != QualityDeliver {
		t.Fatalf("started reasoning stub at hold timeout verdict = %s, want deliver", verdict)
	}
	close(continueWrite)
	body, err := io.ReadAll(replay)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
	if got := string(body); !strings.Contains(got, content) || !strings.Contains(got, `"encrypted_content":"late-proof"`) {
		t.Fatalf("replay lost late reasoning evidence: %q", got)
	}
}

func TestPeekQualityStreamHoldTimeoutEmptyDoesNotFailOpen(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	reader, writer := io.Pipe()
	defer writer.Close()
	done := make(chan struct{})
	var verdict QualityVerdict
	var peekErr error
	go func() {
		defer close(done)
		_, verdict, _, _, peekErr = peekQualityStream(ctx, reader, qualityProtocolChat, QualityRetryRuntime{
			MinOutputTokens: 32,
			HoldTimeout:     20 * time.Millisecond,
		})
	}()
	select {
	case <-done:
		t.Fatal("empty hold timeout must keep reading, not fail-open")
	case <-time.After(50 * time.Millisecond):
	}
	cancel(neterrorpkg.ErrUpstreamStreamIdleTimeout)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("peekQualityStream did not return after idle cancel")
	}
	if !neterrorpkg.IsUpstreamStreamIdleTimeout(peekErr) {
		t.Fatalf("peekErr = %v, want idle timeout", peekErr)
	}
	if verdict != QualityWait {
		t.Fatalf("verdict=%s, want wait so the loop does not fail-open", verdict)
	}
}

func TestPeekQualityStreamHoldTimeoutStubOnlyDoesNotFailOpen(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	reader, writer := io.Pipe()
	defer writer.Close()
	writeDone := make(chan error, 1)
	go func() {
		_, err := io.WriteString(writer, sse(": grok2api-reasoning-start"))
		writeDone <- err
	}()
	done := make(chan struct{})
	var verdict QualityVerdict
	var peekErr error
	go func() {
		defer close(done)
		_, verdict, _, _, peekErr = peekQualityStream(ctx, reader, qualityProtocolChat, QualityRetryRuntime{
			MinOutputTokens: 8,
			HoldTimeout:     20 * time.Millisecond,
		})
	}()
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
		t.Fatal("stub-only hold timeout must keep reading, not release an empty stream")
	case <-time.After(50 * time.Millisecond):
	}
	cancel(neterrorpkg.ErrUpstreamStreamIdleTimeout)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("peekQualityStream did not return after stub-only idle cancel")
	}
	if !neterrorpkg.IsUpstreamStreamIdleTimeout(peekErr) {
		t.Fatalf("peekErr = %v, want idle timeout", peekErr)
	}
	if verdict != QualityWait {
		t.Fatalf("verdict=%s, want wait so the loop retries as transport", verdict)
	}
}

type qualityOpenPeekResult struct {
	replay  io.ReadCloser
	verdict QualityVerdict
	err     error
}

func peekOpenQualityStreamForTest(t *testing.T, protocol, stream string) qualityOpenPeekResult {
	t.Helper()
	reader, writer := io.Pipe()
	done := make(chan qualityOpenPeekResult, 1)
	go func() {
		replay, verdict, _, _, err := peekQualityStream(
			context.Background(), reader, protocol,
			QualityRetryRuntime{MinOutputTokens: 32, HoldTimeout: 2 * time.Second},
		)
		done <- qualityOpenPeekResult{replay: replay, verdict: verdict, err: err}
	}()
	if _, err := io.WriteString(writer, stream); err != nil {
		_ = writer.Close()
		t.Fatal(err)
	}
	select {
	case result := <-done:
		_ = writer.Close()
		return result
	case <-time.After(500 * time.Millisecond):
		_ = writer.CloseWithError(errors.New("test terminal stream timeout"))
		result := <-done
		if result.replay != nil {
			_ = result.replay.Close()
		}
		t.Fatal("terminal stream waited for hold/idle instead of finishing while the connection remained open")
		return qualityOpenPeekResult{}
	}
}

func TestPeekQualityStreamEmptyCompletedRetriesWithoutIdle(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		protocol string
		stream   string
	}{
		{
			name:     "responses completed",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.completed","response":{"id":"resp_1","usage":{"output_tokens":0}}}`,
			),
		},
		{
			name:     "responses completed with empty text node",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.completed","response":{"id":"resp_1","output":[{"type":"message","content":[{"type":"output_text","text":""}]}],"usage":{"output_tokens":0}}}`,
			),
		},
		{name: "chat done", protocol: qualityProtocolChat, stream: sse("data: [DONE]")},
		{
			name:     "chat finish reason",
			protocol: qualityProtocolChat,
			stream:   sse(`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}`),
		},
		{name: "anthropic message stop", protocol: qualityProtocolAnthropic, stream: sse(`data: {"type":"message_stop"}`)},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := peekOpenQualityStreamForTest(t, test.protocol, test.stream)
			if result.replay != nil {
				defer result.replay.Close()
			}
			if !errors.Is(result.err, errQualityEmptyStream) {
				t.Fatalf("peek error = %v, want empty stream", result.err)
			}
			if result.verdict != QualityWait {
				t.Fatalf("verdict = %s, want wait so the attempt loop retries as transport", result.verdict)
			}
		})
	}
}

func TestPeekQualityStreamTerminalSemanticOutputIsNotEmpty(t *testing.T) {
	t.Parallel()
	longText := strings.Repeat("word ", 40)
	shortText := strings.Repeat("a", 80)
	for _, test := range []struct {
		name        string
		protocol    string
		stream      string
		wantVerdict QualityVerdict
	}{
		{
			name:     "responses aggregate function call",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.completed","response":{"id":"resp_1","output":[{"type":"function_call","call_id":"call_1","name":"read_file","arguments":"{}"}]}}`,
			),
			wantVerdict: QualityDeliver,
		},
		{
			name:     "responses streamed function call",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.output_item.added","item":{"type":"function_call","call_id":"call_1","name":"read_file","arguments":""}}`,
				`data: {"type":"response.completed","response":{"id":"resp_1","output":[]}}`,
			),
			wantVerdict: QualityDeliver,
		},
		{
			name:     "chat tool call",
			protocol: qualityProtocolChat,
			stream: sse(
				`data: {"choices":[{"delta":{"tool_calls":[{"id":"call_1","type":"function","function":{"name":"read_file","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`,
			),
			wantVerdict: QualityDeliver,
		},
		{
			name:     "anthropic tool use",
			protocol: qualityProtocolAnthropic,
			stream: sse(
				`data: {"type":"content_block_start","content_block":{"type":"tool_use","id":"tool_1","name":"read_file","input":{}}}`,
				`data: {"type":"message_stop"}`,
			),
			wantVerdict: QualityDeliver,
		},
		{
			name:     "responses aggregate long text",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.completed","response":{"id":"resp_1","output":[{"type":"message","content":[{"type":"output_text","text":"` + longText + `"}]}]}}`,
			),
			wantVerdict: QualityWithhold,
		},
		{
			name:     "responses aggregate does not double count deltas",
			protocol: qualityProtocolResponses,
			stream: sse(
				`data: {"type":"response.output_text.delta","delta":"`+shortText+`"}`,
				`data: {"type":"response.completed","response":{"id":"resp_1","output":[{"type":"message","content":[{"type":"output_text","text":"`+shortText+`"}]}]}}`,
			),
			wantVerdict: QualityDeliver,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			result := peekOpenQualityStreamForTest(t, test.protocol, test.stream)
			if result.replay != nil {
				defer result.replay.Close()
			}
			if result.err != nil {
				t.Fatalf("peek error = %v, want semantic output", result.err)
			}
			if result.verdict != test.wantVerdict {
				t.Fatalf("verdict = %s, want %s", result.verdict, test.wantVerdict)
			}
		})
	}
}

func TestQualityFixturesClassifyToolStreamsAndNonStreamingProtocols(t *testing.T) {
	// Tool turns intentionally deliver: the real captures show healthy and degraded
	// tool rounds cannot be distinguished by the available quality signals.
	tests := []struct {
		name     string
		file     string
		request  string
		protocol string
		want     QualityVerdict
	}{
		{"healthy Responses tool stream", "tl5-676.json", "responses_tool", qualityProtocolResponses, QualityDeliver},
		{"healthy Chat tool stream", "tl5-676.json", "chat_tool", qualityProtocolChat, QualityDeliver},
		{"healthy Messages thinking stream", "tl5-676.json", "messages_think", qualityProtocolAnthropic, QualityDeliver},
		{"healthy Responses forced tool stream", "tl5-676.json", "responses_tool_forced", qualityProtocolResponses, QualityDeliver},
		{"1367 degraded Responses forced tool stream", "tl6-1367.json", "responses_tool_forced", qualityProtocolResponses, QualityDeliver},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stream := readQualityFixture(t, test.file, test.request)
			replay, verdict, _, _, err := peekQualityStream(context.Background(), io.NopCloser(strings.NewReader(stream)), test.protocol, QualityRetryRuntime{MinOutputTokens: 8})
			if err != nil {
				t.Fatal(err)
			}
			defer replay.Close()
			if verdict != test.want {
				t.Fatalf("fixture verdict = %s, want %s", verdict, test.want)
			}
		})
	}

	for _, test := range []struct {
		name      string
		file      string
		request   string
		operation audit.Operation
	}{
		{"Responses", "tl7-676.json", "ns_responses", audit.OperationResponses},
		{"Chat", "tl7-676.json", "ns_chat", audit.OperationChat},
		{"Messages", "tl7-676.json", "ns_messages_think", audit.OperationMessages},
		{"Responses with tool", "tl7-676.json", "ns_responses_tool", audit.OperationResponses},
	} {
		t.Run("nonstream healthy "+test.name, func(t *testing.T) {
			got := inspectQualityBody([]byte(readQualityFixture(t, test.file, test.request)), test.operation, 8)
			if got.verdict != QualityDeliver || !got.signals.HasThinking || !got.signals.HasReasoningDelta {
				t.Fatalf("healthy fixture inspection = %#v", got)
			}
		})
	}
	for _, test := range []struct {
		name      string
		request   string
		operation audit.Operation
		want      QualityVerdict
		tool      bool
	}{
		{"Responses", "ns_responses", audit.OperationResponses, QualityWithhold, false},
		{"Chat", "ns_chat", audit.OperationChat, QualityWithhold, false},
		{"Responses with tool", "ns_responses_tool", audit.OperationResponses, QualityDeliver, true},
	} {
		t.Run("nonstream degraded "+test.name, func(t *testing.T) {
			got := inspectQualityBody([]byte(readQualityFixture(t, "tl7-1367.json", test.request)), test.operation, 8)
			if got.verdict != test.want || got.signals.HasThinking || got.signals.ToolOutput != test.tool {
				t.Fatalf("fixture inspection = %#v, want verdict %s tool=%t", got, test.want, test.tool)
			}
		})
	}
}

func TestQualityRealCaptureFixtures(t *testing.T) {
	tests := []struct {
		file string
		want QualityVerdict
	}{
		{"cap1-0003.json", QualityDeliver},
		{"cap1-0004.json", QualityDeliver},
		{"cap1-0044.json", QualityDeliver},
		{"cap2-0003.json", QualityDeliver},
		{"cap2-0006.json", QualityDeliver},
		{"cap2-0036.json", QualityWithhold},
		{"cap2-0037.json", QualityWithhold},
		{"tl3-1123-responses.json", QualityWithhold},
		{"tl3-1123-chat.json", QualityWithhold},
		{"tl3-1238-responses.json", QualityWithhold},
		{"tl10b-751.json", QualityWithhold},
		{"tl10b-460.json", QualityWithhold},
		{"tl10b-1371.json", QualityWithhold},
		{"tl10b-1889.json", QualityDeliver},
	}
	for _, test := range tests {
		t.Run(test.file, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("testdata", "quality", test.file))
			if err != nil {
				t.Fatal(err)
			}
			var fixture struct {
				Path   string              `json:"path"`
				Status int                 `json:"status"`
				Chunks [][]json.RawMessage `json:"chunks"`
			}
			if err := json.Unmarshal(raw, &fixture); err != nil {
				t.Fatal(err)
			}
			if fixture.Status != 200 {
				t.Fatalf("fixture status = %d, want 200", fixture.Status)
			}
			protocol := qualityProtocolResponses
			if strings.Contains(fixture.Path, "chat/completions") {
				protocol = qualityProtocolChat
			}
			var stream strings.Builder
			for _, chunk := range fixture.Chunks {
				if len(chunk) < 2 {
					t.Fatalf("invalid chunk: %s", chunk)
				}
				var data string
				if err := json.Unmarshal(chunk[1], &data); err != nil {
					t.Fatal(err)
				}
				stream.WriteString(data)
			}
			replay, verdict, _, _, err := peekQualityStream(context.Background(), io.NopCloser(strings.NewReader(stream.String())), protocol, QualityRetryRuntime{MinOutputTokens: 8})
			if err != nil {
				t.Fatal(err)
			}
			defer replay.Close()
			if verdict != test.want {
				t.Fatalf("capture verdict = %s, want %s", verdict, test.want)
			}
		})
	}
}

func TestQualityLateCaptureFixturesRetainTimingAndLackReasoningDeltas(t *testing.T) {
	for _, file := range []string{"tl10b-460.json", "tl10b-1371.json"} {
		t.Run(file, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("testdata", "quality", file))
			if err != nil {
				t.Fatal(err)
			}
			var fixture struct {
				Chunks [][]json.RawMessage `json:"chunks"`
			}
			if err := json.Unmarshal(raw, &fixture); err != nil {
				t.Fatal(err)
			}
			firstVisibleAt := int64(-1)
			hasReasoningDelta := false
			for _, chunk := range fixture.Chunks {
				if len(chunk) < 2 {
					continue
				}
				var at int64
				if err := json.Unmarshal(chunk[0], &at); err != nil {
					t.Fatal(err)
				}
				var data string
				if err := json.Unmarshal(chunk[1], &data); err != nil {
					t.Fatal(err)
				}
				for _, line := range strings.Split(data, "\n") {
					if !strings.HasPrefix(line, "data:") {
						continue
					}
					var event struct {
						Type  string `json:"type"`
						Delta string `json:"delta"`
					}
					if err := json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(line, "data:"))), &event); err != nil {
						continue
					}
					switch event.Type {
					case "response.output_text.delta":
						if event.Delta != "" && firstVisibleAt < 0 {
							firstVisibleAt = at
						}
					case "response.reasoning_text.delta", "response.reasoning_summary_text.delta":
						if strings.TrimSpace(event.Delta) != "" {
							hasReasoningDelta = true
						}
					}
				}
			}
			if firstVisibleAt < 30_000 {
				t.Fatalf("first visible output at %dms, want after 30s", firstVisibleAt)
			}
			if hasReasoningDelta {
				t.Fatal("capture unexpectedly contains a reasoning delta")
			}
		})
	}
}

func readQualityFixture(t *testing.T, file, request string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "quality", file))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Reqs []struct {
			Name   string              `json:"name"`
			Chunks [][]json.RawMessage `json:"chunks"`
		} `json:"reqs"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, entry := range fixture.Reqs {
		if entry.Name != request {
			continue
		}
		var result strings.Builder
		for _, chunk := range entry.Chunks {
			if len(chunk) < 2 {
				continue
			}
			var data string
			if err := json.Unmarshal(chunk[1], &data); err != nil {
				t.Fatal(err)
			}
			result.WriteString(data)
		}
		return result.String()
	}
	t.Fatalf("fixture %q has no request %q", file, request)
	return ""
}

func TestPeekQualityStreamEmptyEOFRequestsAnotherAccount(t *testing.T) {
	t.Parallel()
	replay, verdict, _, _, err := peekQualityStream(
		context.Background(),
		io.NopCloser(strings.NewReader("")),
		qualityProtocolResponses,
		QualityRetryRuntime{MinOutputTokens: 32, HoldTimeout: time.Second},
	)
	if replay != nil {
		defer replay.Close()
	}
	if !errors.Is(err, errQualityEmptyStream) {
		t.Fatalf("peek error = %v, want empty stream", err)
	}
	if verdict != QualityWait {
		t.Fatalf("verdict = %s, want wait", verdict)
	}
}

func TestPeekQualityStreamProcessesUnterminatedFinalEvent(t *testing.T) {
	t.Parallel()
	body := io.NopCloser(strings.NewReader(`data: {"type":"response.output_text.delta","delta":"ok"}`))
	replay, verdict, _, _, err := peekQualityStream(
		context.Background(), body, qualityProtocolResponses,
		QualityRetryRuntime{MinOutputTokens: 32, HoldTimeout: time.Second},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	if verdict != QualityDeliver {
		t.Fatalf("verdict = %s, want deliver for a real short response", verdict)
	}
}

func TestQualityPeekAbortErrorPrefersIdleCause(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(neterrorpkg.ErrUpstreamStreamIdleTimeout)
	got := qualityPeekAbortError(ctx, context.Canceled)
	if !neterrorpkg.IsUpstreamStreamIdleTimeout(got) {
		t.Fatalf("abort error = %v, want idle timeout", got)
	}
	if isClientRequestCancel(ctx, got) {
		t.Fatal("idle timeout must not look like a client cancel")
	}
	plain, plainCancel := context.WithCancel(context.Background())
	plainCancel()
	if !isClientRequestCancel(plain, context.Canceled) {
		t.Fatal("plain cancel must still be a client cancel")
	}
}

func TestShouldHoldQualityStreamGates(t *testing.T) {
	t.Parallel()
	cfg := QualityRetryRuntime{Enabled: true, MaxAttempts: 2, MinOutputTokens: 32}
	route := modeldomain.Route{Provider: accountdomain.ProviderBuild, UpstreamModel: "grok-4.6", PublicID: "grok-4.6"}
	input := Input{Streaming: true, PublicModel: "grok-4.6"}
	if !shouldHoldQualityStream(input, nil, route, audit.OperationChat, cfg) {
		t.Fatal("expected hold on thinking build chat")
	}
	off := cfg
	off.Enabled = false
	if shouldHoldQualityStream(input, nil, route, audit.OperationChat, off) {
		t.Fatal("disabled must not hold")
	}
	forced := input
	forced.ForcedEgressNodeID = 9
	if shouldHoldQualityStream(forced, nil, route, audit.OperationChat, cfg) {
		t.Fatal("forced egress must not hold")
	}
	owned := inferencedomain.ResponseOwnership{ResponseID: "r1", AccountID: 1}
	if !shouldHoldQualityStream(input, &owned, route, audit.OperationChat, cfg) {
		t.Fatal("pinned previous_response_id must still hold on missing thinking")
	}
	if shouldHoldQualityStream(input, nil, route, audit.OperationImage, cfg) {
		t.Fatal("image must not hold")
	}
	if shouldHoldQualityStream(input, nil, route, audit.OperationCompaction, cfg) {
		t.Fatal("compaction must not enter missing-thinking hold")
	}
	classified := input
	classified.skipQualityHold = true
	if shouldHoldQualityStream(classified, nil, route, audit.OperationResponses, cfg) {
		t.Fatal("explicit skipQualityHold must not hold")
	}
	tui := input
	tui.Body = []byte(`{"input":[{"role":"user","content":"` + tuiCompactionPrompt + `"}]}`)
	if shouldHoldQualityStream(tui, nil, route, audit.OperationResponses, cfg) {
		t.Fatal("tui compaction prompt must not enter missing-thinking hold")
	}
	for _, test := range []struct {
		name string
		body string
	}{
		{name: "chat reasoning none", body: `{"reasoning_effort":"none"}`},
		{name: "responses reasoning none", body: `{"reasoning":{"effort":"none"}}`},
		{name: "messages thinking disabled", body: `{"thinking":{"type":"disabled"}}`},
		{name: "messages zero thinking budget", body: `{"thinking":{"type":"enabled","budget_tokens":0}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := input
			request.Body = []byte(test.body)
			if shouldHoldQualityStream(request, nil, route, audit.OperationChat, cfg) {
				t.Fatal("explicitly disabled reasoning must not be held")
			}
		})
	}
	for _, test := range []struct {
		name string
		body string
	}{
		{name: "client tools schema", body: `{"tools":[{"type":"function","function":{"name":"charge"}}]}`},
		{name: "legacy functions schema", body: `{"functions":[{"name":"charge"}]}`},
		{name: "tui tools schema plus user input", body: `{"model":"grok-4.6","tools":[{"type":"function","name":"read_file"}],"input":[{"role":"user","content":"hello"}]}`},
		{name: "local shell declaration", body: `{"tools":[{"type":"local_shell"}]}`},
		{name: "local environment shell declaration", body: `{"tools":[{"type":"shell","environment":{"type":"local"}}]}`},
		{name: "apply patch declaration", body: `{"tools":[{"type":"apply_patch"}]}`},
		{name: "client namespace", body: `{"tools":[{"type":"namespace","name":"local","tools":[{"type":"function","name":"read_file"}]}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := input
			request.Body = []byte(test.body)
			if !shouldHoldQualityStream(request, nil, route, audit.OperationChat, cfg) {
				t.Fatal("tools schema alone must still hold so TUI thinking turns are classified")
			}
		})
	}
	for _, test := range []struct {
		name string
		body string
	}{
		{name: "function_call_output", body: `{"input":[{"type":"function_call_output","call_id":"call_1","output":"done"}]}`},
		{name: "tool_result", body: `{"input":[{"type":"tool_result","tool_use_id":"tool_1","content":"done"}]}`},
		{name: "role tool", body: `{"messages":[{"role":"tool","content":"done"}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := input
			request.Body = []byte(test.body)
			if !shouldHoldQualityStream(request, nil, route, audit.OperationChat, cfg) {
				t.Fatal("in-flight tool results must still be held so 0-thinking agent turns are classified")
			}
		})
	}
	for _, test := range []struct {
		name string
		body string
	}{
		{name: "responses web search", body: `{"tools":[{"type":"web_search"}]}`},
		{name: "versioned web search", body: `{"tools":[{"type":"web_search_2025_08_26"}]}`},
		{name: "x search", body: `{"tools":[{"type":"x_search"}]}`},
		{name: "image generation", body: `{"tools":[{"type":"image_generation"}]}`},
		{name: "file search", body: `{"tools":[{"type":"file_search"}]}`},
		{name: "collections search", body: `{"tools":[{"type":"collections_search"}]}`},
		{name: "code execution", body: `{"tools":[{"type":"code_execution"}]}`},
		{name: "code interpreter", body: `{"tools":[{"type":"code_interpreter"}]}`},
		{name: "hosted shell", body: `{"tools":[{"type":"shell","environment":{"type":"container_auto"}}]}`},
		{name: "future native tool skips replay", body: `{"tools":[{"type":"future_server_tool"}]}`},
		{name: "remote mcp", body: `{"tools":[{"type":"mcp","server_url":"https://example.com"}]}`},
		{name: "mixed client and hosted", body: `{"tools":[{"type":"function","name":"read_file"},{"type":"web_search"}]}`},
		{name: "chat web search options", body: `{"web_search_options":{}}`},
		{name: "messages web search", body: `{"tools":[{"type":"web_search_20250305","name":"web_search"}]}`},
		{name: "messages mcp servers", body: `{"mcp_servers":[{"type":"url","url":"https://example.com"}]}`},
		{name: "deferred hosted tool", body: `{"input":[{"type":"additional_tools","tools":[{"type":"mcp","server_url":"https://example.com"}]}]}`},
		{name: "nested hosted tool", body: `{"tools":[{"type":"namespace","name":"remote","tools":[{"type":"web_search"}]}]}`},
		{name: "after local tool with hosted declaration", body: `{"tools":[{"type":"web_search"}],"input":[{"type":"function_call_output","call_id":"call_1","output":"done"}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := input
			request.Body = []byte(test.body)
			if !qualityRequestHasReplayUnsafeHostedTools(request.Body) {
				t.Fatal("fixture must be classified as replay-unsafe hosted tooling")
			}
			if !shouldHoldQualityStream(request, nil, route, audit.OperationChat, cfg) {
				t.Fatal("hosted tools must still hold; TUI always declares them")
			}
		})
	}
	for _, body := range []string{
		`{"tools":[{"type":"function","name":"read_file","parameters":{"type":"object","properties":{"tools":{"type":"array"}}}}]}`,
		`{"mcp_servers":[]}`,
		`{"web_search_options":null}`,
	} {
		if qualityRequestHasReplayUnsafeHostedTools([]byte(body)) {
			t.Fatalf("safe or empty tool metadata classified as hosted: %s", body)
		}
	}
	toolCache := input
	toolCache.Body = []byte(`{"messages":[{"role":"user","content":"hello"}]}`)
	toolCache.AllowClientToolCacheRoute = true
	if !shouldHoldQualityStream(toolCache, nil, route, audit.OperationChat, cfg) {
		t.Fatal("client identity/cache compatibility alone must not disable the hold")
	}
}

func TestCanReplayQualityHoldAcrossAccounts(t *testing.T) {
	t.Parallel()
	plain := Input{Body: []byte(`{"input":"hello"}`)}
	if !canReplayQualityHoldAcrossAccounts(plain, nil) {
		t.Fatal("stateless text request should allow account retry")
	}
	owned := inferencedomain.ResponseOwnership{ResponseID: "resp_1", AccountID: 1}
	if canReplayQualityHoldAcrossAccounts(plain, &owned) {
		t.Fatal("stored response must remain pinned to its owner account")
	}
	hosted := Input{Body: []byte(`{"tools":[{"type":"web_search"}],"input":"hello"}`)}
	if canReplayQualityHoldAcrossAccounts(hosted, nil) {
		t.Fatal("hosted tool must not be replayed across accounts")
	}
	clientTool := Input{Body: []byte(`{"tools":[{"type":"function","name":"read_file"}],"input":"hello"}`)}
	if !canReplayQualityHoldAcrossAccounts(clientTool, nil) {
		t.Fatal("client-executed tool declaration is safe to retry before delivery")
	}
}

func TestAttemptLoopQualityHoldPreservesReplaySafety(t *testing.T) {
	tests := []struct {
		name         string
		previous     bool
		body         string
		onExhausted  string
		wantError    bool
		empty        bool
		wantMissing  bool
		wantCooldown bool
	}{
		{
			name:        "previous response remains account bound and bypasses quality hold",
			previous:    true,
			body:        `{"model":"grok-4.6","previous_response_id":"resp-root","input":"continue","stream":true}`,
			onExhausted: qualityRetryFailClosed,
		},
		{
			name:         "hosted tool fail closed executes once",
			body:         `{"model":"grok-4.6","tools":[{"type":"web_search"}],"input":"search","stream":true}`,
			onExhausted:  qualityRetryFailClosed,
			wantError:    true,
			wantMissing:  true,
			wantCooldown: true,
		},
		{
			name:         "hosted tool fail open delivers same attempt",
			body:         `{"model":"grok-4.6","tools":[{"type":"web_search"}],"input":"search","stream":true}`,
			onExhausted:  qualityRetryFailOpen,
			wantMissing:  true,
			wantCooldown: true,
		},
		{
			name:         "hosted tool empty stream executes once",
			body:         `{"model":"grok-4.6","tools":[{"type":"web_search"}],"input":"search","stream":true}`,
			onExhausted:  qualityRetryFailClosed,
			wantError:    true,
			empty:        true,
			wantCooldown: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-replay-safety.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer database.Close()
			if err := database.InitializeSchema(ctx); err != nil {
				t.Fatal(err)
			}
			accountRepo := relational.NewAccountRepository(database)
			modelRepo := relational.NewModelRepository(database)
			auditRepo := relational.NewAuditRepository(database)
			responseRepo := relational.NewResponseRepository(database)
			keyRepo := relational.NewClientKeyRepository(database)

			credentials := make([]accountdomain.Credential, 0, 2)
			for index, name := range []string{"quality-safe-a", "quality-safe-b"} {
				credential, _, createErr := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
					Provider: accountdomain.ProviderBuild, Name: name, SourceKey: name,
					EncryptedAccessToken: name, EncryptedRefreshToken: "refresh-" + name,
					ExpiresAt: time.Now().Add(time.Hour), Enabled: true,
					AuthStatus: accountdomain.AuthStatusActive, Priority: 200 - index, MaxConcurrent: 1,
				})
				if createErr != nil {
					t.Fatal(createErr)
				}
				credentials = append(credentials, credential)
			}
			if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.6"}); err != nil {
				t.Fatal(err)
			}
			for _, credential := range credentials {
				if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.6"}, time.Now().UTC()); err != nil {
					t.Fatal(err)
				}
			}
			key, err := keyRepo.Create(ctx, clientkey.Key{
				Name: "quality-safe-key", Prefix: "qsafe", SecretHash: strings.Repeat("8", 64),
				EncryptedSecret: "encrypted", Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
			})
			if err != nil {
				t.Fatal(err)
			}
			if test.previous {
				now := time.Now().UTC()
				if err := responseRepo.Save(ctx, inferencedomain.ResponseOwnership{
					ResponseID: "resp-root", AccountID: credentials[0].ID, ClientKeyID: key.ID,
					Provider: accountdomain.ProviderBuild, PromptCacheKey: "session-root",
					CreatedAt: now, UpdatedAt: now, ExpiresAt: now.Add(time.Hour),
				}); err != nil {
					t.Fatal(err)
				}
			}

			noThinking := sse(
				`data: {"type":"response.created","response":{"id":"resp-bad","model":"grok-4.6"}}`,
				`data: {"type":"response.output_text.delta","delta":"`+strings.Repeat("bad ", 20)+`"}`,
				`data: {"type":"response.completed","response":{"id":"resp-bad","model":"grok-4.6","usage":{"output_tokens":40,"output_tokens_details":{"reasoning_tokens":20}}}}`,
			)
			thinking := sse(
				`data: {"type":"response.created","response":{"id":"resp-good","model":"grok-4.6"}}`,
				`data: {"type":"response.reasoning_summary_text.delta","delta":"real reasoning"}`,
				`data: {"type":"response.output_text.delta","delta":"good answer"}`,
				`data: {"type":"response.completed","response":{"id":"resp-good","model":"grok-4.6","usage":{"output_tokens":40,"output_tokens_details":{"reasoning_tokens":20}}}}`,
			)
			firstBody := noThinking
			if test.empty {
				firstBody = ""
			}
			adapter := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{
				credentials[0].ID: {{status: http.StatusOK, body: firstBody}},
				credentials[1].ID: {{status: http.StatusOK, body: thinking}},
			}}
			registry := provider.NewRegistry(adapter)
			sticky := memory.NewStickyStore()
			accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
			selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
			service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 3)
			service.UpdateQualityRetry(QualityRetryRuntime{
				Enabled: true, MaxAttempts: 2, MinOutputTokens: 8,
				OnExhausted: test.onExhausted, HoldTimeout: time.Second,
			})

			input := Input{
				RequestID: "req-quality-safe", ClientKey: key, PublicModel: "grok-4.6",
				Streaming: true, Body: []byte(test.body),
			}
			if test.previous {
				input.PreviousResponseID = "resp-root"
			}
			result, requestErr := service.CreateResponse(ctx, input)
			var responseBody []byte
			if result != nil {
				responseBody, _ = io.ReadAll(result.Body)
				result.Finalize(Usage{}, "", "")
				_ = result.Body.Close()
			}
			if (requestErr != nil) != test.wantError {
				t.Fatalf("request error = %v, wantError=%t", requestErr, test.wantError)
			}
			if !test.wantError && !strings.Contains(string(responseBody), "bad ") {
				t.Fatalf("first attempt body was not delivered: %s", responseBody)
			}
			attempts := adapter.Attempts()
			if len(attempts) != 1 || attempts[0] != credentials[0].ID {
				t.Fatalf("request crossed its replay-safety boundary, attempts=%v", attempts)
			}
			cooled, err := accountRepo.Get(ctx, credentials[0].ID)
			if err != nil {
				t.Fatal(err)
			}
			if (cooled.CooldownUntil != nil) != test.wantCooldown || (test.wantMissing && cooled.LastError != lastErrorMissingThinking) {
				t.Fatalf("degraded account was not penalized: %#v", cooled)
			}
		})
	}
}

func TestAttemptLoopQualityHold(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-hold-loop.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credentials := make([]accountdomain.Credential, 0, 3)
	for index, name := range []string{"quality-empty", "quality-no-think", "quality-thinking"} {
		credential, _, createErr := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
			Provider: accountdomain.ProviderBuild, Name: name, SourceKey: name, EncryptedAccessToken: name,
			EncryptedRefreshToken: "refresh-" + name, ExpiresAt: time.Now().Add(time.Hour),
			Enabled: true, AuthStatus: accountdomain.AuthStatusActive, Priority: 200 - index, MaxConcurrent: 1,
		})
		if createErr != nil {
			t.Fatal(createErr)
		}
		credentials = append(credentials, credential)
	}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.6"}); err != nil {
		t.Fatal(err)
	}
	for _, credential := range credentials {
		if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.6"}, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}
	clientKey, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-loop-key", Prefix: "qhold", SecretHash: strings.Repeat("f", 64), EncryptedSecret: "encrypted",
		Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}

	noThink := sse(
		`data: {"choices":[{"delta":{"content":"`+strings.Repeat("abcd", 40)+`"}}]}`,
		`data: {"usage":{"completion_tokens":40,"completion_tokens_details":{"reasoning_tokens":40}}}`,
		"data: [DONE]",
	)
	thinking := sse(
		`data: {"choices":[{"delta":{"thinking_content":"plan the game"}}]}`,
		`data: {"choices":[{"delta":{"content":"good game after retry"}}]}`,
		`data: {"usage":{"completion_tokens":80,"completion_tokens_details":{"reasoning_tokens":40}}}`,
		"data: [DONE]",
	)
	adapter := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{
		credentials[0].ID: {{status: http.StatusOK, body: ""}},
		credentials[1].ID: {{status: http.StatusOK, body: noThink}},
		credentials[2].ID: {{status: http.StatusOK, body: thinking}},
	}}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 3)
	service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 3, MinOutputTokens: 32, OnExhausted: qualityRetryFailOpen, HoldTimeout: time.Second})

	result, err := service.CreateChatCompletion(ctx, Input{
		RequestID: "req-quality-hold", ClientKey: clientKey, PublicModel: "grok-4.6", Streaming: true,
		Body: []byte(`{"model":"grok-4.6","messages":[{"role":"user","content":"write a game"}],"stream":true}`),
	})
	if err != nil {
		t.Fatalf("attempt loop should deliver after withhold retry, err=%v", err)
	}
	if result.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", result.StatusCode)
	}
	body, _ := io.ReadAll(result.Body)
	result.Finalize(Usage{Reported: true, OutputTokens: 80, ReasoningTokens: 40}, "chat-ok", "")
	_ = result.Body.Close()
	if !strings.Contains(string(body), "good game after retry") || !strings.Contains(string(body), "thinking_content") {
		t.Fatalf("client must receive the second attempt body, got %s", body)
	}
	if strings.Contains(string(body), strings.Repeat("abcd", 40)) {
		t.Fatal("first no-think body must not be delivered")
	}
	attempts := adapter.Attempts()
	if len(attempts) != 3 || attempts[0] != credentials[0].ID || attempts[1] != credentials[1].ID || attempts[2] != credentials[2].ID {
		t.Fatalf("expected empty+no-think account exclusion and retry, attempts=%#v", attempts)
	}
	if got := adapter.TransientRetries(); len(got) != 3 || got[0] != 0 || got[1] != 0 || got[2] != 0 {
		t.Fatalf("quality retries must not be reported as transient retries: %#v", got)
	}
	emptyAccount, err := accountRepo.Get(ctx, credentials[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if emptyAccount.FailureCount != 1 || emptyAccount.CooldownUntil == nil {
		t.Fatalf("empty stream account was not cooled: %#v", emptyAccount)
	}
	if remaining := time.Until(*emptyAccount.CooldownUntil); remaining < 14*time.Minute || remaining > 15*time.Minute+time.Minute {
		t.Fatalf("empty stream cooldown = %s, want about 15m", remaining)
	}
	noThinkingAccount, err := accountRepo.Get(ctx, credentials[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	if !noThinkingAccount.Enabled || noThinkingAccount.LastError != lastErrorMissingThinking || noThinkingAccount.CooldownUntil == nil {
		t.Fatalf("missing-thinking account was not cooled: %#v", noThinkingAccount)
	}
	if remaining := time.Until(*noThinkingAccount.CooldownUntil); remaining < 11*time.Hour || remaining > 12*time.Hour+time.Minute {
		t.Fatalf("missing-thinking cooldown = %s, want about 12h", remaining)
	}
	logs, total, err := auditRepo.List(ctx, 0, 20)
	if err != nil {
		t.Fatal(err)
	}
	var degraded, delivered bool
	for _, rec := range logs {
		if rec.ErrorCode == ErrorQualityDegraded && rec.AccountID != nil && *rec.AccountID == credentials[1].ID {
			degraded = true
		}
		if rec.RequestID == "req-quality-hold" && rec.ErrorCode == "" && rec.StatusCode == http.StatusOK {
			delivered = true
		}
	}
	if !degraded {
		t.Fatalf("first withhold must write quality_degraded, audits=%d total=%d", len(logs), total)
	}
	if !delivered {
		t.Fatalf("final delivered attempt missing from audits, total=%d", total)
	}
}

func TestAttemptLoopQualityHoldSkipsMultiTurnCapture(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-multiturn.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credential, _, err := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
		Provider: accountdomain.ProviderBuild, Name: "quality-multiturn", SourceKey: "quality-multiturn",
		EncryptedAccessToken: "quality-multiturn", EncryptedRefreshToken: "refresh-quality-multiturn",
		ExpiresAt: time.Now().Add(time.Hour), Enabled: true, AuthStatus: accountdomain.AuthStatusActive,
		Priority: 200, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.7"}); err != nil {
		t.Fatal(err)
	}
	if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.7"}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	clientKey, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-multiturn-key", Prefix: "qmulti", SecretHash: strings.Repeat("f", 64), EncryptedSecret: "encrypted",
		Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}

	rawFixture, err := os.ReadFile(filepath.Join("testdata", "quality", "cap2-0036.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Chunks [][]json.RawMessage `json:"chunks"`
	}
	if err := json.Unmarshal(rawFixture, &fixture); err != nil {
		t.Fatal(err)
	}
	var capturedStream strings.Builder
	for _, chunk := range fixture.Chunks {
		if len(chunk) < 2 {
			t.Fatalf("invalid capture chunk: %s", chunk)
		}
		var data string
		if err := json.Unmarshal(chunk[1], &data); err != nil {
			t.Fatal(err)
		}
		capturedStream.WriteString(data)
	}
	stream := capturedStream.String()
	adapter := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{
		credential.ID: {{status: http.StatusOK, body: stream}},
	}}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 3)
	service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, MaxAttempts: 1, MinOutputTokens: 8,
		OnExhausted: qualityRetryFailClosed, HoldTimeout: time.Second,
	})

	requestBody := []byte(`{"model":"grok-4.7","messages":[{"role":"user","content":"find the answer"},{"role":"assistant","tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","tool_call_id":"call_1","content":"found it"},{"role":"user","content":"summarize"}],"stream":true}`)
	if qualityRequestIsFirstTurn(audit.OperationChat, requestBody) {
		t.Fatal("multi-turn request was treated as first-turn")
	}
	result, err := service.CreateChatCompletion(ctx, Input{
		RequestID: "req-quality-multiturn", ClientKey: clientKey, PublicModel: "grok-4.7",
		Streaming: true, Body: requestBody,
	})
	if err != nil {
		t.Fatalf("multi-turn stream should bypass the quality hold, err=%v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	result.Finalize(Usage{Reported: true}, "chat-multiturn", "")
	_ = result.Body.Close()
	if string(body) != stream {
		t.Fatal("multi-turn response was not passed through unchanged")
	}
	if attempts := adapter.Attempts(); len(attempts) != 1 || attempts[0] != credential.ID {
		t.Fatalf("multi-turn request attempts = %v", attempts)
	}
	stored, err := accountRepo.Get(ctx, credential.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.CooldownUntil != nil || stored.LastError == lastErrorMissingThinking {
		t.Fatalf("multi-turn stream was incorrectly penalized: %#v", stored)
	}
}

func TestAttemptLoopQualityHoldWithholdsFirstTurnCapture(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-firstturn.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credential, _, err := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
		Provider: accountdomain.ProviderBuild, Name: "quality-firstturn", SourceKey: "quality-firstturn",
		EncryptedAccessToken: "quality-firstturn", EncryptedRefreshToken: "refresh-quality-firstturn",
		ExpiresAt: time.Now().Add(time.Hour), Enabled: true, AuthStatus: accountdomain.AuthStatusActive,
		Priority: 200, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.7"}); err != nil {
		t.Fatal(err)
	}
	if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.7"}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	clientKey, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-firstturn-key", Prefix: "qfirst", SecretHash: strings.Repeat("a", 64), EncryptedSecret: "encrypted",
		Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}

	rawFixture, err := os.ReadFile(filepath.Join("testdata", "quality", "cap2-0037.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Req    json.RawMessage     `json:"req"`
		Chunks [][]json.RawMessage `json:"chunks"`
	}
	if err := json.Unmarshal(rawFixture, &fixture); err != nil {
		t.Fatal(err)
	}
	if !qualityRequestIsFirstTurn(audit.OperationChat, fixture.Req) {
		t.Fatal("cap2-0037 request should be checked as first-turn")
	}
	var capturedStream strings.Builder
	for _, chunk := range fixture.Chunks {
		if len(chunk) < 2 {
			t.Fatalf("invalid capture chunk: %s", chunk)
		}
		var data string
		if err := json.Unmarshal(chunk[1], &data); err != nil {
			t.Fatal(err)
		}
		capturedStream.WriteString(data)
	}
	adapter := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{
		credential.ID: {{status: http.StatusOK, body: capturedStream.String()}},
	}}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 3)
	service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, MaxAttempts: 1, MinOutputTokens: 8,
		OnExhausted: qualityRetryFailClosed, HoldTimeout: time.Second,
	})

	_, err = service.CreateChatCompletion(ctx, Input{
		RequestID: "req-quality-firstturn-capture", ClientKey: clientKey, PublicModel: "grok-4.7",
		Streaming: true, Body: fixture.Req,
	})
	var upstream *UpstreamFailure
	if !errors.As(err, &upstream) || upstream.Code != ErrorQualityDegraded {
		t.Fatalf("CreateChatCompletion error = %v, want quality-degraded upstream failure", err)
	}
	if attempts := adapter.Attempts(); len(attempts) != 1 || attempts[0] != credential.ID {
		t.Fatalf("first-turn request attempts = %v, want one attempt", attempts)
	}
	stored, err := accountRepo.Get(ctx, credential.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.CooldownUntil == nil || stored.LastError != lastErrorMissingThinking {
		t.Fatalf("first-turn degraded stream was not penalized: %#v", stored)
	}
}

func TestAttemptLoopQualityHoldFailOpenKeepsSingleAccountBody(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-hold-single.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credential, _, err := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
		Provider: accountdomain.ProviderBuild, Name: "quality-only", SourceKey: "quality-only",
		EncryptedAccessToken: "quality-only", EncryptedRefreshToken: "refresh-quality-only",
		ExpiresAt: time.Now().Add(time.Hour), Enabled: true, AuthStatus: accountdomain.AuthStatusActive,
		Priority: 200, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.6"}); err != nil {
		t.Fatal(err)
	}
	if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.6"}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	clientKey, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-single-key", Prefix: "qsingle", SecretHash: strings.Repeat("e", 64), EncryptedSecret: "encrypted",
		Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}

	content := strings.Repeat("abcd", 40)
	noThink := sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":40,"completion_tokens_details":{"reasoning_tokens":40}}}`,
		"data: [DONE]",
	)
	adapter := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{
		credential.ID: {{status: http.StatusOK, body: noThink}},
	}}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 999)
	service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, MaxAttempts: 6, MinOutputTokens: 32, OnExhausted: qualityRetryFailOpen, HoldTimeout: time.Second,
	})

	result, err := service.CreateChatCompletion(ctx, Input{
		RequestID: "req-quality-single", ClientKey: clientKey, PublicModel: "grok-4.6", Streaming: true,
		Body: []byte(`{"model":"grok-4.6","messages":[{"role":"user","content":"write a game"}],"stream":true}`),
	})
	if err != nil {
		t.Fatalf("fail-open should deliver the only account body, err=%v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	result.Finalize(Usage{Reported: true, OutputTokens: 40}, "chat-single", "")
	_ = result.Body.Close()
	if !strings.Contains(string(body), content) {
		t.Fatalf("fail-open lost the held body: %s", body)
	}
	if attempts := adapter.Attempts(); len(attempts) != 1 || attempts[0] != credential.ID {
		t.Fatalf("single-account pool must not enter a fake retry, attempts=%#v", attempts)
	}
	cooled, err := accountRepo.Get(ctx, credential.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !cooled.Enabled || cooled.LastError != lastErrorMissingThinking || cooled.CooldownUntil == nil {
		t.Fatalf("delivered fail-open response must still cool the no-thinking account: %#v", cooled)
	}
}

func TestAttemptLoopQualityFailOpenFallbackAndTotalAttemptCap(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-hold-fallback.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credentials := make([]accountdomain.Credential, 0, 7)
	for index := 0; index < 7; index++ {
		name := fmt.Sprintf("quality-fallback-%d", index)
		credential, _, createErr := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
			Provider: accountdomain.ProviderBuild, Name: name, SourceKey: name,
			EncryptedAccessToken: name, EncryptedRefreshToken: "refresh-" + name,
			ExpiresAt: time.Now().Add(time.Hour), Enabled: true, AuthStatus: accountdomain.AuthStatusActive,
			Priority: 300 - index, MaxConcurrent: 1,
		})
		if createErr != nil {
			t.Fatal(createErr)
		}
		credentials = append(credentials, credential)
	}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.6"}); err != nil {
		t.Fatal(err)
	}
	for _, credential := range credentials {
		if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.6"}, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}
	clientKey, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-fallback-key", Prefix: "qfallback", SecretHash: strings.Repeat("d", 64), EncryptedSecret: "encrypted",
		Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}

	content := strings.Repeat("fallback", 24)
	responses := make(map[uint64][]scriptedBuildResponse, len(credentials))
	responses[credentials[0].ID] = []scriptedBuildResponse{{status: http.StatusOK, body: sse(
		`data: {"choices":[{"delta":{"content":"`+content+`"}}]}`,
		`data: {"usage":{"completion_tokens":48,"completion_tokens_details":{"reasoning_tokens":40}}}`,
		"data: [DONE]",
	)}}
	for _, credential := range credentials[1:] {
		responses[credential.ID] = []scriptedBuildResponse{{status: http.StatusInternalServerError, body: `{"error":"temporary"}`}}
	}
	adapter := &scriptedBuildAdapter{responses: responses}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 999)
	service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, MaxAttempts: 6, MinOutputTokens: 32, OnExhausted: qualityRetryFailOpen, HoldTimeout: time.Second,
	})

	result, err := service.CreateChatCompletion(ctx, Input{
		RequestID: "req-quality-fallback", ClientKey: clientKey, PublicModel: "grok-4.6", Streaming: true,
		Body: []byte(`{"model":"grok-4.6","messages":[{"role":"user","content":"write a game"}],"stream":true}`),
	})
	if err != nil {
		t.Fatalf("fail-open should return the retained response after later failures: %v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	result.Finalize(Usage{Reported: true, OutputTokens: 48}, "chat-fallback", "")
	_ = result.Body.Close()
	if !strings.Contains(string(body), content) {
		t.Fatalf("retained fail-open response was lost: %s", body)
	}
	if attempts := adapter.Attempts(); len(attempts) != 6 || attempts[0] != credentials[0].ID {
		t.Fatalf("requestRetry must cap real account attempts at 6, attempts=%#v", attempts)
	}
	logs, _, err := auditRepo.List(ctx, 0, 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range logs {
		if record.ErrorCode == ErrorQualityDegraded && record.AccountID != nil && *record.AccountID == credentials[0].ID {
			t.Fatal("the delivered fallback must not be audited as a discarded quality attempt")
		}
	}
}

func TestNormalizeQualityRetryDefaults(t *testing.T) {
	t.Parallel()
	got := normalizeQualityRetry(QualityRetryRuntime{Enabled: true})
	if !got.Enabled || got.MaxAttempts != 6 || got.MinOutputTokens != 8 || got.OnExhausted != qualityRetryFailClosed || got.HoldTimeout != 30*time.Second || got.AccountCooldown != 12*time.Hour || got.IdleAccountCooldown != 15*time.Minute || got.MinEncryptedBytes != defaultMinEncryptedBytes || got.EncryptedBytesPerReasoningToken != defaultEncryptedBytesPerReasoningToken || got.Recovery.Interval != 30*time.Minute || got.Recovery.MaxInterval != 24*time.Hour || got.Recovery.Passes != 2 || got.Recovery.Batch != 10 || got.Recovery.Model != "grok-4.7" ||
		got.SwitchProbe.Enabled || got.SwitchProbe.VerifiedTTL != 30*time.Minute || got.SwitchProbe.Timeout != 45*time.Second {
		t.Fatalf("defaults = %#v", got)
	}
}

func TestNormalizeQualityRetryClampsRecoveryMaxInterval(t *testing.T) {
	t.Parallel()
	got := normalizeQualityRetry(QualityRetryRuntime{
		Recovery: QualityRecoveryRuntime{Interval: 30 * time.Minute, MaxInterval: 15 * time.Minute},
	})
	if got.Recovery.MaxInterval != got.Recovery.Interval {
		t.Fatalf("MaxInterval = %s, want Interval %s", got.Recovery.MaxInterval, got.Recovery.Interval)
	}
}

func TestShouldCheckQualityBodyGates(t *testing.T) {
	cfg := QualityRetryRuntime{Enabled: true}
	route := modeldomain.Route{Provider: accountdomain.ProviderBuild, UpstreamModel: "grok-4.6"}
	input := Input{PublicModel: "grok-4.6", Body: []byte(`{"input":"hello"}`)}
	if !shouldCheckQualityBody(input, nil, route, audit.OperationResponses, cfg) {
		t.Fatal("non-streaming Responses should be checked")
	}
	if shouldCheckQualityBody(input, nil, route, audit.OperationMessages, cfg) {
		t.Fatal("Messages without requested thinking must be skipped")
	}
	input.Body = []byte(`{"thinking":{"type":"enabled","budget_tokens":1024}}`)
	if !shouldCheckQualityBody(input, nil, route, audit.OperationMessages, cfg) {
		t.Fatal("Messages with requested thinking should be checked")
	}
	input.Streaming = true
	if shouldCheckQualityBody(input, nil, route, audit.OperationMessages, cfg) {
		t.Fatal("streaming requests must use the stream hold path")
	}
}

func TestQualityScannerRecognizesMessagesReasoningDeltaMarker(t *testing.T) {
	state := qualityScanState{protocol: qualityProtocolAnthropic}
	ObserveQualityChunk(&state, []byte(qualityReasoningDeltaSSEComment+"\n\n"))
	signals := state.signals()
	if !signals.HasThinking || !signals.HasReasoningDelta {
		t.Fatalf("signals = %#v, want real reasoning evidence", signals)
	}
}

func TestNonStreamingQualityHoldRetriesAndReturnsSecondAccountBody(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-body-loop.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credentials := make([]accountdomain.Credential, 0, 2)
	for index, name := range []string{"quality-body-no-thinking", "quality-body-thinking"} {
		credential, _, createErr := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
			Provider: accountdomain.ProviderBuild, Name: name, SourceKey: name,
			EncryptedAccessToken: name, EncryptedRefreshToken: "refresh-" + name,
			ExpiresAt: time.Now().Add(time.Hour), Enabled: true,
			AuthStatus: accountdomain.AuthStatusActive, Priority: 200 - index, MaxConcurrent: 1,
		})
		if createErr != nil {
			t.Fatal(createErr)
		}
		credentials = append(credentials, credential)
	}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.6"}); err != nil {
		t.Fatal(err)
	}
	for _, credential := range credentials {
		if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.6"}, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}
	key, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-body-key", Prefix: "qbody", SecretHash: strings.Repeat("c", 64),
		EncryptedSecret: "encrypted", Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	noThinking := `{"id":"resp-bad","output":[{"type":"message","content":[{"type":"output_text","text":"` + strings.Repeat("bad answer ", 8) + `"}]}]}`
	thinking := `{"id":"resp-good","output":[{"type":"reasoning","summary":[{"text":"real reasoning"}]},{"type":"message","content":[{"type":"output_text","text":"good answer"}]}]}`
	adapter := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{
		credentials[0].ID: {{status: http.StatusOK, body: noThinking}},
		credentials[1].ID: {{status: http.StatusOK, body: thinking}},
	}}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 3)
	service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 2, MinOutputTokens: 8, OnExhausted: qualityRetryFailOpen})

	result, err := service.CreateResponse(ctx, Input{
		RequestID: "req-quality-body", ClientKey: key, PublicModel: "grok-4.6",
		Body: []byte(`{"model":"grok-4.6","input":"explain briefly","stream":false}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	result.Finalize(Usage{}, "resp-good", "")
	_ = result.Body.Close()
	if !strings.Contains(string(body), "good answer") || strings.Contains(string(body), "bad answer") {
		t.Fatalf("response body = %s; want second account body only", body)
	}
	if attempts := adapter.Attempts(); len(attempts) != 2 || attempts[0] != credentials[0].ID || attempts[1] != credentials[1].ID {
		t.Fatalf("attempts = %v, want both accounts in order", attempts)
	}
	penalized, err := accountRepo.Get(ctx, credentials[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if penalized.LastError != lastErrorMissingThinking || penalized.CooldownUntil == nil {
		t.Fatalf("first account was not penalized: %#v", penalized)
	}
}

func TestNonStreamingQualityRetryPrefersVerifiedAccount(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-body-prefer-verified.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credentials := make([]accountdomain.Credential, 0, 3)
	for index, name := range []string{"quality-prefer-bad-1", "quality-prefer-bad-2", "quality-prefer-verified"} {
		credential, _, createErr := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
			Provider: accountdomain.ProviderBuild, Name: name, SourceKey: name,
			EncryptedAccessToken: name, EncryptedRefreshToken: "refresh-" + name,
			ExpiresAt: time.Now().Add(time.Hour), Enabled: true,
			AuthStatus: accountdomain.AuthStatusActive, Priority: 200 - index, MaxConcurrent: 1,
		})
		if createErr != nil {
			t.Fatal(createErr)
		}
		credentials = append(credentials, credential)
	}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.6"}); err != nil {
		t.Fatal(err)
	}
	for _, credential := range credentials {
		if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.6"}, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}
	key, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-prefer-key", Prefix: "qpref", SecretHash: strings.Repeat("c", 64),
		EncryptedSecret: "encrypted", Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	noThinking := `{"id":"resp-bad","output":[{"type":"message","content":[{"type":"output_text","text":"` + strings.Repeat("bad answer ", 8) + `"}]}]}`
	thinking := `{"id":"resp-good","output":[{"type":"reasoning","summary":[{"text":"real reasoning"}]},{"type":"message","content":[{"type":"output_text","text":"good answer"}]}]}`
	adapter := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{
		credentials[0].ID: {{status: http.StatusOK, body: noThinking}},
		credentials[1].ID: {{status: http.StatusOK, body: noThinking}},
		credentials[2].ID: {{status: http.StatusOK, body: thinking}},
	}}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 3)
	service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 3, MinOutputTokens: 8, OnExhausted: qualityRetryFailOpen})
	service.markQualityVerified(credentials[2].ID, time.Now().UTC().Add(-time.Hour))

	result, err := service.CreateResponse(ctx, Input{
		RequestID: "req-quality-prefer", ClientKey: key, PublicModel: "grok-4.6",
		Body: []byte(`{"model":"grok-4.6","input":"explain briefly","stream":false}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	result.Finalize(Usage{}, "resp-good", "")
	_ = result.Body.Close()
	if !strings.Contains(string(body), "good answer") || strings.Contains(string(body), "bad answer") {
		t.Fatalf("response body = %s; want second account body only", body)
	}
	if attempts := adapter.Attempts(); len(attempts) != 2 || attempts[0] != credentials[0].ID || attempts[1] != credentials[2].ID {
		t.Fatalf("attempts = %v, want first account then the verified account", attempts)
	}
	penalized, err := accountRepo.Get(ctx, credentials[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if penalized.LastError != lastErrorMissingThinking || penalized.CooldownUntil == nil {
		t.Fatalf("first account was not penalized: %#v", penalized)
	}
}

func TestNonStreamingQualityHoldRespectsMaxAttempts(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-body-attempt-cap.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accountRepo := relational.NewAccountRepository(database)
	modelRepo := relational.NewModelRepository(database)
	auditRepo := relational.NewAuditRepository(database)
	responseRepo := relational.NewResponseRepository(database)
	keyRepo := relational.NewClientKeyRepository(database)

	credentials := make([]accountdomain.Credential, 0, 3)
	for index := 0; index < 3; index++ {
		name := fmt.Sprintf("quality-body-degraded-%d", index+1)
		credential, _, createErr := accountRepo.UpsertByIdentity(ctx, accountdomain.Credential{
			Provider: accountdomain.ProviderBuild, Name: name, SourceKey: name,
			EncryptedAccessToken: name, EncryptedRefreshToken: "refresh-" + name,
			ExpiresAt: time.Now().Add(time.Hour), Enabled: true,
			AuthStatus: accountdomain.AuthStatusActive, Priority: 300 - index, MaxConcurrent: 1,
		})
		if createErr != nil {
			t.Fatal(createErr)
		}
		credentials = append(credentials, credential)
		if err := modelRepo.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.6"}, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}
	if err := modelRepo.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.6"}); err != nil {
		t.Fatal(err)
	}
	key, err := keyRepo.Create(ctx, clientkey.Key{
		Name: "quality-body-attempt-key", Prefix: "qbodycap", SecretHash: strings.Repeat("d", 64),
		EncryptedSecret: "encrypted", Enabled: true, RPMLimit: 120, MaxConcurrent: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	degraded := `{"id":"resp-degraded","output":[{"type":"message","content":[{"type":"output_text","text":"` + strings.Repeat("bad answer ", 12) + `"}]}],"usage":{"input_tokens":10,"output_tokens":80,"output_tokens_details":{"reasoning_tokens":40}}}`
	adapter := &scriptedBuildAdapter{responses: map[uint64][]scriptedBuildResponse{
		credentials[0].ID: {{status: http.StatusOK, body: degraded}},
		credentials[1].ID: {{status: http.StatusOK, body: degraded}},
		credentials[2].ID: {{status: http.StatusOK, body: degraded}},
	}}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accountRepo, auditRepo, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accountRepo, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	service := NewService(modelRepo, auditRepo, accountService, clientkeyapp.NewService(nil, nil, nil, 60, 4, nil), registry, selector, responseRepo, 3)
	service.UpdateQualityRetry(QualityRetryRuntime{Enabled: true, MaxAttempts: 2, MinOutputTokens: 8, OnExhausted: qualityRetryFailClosed})

	_, err = service.CreateResponse(ctx, Input{
		RequestID: "req-quality-body-attempt-cap", ClientKey: key, PublicModel: "grok-4.6",
		Body: []byte(`{"model":"grok-4.6","input":"explain briefly","stream":false}`),
	})
	var upstream *UpstreamFailure
	if !errors.As(err, &upstream) || upstream.Code != ErrorQualityDegraded {
		t.Fatalf("CreateResponse error = %v, want quality-degraded upstream failure", err)
	}
	if attempts := adapter.Attempts(); len(attempts) != 2 || attempts[0] != credentials[0].ID || attempts[1] != credentials[1].ID {
		t.Fatalf("attempts = %v, want only the first two accounts", attempts)
	}
}
