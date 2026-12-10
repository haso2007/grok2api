package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	inferencedomain "github.com/chenyme/grok2api/backend/internal/domain/inference"
	modeldomain "github.com/chenyme/grok2api/backend/internal/domain/model"
	infraegress "github.com/chenyme/grok2api/backend/internal/infra/egress"
	neterrorpkg "github.com/chenyme/grok2api/backend/internal/pkg/neterror"
)

const (
	ErrorQualityDegraded                   = "quality_degraded"
	qualityRetryFailOpen                   = "fail_open"
	qualityRetryFailClosed                 = "fail_closed"
	defaultQualityMaxAttempts              = 6
	defaultQualityHoldTimeout              = 30 * time.Second
	defaultQualityMinOutput                = int64(8)
	defaultMinEncryptedBytes               = 256
	defaultEncryptedBytesPerReasoningToken = 4
	defaultBurstFlushMS                    = int64(1000)
	defaultBurstMaxVisible                 = int64(32)
	defaultBurstMinReasoning               = int64(80)
	// Fake encrypted thinking dumps the whole visible answer after a long
	// wait. Audit TPS is rewritten against full duration (looks like 60–120
	// tok/s) but first-token ≈ duration. Catch flush windows up to 2s so
	// 1.8s / 1962-token dumps are withheld too.
	defaultFakeEncFlushMS = int64(2000)
	// Cipher-only "thinking" that is already dumping this much visible text
	// with usage.reasoning_tokens=0 is the 128k status-loop drool, not a
	// real encrypted thinking stream.
	defaultCipherDroolVisible        = int64(1024)
	defaultMissingThinkingCooldown   = 12 * time.Hour
	lastErrorMissingThinking         = accountdomain.LastErrorMissingThinking
	lastErrorMissingThinkingDisabled = accountdomain.LastErrorMissingThinkingDisabled
	// An empty stream that idles while held is treated as an account-quality
	// failure: the request can still rotate before any bytes reach the client.
	qualityIdleAccountCooldown = 15 * time.Minute
)

var (
	errQualityDegraded    = errors.New("上游响应缺少推理")
	errQualityEmptyStream = errors.New("上游流式响应为空")
)

// QualityRetryRuntime is the isolated request-path withhold/retry policy.
// Zero Enabled leaves production behavior unchanged.
type QualityRetryRuntime struct {
	Enabled         bool
	MaxAttempts     int
	HoldTimeout     time.Duration
	MinOutputTokens int64
	OnExhausted     string
	AutoDisable     bool
	AccountCooldown time.Duration
	// IdleAccountCooldown is applied to truly empty upstream streams
	// (idle timeout / empty peek). Missing-thinking still uses AccountCooldown.
	IdleAccountCooldown             time.Duration
	MinEncryptedBytes               int
	EncryptedBytesPerReasoningToken int
	SoftTPS                         float64
	HardTPS                         float64
	MinGenerationMS                 int64
	FailClosed                      bool
}

// QualityStreamSignals is the hold classifier input. Tests drive this
// directly and via ObserveQualityChunk on SSE fixtures.
type QualityStreamSignals struct {
	HasThinking       bool
	HasReasoningDelta bool
	// PlaintextThinking is reasoning_text / summary deltas. Encrypted
	// ciphertext can set HasThinking without this bit.
	PlaintextThinking bool
	// ReasoningStarted is an empty reasoning item or the Chat SSE stub
	// `: grok2api-reasoning-start`. That is not proof of thinking: 降智
	// still emits the stub, then dumps visible tokens with usage 0.
	ReasoningStarted   bool
	VisibleTokens      int64
	ReasoningTokens    int64
	OutputTokens       int64
	EncryptedBytes     int
	EncryptedFloor     int64
	UsageReported      bool
	FirstVisible       bool
	VisibleFlushMS     int64
	Terminal           bool
	HoldExpired        bool
	HasToolCall        bool
	ZeroReasoningFinal bool
	Completed          bool
	ToolLoop           bool
	// RepeatContinuation marks a stalled continuation: either the last two user
	// messages are identical, or a short follow-up follows a short text-only
	// assistant turn with no tool call. The model answered with text only; a
	// short zero-reasoning reply is withheld so a retry can resume the task
	// instead of appending another fake answer to the history.
	RepeatContinuation bool
	// SummaryRequest marks an explicit client conversation-summary turn. xAI may
	// answer it without thinking; that is a mechanical text task, not degradation.
	SummaryRequest bool
	// ChatProtocol marks an OpenAI Chat Completions request. Ordinary chat
	// often answers without thinking, so the zero-thinking agent rule must not
	// withhold it; the dump checks above still apply.
	ChatProtocol bool
}

// QualityVerdict is the hold decision for one upstream stream.
type QualityVerdict string

const (
	QualityWait     QualityVerdict = "wait"
	QualityDeliver  QualityVerdict = "deliver"
	QualityWithhold QualityVerdict = "withhold"
)

// QualityRetryAction is what the attempt loop does with a withhold verdict.
type QualityRetryAction string

const (
	QualityActionDeliver     QualityRetryAction = "deliver"
	QualityActionDeliverLast QualityRetryAction = "deliver_last"
	QualityActionRetry       QualityRetryAction = "retry"
	QualityActionReject      QualityRetryAction = "reject"
)

func normalizeQualityRetry(cfg QualityRetryRuntime) QualityRetryRuntime {
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = defaultQualityMaxAttempts
	}
	if cfg.HoldTimeout <= 0 {
		cfg.HoldTimeout = defaultQualityHoldTimeout
	}
	if cfg.MinOutputTokens <= 0 {
		cfg.MinOutputTokens = defaultQualityMinOutput
	}
	if cfg.AccountCooldown <= 0 {
		cfg.AccountCooldown = defaultMissingThinkingCooldown
	}
	if cfg.IdleAccountCooldown <= 0 {
		cfg.IdleAccountCooldown = qualityIdleAccountCooldown
	}
	if cfg.MinEncryptedBytes <= 0 {
		cfg.MinEncryptedBytes = defaultMinEncryptedBytes
	}
	if cfg.EncryptedBytesPerReasoningToken <= 0 {
		cfg.EncryptedBytesPerReasoningToken = defaultEncryptedBytesPerReasoningToken
	}
	if cfg.SoftTPS <= 0 {
		cfg.SoftTPS = audit.DefaultDegradeSoftTPS
	}
	if cfg.HardTPS <= cfg.SoftTPS {
		cfg.HardTPS = audit.DefaultDegradeHardTPS
	}
	if cfg.MinGenerationMS <= 0 {
		cfg.MinGenerationMS = audit.DefaultDegradeMinGenMS
	}
	cfg.OnExhausted = normalizeQualityExhaustionPolicy(cfg.OnExhausted)
	return cfg
}

func (s *Service) UpdateQualityRetry(cfg QualityRetryRuntime) {
	normalized := normalizeQualityRetry(cfg)
	s.qualityRetry.Store(&normalized)
}

func (s *Service) qualityRetryConfig() QualityRetryRuntime {
	if s == nil {
		return normalizeQualityRetry(QualityRetryRuntime{})
	}
	if value := s.qualityRetry.Load(); value != nil {
		return *value
	}
	return normalizeQualityRetry(QualityRetryRuntime{})
}

// encryptedThinkingFloor is max(minBytes, reasoningTokens*bytesPerToken).
// A non-empty stub such as "gAAAA-cipher" is not thinking.
func encryptedThinkingFloor(minBytes, bytesPerToken int, reasoningTokens int64) int64 {
	if minBytes <= 0 {
		minBytes = defaultMinEncryptedBytes
	}
	if bytesPerToken <= 0 {
		bytesPerToken = defaultEncryptedBytesPerReasoningToken
	}
	floor := int64(minBytes)
	if reasoningTokens > 0 {
		if reasoningTokens > math.MaxInt64/int64(bytesPerToken) {
			return math.MaxInt64
		}
		need := reasoningTokens * int64(bytesPerToken)
		if need > floor {
			floor = need
		}
	}
	return floor
}

func qualityFastFlush(sig QualityStreamSignals, limitMS int64) bool {
	return sig.Terminal && sig.FirstVisible && sig.VisibleFlushMS >= 0 && sig.VisibleFlushMS < limitMS
}

func qualityMeetsEncryptedFloor(sig QualityStreamSignals) bool {
	if sig.EncryptedBytes <= 0 {
		return false
	}
	floor := sig.EncryptedFloor
	if floor <= 0 {
		floor = encryptedThinkingFloor(0, 0, sig.ReasoningTokens)
	}
	return int64(sig.EncryptedBytes) >= floor
}

func qualityHasDumpBill(sig QualityStreamSignals) bool {
	return sig.ReasoningTokens >= defaultBurstMinReasoning || qualityMeetsEncryptedFloor(sig)
}

func qualityIsBurstDump(sig QualityStreamSignals, minOutput int64) bool {
	_ = minOutput
	if sig.PlaintextThinking || sig.HasToolCall {
		return false
	}
	visible := sig.VisibleTokens
	heavyReasoning := sig.ReasoningTokens >= defaultBurstMinReasoning
	shortVisible := visible > 0 && visible < defaultBurstMaxVisible
	// Hold timed out, then a short greeting dumped with a large reasoning bill
	// (TUI "你好" after 30s / 954 thinking tokens).
	if sig.HoldExpired && shortVisible && heavyReasoning {
		return true
	}
	if qualityFastFlush(sig, defaultBurstFlushMS) && qualityHasDumpBill(sig) {
		return true
	}
	return false
}

// qualityIsFakeEncryptedDump is the 18190 / 18183 dump: ciphertext or a
// large reasoning bill, then the visible answer arrives in <2s. Visible
// token count is not a gate — vis<8 chat dumps must also be withheld.
func qualityIsFakeEncryptedDump(sig QualityStreamSignals, minOutput int64) bool {
	_ = minOutput
	if sig.PlaintextThinking || sig.HasToolCall {
		return false
	}
	if !qualityFastFlush(sig, defaultFakeEncFlushMS) {
		return false
	}
	return qualityHasDumpBill(sig)
}

// qualityIsFastReasoningRatioDump catches plaintext thinking that is still a
// fast dump: billed reasoning is at least 80% of output and visible content
// arrives in under two seconds.
func qualityIsFastReasoningRatioDump(sig QualityStreamSignals) bool {
	if !sig.PlaintextThinking || !qualityFastFlush(sig, defaultFakeEncFlushMS) {
		return false
	}
	output := sig.OutputTokens
	if output <= 0 {
		output = sig.VisibleTokens + sig.ReasoningTokens
	}
	if output <= 0 || sig.ReasoningTokens <= 0 {
		return false
	}
	// For non-negative integers, reasoning*5 >= output*4 is equivalent to
	// reasoning >= ceil(output*4/5). Compute the ceiling without multiplying
	// near the int64 limit.
	requiredReasoning := output - output/5
	return sig.ReasoningTokens >= requiredReasoning
}

// qualityIsCipherDrool is the 128k TUI status-loop: ciphertext met the
// floor so HasThinking is true, but there is no plaintext reasoning and
// usage.reasoning_tokens is still 0 while visible text is already dumping.
func qualityIsCipherDrool(sig QualityStreamSignals, minOutput int64) bool {
	if minOutput <= 0 {
		minOutput = defaultQualityMinOutput
	}
	if sig.PlaintextThinking || sig.ReasoningTokens > 0 {
		return false
	}
	if sig.EncryptedBytes <= 0 {
		return false
	}
	visible := sig.VisibleTokens
	if visible >= defaultCipherDroolVisible {
		return true
	}
	if sig.Terminal && visible >= minOutput {
		return true
	}
	return false
}

func qualityZeroReasoningBare(sig QualityStreamSignals) bool {
	return !sig.HasReasoningDelta && sig.ReasoningTokens == 0 && sig.EncryptedBytes == 0
}

func qualityZeroReasoningFinalCandidate(sig QualityStreamSignals) bool {
	return sig.ZeroReasoningFinal && !sig.HasToolCall && qualityZeroReasoningBare(sig)
}

func qualityZeroReasoningToolCallCandidate(sig QualityStreamSignals) bool {
	return sig.ToolLoop && sig.HasToolCall && qualityZeroReasoningBare(sig)
}

// qualityToolLoopTailVisibleCap is the longest completed text turn released
// inside a Responses tool loop. Live holds on 2026-12-07 were 33-81 visible
// tokens; longer zero-reasoning text stays withheld.
const qualityToolLoopTailVisibleCap = int64(120)

// qualityShortToolLoopTail reports a finished text turn in a Responses tool
// loop: no tool call, no reasoning, and length within the cap. The caller
// chooses the length, because the visible estimate and the reported output
// count measure different things.
func qualityShortToolLoopTail(sig QualityStreamSignals, length int64) bool {
	return sig.ToolLoop && sig.Completed && !sig.HasToolCall && qualityZeroReasoningBare(sig) &&
		length > 0 && length <= qualityToolLoopTailVisibleCap
}

// qualityToolLoopTailCandidate is a finished text turn in a Responses request
// that already contains a tool result. The last input item is a user message,
// so the tool-result exemption does not apply, and grok-4.6 regularly closes
// such a turn with a short answer and no reasoning. Dump checks run first.
// Length uses the visible estimate, matching the other hold rules.
func qualityToolLoopTailCandidate(sig QualityStreamSignals) bool {
	return qualityShortToolLoopTail(sig, sig.VisibleTokens)
}

// qualityRepeatStuckCandidate is the same short text turn after the user
// repeated the same instruction with no tool call in between. grok-4.6 then
// answers with another short text turn instead of acting; withholding it lets
// a retry resume the task and keeps the fake answer out of the history.
// Length uses reported output tokens: the visible estimate runs about a
// quarter of the real length, so a 77-113 token promise looked like 9-26
// visible tokens and slipped under the cap.
func qualityRepeatStuckCandidate(sig QualityStreamSignals) bool {
	if !sig.RepeatContinuation {
		return false
	}
	length := sig.OutputTokens
	if length <= 0 {
		length = sig.VisibleTokens
	}
	return qualityShortToolLoopTail(sig, length)
}

// qualityStalledShortTextCap bounds the unfinished text that every account
// reproduces. Live holds were 8-10 visible tokens with output still 0.
const qualityStalledShortTextCap = int64(32)

// qualityStalledShortTextCandidate is an ordinary Responses turn that stalls
// before it finishes: a few visible tokens, no reported output, no tool call,
// and no reasoning bill. Rotating accounts reproduces the same fragment, so
// the first withhold fails closed. A finished turn, a tool loop, and any
// reasoning bill keep the existing retry.
func qualityStalledShortTextCandidate(sig QualityStreamSignals) bool {
	return !sig.Completed && !sig.ToolLoop && !sig.HasToolCall && sig.OutputTokens <= 0 &&
		sig.ReasoningTokens <= 0 && sig.EncryptedBytes <= 0 &&
		sig.VisibleTokens > 0 && sig.VisibleTokens <= qualityStalledShortTextCap
}

// ClassifyQualityHold decides whether a held stream may be forwarded.
func ClassifyQualityHold(sig QualityStreamSignals, minOutput int64) QualityVerdict {
	if minOutput <= 0 {
		minOutput = defaultQualityMinOutput
	}
	if qualityZeroReasoningFinalCandidate(sig) {
		if sig.Completed && sig.VisibleTokens > 0 {
			return QualityDeliver
		}
		if !sig.Terminal && !sig.HoldExpired {
			return QualityWait
		}
	}
	if qualityIsBurstDump(sig, minOutput) || qualityIsCipherDrool(sig, minOutput) || qualityIsFakeEncryptedDump(sig, minOutput) || qualityIsFastReasoningRatioDump(sig) {
		return QualityWithhold
	}
	// A client-requested conversation summary is a mechanical text task and may
	// legitimately complete without thinking. Only exempt it after the dump
	// checks above, so degraded bursts and fake cipher dumps stay withheld. A
	// long summary may outlive the hold timeout, so wait for its terminal event.
	if sig.SummaryRequest {
		if sig.Completed {
			return QualityDeliver
		}
		if !sig.Terminal {
			return QualityWait
		}
		// A summary stream that ended without completion is judged by the
		// regular incomplete-stream rules below.
	}
	// Plain chat has no agent semantics; normal chat answers often skip thinking
	// and Chat Completions clients must not be withheld mid-stream for that.
	if sig.ChatProtocol {
		if sig.VisibleTokens > 0 || sig.OutputTokens > 0 || sig.HasThinking {
			return QualityDeliver
		}
		return QualityWait
	}
	// A completed tool call is actionable agent output even when the provider
	// reports no reasoning for the turn
	if sig.Completed && qualityZeroReasoningToolCallCandidate(sig) {
		return QualityDeliver
	}
	if qualityRepeatStuckCandidate(sig) {
		return QualityWithhold
	}
	if qualityToolLoopTailCandidate(sig) {
		return QualityDeliver
	}
	if sig.HasThinking {
		if sig.PlaintextThinking {
			return QualityDeliver
		}
		if !sig.FirstVisible && !sig.Terminal {
			return QualityWait
		}
		// Cipher-only: do not release when encrypted_content first meets
		// the floor. Fake dumps send the blob, then the whole answer in
		// <2s; releasing early lets that dump bypass fake-enc. Wait until
		// visible text has streamed for 2s, or the stream ends.
		if sig.Terminal {
			return QualityDeliver
		}
		if sig.VisibleTokens >= minOutput && sig.FirstVisible && sig.VisibleFlushMS >= defaultFakeEncFlushMS {
			return QualityDeliver
		}
		return QualityWait
	}
	// Prefer observed/derived visible output. Total output includes reasoning
	// tokens, which are deliberately not trusted as quality evidence above. If
	// the stream exposed no visible count at all, retain OutputTokens as a
	// compatibility fallback for terminal usage-only responses.
	output := sig.VisibleTokens
	if output <= 0 {
		output = sig.OutputTokens
	}
	enough := output >= minOutput
	if sig.ReasoningStarted && !sig.Terminal && !sig.HoldExpired {
		return QualityWait
	}
	if sig.Terminal {
		if output <= 0 {
			return QualityWait
		}
		if enough {
			return QualityWithhold
		}
		return QualityDeliver
	}
	if enough {
		// An agent turn can stream visible text before the tool call that ends
		// the turn. Wait for the terminal event before judging it
		if sig.ToolLoop {
			return QualityWait
		}
		return QualityWithhold
	}
	if sig.HoldExpired {
		if output <= 0 {
			return QualityWait
		}
		if enough {
			return QualityWithhold
		}
		return QualityDeliver
	}
	return QualityWait
}

// qualityPeekAbortError prefers the idle-timeout cause over a plain
// context.Canceled so the attempt loop can retry instead of treating the
// abort as a client 499.
func qualityPeekAbortError(ctx context.Context, err error) error {
	if ctx != nil {
		if cause := context.Cause(ctx); neterrorpkg.IsUpstreamStreamIdleTimeout(cause) {
			return cause
		}
	}
	if neterrorpkg.IsUpstreamStreamIdleTimeout(err) {
		return err
	}
	if err != nil {
		return err
	}
	if ctx != nil {
		return ctx.Err()
	}
	return nil
}

// isClientRequestCancel reports a real client disconnect. Upstream idle
// timeouts cancel the same context and must not be classified as 499.
func isClientRequestCancel(ctx context.Context, err error) bool {
	return neterrorpkg.IsClientRequestCancel(ctx, err)
}

// DecideQualityRetry caps withhold recovery at maxAttempts (default 6:
// original + five extra accounts). The last withhold
// (attemptIndex == maxAttempts-1) is fail-open unless OnExhausted is fail_closed.
func DecideQualityRetry(verdict QualityVerdict, attemptIndex, maxAttempts int, onExhausted string) QualityRetryAction {
	if verdict != QualityWithhold {
		return QualityActionDeliver
	}
	if maxAttempts <= 0 {
		maxAttempts = defaultQualityMaxAttempts
	}
	if attemptIndex < 0 {
		attemptIndex = 0
	}
	if attemptIndex < maxAttempts-1 {
		return QualityActionRetry
	}
	// attemptIndex == maxAttempts-1 (or past it): do not retry again.
	if normalizeQualityExhaustionPolicy(onExhausted) == qualityRetryFailClosed {
		return QualityActionReject
	}
	return QualityActionDeliverLast
}

// BoundQualityRetry turns a Retry into DeliverLast/Reject when the routing
// loop has no remaining account slot, so the already-held body is not dropped
// on continue-into-exhausted-loop.
func BoundQualityRetry(action QualityRetryAction, hasNextRoutingAttempt bool, onExhausted string) QualityRetryAction {
	if action != QualityActionRetry || hasNextRoutingAttempt {
		return action
	}
	if normalizeQualityExhaustionPolicy(onExhausted) == qualityRetryFailClosed {
		return QualityActionReject
	}
	return QualityActionDeliverLast
}

func normalizeQualityExhaustionPolicy(value string) string {
	if strings.EqualFold(strings.TrimSpace(value), qualityRetryFailOpen) {
		return qualityRetryFailOpen
	}
	return qualityRetryFailClosed
}

// QualityCommit is the single attempt-loop decision for a held stream.
type QualityCommit struct {
	Action   QualityRetryAction
	Audit    bool
	KeepBody bool
}

// CommitQualityHold is the shipped withhold/retry/commit unit. The attempt
// loop must not re-derive this from Decide+Bound+switch.
func CommitQualityHold(verdict QualityVerdict, qualityAttempt, maxAttempts int, hasNextRouting bool, onExhausted string) QualityCommit {
	action := BoundQualityRetry(
		DecideQualityRetry(verdict, qualityAttempt, maxAttempts, onExhausted),
		hasNextRouting,
		onExhausted,
	)
	switch action {
	case QualityActionRetry, QualityActionReject:
		return QualityCommit{Action: action, Audit: true, KeepBody: false}
	case QualityActionDeliverLast:
		return QualityCommit{Action: action, Audit: false, KeepBody: true}
	default:
		return QualityCommit{Action: QualityActionDeliver, Audit: false, KeepBody: true}
	}
}

type qualityRequestFacts struct {
	reasoningDisabled         bool
	toolResultFinal           bool
	toolLoop                  bool
	repeatContinuation        bool
	summaryRequest            bool
	chatProtocol              bool
	replayUnsafeHostedTooling bool
}

func inspectQualityRequest(body []byte, operation audit.Operation) qualityRequestFacts {
	var payload map[string]any
	if json.Unmarshal(body, &payload) != nil || payload == nil {
		return qualityRequestFacts{}
	}
	toolResultFinal, toolLoop := qualityToolOutputFacts(payload, operation)
	facts := qualityRequestFacts{
		reasoningDisabled:         qualityRequestDisablesReasoningPayload(payload),
		toolResultFinal:           toolResultFinal,
		toolLoop:                  toolLoop,
		summaryRequest:            qualityRequestIsConversationSummary(payload),
		chatProtocol:              operation == audit.OperationChat,
		replayUnsafeHostedTooling: qualityRequestHasReplayUnsafeHostedToolsPayload(payload),
	}
	// The hold is disabled when reasoning is disabled, so skip the stalled
	// continuation scan on those requests.
	if !facts.reasoningDisabled {
		facts.repeatContinuation = qualityRepeatContinuationPayload(payload, operation) ||
			qualityShortContinuationPayload(payload, operation)
	}
	return facts
}

// qualityRequestIsConversationSummary reuses the adapter's compaction markers
// for the quality-guard view. It scans the trailing window because a client can
// append a system reminder after its compaction prompt; the adapter rewrite
// keeps the stricter last-item rule so a stale prompt cannot change semantics.
func qualityRequestIsConversationSummary(payload map[string]any) bool {
	return qualityTrailingCompactionPrompt(payload["input"]) || qualityTrailingCompactionPrompt(payload["messages"])
}

func qualityTrailingCompactionPrompt(raw any) bool {
	items, ok := raw.([]any)
	if !ok {
		return false
	}
	start := len(items) - qualityCompactionPromptScanItems
	if start < 0 {
		start = 0
	}
	for index := len(items) - 1; index >= start; index-- {
		item, ok := items[index].(map[string]any)
		if !ok || jsonNodeString(item["role"]) != "user" {
			continue
		}
		if looksLikeCompactionPrompt(extractContentTextValue(item["content"])) {
			return true
		}
	}
	return false
}

func qualityHoldRequestEligible(input Input, route modeldomain.Route, operation audit.Operation, cfg QualityRetryRuntime) bool {
	if !cfg.Enabled || !input.Streaming || input.ForcedEgressNodeID != 0 || input.skipQualityHold {
		return false
	}
	switch operation {
	case audit.OperationChat, audit.OperationResponses, audit.OperationMessages, audit.OperationCompaction, "":
	default:
		return false
	}
	return route.Provider == accountdomain.ProviderBuild
}

func shouldHoldQualityStream(input Input, ownership *inferencedomain.ResponseOwnership, route modeldomain.Route, operation audit.Operation, cfg QualityRetryRuntime) bool {
	return shouldHoldQualityStreamWithFacts(input, ownership, route, operation, cfg, inspectQualityRequest(input.Body, operation))
}

func shouldHoldQualityStreamWithFacts(input Input, ownership *inferencedomain.ResponseOwnership, route modeldomain.Route, operation audit.Operation, cfg QualityRetryRuntime, facts qualityRequestFacts) bool {
	if !qualityHoldRequestEligible(input, route, operation, cfg) {
		return false
	}
	// The sidecar manages Build egress only. Keep Console streaming on its
	// native path so the Build-specific quality policy cannot reject valid
	// Console reasoning responses.
	// TUI always declares tools (including hosted web_search / image jobs) and
	// follow-ups carry previous_response_id. Skipping either lets 0-thinking
	// dumps through on the common agent loop. Keep holding; the attempt loop
	// unpins after the first missing-thinking hit. Skip only when the request
	// explicitly disables reasoning.
	if facts.reasoningDisabled {
		return false
	}
	if modeldomain.SupportsReasoningForProvider(route.Provider, input.PublicModel) {
		return true
	}
	return modeldomain.SupportsReasoningForProvider(route.Provider, route.UpstreamModel)
}

// canReplayQualityHoldAcrossAccounts separates response classification from
// retry authority. Stored Responses are account-bound, while hosted tools may
// already have produced an external side effect before their held response is
// rejected. Both may be held, audited, and penalized, but neither is replayed
// on another account.
func canReplayQualityHoldAcrossAccounts(input Input, ownership *inferencedomain.ResponseOwnership) bool {
	return canReplayQualityHoldAcrossAccountsWithFacts(input, ownership, inspectQualityRequest(input.Body, audit.OperationResponses))
}

func canReplayQualityHoldAcrossAccountsWithFacts(_ Input, ownership *inferencedomain.ResponseOwnership, facts qualityRequestFacts) bool {
	return ownership == nil && !facts.replayUnsafeHostedTooling
}

func qualityRequestHasReplayUnsafeHostedTools(body []byte) bool {
	var payload map[string]any
	if json.Unmarshal(body, &payload) != nil || payload == nil {
		return false
	}
	return qualityRequestHasReplayUnsafeHostedToolsPayload(payload)
}

func qualityRequestHasReplayUnsafeHostedToolsPayload(payload map[string]any) bool {
	if raw, exists := payload["web_search_options"]; exists && raw != nil {
		return true
	}
	if raw, exists := payload["mcp_servers"]; exists && raw != nil {
		servers, ok := raw.([]any)
		if !ok || len(servers) > 0 {
			return true
		}
	}
	if qualityToolListHasReplayUnsafeHostedTool(payload["tools"]) {
		return true
	}
	// Responses Tool Search can load declarations later in the request. Only
	// inspect additional_tools items; arbitrary user/schema objects may also
	// contain a field named "tools" and must not affect the retry policy.
	items, _ := payload["input"].([]any)
	for _, rawItem := range items {
		item, ok := rawItem.(map[string]any)
		if !ok || jsonNodeString(item["type"]) != "additional_tools" {
			continue
		}
		if qualityToolListHasReplayUnsafeHostedTool(item["tools"]) {
			return true
		}
	}
	return false
}

func qualityToolListHasReplayUnsafeHostedTool(value any) bool {
	tools, ok := value.([]any)
	if !ok {
		return false
	}
	for _, rawTool := range tools {
		tool, ok := rawTool.(map[string]any)
		if !ok {
			continue
		}
		kind := jsonNodeString(tool["type"])
		switch kind {
		case "", "function", "custom", "local_shell", "apply_patch", "tool_search":
			// These declarations only ask the model to return a call. Execution
			// happens in the client after the held response is committed.
			continue
		case "shell":
			environment, _ := tool["environment"].(map[string]any)
			if jsonNodeString(environment["type"]) != "local" {
				return true
			}
		case "namespace":
			if qualityToolListHasReplayUnsafeHostedTool(tool["tools"]) {
				return true
			}
		default:
			// Default to no replay for every server/native tool, including types
			// added by future protocol versions that this gateway does not know yet.
			return true
		}
	}
	return false
}

func jsonNodeString(value any) string {
	text, _ := value.(string)
	return strings.ToLower(strings.TrimSpace(text))
}

func qualityRequestDisablesReasoning(body []byte) bool {
	var payload map[string]any
	if json.Unmarshal(body, &payload) != nil || payload == nil {
		return false
	}
	return qualityRequestDisablesReasoningPayload(payload)
}

func qualityRequestDisablesReasoningPayload(payload map[string]any) bool {
	if jsonNodeString(payload["reasoning_effort"]) == jsonNodeString(modeldomain.ReasoningEffortNone) {
		return true
	}
	for _, key := range []string{"reasoning", "output_config", "thinking"} {
		nested, ok := payload[key].(map[string]any)
		if !ok {
			continue
		}
		if jsonNodeString(nested["effort"]) == jsonNodeString(modeldomain.ReasoningEffortNone) || jsonNodeString(nested["type"]) == "disabled" {
			return true
		}
		if budget, ok := nested["budget_tokens"].(float64); ok && budget == 0 {
			return true
		}
	}
	return jsonNodeString(payload["thinking"]) == "disabled"
}

func qualityToolResultFinal(body []byte, operation audit.Operation) bool {
	if operation != audit.OperationResponses {
		return false
	}
	var payload map[string]any
	if json.Unmarshal(body, &payload) != nil || payload == nil {
		return false
	}
	return qualityToolResultFinalPayload(payload, operation)
}

func qualityToolResultFinalPayload(payload map[string]any, operation audit.Operation) bool {
	last, _ := qualityToolOutputFacts(payload, operation)
	return last
}

func qualityIsToolOutputItem(value any) bool {
	item, ok := value.(map[string]any)
	if !ok {
		return false
	}
	switch jsonNodeString(item["type"]) {
	case "function_call_output", "custom_tool_call_output":
		return true
	}
	return false
}

// qualityToolOutputFacts reports whether the last input item is a tool result
// and whether the input contains any tool result
func qualityToolOutputFacts(payload map[string]any, operation audit.Operation) (last bool, anyItem bool) {
	if operation != audit.OperationResponses {
		return false, false
	}
	items, ok := payload["input"].([]any)
	if !ok || len(items) == 0 {
		return false, false
	}
	for _, rawItem := range items {
		if qualityIsToolOutputItem(rawItem) {
			anyItem = true
			break
		}
	}
	return qualityIsToolOutputItem(items[len(items)-1]), anyItem
}

// qualityLastUserItem returns the trailing user item of a Responses input.
func qualityLastUserItem(payload map[string]any, operation audit.Operation) (map[string]any, bool) {
	if operation != audit.OperationResponses {
		return nil, false
	}
	items, ok := payload["input"].([]any)
	if !ok || len(items) < 3 {
		return nil, false
	}
	last, ok := items[len(items)-1].(map[string]any)
	if !ok || jsonNodeString(last["role"]) != "user" {
		return nil, false
	}
	return last, true
}

// qualityPriorInputItem walks backward from the trailing user item and returns
// the nearest item with the requested role. A tool call or approval request
// before that item means the assistant acted, so the stalled shape does not
// apply.
func qualityPriorInputItem(payload map[string]any, priorRole string) (map[string]any, bool) {
	items, _ := payload["input"].([]any)
	for index := len(items) - 2; index >= 0; index-- {
		item, ok := items[index].(map[string]any)
		if !ok {
			continue
		}
		kind := jsonNodeString(item["type"])
		if strings.HasSuffix(kind, "_call") || kind == "mcp_approval_request" {
			return nil, false
		}
		if jsonNodeString(item["role"]) == priorRole {
			return item, true
		}
	}
	return nil, false
}

// qualityRepeatContinuationPayload reports a Responses request whose last two
// user messages carry the same text and no tool call appears between them.
func qualityRepeatContinuationPayload(payload map[string]any, operation audit.Operation) bool {
	last, ok := qualityLastUserItem(payload, operation)
	if !ok {
		return false
	}
	previous, ok := qualityPriorInputItem(payload, "user")
	if !ok {
		return false
	}
	lastRaw := extractContentTextValue(last["content"])
	if lastRaw == "" {
		return false
	}
	previousRaw := extractContentTextValue(previous["content"])
	if previousRaw == lastRaw {
		return true
	}
	return normalizeQualityUserText(previousRaw) == normalizeQualityUserText(lastRaw)
}

// normalizeQualityUserText drops Claude Code system-reminder blocks and
// collapses whitespace so the same repeated instruction compares equal even
// when the client wraps one copy with fresh context.
func normalizeQualityUserText(text string) string {
	if strings.Contains(text, "<system-reminder>") {
		var builder strings.Builder
		builder.Grow(len(text))
		for {
			start := strings.Index(text, "<system-reminder>")
			if start < 0 {
				builder.WriteString(text)
				break
			}
			builder.WriteString(text[:start])
			end := strings.Index(text[start:], "</system-reminder>")
			if end < 0 {
				break
			}
			text = text[start+end+len("</system-reminder>"):]
		}
		text = builder.String()
	}
	return strings.Join(strings.Fields(text), " ")
}

const (
	qualityShortUserMaxRunes        = 40
	qualityStalledAssistantMinRunes = 64
	qualityStalledAssistantMaxRunes = 480
)

// qualityNormalizedRuneCount counts the normalized runes without building the
// normalized string, stopping once the count exceeds limit.
func qualityNormalizedRuneCount(text string, limit int) int {
	if limit <= 0 {
		limit = 1
	}
	count := 0
	inField := false
	inReminder := false
	for index := 0; index < len(text); {
		if !inReminder && strings.HasPrefix(text[index:], "<system-reminder>") {
			inReminder = true
			index += len("<system-reminder>")
			continue
		}
		if inReminder {
			if strings.HasPrefix(text[index:], "</system-reminder>") {
				inReminder = false
				index += len("</system-reminder>")
				continue
			}
			_, size := utf8.DecodeRuneInString(text[index:])
			index += size
			continue
		}
		r, size := utf8.DecodeRuneInString(text[index:])
		index += size
		if unicode.IsSpace(r) {
			inField = false
			continue
		}
		if !inField {
			if count > 0 {
				count++
			}
			inField = true
		}
		count++
		if count > limit {
			return count
		}
	}
	return count
}

// qualityShortContinuationPayload reports a Responses request whose last user
// message is a short follow-up and whose previous assistant turn was a short
// text-only message with no tool call. That is the state left after the model
// replied with a plan instead of acting and the user said "continue"; the
// repeat-only rule misses the first such turn.
func qualityShortContinuationPayload(payload map[string]any, operation audit.Operation) bool {
	last, ok := qualityLastUserItem(payload, operation)
	if !ok {
		return false
	}
	lastRunes := qualityNormalizedRuneCount(extractContentTextValue(last["content"]), qualityShortUserMaxRunes)
	if lastRunes == 0 || lastRunes > qualityShortUserMaxRunes {
		return false
	}
	assistant, ok := qualityPriorInputItem(payload, "assistant")
	if !ok {
		return false
	}
	runes := qualityNormalizedRuneCount(extractContentTextValue(assistant["content"]), qualityStalledAssistantMaxRunes)
	return runes >= qualityStalledAssistantMinRunes && runes <= qualityStalledAssistantMaxRunes
}

func (s *Service) applyMissingThinkingPenalty(ctx context.Context, requestID string, credential accountdomain.Credential, cooldown time.Duration, autoDisable bool) {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizationTimeout)
	defer cancel()
	action, err := s.selector.markMissingThinking(writeCtx, credential, cooldown, autoDisable)
	if err != nil {
		s.logger.Error("quality_degraded_penalty_failed", "request_id", requestID, "account_id", credential.ID, "action", action, "error", err)
		return
	}
	switch action {
	case missingThinkingPenaltyDisabled:
		s.logger.Info("quality_degraded_disabled", "request_id", requestID, "account_id", credential.ID)
	case missingThinkingPenaltyCooled:
		s.logger.Info("quality_degraded_cooldown", "request_id", requestID, "account_id", credential.ID, "cooldown", cooldown.String())
	}
}

func (s *Service) applyOutputSpeedPenalty(ctx context.Context, record audit.Record, credential accountdomain.Credential, cfg QualityRetryRuntime, forcedEgress bool) error {
	// Both explicit and TUI compaction are classified in the audit record.
	// System summaries stay exempt from account quality penalties.
	if record.Operation == audit.OperationCompaction {
		return nil
	}
	if !cfg.Enabled || !cfg.AutoDisable || forcedEgress || credential.Provider != accountdomain.ProviderBuild || !record.Streaming || record.FirstTokenMS == nil || record.OutputTokens < cfg.MinOutputTokens || !auditRequestSucceeded(record.StatusCode, record.ErrorCode) {
		return nil
	}
	class, tps, _ := audit.ClassifyOutputSpeed(record.OutputTokens, record.ReasoningTokens, *record.FirstTokenMS, record.DurationMS, cfg.SoftTPS, cfg.HardTPS, cfg.MinGenerationMS, cfg.FailClosed)
	if class == "" {
		return nil
	}
	if err := s.selector.disableAccount(ctx, credential); err != nil {
		return err
	}
	s.logger.Info("quality_degraded_disabled", "request_id", record.RequestID, "account_id", credential.ID, "class", class, "output_tps", tps)
	return nil
}

func (s *Service) recordQualityDegraded(ctx context.Context, base audit.Record, credential accountdomain.Credential, usage Usage, startedAt time.Time, trace *infraegress.Trace, provider accountdomain.Provider) {
	record := base
	record.EventID = newAuditEventID()
	accountID := credential.ID
	record.AccountID = &accountID
	record.AccountName = credential.Name
	record.StatusCode = http.StatusOK
	record.ErrorCode = ErrorQualityDegraded
	record.OutputTokens = usage.OutputTokens
	record.ReasoningTokens = usage.ReasoningTokens
	record.TotalTokens = usage.TotalTokens
	record.InputTokens = usage.InputTokens
	if usage.Reported {
		record.UsageSource = audit.UsageSourceUpstream
	}
	record.DurationMS = time.Since(startedAt).Milliseconds()
	record.CreatedAt = time.Now().UTC()
	applyAuditEgress(&record, trace, provider)
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalizationTimeout)
	defer cancel()
	if err := s.audits.Create(writeCtx, record); err != nil {
		s.logger.Error("quality_degraded_audit_failed", "event_id", record.EventID, "request_id", record.RequestID, "error", err)
	}
}
