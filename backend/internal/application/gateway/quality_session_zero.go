package gateway

import (
	"encoding/json"
	"strings"
	"time"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
)

const qualitySessionZeroReasoningTTL = 2 * time.Hour

type qualitySessionZeroReasoningState struct {
	accountID       uint64
	consecutiveZero int
	updatedAt       time.Time
	avoid           bool
}

func qualitySessionZeroReasoningTrackingEligible(
	input Input,
	operation, auditOperation audit.Operation,
	provider accountdomain.Provider,
	hasOwnership bool,
	affinityKey string,
) bool {
	if provider != accountdomain.ProviderBuild || affinityKey == "" || hasOwnership ||
		input.ForcedAccountID != 0 || input.ForcedEgressNodeID != 0 || input.qualityRecoveryProbe {
		return false
	}
	switch operation {
	case audit.OperationResponses, audit.OperationChat, audit.OperationMessages:
	default:
		return false
	}
	if auditOperation == audit.OperationCompaction || isResponsesCompactionRequest(input.Body) ||
		qualityRequestIsFirstTurn(operation, input.Body) || qualityRequestDisablesReasoning(input.Body) {
		return false
	}
	return qualitySessionReasoningEffortEligible(input.Body)
}

func qualitySessionReasoningEffortEligible(body []byte) bool {
	effort := qualitySessionRequestedReasoningEffort(body)
	switch effort {
	case "none", "minimal", "low":
		return false
	default:
		return true
	}
}

func qualitySessionRequestedReasoningEffort(body []byte) string {
	var request map[string]json.RawMessage
	if json.Unmarshal(body, &request) != nil {
		return ""
	}
	if effort := qualitySessionRawEffort(request["reasoning_effort"]); effort != "" {
		return effort
	}
	for _, key := range []string{"reasoning", "output_config", "thinking"} {
		var options map[string]json.RawMessage
		if json.Unmarshal(request[key], &options) != nil {
			continue
		}
		if effort := qualitySessionRawEffort(options["effort"]); effort != "" {
			return effort
		}
	}
	return ""
}

func qualitySessionRawEffort(raw json.RawMessage) string {
	var effort string
	if json.Unmarshal(raw, &effort) != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(effort))
}

func (s *Service) qualitySessionZeroReasoningAvoid(affinityKey string, now time.Time) (uint64, bool) {
	if s == nil || affinityKey == "" {
		return 0, false
	}
	s.qualitySessionZeroMu.Lock()
	defer s.qualitySessionZeroMu.Unlock()
	if s.qualitySessionZero == nil {
		return 0, false
	}
	s.pruneQualitySessionZeroReasoningLocked(now)
	state, ok := s.qualitySessionZero[affinityKey]
	return state.accountID, ok && state.avoid && state.accountID != 0
}

func (s *Service) recordQualitySessionZeroReasoning(
	affinityKey string,
	accountID uint64,
	outputTokens, reasoningTokens int64,
	now time.Time,
) (int, bool) {
	if s == nil || affinityKey == "" || accountID == 0 || outputTokens <= 0 {
		return 0, false
	}
	s.qualitySessionZeroMu.Lock()
	defer s.qualitySessionZeroMu.Unlock()
	if s.qualitySessionZero == nil {
		s.qualitySessionZero = make(map[string]qualitySessionZeroReasoningState)
	}
	s.pruneQualitySessionZeroReasoningLocked(now)
	if reasoningTokens > 0 {
		delete(s.qualitySessionZero, affinityKey)
		return 0, false
	}
	state := s.qualitySessionZero[affinityKey]
	if state.accountID != accountID {
		state = qualitySessionZeroReasoningState{accountID: accountID}
	}
	state.consecutiveZero++
	state.updatedAt = now
	newlyAvoided := !state.avoid && state.consecutiveZero >= 2
	state.avoid = state.avoid || state.consecutiveZero >= 2
	s.qualitySessionZero[affinityKey] = state
	return state.consecutiveZero, newlyAvoided
}

func (s *Service) clearQualitySessionZeroReasoningAvoid(affinityKey string, accountID uint64) {
	if s == nil || affinityKey == "" || accountID == 0 {
		return
	}
	s.qualitySessionZeroMu.Lock()
	if state, ok := s.qualitySessionZero[affinityKey]; ok && state.accountID == accountID && state.avoid {
		delete(s.qualitySessionZero, affinityKey)
	}
	s.qualitySessionZeroMu.Unlock()
}

func (s *Service) pruneQualitySessionZeroReasoningLocked(now time.Time) {
	for key, state := range s.qualitySessionZero {
		if now.Sub(state.updatedAt) >= qualitySessionZeroReasoningTTL {
			delete(s.qualitySessionZero, key)
		}
	}
}

func qualitySessionAffinityLogKey(affinityKey string) string {
	if len(affinityKey) > 12 {
		return affinityKey[:12]
	}
	return affinityKey
}
