package gateway

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/security"
	"golang.org/x/sync/singleflight"
)

type qualitySwitchProbeResult string

const (
	qualitySwitchProbePass     qualitySwitchProbeResult = "pass"
	qualitySwitchProbeWithheld qualitySwitchProbeResult = "withheld"
	qualitySwitchProbeError    qualitySwitchProbeResult = "error"
)

type qualitySwitchProbeOutcome struct {
	result  qualitySwitchProbeResult
	err     error
	probeMS int64
	probed  bool
	logOnce sync.Once
}

func (s *Service) markQualityVerified(id uint64, now time.Time) {
	if s == nil || id == 0 {
		return
	}
	s.qualityVerifiedMu.Lock()
	if s.qualityVerifiedAt == nil {
		s.qualityVerifiedAt = make(map[uint64]time.Time)
	}
	s.qualityVerifiedAt[id] = now
	s.qualityVerifiedMu.Unlock()
}

func (s *Service) qualityVerified(id uint64, now time.Time, ttl time.Duration) bool {
	if s == nil || id == 0 || ttl <= 0 {
		return false
	}
	s.qualityVerifiedMu.Lock()
	defer s.qualityVerifiedMu.Unlock()
	verifiedAt, ok := s.qualityVerifiedAt[id]
	if !ok {
		return false
	}
	return now.Sub(verifiedAt) < ttl
}

// qualityRetryVerifiedTTL bounds how old a passed quality check may be for the
// account to be preferred when a request is retried after a quality withhold.
const qualityRetryVerifiedTTL = 6 * time.Hour

// qualityVerifiedSince returns when the account last passed a quality check,
// if that happened within ttl.
func (s *Service) qualityVerifiedSince(id uint64, now time.Time, ttl time.Duration) (time.Time, bool) {
	if s == nil || id == 0 || ttl <= 0 {
		return time.Time{}, false
	}
	s.qualityVerifiedMu.Lock()
	defer s.qualityVerifiedMu.Unlock()
	verifiedAt, ok := s.qualityVerifiedAt[id]
	if !ok || now.Sub(verifiedAt) >= ttl {
		return time.Time{}, false
	}
	return verifiedAt, true
}

func (s *Service) clearQualityVerified(id uint64) {
	if s == nil || id == 0 {
		return
	}
	s.qualityVerifiedMu.Lock()
	delete(s.qualityVerifiedAt, id)
	s.qualityVerifiedMu.Unlock()
}

func (s *Service) runQualitySwitchProbe(
	ctx context.Context,
	adapter provider.ResponseAdapter,
	credential accountdomain.Credential,
	billing *accountdomain.Billing,
	model, path string,
	forcedEgressNodeID uint64,
	requestID string,
	cfg QualitySwitchProbeRuntime,
) (qualitySwitchProbeResult, bool, error) {
	if cfg.VerifiedTTL <= 0 {
		cfg.VerifiedTTL = 30 * time.Minute
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 45 * time.Second
	}
	if s.qualityVerified(credential.ID, time.Now().UTC(), cfg.VerifiedTTL) {
		return qualitySwitchProbePass, false, nil
	}

	resultCh := s.qualitySwitchProbeGroup.DoChan(fmt.Sprint(credential.ID), func() (any, error) {
		if s.qualityVerified(credential.ID, time.Now().UTC(), cfg.VerifiedTTL) {
			return &qualitySwitchProbeOutcome{result: qualitySwitchProbePass}, nil
		}
		probeCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
		defer cancel()
		started := time.Now()
		result, err := executeQualitySwitchProbe(probeCtx, adapter, credential, billing, model, path, forcedEgressNodeID)
		outcome := &qualitySwitchProbeOutcome{
			result:  result,
			err:     err,
			probeMS: time.Since(started).Milliseconds(),
			probed:  true,
		}
		if result == qualitySwitchProbePass && err == nil {
			s.markQualityVerified(credential.ID, time.Now().UTC())
		}
		return outcome, nil
	})

	var flight singleflight.Result
	select {
	case <-ctx.Done():
		return qualitySwitchProbeError, false, ctx.Err()
	case flight = <-resultCh:
	}
	if flight.Err != nil {
		return qualitySwitchProbeError, flight.Shared, flight.Err
	}
	outcome, ok := flight.Val.(*qualitySwitchProbeOutcome)
	if !ok || outcome == nil {
		return qualitySwitchProbeError, flight.Shared, errors.New("质量切换探测结果无效")
	}
	if outcome.probed {
		outcome.logOnce.Do(func() {
			errorText := ""
			if outcome.err != nil {
				errorText = outcome.err.Error()
			}
			s.logger.Info(
				"quality_switch_probe",
				"request_id", requestID,
				"account_id", credential.ID,
				"result", outcome.result,
				"probe_ms", outcome.probeMS,
				"shared", flight.Shared,
				"error", errorText,
			)
		})
	}
	if s.qualityVerified(credential.ID, time.Now().UTC(), cfg.VerifiedTTL) {
		return qualitySwitchProbePass, flight.Shared, nil
	}
	if outcome.err != nil {
		return qualitySwitchProbeError, flight.Shared, outcome.err
	}
	return outcome.result, flight.Shared, nil
}

func executeQualitySwitchProbe(
	ctx context.Context,
	adapter provider.ResponseAdapter,
	credential accountdomain.Credential,
	billing *accountdomain.Billing,
	model, path string,
	forcedEgressNodeID uint64,
) (qualitySwitchProbeResult, error) {
	idempotencyID, err := security.NewOpaqueToken(18)
	if err != nil {
		return qualitySwitchProbeError, err
	}
	body, err := json.Marshal(map[string]any{
		"model":  model,
		"input":  qualityProbeInput,
		"stream": true,
	})
	if err != nil {
		return qualitySwitchProbeError, err
	}
	response, err := adapter.ForwardResponse(ctx, provider.ResponseResourceRequest{
		Credential: credential, ForcedEgressNodeID: forcedEgressNodeID, Billing: billing,
		Method: http.MethodPost, Path: path, Body: body, Model: model,
		IdempotencyID: idempotencyID, Streaming: true, NormalizeBody: true,
		Operation: string(audit.OperationResponses),
	})
	if err != nil {
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		return qualitySwitchProbeError, err
	}
	if response == nil {
		return qualitySwitchProbeError, errors.New("质量切换探测上游响应为空")
	}
	return classifyQualitySwitchProbeResponse(response.StatusCode, response.Body)
}

func classifyQualitySwitchProbeResponse(statusCode int, body io.ReadCloser) (qualitySwitchProbeResult, error) {
	if body == nil {
		return qualitySwitchProbeError, errors.New("质量切换探测响应体为空")
	}
	defer body.Close()
	if statusCode < http.StatusOK || statusCode >= http.StatusMultipleChoices {
		return qualitySwitchProbeError, fmt.Errorf("质量切换探测上游返回 %d", statusCode)
	}

	state := qualityScanState{protocol: qualityProtocolResponses}
	reader := bufio.NewReader(body)
	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			ObserveQualityChunk(&state, line)
			signals := state.signals()
			if signals.HasReasoningDelta || signals.ReasoningTokens > 0 || qualityMeetsEncryptedFloor(signals) {
				return qualitySwitchProbePass, nil
			}
			if state.completed {
				return qualitySwitchProbeWithheld, nil
			}
			if !signals.ReasoningStarted && (signals.VisibleTokens > 0 || signals.ToolOutput) {
				return qualitySwitchProbeWithheld, nil
			}
			if state.terminal {
				return qualitySwitchProbeError, errors.New("质量切换探测未以 response.completed 结束")
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return qualitySwitchProbeError, errors.New("质量切换探测流在 response.completed 前结束")
			}
			return qualitySwitchProbeError, err
		}
	}
}
