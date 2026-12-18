package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/security"
)

const qualityProbeInput = "A farmer has 17 sheep and all but 9 run away. How many sheep are left?"

type qualityRecoveryState struct {
	passes    int
	lastProbe time.Time
}

func qualityRecoveryProbeDue(state qualityRecoveryState, now time.Time, interval time.Duration) bool {
	return state.lastProbe.IsZero() || now.Sub(state.lastProbe) >= interval
}

// qualityRecoverySelectDue prefers never-probed IDs, then the oldest lastProbe,
// with ties by ID ascending. It marks selected IDs with lastProbe=now.
func qualityRecoverySelectDue(ids []uint64, states map[uint64]qualityRecoveryState, now time.Time, interval time.Duration, limit int) []uint64 {
	if limit <= 0 {
		return nil
	}
	dueIDs := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if qualityRecoveryProbeDue(states[id], now, interval) {
			dueIDs = append(dueIDs, id)
		}
	}
	sort.Slice(dueIDs, func(i, j int) bool {
		left := states[dueIDs[i]].lastProbe
		right := states[dueIDs[j]].lastProbe
		if left.IsZero() != right.IsZero() {
			return left.IsZero()
		}
		if !left.Equal(right) {
			return left.Before(right)
		}
		return dueIDs[i] < dueIDs[j]
	})
	if len(dueIDs) > limit {
		dueIDs = dueIDs[:limit]
	}
	for _, id := range dueIDs {
		state := states[id]
		state.lastProbe = now
		states[id] = state
	}
	return dueIDs
}

func qualityRecoveryNextPasses(passes int, passed bool, probeErr error) int {
	if probeErr != nil {
		return passes
	}
	if !passed {
		return 0
	}
	return passes + 1
}

func (s *Service) ProbeQualityRecovery(ctx context.Context, accountID uint64) (bool, error) {
	cfg := s.qualityRetryConfig().Recovery
	if cfg.ClientKeyID == 0 {
		return false, errors.New("requestRetry recovery clientKeyId is required")
	}
	key, err := s.clientKeys.Get(ctx, cfg.ClientKeyID)
	if err != nil {
		return false, fmt.Errorf("读取质量恢复探测 Client Key: %w", err)
	}
	if !key.IsAvailable(time.Now().UTC()) {
		return false, errors.New("质量恢复探测 Client Key 已禁用或过期")
	}
	requestIDPart, err := security.NewOpaqueToken(12)
	if err != nil {
		return false, err
	}
	model := strings.TrimSpace(cfg.Model)
	if model == "" {
		model = "grok-4.7"
	}
	body, err := json.Marshal(map[string]any{
		"model":  model,
		"input":  qualityProbeInput,
		"stream": true,
	})
	if err != nil {
		return false, err
	}
	result, err := s.CreateResponse(ctx, Input{
		RequestID: "quality_recovery_" + requestIDPart, ClientKey: key, PublicModel: model,
		Body: body, Streaming: true, Operation: audit.OperationResponses, ForcedAccountID: accountID,
		qualityRecoveryProbe: true,
	})
	if errors.Is(err, errQualityRecoveryWithheld) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer result.Body.Close()
	if result.StatusCode < 200 || result.StatusCode >= 300 {
		return false, fmt.Errorf("质量恢复探测上游返回 %d", result.StatusCode)
	}
	usage, responseID, completed, streamErr := readQualityRecoveryStream(result.Body)
	if result.Finalize != nil {
		if completed {
			result.Finalize(usage, responseID, "")
		} else {
			result.Finalize(Usage{}, "", "")
		}
	}
	if streamErr != nil {
		return false, fmt.Errorf("读取质量恢复探测响应流: %w", streamErr)
	}
	if !completed {
		return false, errors.New("质量恢复探测响应流未以 response.completed 结束")
	}
	s.markQualityVerified(accountID, time.Now().UTC())
	return true, nil
}

func readQualityRecoveryStream(body io.Reader) (Usage, string, bool, error) {
	if body == nil {
		return Usage{}, "", false, errors.New("质量恢复探测响应流为空")
	}
	state := qualityScanState{protocol: qualityProtocolResponses}
	buffer := make([]byte, 4096)
	for {
		n, err := body.Read(buffer)
		if n > 0 {
			ObserveQualityChunk(&state, buffer[:n])
		}
		if err != nil {
			if len(state.pending) > 0 {
				ObserveQualityChunk(&state, []byte{'\n'})
			}
			if err == io.EOF {
				return state.usage, state.responseID, state.completed, nil
			}
			return state.usage, state.responseID, state.completed, err
		}
	}
}

func (s *Service) RunQualityRecovery(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.runQualityRecoveryBatch(ctx)
		}
	}
}

func (s *Service) runQualityRecoveryBatch(ctx context.Context) {
	cfg := s.qualityRetryConfig().Recovery
	if !cfg.Enabled {
		return
	}
	if cfg.ClientKeyID == 0 {
		s.qualityRecoveryMu.Lock()
		warn := !s.qualityRecoveryWarned
		s.qualityRecoveryWarned = true
		s.qualityRecoveryMu.Unlock()
		if warn {
			s.logger.Warn("quality_recovery_disabled", "reason", "requestRetry recovery.clientKeyId is required")
		}
		return
	}
	now := time.Now().UTC()
	afterID := uint64(0)
	candidateIDs := make([]uint64, 0)
	for {
		candidates, err := s.selector.ListQualityRecoveryCandidates(ctx, now, afterID, 256)
		if err != nil {
			s.logger.Warn("quality_recovery_candidates_failed", "error", err)
			return
		}
		if len(candidates) == 0 {
			break
		}
		for _, candidate := range candidates {
			afterID = candidate.ID
			candidateIDs = append(candidateIDs, candidate.ID)
		}
		if len(candidates) < 256 {
			break
		}
	}
	s.qualityRecoveryMu.Lock()
	probeIDs := qualityRecoverySelectDue(candidateIDs, s.qualityRecoveryState, now, cfg.Interval, cfg.Batch)
	s.qualityRecoveryMu.Unlock()
	var workers sync.WaitGroup
	semaphore := make(chan struct{}, 2)
	for _, accountID := range probeIDs {
		accountID := accountID
		workers.Add(1)
		go func() {
			defer workers.Done()
			select {
			case semaphore <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-semaphore }()
			started := time.Now()
			passed, err := s.ProbeQualityRecovery(ctx, accountID)
			s.qualityRecoveryMu.Lock()
			state := s.qualityRecoveryState[accountID]
			state.passes = qualityRecoveryNextPasses(state.passes, passed, err)
			passes := state.passes
			s.qualityRecoveryState[accountID] = state
			s.qualityRecoveryMu.Unlock()
			result := "withheld"
			if passed {
				result = "pass"
			}
			if err != nil {
				result = "error"
			}
			logArgs := []any{"account_id", accountID, "result", result, "hold_ms", time.Since(started).Milliseconds(), "passes", passes}
			if err != nil {
				logArgs = append(logArgs, "error", err)
			}
			s.logger.Info("quality_recovery_probe", logArgs...)
			if err != nil || passes < cfg.Passes {
				return
			}
			restored, restoreErr := s.selector.RestoreQualityRecoveryAccount(ctx, accountID)
			if restoreErr != nil {
				s.logger.Warn("quality_recovery_restore_failed", "account_id", accountID, "error", restoreErr)
				return
			}
			s.qualityRecoveryMu.Lock()
			delete(s.qualityRecoveryState, accountID)
			s.qualityRecoveryMu.Unlock()
			if restored {
				s.logger.Info("quality_recovery_restored", "account_id", accountID, "passes", passes)
			}
		}()
	}
	workers.Wait()
}
