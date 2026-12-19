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

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/security"
)

const qualityProbeInput = "A farmer has 17 sheep and all but 9 run away. How many sheep are left?"

type qualityRecoveryState struct {
	passes    int
	failures  int
	lastProbe time.Time
	nextProbe time.Time
}

func qualityRecoveryProbeDue(state qualityRecoveryState, now time.Time) bool {
	return state.lastProbe.IsZero() || !now.Before(state.nextProbe)
}

// qualityRecoverySelectDue prefers never-probed IDs, then the oldest lastProbe,
// with ties by ID ascending. It reserves selected IDs until the next interval.
func qualityRecoverySelectDue(ids []uint64, states map[uint64]qualityRecoveryState, now time.Time, interval time.Duration, limit int) []uint64 {
	if limit <= 0 {
		return nil
	}
	dueIDs := make([]uint64, 0, len(ids))
	for _, id := range ids {
		if qualityRecoveryProbeDue(states[id], now) {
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
		state.nextProbe = now.Add(interval)
		states[id] = state
	}
	return dueIDs
}

func qualityRecoveryNext(state qualityRecoveryState, passed bool, probeErr error, now time.Time, interval, maxInterval time.Duration) qualityRecoveryState {
	if interval <= 0 {
		interval = 30 * time.Minute
	}
	if maxInterval <= 0 {
		maxInterval = 24 * time.Hour
	}
	if maxInterval < interval {
		maxInterval = interval
	}
	state.lastProbe = now
	if probeErr != nil {
		state.nextProbe = now.Add(interval)
		return state
	}
	if passed {
		state.passes++
		state.failures = 0
		state.nextProbe = now.Add(interval)
		return state
	}
	state.passes = 0
	if state.failures < int(^uint(0)>>1) {
		state.failures++
	}
	state.nextProbe = now.Add(qualityRecoveryBackoff(interval, maxInterval, state.failures))
	return state
}

func qualityRecoveryBackoff(interval, maxInterval time.Duration, failures int) time.Duration {
	if interval <= 0 {
		interval = 30 * time.Minute
	}
	if maxInterval <= 0 {
		maxInterval = 24 * time.Hour
	}
	if maxInterval < interval {
		maxInterval = interval
	}
	delay := interval
	for exponent := 1; exponent < failures && delay < maxInterval; exponent++ {
		if delay > maxInterval/2 {
			return maxInterval
		}
		delay *= 2
	}
	if delay > maxInterval {
		return maxInterval
	}
	return delay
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
	if !s.loadQualityRecoveryStates(ctx) {
		return
	}
	s.pruneQualityRecoveryStates(ctx, candidateIDs)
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
			probedAt := time.Now().UTC()
			s.qualityRecoveryMu.Lock()
			state := s.qualityRecoveryState[accountID]
			state = qualityRecoveryNext(state, passed, err, probedAt, cfg.Interval, cfg.MaxInterval)
			s.qualityRecoveryState[accountID] = state
			s.qualityRecoveryMu.Unlock()
			if saveErr := s.selector.SaveQualityRecoveryState(ctx, account.QualityRecoveryState{
				AccountID: accountID, Passes: state.passes, Failures: state.failures,
				LastProbeAt: state.lastProbe, NextProbeAt: state.nextProbe,
			}); saveErr != nil {
				s.logger.Warn("quality_recovery_state_save_failed", "account_id", accountID, "error", saveErr)
			}
			result := "withheld"
			if passed {
				result = "pass"
			}
			if err != nil {
				result = "error"
			}
			nextProbeIn := state.nextProbe.Sub(probedAt).Milliseconds()
			if nextProbeIn < 0 {
				nextProbeIn = 0
			}
			logArgs := []any{
				"account_id", accountID, "result", result, "hold_ms", time.Since(started).Milliseconds(),
				"passes", state.passes, "failures", state.failures, "next_probe_in_ms", nextProbeIn,
			}
			if err != nil {
				logArgs = append(logArgs, "error", err)
			}
			s.logger.Info("quality_recovery_probe", logArgs...)
			if err != nil || state.passes < cfg.Passes {
				return
			}
			restored, restoreErr := s.selector.RestoreQualityRecoveryAccount(ctx, accountID)
			if restoreErr != nil {
				s.logger.Warn("quality_recovery_restore_failed", "account_id", accountID, "error", restoreErr)
				return
			}
			if !restored {
				return
			}
			if deleteErr := s.selector.DeleteQualityRecoveryStates(ctx, []uint64{accountID}); deleteErr != nil {
				s.logger.Warn("quality_recovery_state_delete_failed", "account_id", accountID, "error", deleteErr)
				return
			}
			s.qualityRecoveryMu.Lock()
			delete(s.qualityRecoveryState, accountID)
			s.qualityRecoveryMu.Unlock()
			s.logger.Info("quality_recovery_restored", "account_id", accountID, "passes", state.passes)
		}()
	}
	workers.Wait()
}

func (s *Service) loadQualityRecoveryStates(ctx context.Context) bool {
	s.qualityRecoveryMu.Lock()
	if s.qualityRecoveryLoaded {
		s.qualityRecoveryMu.Unlock()
		return true
	}
	s.qualityRecoveryMu.Unlock()

	persisted, err := s.selector.ListQualityRecoveryStates(ctx)
	if err != nil {
		s.logger.Warn("quality_recovery_state_load_failed", "error", err)
		return false
	}

	s.qualityRecoveryMu.Lock()
	if !s.qualityRecoveryLoaded {
		if s.qualityRecoveryState == nil {
			s.qualityRecoveryState = make(map[uint64]qualityRecoveryState, len(persisted))
		}
		for _, value := range persisted {
			s.qualityRecoveryState[value.AccountID] = qualityRecoveryState{
				passes: value.Passes, failures: value.Failures,
				lastProbe: value.LastProbeAt, nextProbe: value.NextProbeAt,
			}
		}
		s.qualityRecoveryLoaded = true
	}
	s.qualityRecoveryMu.Unlock()
	return true
}

func (s *Service) pruneQualityRecoveryStates(ctx context.Context, candidateIDs []uint64) {
	candidates := make(map[uint64]struct{}, len(candidateIDs))
	for _, id := range candidateIDs {
		candidates[id] = struct{}{}
	}
	staleIDs := make([]uint64, 0)
	s.qualityRecoveryMu.Lock()
	for id := range s.qualityRecoveryState {
		if _, ok := candidates[id]; ok {
			continue
		}
		staleIDs = append(staleIDs, id)
	}
	s.qualityRecoveryMu.Unlock()
	if len(staleIDs) == 0 {
		return
	}
	sort.Slice(staleIDs, func(i, j int) bool { return staleIDs[i] < staleIDs[j] })
	if err := s.selector.DeleteQualityRecoveryStates(ctx, staleIDs); err != nil {
		s.logger.Warn("quality_recovery_state_prune_failed", "account_ids", staleIDs, "error", err)
		return
	}
	s.qualityRecoveryMu.Lock()
	for _, id := range staleIDs {
		delete(s.qualityRecoveryState, id)
	}
	s.qualityRecoveryMu.Unlock()
}
