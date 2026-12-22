package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/audit"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
)

const qualitySwitchMultiTurnBody = `{"model":"grok-4.7","input":[{"role":"user","content":"run a tool"},{"role":"assistant","content":[{"type":"function_call","call_id":"call-1","name":"tool","arguments":"{}"}]},{"type":"function_call_output","call_id":"call-1","output":"done"}],"stream":false}`

func TestQualityVerifiedCacheTTL(t *testing.T) {
	service := &Service{}
	now := time.Date(2026, time.December, 18, 0, 0, 0, 0, time.UTC)
	service.markQualityVerified(42, now)
	if !service.qualityVerified(42, now.Add(29*time.Minute), 30*time.Minute) {
		t.Fatal("account should remain verified within TTL")
	}
	if service.qualityVerified(42, now.Add(30*time.Minute), 30*time.Minute) {
		t.Fatal("account should no longer be verified at TTL expiry")
	}
	if _, ok := service.qualityVerifiedSince(42, now.Add(time.Hour), 6*time.Hour); !ok {
		t.Fatal("a shorter TTL check must not drop the entry for a longer window")
	}
	if _, ok := service.qualityVerifiedSince(42, now.Add(6*time.Hour), 6*time.Hour); ok {
		t.Fatal("account should not be preferred at the longer TTL expiry")
	}
	service.markQualityVerified(42, now)
	service.clearQualityVerified(42)
	if service.qualityVerified(42, now, 30*time.Minute) {
		t.Fatal("cleared account should not remain verified")
	}
}

func TestRecordQualityInspectionMarksOnlyReasoningDeliveriesVerified(t *testing.T) {
	service := &Service{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	credential := accountdomain.Credential{ID: 42}
	cfg := QualityRetryRuntime{MaxAttempts: 1}
	service.recordQualityInspection(
		context.Background(), Input{RequestID: "verified-with-reasoning"}, audit.OperationResponses, credential,
		QualityDeliver, QualityStreamSignals{HasReasoningDelta: true}, Usage{}, 0, false, qualityRetryDiag{},
		0, cfg, audit.Record{}, time.Now(), nil, accountdomain.ProviderBuild,
	)
	if !service.qualityVerified(credential.ID, time.Now().UTC(), time.Minute) {
		t.Fatal("delivered reasoning response did not mark account verified")
	}
	credential.ID++
	service.recordQualityInspection(
		context.Background(), Input{RequestID: "delivered-without-reasoning"}, audit.OperationResponses, credential,
		QualityDeliver, QualityStreamSignals{}, Usage{}, 0, false, qualityRetryDiag{},
		0, cfg, audit.Record{}, time.Now(), nil, accountdomain.ProviderBuild,
	)
	if service.qualityVerified(credential.ID, time.Now().UTC(), time.Minute) {
		t.Fatal("delivery without reasoning delta must not mark account verified")
	}
}

func TestApplyMissingThinkingPenaltyClearsQualityVerifiedCache(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	credential := makeQualitySwitchAccountHealthy(t, env)
	now := time.Now().UTC()
	env.service.markQualityVerified(credential.ID, now)
	env.service.applyMissingThinkingPenalty(context.Background(), "clear-verified-cache", credential, time.Hour, false)
	if env.service.qualityVerified(credential.ID, time.Now().UTC(), time.Hour) {
		t.Fatal("missing-thinking penalty did not clear verified cache")
	}
	stored, err := env.accounts.Get(context.Background(), credential.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.LastError != accountdomain.LastErrorMissingThinking || stored.CooldownUntil == nil {
		t.Fatalf("missing-thinking penalty was not applied: %#v", stored)
	}
}

func TestClassifyQualitySwitchProbeResponse(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		body       string
		want       qualitySwitchProbeResult
		wantErr    bool
	}{
		{
			name:       "reasoning delta first",
			statusCode: http.StatusOK,
			body: `data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n" +
				`data: {"type":"response.output_text.delta","delta":"answer"}` + "\n\n",
			want: qualitySwitchProbePass,
		},
		{
			name:       "encrypted reasoning with completed usage",
			statusCode: http.StatusOK,
			body: `data: {"type":"response.output_item.added","item":{"type":"reasoning"}}` + "\n\n" +
				`data: {"type":"response.output_text.delta","delta":"answer"}` + "\n\n" +
				`data: {"type":"response.completed","response":{"id":"done","usage":{"output_tokens":138,"output_tokens_details":{"reasoning_tokens":127}}}}` + "\n\n",
			want: qualitySwitchProbePass,
		},
		{
			name:       "visible output first",
			statusCode: http.StatusOK,
			body:       `data: {"type":"response.output_text.delta","delta":"answer"}` + "\n\n",
			want:       qualitySwitchProbeWithheld,
		},
		{
			name:       "tool output first",
			statusCode: http.StatusOK,
			body:       `data: {"type":"response.function_call_arguments.delta","delta":"{}"}` + "\n\n",
			want:       qualitySwitchProbeWithheld,
		},
		{
			name:       "completed without reasoning",
			statusCode: http.StatusOK,
			body:       `data: {"type":"response.completed","response":{"id":"done"}}` + "\n\n",
			want:       qualitySwitchProbeWithheld,
		},
		{name: "EOF without completed", statusCode: http.StatusOK, want: qualitySwitchProbeError, wantErr: true},
		{name: "non-2xx", statusCode: http.StatusBadGateway, body: "upstream error", want: qualitySwitchProbeError, wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := classifyQualitySwitchProbeResponse(test.statusCode, io.NopCloser(strings.NewReader(test.body)))
			if got != test.want {
				t.Fatalf("classifyQualitySwitchProbeResponse() = %q, want %q (err=%v)", got, test.want, err)
			}
			if (err != nil) != test.wantErr {
				t.Fatalf("classifyQualitySwitchProbeResponse() error = %v, wantErr %t", err, test.wantErr)
			}
		})
	}
	t.Run("transport read error", func(t *testing.T) {
		body := &qualityRecoveryTestReadError{reader: strings.NewReader(""), err: context.DeadlineExceeded}
		got, err := classifyQualitySwitchProbeResponse(http.StatusOK, body)
		if got != qualitySwitchProbeError || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("classifyQualitySwitchProbeResponse() = %q, %v; want timeout error", got, err)
		}
	})
}

func TestCreateResponseSwitchProbeWithholdsThenSwitchesAccounts(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA, accountB := makeQualitySwitchProbeAccounts(t, env)
	configureQualitySwitchProbe(env, 2, true)
	var logs strings.Builder
	env.service.logger = slog.New(slog.NewTextHandler(&logs, nil))
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			if request.Credential.ID == accountA.ID {
				return qualitySwitchProbeResponse(`data: {"type":"response.output_text.delta","delta":"degraded"}` + "\n\n"), nil
			}
			return qualitySwitchProbeResponse(`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n"), nil
		}
		if request.Credential.ID != accountB.ID {
			t.Fatalf("real request went to account %d, want account %d", request.Credential.ID, accountB.ID)
		}
		return qualitySwitchResponse(http.StatusOK, "real response from B"), nil
	}
	input := qualitySwitchMultiTurnInput(env, "switch-withheld-account")
	input.PromptCacheKey = "client-cache-key"
	input.GrokTurnIndex = "17"
	result, err := env.service.CreateResponse(context.Background(), input)
	if err != nil {
		t.Fatalf("CreateResponse() error = %v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	_ = result.Body.Close()
	if string(body) != "real response from B" {
		t.Fatalf("client body = %q, want B response", body)
	}
	if len(env.adapter.requests) != 3 ||
		env.adapter.requests[0].Credential.ID != accountA.ID ||
		env.adapter.requests[1].Credential.ID != accountB.ID ||
		env.adapter.requests[2].Credential.ID != accountB.ID ||
		!isQualitySwitchProbeRequest(env.adapter.requests[0]) ||
		!isQualitySwitchProbeRequest(env.adapter.requests[1]) ||
		isQualitySwitchProbeRequest(env.adapter.requests[2]) {
		t.Fatalf("adapter calls = %#v; want probe A, probe B, real request B", env.adapter.requests)
	}
	firstProbe, secondProbe := env.adapter.requests[0], env.adapter.requests[1]
	if firstProbe.PromptCacheKey != "" || firstProbe.ReasoningReplayKey != "" || firstProbe.GrokTurnIndex != "" ||
		secondProbe.PromptCacheKey != "" || secondProbe.ReasoningReplayKey != "" || secondProbe.GrokTurnIndex != "" {
		t.Fatalf("probe carried client session state: first=%#v second=%#v", firstProbe, secondProbe)
	}
	if firstProbe.IdempotencyID == "" || secondProbe.IdempotencyID == "" || firstProbe.IdempotencyID == secondProbe.IdempotencyID {
		t.Fatalf("probe idempotency IDs should be fresh: %q %q", firstProbe.IdempotencyID, secondProbe.IdempotencyID)
	}
	for _, probe := range []provider.ResponseResourceRequest{firstProbe, secondProbe} {
		var body map[string]any
		if err := json.Unmarshal(probe.Body, &body); err != nil {
			t.Fatal(err)
		}
		if body["model"] != "grok-4.7" || body["input"] != qualityProbeInput || body["stream"] != true ||
			probe.Operation != string(audit.OperationResponses) || probe.Path != "/responses" {
			t.Fatalf("unexpected probe request: body=%v request=%#v", body, probe)
		}
	}
	storedA, err := env.accounts.Get(context.Background(), accountA.ID)
	if err != nil {
		t.Fatal(err)
	}
	if storedA.LastError != accountdomain.LastErrorMissingThinking || storedA.CooldownUntil == nil {
		t.Fatalf("withheld account was not penalized: %#v", storedA)
	}
	if env.service.qualityVerified(accountA.ID, time.Now().UTC(), time.Minute) ||
		!env.service.qualityVerified(accountB.ID, time.Now().UTC(), time.Minute) {
		t.Fatal("probe outcomes were not reflected in verified cache")
	}
	if count := strings.Count(logs.String(), "quality_switch_probe"); count != 2 {
		t.Fatalf("quality_switch_probe log count = %d, want one per probe: %s", count, logs.String())
	}
}

func TestCreateResponseSkipsProbeForVerifiedAccount(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA := makeQualitySwitchAccountHealthy(t, env)
	configureQualitySwitchProbe(env, 2, true)
	env.service.markQualityVerified(accountA.ID, time.Now().UTC())
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			t.Fatal("verified account unexpectedly received a switch probe")
		}
		return qualitySwitchResponse(http.StatusOK, "real response from A"), nil
	}
	result, err := env.service.CreateResponse(context.Background(), qualitySwitchMultiTurnInput(env, "switch-already-verified"))
	if err != nil {
		t.Fatalf("CreateResponse() error = %v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	_ = result.Body.Close()
	if string(body) != "real response from A" || len(env.adapter.requests) != 1 || env.adapter.requests[0].Credential.ID != accountA.ID {
		t.Fatalf("body=%q calls=%#v; want one real request to A", body, env.adapter.requests)
	}
}

func TestCreateResponseSwitchProbeUsesLeasedBilling(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA := makeQualitySwitchAccountHealthy(t, env)
	billing := accountdomain.Billing{
		AccountID: accountA.ID, PlanCode: "super", PlanName: "SuperGrok",
		MonthlyLimit: 100, Used: 12, SyncedAt: time.Now().UTC(),
	}
	if err := env.accounts.SaveBilling(context.Background(), billing); err != nil {
		t.Fatal(err)
	}
	configureQualitySwitchProbe(env, 2, true)
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			if request.Billing == nil || request.Billing.AccountID != billing.AccountID ||
				request.Billing.PlanCode != billing.PlanCode || request.Billing.PlanName != billing.PlanName ||
				request.Billing.MonthlyLimit != billing.MonthlyLimit || request.Billing.Used != billing.Used {
				t.Fatalf("probe billing = %#v, want lease billing %#v", request.Billing, billing)
			}
			return qualitySwitchProbeResponse(`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n"), nil
		}
		return qualitySwitchResponse(http.StatusOK, "real response"), nil
	}
	result, err := env.service.CreateResponse(context.Background(), qualitySwitchMultiTurnInput(env, "switch-billing-snapshot"))
	if err != nil {
		t.Fatalf("CreateResponse() error = %v", err)
	}
	_, _ = io.Copy(io.Discard, result.Body)
	_ = result.Body.Close()
	if len(env.adapter.requests) != 2 || !isQualitySwitchProbeRequest(env.adapter.requests[0]) ||
		env.adapter.requests[0].Billing == nil || env.adapter.requests[1].Billing == nil {
		t.Fatalf("adapter requests = %#v; want probe and real request with billing", env.adapter.requests)
	}
}

func TestCreateResponseSwitchProbePassesDoNotConsumeQualityAttemptBudget(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA, accountB := makeQualitySwitchProbeAccounts(t, env)
	accountC, _, err := env.accounts.UpsertByIdentity(context.Background(), accountdomain.Credential{
		Provider: accountdomain.ProviderBuild, Name: "quality-switch-c", SourceKey: "quality-switch-c",
		EncryptedAccessToken: "quality-switch-c-token", ExpiresAt: time.Now().Add(time.Hour),
		Enabled: true, AuthStatus: accountdomain.AuthStatusActive, Priority: 50, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.models.ReplaceAccountCapabilities(context.Background(), accountC.ID, []string{"grok-4.7"}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	configureQualitySwitchProbe(env, 1, true)
	var actualAccounts []uint64
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			return qualitySwitchProbeResponse(`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n"), nil
		}
		actualAccounts = append(actualAccounts, request.Credential.ID)
		return qualitySwitchResponse(http.StatusBadGateway, "temporary upstream error"), nil
	}
	result, err := env.service.CreateResponse(context.Background(), qualitySwitchMultiTurnInput(env, "switch-pass-does-not-consume-budget"))
	if result != nil && result.Body != nil {
		_ = result.Body.Close()
	}
	if err == nil && result == nil {
		t.Fatal("CreateResponse() returned neither a result nor an error")
	}
	if len(actualAccounts) != 3 {
		t.Fatalf("real request accounts = %v, want failover across all 3 accounts despite MaxAttempts=1", actualAccounts)
	}
	seen := map[uint64]bool{}
	for _, id := range actualAccounts {
		seen[id] = true
	}
	if !seen[accountA.ID] || !seen[accountB.ID] || !seen[accountC.ID] {
		t.Fatalf("real requests used %v; want accounts %d, %d, and %d", actualAccounts, accountA.ID, accountB.ID, accountC.ID)
	}
}

func TestCreateResponseProbeErrorForwardsRealRequestWithoutPenalty(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA, accountB := makeQualitySwitchProbeAccounts(t, env)
	configureQualitySwitchProbe(env, 2, true)
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			if request.Credential.ID == accountA.ID {
				return nil, errors.New("probe transport failed")
			}
			if request.Credential.ID != accountB.ID {
				t.Fatalf("probe ran on account %d, want A or B", request.Credential.ID)
			}
			return qualitySwitchProbeResponse(`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n"), nil
		}
		if request.Credential.ID != accountB.ID {
			t.Fatalf("real request ran on account %d, want B", request.Credential.ID)
		}
		return qualitySwitchResponse(http.StatusOK, "real response after probe error"), nil
	}
	result, err := env.service.CreateResponse(context.Background(), qualitySwitchMultiTurnInput(env, "switch-probe-error"))
	if err != nil {
		t.Fatalf("CreateResponse() error = %v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	_ = result.Body.Close()
	if string(body) != "real response after probe error" || len(env.adapter.requests) != 3 ||
		env.adapter.requests[0].Credential.ID != accountA.ID || env.adapter.requests[1].Credential.ID != accountB.ID ||
		env.adapter.requests[2].Credential.ID != accountB.ID ||
		!isQualitySwitchProbeRequest(env.adapter.requests[0]) || !isQualitySwitchProbeRequest(env.adapter.requests[1]) ||
		isQualitySwitchProbeRequest(env.adapter.requests[2]) {
		t.Fatalf("body=%q calls=%#v; want failed probe on A, passing probe on B, then real request on B", body, env.adapter.requests)
	}
	stored, err := env.accounts.Get(context.Background(), accountA.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.LastError != "" || stored.CooldownUntil != nil || env.service.qualityVerified(accountA.ID, time.Now().UTC(), time.Minute) {
		t.Fatalf("probe error changed account health/cache: %#v", stored)
	}
}

func TestCreateResponseSwitchProbeErrorFailsOpenWhenNoOtherAccount(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA := makeQualitySwitchAccountHealthy(t, env)
	configureQualitySwitchProbe(env, 2, true)
	env.service.UpdateMaxAttempts(1)
	var logs strings.Builder
	env.service.logger = slog.New(slog.NewTextHandler(&logs, nil))
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			return nil, errors.New("probe transport failed")
		}
		if request.Credential.ID != accountA.ID {
			t.Fatalf("real request ran on account %d, want A", request.Credential.ID)
		}
		return qualitySwitchResponse(http.StatusOK, "real response after fallback"), nil
	}
	result, err := env.service.CreateResponse(context.Background(), qualitySwitchMultiTurnInput(env, "switch-probe-error-fallback"))
	if err != nil {
		t.Fatalf("CreateResponse() error = %v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	_ = result.Body.Close()
	if string(body) != "real response after fallback" || len(env.adapter.requests) != 2 ||
		env.adapter.requests[0].Credential.ID != accountA.ID || env.adapter.requests[1].Credential.ID != accountA.ID ||
		!isQualitySwitchProbeRequest(env.adapter.requests[0]) || isQualitySwitchProbeRequest(env.adapter.requests[1]) {
		t.Fatalf("body=%q calls=%#v; want one failed probe and one fail-open request on A", body, env.adapter.requests)
	}
	if !strings.Contains(logs.String(), "quality_switch_probe_error_fail_open") {
		t.Fatalf("no-account fail-open was not logged: %s", logs.String())
	}
	stored, err := env.accounts.Get(context.Background(), accountA.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.LastError != "" || stored.CooldownUntil != nil {
		t.Fatalf("probe error changed account health: %#v", stored)
	}
}

func TestCreateResponseSwitchProbeErrorsFailOpenAtLimit(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA, accountB := makeQualitySwitchProbeAccounts(t, env)
	configureQualitySwitchProbe(env, 2, true)
	var logs strings.Builder
	env.service.logger = slog.New(slog.NewTextHandler(&logs, nil))
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			return nil, errors.New("probe transport failed")
		}
		if request.Credential.ID != accountB.ID {
			t.Fatalf("real request ran on account %d, want B", request.Credential.ID)
		}
		return qualitySwitchResponse(http.StatusOK, "real response after probe limit"), nil
	}
	result, err := env.service.CreateResponse(context.Background(), qualitySwitchMultiTurnInput(env, "switch-probe-error-limit"))
	if err != nil {
		t.Fatalf("CreateResponse() error = %v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	_ = result.Body.Close()
	if string(body) != "real response after probe limit" || len(env.adapter.requests) != 3 ||
		env.adapter.requests[0].Credential.ID != accountA.ID ||
		env.adapter.requests[1].Credential.ID != accountB.ID ||
		env.adapter.requests[2].Credential.ID != accountB.ID ||
		!isQualitySwitchProbeRequest(env.adapter.requests[0]) ||
		!isQualitySwitchProbeRequest(env.adapter.requests[1]) ||
		isQualitySwitchProbeRequest(env.adapter.requests[2]) {
		t.Fatalf("body=%q calls=%#v; want two failed probes then real request on B", body, env.adapter.requests)
	}
	if !strings.Contains(logs.String(), "quality_switch_probe_error_fail_open") {
		t.Fatalf("probe-limit fail-open was not logged: %s", logs.String())
	}
}

func TestCreateResponseSwitchProbeCancellationReturns499(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA := makeQualitySwitchAccountHealthy(t, env)
	configureQualitySwitchProbe(env, 2, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	env.adapter.handler = func(probeCtx context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if !isQualitySwitchProbeRequest(request) {
			t.Fatal("canceled probe unexpectedly forwarded the real request")
		}
		cancel()
		return nil, probeCtx.Err()
	}
	result, err := env.service.CreateResponse(ctx, qualitySwitchMultiTurnInput(env, "switch-probe-canceled"))
	if result != nil {
		t.Fatal("CreateResponse() returned a result for canceled probe")
	}
	var failure *UpstreamFailure
	if !errors.As(err, &failure) || failure.HTTPStatus != 499 || failure.Code != "request_canceled" {
		t.Fatalf("CreateResponse() error = %v, want 499 request_canceled", err)
	}
	if len(env.adapter.requests) != 1 || !isQualitySwitchProbeRequest(env.adapter.requests[0]) ||
		env.adapter.requests[0].Credential.ID != accountA.ID {
		t.Fatalf("adapter requests = %#v; want only the canceled probe on A", env.adapter.requests)
	}
}

func TestCreateResponseFirstTurnDoesNotUseSwitchProbe(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA := makeQualitySwitchAccountHealthy(t, env)
	configureQualitySwitchProbe(env, 2, true)
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			t.Fatal("first-turn request unexpectedly received a switch probe")
		}
		return qualitySwitchProbeResponse(
			`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n" +
				`data: {"type":"response.completed","response":{"id":"first-turn"}}` + "\n\n",
		), nil
	}
	result, err := env.service.CreateResponse(context.Background(), Input{
		RequestID: "switch-first-turn", ClientKey: env.key, PublicModel: "grok-4.7",
		Body: []byte(`{"model":"grok-4.7","input":"first turn","stream":true}`), Streaming: true,
	})
	if err != nil {
		t.Fatalf("CreateResponse() error = %v", err)
	}
	_, _ = io.Copy(io.Discard, result.Body)
	_ = result.Body.Close()
	if len(env.adapter.requests) != 1 || env.adapter.requests[0].Credential.ID != accountA.ID ||
		isQualitySwitchProbeRequest(env.adapter.requests[0]) {
		t.Fatalf("first-turn adapter calls = %#v; want one normal request", env.adapter.requests)
	}
	if !env.service.qualityVerified(accountA.ID, time.Now().UTC(), time.Minute) {
		t.Fatal("first-turn reasoning delivery did not verify account")
	}
}

func TestCreateResponseDisabledSwitchProbeForwardsMultiTurnRequest(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA := makeQualitySwitchAccountHealthy(t, env)
	configureQualitySwitchProbe(env, 2, false)
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			t.Fatal("disabled switch probe unexpectedly ran")
		}
		return qualitySwitchResponse(http.StatusOK, "real request only"), nil
	}
	result, err := env.service.CreateResponse(context.Background(), qualitySwitchMultiTurnInput(env, "switch-disabled"))
	if err != nil {
		t.Fatalf("CreateResponse() error = %v", err)
	}
	_, _ = io.Copy(io.Discard, result.Body)
	_ = result.Body.Close()
	if len(env.adapter.requests) != 1 || env.adapter.requests[0].Credential.ID != accountA.ID ||
		isQualitySwitchProbeRequest(env.adapter.requests[0]) {
		t.Fatalf("disabled switch probe adapter calls = %#v; want one normal request", env.adapter.requests)
	}
}

func TestCreateResponseAllSwitchProbesWithheldReturnsQualityDegraded(t *testing.T) {
	for _, test := range []struct {
		name        string
		maxAttempts int
		wantProbes  int
	}{
		{name: "all candidates withheld", maxAttempts: 2, wantProbes: 2},
		{name: "quality max attempts", maxAttempts: 1, wantProbes: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := newQualityRecoveryTestEnvironment(t, nil, 0)
			accountA, accountB := makeQualitySwitchProbeAccounts(t, env)
			configureQualitySwitchProbe(env, test.maxAttempts, true)
			env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
				if !isQualitySwitchProbeRequest(request) {
					t.Fatalf("withheld probe should not forward the real request: %#v", request)
				}
				return qualitySwitchProbeResponse(`data: {"type":"response.output_text.delta","delta":"degraded"}` + "\n\n"), nil
			}
			_, err := env.service.CreateResponse(context.Background(), qualitySwitchMultiTurnInput(env, "switch-all-withheld"))
			var upstream *UpstreamFailure
			if !errors.As(err, &upstream) || upstream.Code != ErrorQualityDegraded || upstream.HTTPStatus != http.StatusServiceUnavailable {
				t.Fatalf("CreateResponse() error = %v, want 503 quality_degraded", err)
			}
			if len(env.adapter.requests) != test.wantProbes {
				t.Fatalf("probe calls = %d, want %d: %#v", len(env.adapter.requests), test.wantProbes, env.adapter.requests)
			}
			for _, request := range env.adapter.requests {
				if !isQualitySwitchProbeRequest(request) {
					t.Fatalf("unexpected real request after withheld probe: %#v", request)
				}
			}
			storedA, err := env.accounts.Get(context.Background(), accountA.ID)
			if err != nil {
				t.Fatal(err)
			}
			if storedA.LastError != accountdomain.LastErrorMissingThinking {
				t.Fatalf("withheld account A was not penalized: %#v", storedA)
			}
			if test.wantProbes == 2 {
				storedB, err := env.accounts.Get(context.Background(), accountB.ID)
				if err != nil {
					t.Fatal(err)
				}
				if storedB.LastError != accountdomain.LastErrorMissingThinking {
					t.Fatalf("withheld account B was not penalized: %#v", storedB)
				}
			}
		})
	}
}

func TestCreateResponseSwitchProbeFailOpenForwardsLastWithheldAccount(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA, accountB := makeQualitySwitchProbeAccounts(t, env)
	configureQualitySwitchProbe(env, 2, true)
	cfg := env.service.qualityRetryConfig()
	cfg.OnExhausted = qualityRetryFailOpen
	env.service.UpdateQualityRetry(cfg)
	var logs strings.Builder
	env.service.logger = slog.New(slog.NewTextHandler(&logs, nil))
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			return qualitySwitchProbeResponse(`data: {"type":"response.output_text.delta","delta":"degraded"}` + "\n\n"), nil
		}
		if request.Credential.ID != accountB.ID {
			t.Fatalf("fail-open real request went to account %d, want last withheld account %d", request.Credential.ID, accountB.ID)
		}
		return qualitySwitchResponse(http.StatusOK, "delivered despite withheld switch probe"), nil
	}
	result, err := env.service.CreateResponse(context.Background(), qualitySwitchMultiTurnInput(env, "switch-fail-open"))
	if err != nil {
		t.Fatalf("CreateResponse() error = %v", err)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	_ = result.Body.Close()
	if string(body) != "delivered despite withheld switch probe" {
		t.Fatalf("client body = %q; want fail-open account B content", body)
	}
	if len(env.adapter.requests) != 3 ||
		env.adapter.requests[0].Credential.ID != accountA.ID ||
		env.adapter.requests[1].Credential.ID != accountB.ID ||
		env.adapter.requests[2].Credential.ID != accountB.ID ||
		!isQualitySwitchProbeRequest(env.adapter.requests[0]) ||
		!isQualitySwitchProbeRequest(env.adapter.requests[1]) ||
		isQualitySwitchProbeRequest(env.adapter.requests[2]) {
		t.Fatalf("adapter requests = %#v; want probe A, probe B, then real request B", env.adapter.requests)
	}
	if !strings.Contains(logs.String(), "quality_switch_probe_fail_open") {
		t.Fatalf("fail-open was not logged: %s", logs.String())
	}
}

func configureQualitySwitchProbe(env qualityRecoveryTestEnvironment, maxAttempts int, enabled bool) {
	env.service.UpdateMaxAttempts(6)
	cfg := env.service.qualityRetryConfig()
	cfg.Enabled = true
	cfg.MaxAttempts = maxAttempts
	cfg.OnExhausted = qualityRetryFailClosed
	cfg.SwitchProbe = QualitySwitchProbeRuntime{
		Enabled: enabled, VerifiedTTL: 30 * time.Minute, Timeout: time.Second,
	}
	env.service.UpdateQualityRetry(cfg)
}

func makeQualitySwitchProbeAccounts(t *testing.T, env qualityRecoveryTestEnvironment) (accountdomain.Credential, accountdomain.Credential) {
	t.Helper()
	accountA := makeQualitySwitchAccountHealthy(t, env)
	accountA.Priority = 200
	var err error
	accountA, err = env.accounts.Update(context.Background(), accountA)
	if err != nil {
		t.Fatal(err)
	}
	accountB, _, err := env.accounts.UpsertByIdentity(context.Background(), accountdomain.Credential{
		Provider: accountdomain.ProviderBuild, Name: "quality-switch-b", SourceKey: "quality-switch-b",
		EncryptedAccessToken: "quality-switch-b-token", ExpiresAt: time.Now().Add(time.Hour),
		Enabled: true, AuthStatus: accountdomain.AuthStatusActive, Priority: 100, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := env.models.ReplaceAccountCapabilities(context.Background(), accountB.ID, []string{"grok-4.7"}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	return accountA, accountB
}

func makeQualitySwitchAccountHealthy(t *testing.T, env qualityRecoveryTestEnvironment) accountdomain.Credential {
	t.Helper()
	credential := env.credential
	credential.LastError = ""
	credential.CooldownUntil = nil
	credential.Enabled = true
	credential.AuthStatus = accountdomain.AuthStatusActive
	credential.ExpiresAt = time.Now().Add(time.Hour)
	credential, err := env.accounts.Update(context.Background(), credential)
	if err != nil {
		t.Fatal(err)
	}
	return credential
}

func qualitySwitchMultiTurnInput(env qualityRecoveryTestEnvironment, requestID string) Input {
	return Input{
		RequestID: requestID, ClientKey: env.key, PublicModel: "grok-4.7",
		Body: []byte(qualitySwitchMultiTurnBody),
	}
}

func qualitySwitchProbeResponse(body string) *provider.Response {
	return qualitySwitchResponse(http.StatusOK, body)
}

func qualitySwitchResponse(statusCode int, body string) *provider.Response {
	return &provider.Response{
		StatusCode: statusCode, Status: http.StatusText(statusCode), Header: make(http.Header),
		Body: io.NopCloser(strings.NewReader(body)),
	}
}

func isQualitySwitchProbeRequest(request provider.ResponseResourceRequest) bool {
	return strings.Contains(string(request.Body), qualityProbeInput)
}

func TestCreateResponseSwitchesSessionAfterConsecutiveZeroReasoning(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA, accountB := makeQualitySwitchProbeAccounts(t, env)
	configureQualitySwitchProbe(env, 2, true)
	var realAccounts []uint64
	var probeAccounts []uint64
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			probeAccounts = append(probeAccounts, request.Credential.ID)
			return qualitySwitchProbeResponse(`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n"), nil
		}
		realAccounts = append(realAccounts, request.Credential.ID)
		return qualitySwitchResponse(http.StatusOK, "session response"), nil
	}

	for turn, reasoningTokens := range []int64{0, 0, 1} {
		input := qualitySwitchMultiTurnInput(env, "zero-reasoning-turn")
		input.PromptCacheKey = "zero-reasoning-session"
		if err := runQualitySessionZeroReasoningRequest(t, env, input, reasoningTokens, ""); err != nil {
			t.Fatalf("turn %d: %v", turn+1, err)
		}
	}
	if len(realAccounts) != 3 || realAccounts[0] != accountA.ID || realAccounts[1] != accountA.ID || realAccounts[2] != accountB.ID {
		t.Fatalf("real request accounts = %v; want A, A, B", realAccounts)
	}
	if len(probeAccounts) != 2 || probeAccounts[0] != accountA.ID || probeAccounts[1] != accountB.ID {
		t.Fatalf("probe accounts = %v; want A then B", probeAccounts)
	}
	storedA, err := env.accounts.Get(context.Background(), accountA.ID)
	if err != nil {
		t.Fatal(err)
	}
	if storedA.LastError != "" || storedA.CooldownUntil != nil {
		t.Fatalf("zero-reasoning switch changed account A health: %#v", storedA)
	}
	identity := resolveBuildSessionIdentity(env.key.ID, accountdomain.ProviderBuild, "grok-4.7", "zero-reasoning-session", "", []byte(qualitySwitchMultiTurnBody))
	boundID, ok, err := env.service.selector.sticky.Get(context.Background(), stickySessionKey(identity.affinityKey), time.Now().UTC())
	if err != nil || !ok || boundID != accountB.ID {
		t.Fatalf("sticky binding = %d, ok=%t, err=%v; want account B %d", boundID, ok, err, accountB.ID)
	}
}

func TestCreateResponseNonZeroReasoningResetsSessionZeroCount(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA, accountB := makeQualitySwitchProbeAccounts(t, env)
	configureQualitySwitchProbe(env, 2, true)
	var realAccounts []uint64
	var probeAccounts []uint64
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			probeAccounts = append(probeAccounts, request.Credential.ID)
			return qualitySwitchProbeResponse(`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n"), nil
		}
		realAccounts = append(realAccounts, request.Credential.ID)
		return qualitySwitchResponse(http.StatusOK, "session response"), nil
	}
	for turn, reasoningTokens := range []int64{0, 1, 0} {
		input := qualitySwitchMultiTurnInput(env, "zero-reasoning-reset")
		input.PromptCacheKey = "zero-reasoning-reset-session"
		if err := runQualitySessionZeroReasoningRequest(t, env, input, reasoningTokens, ""); err != nil {
			t.Fatalf("turn %d: %v", turn+1, err)
		}
	}
	if len(realAccounts) != 3 || realAccounts[0] != accountA.ID || realAccounts[1] != accountA.ID || realAccounts[2] != accountA.ID {
		t.Fatalf("real request accounts = %v; want A for all turns (B=%d)", realAccounts, accountB.ID)
	}
	if len(probeAccounts) != 1 || probeAccounts[0] != accountA.ID {
		t.Fatalf("probe accounts = %v; want only initial probe on A", probeAccounts)
	}
	identity := resolveBuildSessionIdentity(env.key.ID, accountdomain.ProviderBuild, "grok-4.7", "zero-reasoning-reset-session", "", []byte(qualitySwitchMultiTurnBody))
	state, ok := qualitySessionZeroReasoningStateSnapshot(env.service, identity.affinityKey)
	if !ok {
		t.Fatal("zero-reasoning state was not recorded")
	}
	if state.consecutiveZero != 1 || state.avoid {
		t.Fatalf("zero-reasoning state = %#v; want count 1 without avoidance", state)
	}
}

func TestCreateResponseLowOrDisabledReasoningDoesNotSwitchSession(t *testing.T) {
	tests := []struct {
		name   string
		effort string
	}{
		{name: "low", effort: `"low"`},
		{name: "disabled", effort: `"none"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			env := newQualityRecoveryTestEnvironment(t, nil, 0)
			accountA, accountB := makeQualitySwitchProbeAccounts(t, env)
			configureQualitySwitchProbe(env, 2, true)
			var realAccounts []uint64
			env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
				if isQualitySwitchProbeRequest(request) {
					return qualitySwitchProbeResponse(`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n"), nil
				}
				realAccounts = append(realAccounts, request.Credential.ID)
				return qualitySwitchResponse(http.StatusOK, "session response"), nil
			}
			body := strings.TrimSuffix(qualitySwitchMultiTurnBody, "}") +
				`,"reasoning":{"effort":` + test.effort + `}}`
			for turn := 0; turn < 3; turn++ {
				input := qualitySwitchMultiTurnInput(env, "zero-reasoning-"+test.name)
				input.Body = []byte(body)
				input.PromptCacheKey = "zero-reasoning-" + test.name + "-session"
				if err := runQualitySessionZeroReasoningRequest(t, env, input, 0, ""); err != nil {
					t.Fatalf("turn %d: %v", turn+1, err)
				}
			}
			if len(realAccounts) != 3 || realAccounts[0] != accountA.ID || realAccounts[1] != accountA.ID || realAccounts[2] != accountA.ID {
				t.Fatalf("real request accounts = %v; want A for all turns (B=%d)", realAccounts, accountB.ID)
			}
			identity := resolveBuildSessionIdentity(env.key.ID, accountdomain.ProviderBuild, "grok-4.7", "zero-reasoning-"+test.name+"-session", "", []byte(body))
			if state, ok := qualitySessionZeroReasoningStateSnapshot(env.service, identity.affinityKey); ok {
				t.Fatalf("reasoning effort %s unexpectedly updated session tracker: %#v", test.name, state)
			}
		})
	}
}

func TestCreateResponseFirstTurnDoesNotUpdateSessionZeroReasoning(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	makeQualitySwitchAccountHealthy(t, env)
	configureQualitySwitchProbe(env, 2, true)
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			t.Fatal("first-turn request unexpectedly received a switch probe")
		}
		return qualitySwitchResponse(http.StatusOK, "first turn"), nil
	}
	input := Input{
		RequestID: "zero-reasoning-first-turn", ClientKey: env.key, PublicModel: "grok-4.7",
		Body: []byte(`{"model":"grok-4.7","input":"first turn"}`), PromptCacheKey: "zero-reasoning-first-turn-session",
	}
	if err := runQualitySessionZeroReasoningRequest(t, env, input, 0, ""); err != nil {
		t.Fatal(err)
	}
	env.service.qualitySessionZeroMu.Lock()
	trackedSessions := len(env.service.qualitySessionZero)
	env.service.qualitySessionZeroMu.Unlock()
	if trackedSessions != 0 {
		t.Fatalf("first turn updated %d session tracker entries", trackedSessions)
	}
}

func TestCreateResponseAvoidedOnlyAccountFailsOpen(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA := makeQualitySwitchAccountHealthy(t, env)
	configureQualitySwitchProbe(env, 2, true)
	env.service.UpdateMaxAttempts(1)
	var realAccounts []uint64
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			return qualitySwitchProbeResponse(`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n"), nil
		}
		realAccounts = append(realAccounts, request.Credential.ID)
		return qualitySwitchResponse(http.StatusOK, "single account response"), nil
	}
	for turn := 0; turn < 3; turn++ {
		input := qualitySwitchMultiTurnInput(env, "zero-reasoning-single-account")
		input.PromptCacheKey = "zero-reasoning-single-account-session"
		if err := runQualitySessionZeroReasoningRequest(t, env, input, 0, ""); err != nil {
			t.Fatalf("turn %d: %v", turn+1, err)
		}
	}
	if len(realAccounts) != 3 || realAccounts[0] != accountA.ID || realAccounts[1] != accountA.ID || realAccounts[2] != accountA.ID {
		t.Fatalf("real request accounts = %v; want A for all turns", realAccounts)
	}
	identity := resolveBuildSessionIdentity(env.key.ID, accountdomain.ProviderBuild, "grok-4.7", "zero-reasoning-single-account-session", "", []byte(qualitySwitchMultiTurnBody))
	if id, ok := env.service.qualitySessionZeroReasoningAvoid(identity.affinityKey, time.Now().UTC()); !ok || id != accountA.ID {
		t.Fatalf("single-account fallback did not retain A as avoided: id=%d ok=%t", id, ok)
	}
}

func TestCreateResponseQualityDisabledSkipsSessionZeroReasoningSwitch(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	accountA, _ := makeQualitySwitchProbeAccounts(t, env)
	env.service.UpdateQualityRetry(QualityRetryRuntime{Enabled: false})
	if env.service.qualityRetryConfig().Enabled {
		t.Fatal("quality request-retry config should be disabled")
	}
	var logs strings.Builder
	env.service.logger = slog.New(slog.NewTextHandler(&logs, nil))
	var realAccounts []uint64
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			t.Fatal("disabled quality checks unexpectedly ran a switch probe")
		}
		realAccounts = append(realAccounts, request.Credential.ID)
		return qualitySwitchResponse(http.StatusOK, "session response"), nil
	}
	for turn := 0; turn < 3; turn++ {
		input := qualitySwitchMultiTurnInput(env, "zero-reasoning-quality-disabled")
		input.PromptCacheKey = "zero-reasoning-quality-disabled-session"
		if err := runQualitySessionZeroReasoningRequest(t, env, input, 0, ""); err != nil {
			t.Fatalf("turn %d: %v", turn+1, err)
		}
	}
	if len(realAccounts) != 3 || realAccounts[0] != accountA.ID || realAccounts[1] != accountA.ID || realAccounts[2] != accountA.ID {
		t.Fatalf("real request accounts = %v; want A for all turns", realAccounts)
	}
	if strings.Contains(logs.String(), "quality_session_zero_reasoning_switch") {
		t.Fatalf("disabled quality checks logged a session switch: %s", logs.String())
	}
	env.service.qualitySessionZeroMu.Lock()
	trackedSessions := len(env.service.qualitySessionZero)
	env.service.qualitySessionZeroMu.Unlock()
	if trackedSessions != 0 {
		t.Fatalf("disabled quality checks recorded %d session tracker entries", trackedSessions)
	}
}

func TestCreateResponsePreviousResponseOwnershipDoesNotUpdateSessionZeroReasoning(t *testing.T) {
	env := newQualityRecoveryTestEnvironment(t, nil, 0)
	makeQualitySwitchAccountHealthy(t, env)
	configureQualitySwitchProbe(env, 2, true)
	env.adapter.handler = func(_ context.Context, request provider.ResponseResourceRequest) (*provider.Response, error) {
		if isQualitySwitchProbeRequest(request) {
			t.Fatal("pinned previous_response_id request unexpectedly received a switch probe")
		}
		return qualitySwitchResponse(http.StatusOK, "owned response"), nil
	}
	root := Input{
		RequestID: "zero-reasoning-ownership-root", ClientKey: env.key, PublicModel: "grok-4.7",
		Body: []byte(`{"model":"grok-4.7","input":"root turn"}`), PromptCacheKey: "zero-reasoning-owned-session",
	}
	if err := runQualitySessionZeroReasoningRequest(t, env, root, 0, "zero-reasoning-root-response"); err != nil {
		t.Fatal(err)
	}
	chain := Input{
		RequestID: "zero-reasoning-ownership-chain", ClientKey: env.key, PublicModel: "grok-4.7",
		PreviousResponseID: "zero-reasoning-root-response",
		PromptCacheKey:     "zero-reasoning-owned-session",
		Body:               []byte(`{"model":"grok-4.7","previous_response_id":"zero-reasoning-root-response","input":[{"type":"function_call_output","call_id":"call-1","output":"done"}]}`),
	}
	if err := runQualitySessionZeroReasoningRequest(t, env, chain, 0, ""); err != nil {
		t.Fatal(err)
	}
	env.service.qualitySessionZeroMu.Lock()
	trackedSessions := len(env.service.qualitySessionZero)
	env.service.qualitySessionZeroMu.Unlock()
	if trackedSessions != 0 {
		t.Fatalf("previous_response_id ownership updated %d session tracker entries", trackedSessions)
	}
}

func runQualitySessionZeroReasoningRequest(
	t *testing.T,
	env qualityRecoveryTestEnvironment,
	input Input,
	reasoningTokens int64,
	responseID string,
) error {
	t.Helper()
	result, err := env.service.CreateResponse(context.Background(), input)
	if err != nil {
		return err
	}
	result.Finalize(Usage{Reported: true, OutputTokens: 100, ReasoningTokens: reasoningTokens}, responseID, "")
	_, readErr := io.Copy(io.Discard, result.Body)
	_ = result.Body.Close()
	if readErr != nil {
		return readErr
	}
	return nil
}

func qualitySessionZeroReasoningStateSnapshot(service *Service, affinityKey string) (qualitySessionZeroReasoningState, bool) {
	service.qualitySessionZeroMu.Lock()
	defer service.qualitySessionZeroMu.Unlock()
	state, ok := service.qualitySessionZero[affinityKey]
	return state, ok
}
