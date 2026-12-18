package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	accountapp "github.com/chenyme/grok2api/backend/internal/application/account"
	clientkeyapp "github.com/chenyme/grok2api/backend/internal/application/clientkey"
	accountdomain "github.com/chenyme/grok2api/backend/internal/domain/account"
	"github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/provider"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

type qualityRecoveryTestAdapter struct {
	status int
	body   io.ReadCloser
}

type qualityRecoveryTestReadError struct {
	reader *strings.Reader
	err    error
}

type qualityRecoveryTimedStream struct {
	chunks []string
	delays []time.Duration
	index  int
}

func (r *qualityRecoveryTimedStream) Read(buffer []byte) (int, error) {
	if r.index >= len(r.chunks) {
		return 0, io.EOF
	}
	time.Sleep(r.delays[r.index])
	n := copy(buffer, r.chunks[r.index])
	r.index++
	return n, nil
}

func (*qualityRecoveryTimedStream) Close() error { return nil }

func (r *qualityRecoveryTestReadError) Read(buffer []byte) (int, error) {
	if r.reader.Len() > 0 {
		return r.reader.Read(buffer)
	}
	return 0, r.err
}

func (*qualityRecoveryTestReadError) Close() error { return nil }

func (a *qualityRecoveryTestAdapter) Provider() accountdomain.Provider {
	return accountdomain.ProviderBuild
}

func (a *qualityRecoveryTestAdapter) Definition() provider.Definition {
	definition := testConversationDefinition(accountdomain.ProviderBuild)
	definition.Conversation.StoredResponses = true
	return definition
}

func (a *qualityRecoveryTestAdapter) ForwardResponse(context.Context, provider.ResponseResourceRequest) (*provider.Response, error) {
	return &provider.Response{
		StatusCode: a.status,
		Status:     http.StatusText(a.status),
		Header:     make(http.Header),
		Body:       a.body,
	}, nil
}

type qualityRecoveryTestEnvironment struct {
	service    *Service
	accounts   *relational.AccountRepository
	audits     *relational.AuditRepository
	keys       *relational.ClientKeyRepository
	billing    *qualityRecoveryBillingRepository
	credential accountdomain.Credential
	key        clientkey.Key
}

type qualityRecoveryBillingRepository struct {
	repository.ClientKeyRepository
	reservations interface {
		ReserveBillingUsage(context.Context, uint64, string, int64, time.Time) (bool, error)
		CancelBillingReservation(context.Context, string) error
		CleanupExpiredBillingReservations(context.Context, time.Time, int, ...[]string) (int, error)
	}
	reserveCalls int
	cancelCalls  int
}

func (r *qualityRecoveryBillingRepository) ReserveBillingUsage(ctx context.Context, id uint64, eventID string, amount int64, expiresAt time.Time) (bool, error) {
	r.reserveCalls++
	return r.reservations.ReserveBillingUsage(ctx, id, eventID, amount, expiresAt)
}

func (r *qualityRecoveryBillingRepository) CancelBillingReservation(ctx context.Context, eventID string) error {
	r.cancelCalls++
	return r.reservations.CancelBillingReservation(ctx, eventID)
}

func (r *qualityRecoveryBillingRepository) CleanupExpiredBillingReservations(ctx context.Context, now time.Time, limit int, protectedEventIDs ...[]string) (int, error) {
	return r.reservations.CleanupExpiredBillingReservations(ctx, now, limit, protectedEventIDs...)
}

func newQualityRecoveryTestEnvironment(t *testing.T, body io.ReadCloser, billingLimit int64) qualityRecoveryTestEnvironment {
	t.Helper()
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-recovery-service.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accounts := relational.NewAccountRepository(database)
	models := relational.NewModelRepository(database)
	audits := relational.NewAuditRepository(database)
	responses := relational.NewResponseRepository(database)
	keys := relational.NewClientKeyRepository(database)
	cooldown := time.Now().UTC().Add(time.Hour)
	credential, _, err := accounts.UpsertByIdentity(ctx, accountdomain.Credential{
		Provider: accountdomain.ProviderBuild, Name: "quality-recovery", SourceKey: "quality-recovery",
		EncryptedAccessToken: "quality-recovery-token", Enabled: true, AuthStatus: accountdomain.AuthStatusActive,
		LastError: accountdomain.LastErrorMissingThinking, CooldownUntil: &cooldown, MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if credential.LastError != accountdomain.LastErrorMissingThinking || credential.CooldownUntil == nil {
		credential.Enabled = true
		credential.AuthStatus = accountdomain.AuthStatusActive
		credential.LastError = accountdomain.LastErrorMissingThinking
		credential.CooldownUntil = &cooldown
		credential, err = accounts.Update(ctx, credential)
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := models.UpsertDiscovered(ctx, accountdomain.ProviderBuild, []string{"grok-4.7"}); err != nil {
		t.Fatal(err)
	}
	if err := models.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.7"}, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	key, err := keys.Create(ctx, clientkey.Key{
		Name: "quality-recovery", Prefix: "quality-recovery", SecretHash: strings.Repeat("a", 64),
		EncryptedSecret: "quality-recovery-key", Enabled: true, RPMLimit: 120, MaxConcurrent: 4,
		BillingLimitUSDTicks: billingLimit,
	})
	if err != nil {
		t.Fatal(err)
	}
	adapter := &qualityRecoveryTestAdapter{status: http.StatusOK, body: body}
	registry := provider.NewRegistry(adapter)
	sticky := memory.NewStickyStore()
	accountService := accountapp.NewService(accounts, audits, memory.NewDeviceSessionStore(), sticky, registry, testCipher(t), nil)
	selector := NewSelector(accounts, memory.NewConcurrencyLimiter(), sticky, registry, time.Hour, time.Second, time.Minute)
	billing := &qualityRecoveryBillingRepository{ClientKeyRepository: keys, reservations: keys}
	service := NewService(models, audits, accountService, clientkeyapp.NewService(billing, nil, nil, 60, 4, nil), registry, selector, responses, 1)
	service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, MaxAttempts: 1, MinOutputTokens: 1, HoldTimeout: time.Second,
		OnExhausted: qualityRetryFailClosed,
		Recovery:    QualityRecoveryRuntime{ClientKeyID: key.ID, Model: "grok-4.7"},
	})
	return qualityRecoveryTestEnvironment{
		service: service, accounts: accounts, audits: audits, keys: keys, billing: billing,
		credential: credential, key: key,
	}
}

func TestProbeQualityRecoveryDoesNotObserveAccountHealth(t *testing.T) {
	stream := strings.Join([]string{
		`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}`,
		`data: {"type":"response.completed","response":{"id":"resp-recovery","model":"grok-4.7","usage":{"input_tokens":10,"output_tokens":5,"total_tokens":15,"output_tokens_details":{"reasoning_tokens":3}}}}`,
		"",
	}, "\n")
	env := newQualityRecoveryTestEnvironment(t, io.NopCloser(strings.NewReader(stream)), 0)
	before := env.credential

	passed, err := env.service.ProbeQualityRecovery(context.Background(), before.ID)
	if err != nil || !passed {
		t.Fatalf("ProbeQualityRecovery() = %t, %v; want pass", passed, err)
	}
	after, err := env.accounts.Get(context.Background(), before.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Enabled != before.Enabled || after.LastError != before.LastError || after.FailureCount != before.FailureCount ||
		after.CooldownUntil == nil || before.CooldownUntil == nil || !after.CooldownUntil.Equal(*before.CooldownUntil) {
		t.Fatalf("recovery probe changed account health: before=%#v after=%#v", before, after)
	}
}

func TestWithheldQualityRecoveryProbeCancelsBillingReservation(t *testing.T) {
	stream := strings.Join([]string{
		`data: {"type":"response.output_text.delta","delta":"This answer has enough visible output."}`,
		`data: {"type":"response.completed","response":{"id":"resp-degraded","model":"grok-4.7","usage":{"input_tokens":10,"output_tokens":20,"total_tokens":30,"output_tokens_details":{"reasoning_tokens":12}}}}`,
		"",
	}, "\n")
	env := newQualityRecoveryTestEnvironment(t, io.NopCloser(strings.NewReader(stream)), 1_000_000_000)
	_, err := env.service.CreateResponse(context.Background(), Input{
		RequestID: "withheld-quality-recovery", ClientKey: env.key, PublicModel: "grok-4.7",
		Body:      []byte(`{"model":"grok-4.7","input":"A farmer has 17 sheep and all but 9 run away. How many sheep are left?","stream":true}`),
		Streaming: true, ForcedAccountID: env.credential.ID, qualityRecoveryProbe: true,
	})
	if !errors.Is(err, errQualityRecoveryWithheld) {
		t.Fatalf("CreateResponse() error = %v, want quality recovery withheld", err)
	}
	if env.billing.reserveCalls != 1 || env.billing.cancelCalls != 1 {
		t.Fatalf("billing reservations: reserved %d times, cancelled %d times; want one each", env.billing.reserveCalls, env.billing.cancelCalls)
	}
	key, err := env.keys.Get(context.Background(), env.key.ID)
	if err != nil {
		t.Fatal(err)
	}
	if key.ReservedUsageUSDTicks != 0 {
		t.Fatalf("reserved usage = %d, want 0", key.ReservedUsageUSDTicks)
	}
}

func TestProbeQualityRecoveryFinalizesTerminalUsage(t *testing.T) {
	stream := strings.Join([]string{
		`data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}`,
		`data: {"type":"response.completed","response":{"id":"resp-recovery-usage","model":"grok-4.7","usage":{"input_tokens":17,"output_tokens":9,"total_tokens":26,"output_tokens_details":{"reasoning_tokens":4}}}}`,
		"",
	}, "\n")
	env := newQualityRecoveryTestEnvironment(t, io.NopCloser(strings.NewReader(stream)), 0)
	passed, err := env.service.ProbeQualityRecovery(context.Background(), env.credential.ID)
	if err != nil || !passed {
		t.Fatalf("ProbeQualityRecovery() = %t, %v; want pass", passed, err)
	}
	records, total, err := env.audits.List(context.Background(), 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || records[0].InputTokens != 17 || records[0].OutputTokens != 9 ||
		records[0].ReasoningTokens != 4 || records[0].TotalTokens != 26 {
		t.Fatalf("recovery audit usage = %#v, total=%d; want terminal usage", records, total)
	}
}

func TestProbeQualityRecoveryRequiresCompletedTerminal(t *testing.T) {
	stream := `data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n"
	env := newQualityRecoveryTestEnvironment(t, io.NopCloser(strings.NewReader(stream)), 0)
	passed, err := env.service.ProbeQualityRecovery(context.Background(), env.credential.ID)
	if err == nil || passed {
		t.Fatalf("ProbeQualityRecovery() = %t, %v; want terminal-event error", passed, err)
	}
}

func TestProbeQualityRecoveryRejectsStreamReadError(t *testing.T) {
	stream := `data: {"type":"response.reasoning_summary_text.delta","delta":"plan"}` + "\n\n"
	env := newQualityRecoveryTestEnvironment(t, &qualityRecoveryTestReadError{
		reader: strings.NewReader(stream), err: errors.New("stream read failed"),
	}, 0)
	passed, err := env.service.ProbeQualityRecovery(context.Background(), env.credential.ID)
	if err == nil || passed || !strings.Contains(err.Error(), "stream read failed") {
		t.Fatalf("ProbeQualityRecovery() = %t, %v; want propagated stream read error", passed, err)
	}
}

func TestHeldStreamAuditFirstTokenUsesPeekOutputTime(t *testing.T) {
	stream := &qualityRecoveryTimedStream{
		chunks: []string{
			`data: {"type":"response.output_text.delta","delta":"Visible answer starts here."}` + "\n\n",
			`data: {"type":"response.completed","response":{"id":"resp-held-timing","model":"grok-4.7","usage":{"input_tokens":10,"output_tokens":7,"total_tokens":17,"output_tokens_details":{"reasoning_tokens":0}}}}` + "\n\n",
		},
		delays: []time.Duration{120 * time.Millisecond, 400 * time.Millisecond},
	}
	env := newQualityRecoveryTestEnvironment(t, stream, 0)
	healthy := env.credential
	healthy.LastError = ""
	healthy.CooldownUntil = nil
	healthy, err := env.accounts.Update(context.Background(), healthy)
	if err != nil {
		t.Fatal(err)
	}
	result, err := env.service.CreateResponse(context.Background(), Input{
		RequestID: "held-first-token-timing", ClientKey: env.key, PublicModel: "grok-4.7",
		Body:      []byte(`{"model":"grok-4.7","input":"Give a short answer.","stream":true}`),
		Streaming: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.MarkFirstToken != nil {
		result.MarkFirstToken()
	}
	if _, err := io.Copy(io.Discard, result.Body); err != nil {
		t.Fatal(err)
	}
	result.Finalize(Usage{Reported: true, InputTokens: 10, OutputTokens: 7, TotalTokens: 17}, "resp-held-timing", "")
	_ = result.Body.Close()
	records, total, err := env.audits.List(context.Background(), 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || records[0].FirstTokenMS == nil {
		t.Fatalf("held stream audit = %#v, total=%d; want first token time", records, total)
	}
	if *records[0].FirstTokenMS > 300 || records[0].DurationMS-*records[0].FirstTokenMS < 250 {
		t.Fatalf("held stream timing first=%dms duration=%dms; want first output near 120ms and well before completion", *records[0].FirstTokenMS, records[0].DurationMS)
	}
}
