package gateway

import (
	"context"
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
)

type qualityRecoveryTestAdapter struct {
	status int
	body   io.ReadCloser
}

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
	credential accountdomain.Credential
	key        clientkey.Key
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
	service := NewService(models, audits, accountService, clientkeyapp.NewService(keys, audits, nil, 60, 4, nil), registry, selector, responses, 1)
	service.UpdateQualityRetry(QualityRetryRuntime{
		Enabled: true, MaxAttempts: 1, MinOutputTokens: 1, HoldTimeout: time.Second,
		OnExhausted: qualityRetryFailClosed,
		Recovery:    QualityRecoveryRuntime{ClientKeyID: key.ID, Model: "grok-4.7"},
	})
	return qualityRecoveryTestEnvironment{
		service: service, accounts: accounts, audits: audits, keys: keys,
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
