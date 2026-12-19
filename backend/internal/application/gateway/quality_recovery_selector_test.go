package gateway

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
	clientkeydomain "github.com/chenyme/grok2api/backend/internal/domain/clientkey"
	"github.com/chenyme/grok2api/backend/internal/domain/egress"
	"github.com/chenyme/grok2api/backend/internal/infra/persistence/relational"
	"github.com/chenyme/grok2api/backend/internal/infra/runtime/memory"
	"github.com/chenyme/grok2api/backend/internal/repository"
)

func TestQualityRecoveryCandidatesPinnedEligibilityAndRestore(t *testing.T) {
	ctx := context.Background()
	database, err := relational.OpenSQLite(ctx, filepath.Join(t.TempDir(), "quality-recovery-selector.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.InitializeSchema(ctx); err != nil {
		t.Fatal(err)
	}
	accounts := relational.NewAccountRepository(database)
	models := relational.NewModelRepository(database)
	now := time.Now().UTC()
	cooldown := now.Add(time.Hour)
	values := []account.Credential{
		{
			Provider: account.ProviderBuild, Name: "quality-cooldown", SourceKey: "quality-cooldown",
			EncryptedAccessToken: "access-cooldown", EncryptedRefreshToken: "refresh-cooldown",
			Enabled: true, AuthStatus: account.AuthStatusActive, LastError: account.LastErrorMissingThinking,
			CooldownUntil: &cooldown, MaxConcurrent: 1,
		},
		{
			Provider: account.ProviderBuild, Name: "quality-disabled", SourceKey: "quality-disabled",
			EncryptedAccessToken: "access-disabled", EncryptedRefreshToken: "refresh-disabled",
			Enabled: false, AuthStatus: account.AuthStatusActive, LastError: account.LastErrorMissingThinkingDisabled,
			MaxConcurrent: 1,
		},
		{
			Provider: account.ProviderBuild, Name: "manual-disabled", SourceKey: "manual-disabled",
			EncryptedAccessToken: "access-manual", EncryptedRefreshToken: "refresh-manual",
			Enabled: false, AuthStatus: account.AuthStatusActive, LastError: "manual",
			MaxConcurrent: 1,
		},
		{
			Provider: account.ProviderBuild, Name: "reauth", SourceKey: "reauth",
			EncryptedAccessToken: "access-reauth", EncryptedRefreshToken: "refresh-reauth",
			Enabled: false, AuthStatus: account.AuthStatusReauthRequired, LastError: account.LastErrorMissingThinkingDisabled,
			MaxConcurrent: 1,
		},
		{
			Provider: account.ProviderBuild, Name: "admin-disabled-quality-cooldown", SourceKey: "admin-disabled-quality-cooldown",
			EncryptedAccessToken: "access-admin-disabled", EncryptedRefreshToken: "refresh-admin-disabled",
			Enabled: false, AuthStatus: account.AuthStatusActive, LastError: account.LastErrorMissingThinking,
			CooldownUntil: &cooldown, MaxConcurrent: 1,
		},
	}
	created := make([]account.Credential, 0, len(values))
	for _, value := range values {
		credential, _, createErr := accounts.UpsertByIdentity(ctx, value)
		if createErr != nil {
			t.Fatal(createErr)
		}
		if credential.Enabled != value.Enabled {
			credential.Enabled = value.Enabled
			credential.AuthStatus = value.AuthStatus
			credential.LastError = value.LastError
			credential.CooldownUntil = value.CooldownUntil
			credential, createErr = accounts.Update(ctx, credential)
			if createErr != nil {
				t.Fatal(createErr)
			}
		}
		created = append(created, credential)
		if err := models.ReplaceAccountCapabilities(ctx, credential.ID, []string{"grok-4.7"}, now); err != nil {
			t.Fatal(err)
		}
	}

	selector := NewSelector(accounts, memory.NewConcurrencyLimiter(), memory.NewStickyStore(), nil, time.Hour, time.Second, time.Minute)
	accounts.SetInvalidationObserver(func(_ context.Context, event repository.InvalidationEvent) {
		selector.ApplyInvalidation(event)
	})
	candidates, err := selector.ListQualityRecoveryCandidates(ctx, now, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 2 || candidates[0].ID != created[0].ID || candidates[1].ID != created[1].ID {
		t.Fatalf("recovery candidates = %#v, want only the two quality markers", candidates)
	}

	scope := clientkeydomain.AccountScope{Providers: clientkeydomain.ProviderScopeBuild, Tiers: clientkeydomain.TierScopeAll}
	for _, candidate := range created[:2] {
		lease, acquireErr := selector.AcquirePinnedForQualityRecovery(ctx, account.ProviderBuild, candidate.ID, 0, "grok-4.7", "", scope)
		if acquireErr != nil {
			t.Fatalf("pin quality candidate %d: %v", candidate.ID, acquireErr)
		}
		if lease.Credential.ID != candidate.ID {
			t.Fatalf("pinned account = %d, want %d", lease.Credential.ID, candidate.ID)
		}
		lease.Release()
	}
	for _, candidate := range created[2:] {
		if lease, acquireErr := selector.AcquirePinnedForQualityRecovery(ctx, account.ProviderBuild, candidate.ID, 0, "grok-4.7", "", scope); acquireErr == nil {
			lease.Release()
			t.Fatalf("non-quality account %d was eligible for recovery", candidate.ID)
		}
	}

	if _, err := selector.AcquirePinnedForQualityRecovery(ctx, account.ProviderBuild, created[0].ID, 0, "grok-4.8", "", scope); err == nil {
		t.Fatal("quality recovery ignored the account's known model capabilities")
	}
	if err := accounts.UpsertModelQuotaBlock(ctx, account.ModelQuotaBlock{
		AccountID: created[0].ID, UpstreamModel: "grok-4.7", Reason: "test", CooldownUntil: now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := selector.AcquirePinnedForQualityRecovery(ctx, account.ProviderBuild, created[0].ID, 0, "grok-4.7", "", scope); err == nil {
		t.Fatal("quality recovery ignored an active model quota block")
	}
	if _, err := accounts.PruneExpiredModelQuotaBlocks(ctx, now.Add(2*time.Hour), 10); err != nil {
		t.Fatal(err)
	}

	nodes := relational.NewEgressRepository(database)
	node, err := nodes.CreateEgressNode(ctx, egress.Node{Name: "quality-recovery-egress", Scope: egress.ScopeBuild, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	const egressBlockVersion = "quality-recovery-block-0001"
	if _, err := accounts.UpsertEgressLeaseBlock(ctx, account.EgressLeaseBlock{
		AccountID: created[0].ID, NodeID: node.ID, Reason: "test", Version: egressBlockVersion, CooldownUntil: now.Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := selector.AcquirePinnedForQualityRecovery(ctx, account.ProviderBuild, created[0].ID, 0, "grok-4.7", "", scope); err == nil {
		t.Fatal("quality recovery ignored an active egress lease block")
	}
	if _, err := accounts.DeleteEgressLeaseBlock(ctx, created[0].ID, node.ID, egressBlockVersion); err != nil {
		t.Fatal(err)
	}

	if err := accounts.SaveBilling(ctx, account.Billing{AccountID: created[0].ID, MonthlyLimit: 100, Used: 100, SyncedAt: now}); err != nil {
		t.Fatal(err)
	}
	if _, err := selector.AcquirePinnedForQualityRecovery(ctx, account.ProviderBuild, created[0].ID, 0, "grok-4.7", "", scope); err == nil {
		t.Fatal("quality recovery ignored exhausted billing")
	}
	if err := accounts.SaveBilling(ctx, account.Billing{AccountID: created[0].ID, MonthlyLimit: 100, SyncedAt: now}); err != nil {
		t.Fatal(err)
	}

	nextProbeAt := now.Add(time.Hour)
	if err := accounts.SaveQuotaRecovery(ctx, account.QuotaRecovery{
		AccountID: created[0].ID, Kind: account.QuotaRecoveryKindFree, Status: account.QuotaRecoveryStatusExhausted, NextProbeAt: &nextProbeAt,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := selector.AcquirePinnedForQualityRecovery(ctx, account.ProviderBuild, created[0].ID, 0, "grok-4.7", "", scope); err == nil {
		t.Fatal("quality recovery ignored a pending quota recovery")
	}
	if err := accounts.ClearQuotaRecovery(ctx, created[0].ID); err != nil {
		t.Fatal(err)
	}
	if err := accounts.SaveQuotaWindows(ctx, created[0].ID, account.WebTierBasic, now, []account.QuotaWindow{
		{Mode: "test", Remaining: 0, Total: 10, SyncedAt: &now},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := selector.AcquirePinnedForQualityRecovery(ctx, account.ProviderBuild, created[0].ID, 0, "grok-4.7", "test", scope); err == nil {
		t.Fatal("quality recovery ignored an exhausted quota window")
	}

	restored, err := selector.RestoreQualityRecoveryAccount(ctx, created[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	if !restored {
		t.Fatal("disabled quality account was not restored")
	}
	value, err := accounts.Get(ctx, created[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	if !value.Enabled || value.CooldownUntil != nil || value.LastError != "" {
		t.Fatalf("restored account = %#v", value)
	}
	restored, err = selector.RestoreQualityRecoveryAccount(ctx, created[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if !restored {
		t.Fatal("enabled cooldown quality account was not restored")
	}
	value, err = accounts.Get(ctx, created[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if !value.Enabled || value.CooldownUntil != nil || value.LastError != "" {
		t.Fatalf("enabled cooldown account was changed unexpectedly: %#v", value)
	}
	restored, err = selector.RestoreQualityRecoveryAccount(ctx, created[4].ID)
	if err != nil {
		t.Fatal(err)
	}
	if restored {
		t.Fatal("admin-disabled cooldown account was restored")
	}
	value, err = accounts.Get(ctx, created[4].ID)
	if err != nil {
		t.Fatal(err)
	}
	if value.Enabled || value.LastError != account.LastErrorMissingThinking || value.CooldownUntil == nil {
		t.Fatalf("admin-disabled cooldown account changed: %#v", value)
	}
}

func TestQualityRecoveryPassAndIntervalPolicy(t *testing.T) {
	now := time.Now().UTC()
	state := qualityRecoveryState{passes: 1, failures: 3, lastProbe: now.Add(-10 * time.Minute), nextProbe: now.Add(20 * time.Minute)}
	if qualityRecoveryProbeDue(state, now) {
		t.Fatal("probe was due before nextProbe")
	}
	state.nextProbe = now
	if !qualityRecoveryProbeDue(state, now) {
		t.Fatal("probe was not due at nextProbe")
	}

	probeErr := context.DeadlineExceeded
	afterError := qualityRecoveryNext(state, false, probeErr, now, 30*time.Minute, 24*time.Hour)
	if afterError.passes != state.passes || afterError.failures != state.failures {
		t.Fatalf("state after probe error = %#v, want pass/failure counts unchanged", afterError)
	}
	if !afterError.lastProbe.Equal(now) || !afterError.nextProbe.Equal(now.Add(30*time.Minute)) {
		t.Fatalf("state after probe error = %#v, want lastProbe=now and nextProbe=now+interval", afterError)
	}

	state = qualityRecoveryState{}
	for index, want := range []time.Duration{
		30 * time.Minute, time.Hour, 2 * time.Hour, 4 * time.Hour,
		8 * time.Hour, 16 * time.Hour, 24 * time.Hour, 24 * time.Hour,
	} {
		state = qualityRecoveryNext(state, false, nil, now, 30*time.Minute, 24*time.Hour)
		if got := state.nextProbe.Sub(now); got != want || state.failures != index+1 || state.passes != 0 {
			t.Fatalf("withheld #%d state = %#v, delay=%s; want failures=%d delay=%s", index+1, state, got, index+1, want)
		}
	}

	state = qualityRecoveryNext(qualityRecoveryState{passes: 1, failures: 5}, true, nil, now, 30*time.Minute, 24*time.Hour)
	if state.passes != 2 || state.failures != 0 || !state.nextProbe.Equal(now.Add(30*time.Minute)) {
		t.Fatalf("state after pass = %#v, want passes=2 failures=0", state)
	}
	maxFailures := int(^uint(0) >> 1)
	state = qualityRecoveryNext(qualityRecoveryState{failures: maxFailures}, false, nil, now, 30*time.Minute, 24*time.Hour)
	if state.failures != maxFailures || !state.nextProbe.Equal(now.Add(24*time.Hour)) {
		t.Fatalf("state after saturated failure count = %#v, want saturated failures and capped delay", state)
	}
	state = qualityRecoveryNext(qualityRecoveryState{}, false, nil, now, 30*time.Minute, 15*time.Minute)
	if !state.nextProbe.Equal(now.Add(30 * time.Minute)) {
		t.Fatalf("clamped next probe = %s, want interval %s", state.nextProbe.Sub(now), 30*time.Minute)
	}
}

func TestQualityRecoverySelectDuePrefersUnprobedThenOldest(t *testing.T) {
	now := time.Now().UTC()
	interval := 30 * time.Minute
	makeStates := func() map[uint64]qualityRecoveryState {
		return map[uint64]qualityRecoveryState{
			1: {passes: 1, lastProbe: now.Add(-40 * time.Minute), nextProbe: now.Add(-10 * time.Minute)},
			2: {lastProbe: now.Add(-31 * time.Minute), nextProbe: now.Add(-time.Minute)},
			3: {lastProbe: now.Add(-5 * time.Minute), nextProbe: now.Add(25 * time.Minute)},
		}
	}
	ids := []uint64{1, 2, 3, 4, 5}

	states := makeStates()
	got := qualityRecoverySelectDue(ids, states, now, interval, 2)
	want := []uint64{4, 5}
	if len(got) != len(want) {
		t.Fatalf("selected IDs = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("selected IDs = %v, want %v", got, want)
		}
	}
	if !states[4].lastProbe.Equal(now) || !states[5].lastProbe.Equal(now) ||
		!states[4].nextProbe.Equal(now.Add(interval)) || !states[5].nextProbe.Equal(now.Add(interval)) {
		t.Fatalf("selected states were not marked at now: %#v %#v", states[4], states[5])
	}
	if got := qualityRecoverySelectDue([]uint64{4, 5}, states, now.Add(time.Minute), interval, 10); len(got) != 0 {
		t.Fatalf("selection guard selected IDs again on the next tick: %v", got)
	}
	if !states[1].lastProbe.Equal(now.Add(-40*time.Minute)) || !states[2].lastProbe.Equal(now.Add(-31*time.Minute)) {
		t.Fatalf("unselected states changed: %#v %#v", states[1], states[2])
	}
	if states[1].passes != 1 {
		t.Fatalf("passes for ID 1 = %d, want 1", states[1].passes)
	}

	states = makeStates()
	got = qualityRecoverySelectDue(ids, states, now, interval, 10)
	want = []uint64{4, 5, 1, 2}
	if len(got) != len(want) {
		t.Fatalf("selected IDs = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("selected IDs = %v, want %v", got, want)
		}
	}
	if states[1].passes != 1 {
		t.Fatalf("passes for ID 1 = %d, want 1", states[1].passes)
	}
}

func TestQualityRecoveryZeroClientKeyDoesNotRun(t *testing.T) {
	service := &Service{logger: slog.Default(), qualityRecoveryState: make(map[uint64]qualityRecoveryState)}
	service.UpdateQualityRetry(QualityRetryRuntime{Recovery: QualityRecoveryRuntime{Enabled: true}})
	service.runQualityRecoveryBatch(context.Background())
	if !service.qualityRecoveryWarned {
		t.Fatal("zero client key should stop recovery and warn")
	}
}
