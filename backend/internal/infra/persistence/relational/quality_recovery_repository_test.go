package relational

import (
	"context"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

func TestQualityRecoveryStateRepositoryRoundTrip(t *testing.T) {
	ctx := context.Background()
	repo := NewAccountRepository(openTestDatabase(t))
	value, _, err := repo.UpsertByIdentity(ctx, account.Credential{
		Provider: account.ProviderBuild, Name: "quality-recovery-state", SourceKey: "quality-recovery-state",
		EncryptedAccessToken: testEncryptedToken, AuthStatus: account.AuthStatusActive,
	})
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	state := account.QualityRecoveryState{
		AccountID: value.ID, Passes: 1, Failures: 3,
		LastProbeAt: now, NextProbeAt: now.Add(2 * time.Hour),
	}
	if err := repo.SaveQualityRecoveryState(ctx, state); err != nil {
		t.Fatal(err)
	}

	states, err := repo.ListQualityRecoveryStates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 1 || states[0].AccountID != state.AccountID || states[0].Passes != state.Passes ||
		states[0].Failures != state.Failures || !states[0].LastProbeAt.Equal(state.LastProbeAt) ||
		!states[0].NextProbeAt.Equal(state.NextProbeAt) {
		t.Fatalf("listed states = %#v, want %#v", states, []account.QualityRecoveryState{state})
	}

	state.Passes = 2
	state.Failures = 0
	state.NextProbeAt = now.Add(30 * time.Minute)
	if err := repo.SaveQualityRecoveryState(ctx, state); err != nil {
		t.Fatal(err)
	}
	states, err = repo.ListQualityRecoveryStates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 1 || states[0].AccountID != state.AccountID || states[0].Passes != state.Passes ||
		states[0].Failures != state.Failures || !states[0].LastProbeAt.Equal(state.LastProbeAt) ||
		!states[0].NextProbeAt.Equal(state.NextProbeAt) {
		t.Fatalf("upserted states = %#v, want %#v", states, []account.QualityRecoveryState{state})
	}

	if err := repo.DeleteQualityRecoveryStates(ctx, []uint64{value.ID}); err != nil {
		t.Fatal(err)
	}
	states, err = repo.ListQualityRecoveryStates(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 0 {
		t.Fatalf("states after delete = %#v, want none", states)
	}
}
