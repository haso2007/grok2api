package relational

import (
	"context"
	"testing"
	"time"

	"github.com/chenyme/grok2api/backend/internal/domain/account"
)

func TestAccountRepositoryUpdateTokensPreservesQualityHealthMarkers(t *testing.T) {
	tests := []struct {
		name      string
		lastError string
		wantError string
		enabled   bool
	}{
		{
			name:      "missing thinking",
			lastError: account.LastErrorMissingThinking,
			wantError: account.LastErrorMissingThinking,
			enabled:   true,
		},
		{
			name:      "missing thinking disabled",
			lastError: account.LastErrorMissingThinkingDisabled,
			wantError: account.LastErrorMissingThinkingDisabled,
			enabled:   false,
		},
		{
			name:      "other error",
			lastError: "invalid_grant",
			wantError: "",
			enabled:   true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			database := openTestDatabase(t)
			repo := NewAccountRepository(database)
			credential, _, err := repo.UpsertByIdentity(ctx, account.Credential{
				Provider: account.ProviderBuild, Name: test.name, SourceKey: "refresh-marker-" + test.name,
				EncryptedAccessToken: "old-access", Enabled: test.enabled, AuthStatus: account.AuthStatusActive,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := database.db.Model(&accountModel{}).Where("id = ?", credential.ID).Updates(map[string]any{
				"auth_status":      string(account.AuthStatusReauthRequired),
				"enabled":          test.enabled,
				"last_error":       test.lastError,
				"reauth_marked_at": time.Now().UTC(),
			}).Error; err != nil {
				t.Fatal(err)
			}

			updated, err := repo.UpdateTokens(ctx, credential.ID, "new-access", "new-refresh", time.Now().UTC().Add(time.Hour), 0)
			if err != nil {
				t.Fatal(err)
			}
			if updated.AuthStatus != account.AuthStatusActive {
				t.Fatalf("auth status = %q, want active", updated.AuthStatus)
			}
			if updated.LastError != test.wantError {
				t.Fatalf("last error = %q, want %q", updated.LastError, test.wantError)
			}
			if updated.Enabled != test.enabled {
				t.Fatalf("enabled = %t, want %t", updated.Enabled, test.enabled)
			}
		})
	}
}
