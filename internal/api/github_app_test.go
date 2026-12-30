package api

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"testing"

	"github/Ansh-dS/echo/internal/store"
)

type memoryGitHubAppStore struct {
	connections map[int64]string
	repos       map[int64]store.ConnectedGitHubRepo
	deliveries  map[string]bool
}

func newMemoryGitHubAppStore() *memoryGitHubAppStore {
	return &memoryGitHubAppStore{
		connections: make(map[int64]string),
		repos:       make(map[int64]store.ConnectedGitHubRepo),
		deliveries:  make(map[string]bool),
	}
}

func (m *memoryGitHubAppStore) EnsureUserExists(_ context.Context, _ string, _ string) error {
	return nil
}

func (m *memoryGitHubAppStore) SaveUserGitHubConnection(_ context.Context, installationID int64, clerkUserID string, _ string) error {
	m.connections[installationID] = clerkUserID
	return nil
}

func (m *memoryGitHubAppStore) UpdateConnectionStatus(_ context.Context, installationID int64, status string) error {
	if status == "deleted" {
		for id, r := range m.repos {
			if r.InstallationID == installationID {
				r.HasAccess = false
				m.repos[id] = r
			}
		}
	}
	return nil
}

func (m *memoryGitHubAppStore) UpsertConnectedRepos(_ context.Context, installationID int64, repos []store.ConnectedGitHubRepo) error {
	for _, r := range repos {
		r.InstallationID = installationID
		r.HasAccess = true
		m.repos[r.GitHubRepoID] = r
	}
	return nil
}

func (m *memoryGitHubAppStore) RevokeConnectedRepos(_ context.Context, _ int64, repoIDs []int64) error {
	for _, id := range repoIDs {
		if r, ok := m.repos[id]; ok {
			r.HasAccess = false
			m.repos[id] = r
		}
	}
	return nil
}

func (m *memoryGitHubAppStore) ListUserConnectedRepos(_ context.Context, clerkUserID string) ([]store.ConnectedGitHubRepo, error) {
	var out []store.ConnectedGitHubRepo
	for _, r := range m.repos {
		if m.connections[r.InstallationID] == clerkUserID && r.HasAccess {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *memoryGitHubAppStore) VerifyUserRepoAccess(_ context.Context, clerkUserID string, githubRepoID int64) (*store.ConnectedGitHubRepo, error) {
	r, ok := m.repos[githubRepoID]
	if !ok || !r.HasAccess || m.connections[r.InstallationID] != clerkUserID {
		return nil, store.ErrRepoAccessDenied
	}
	return &r, nil
}

func (m *memoryGitHubAppStore) MarkWebhookProcessed(_ context.Context, deliveryID string, _ string) (bool, error) {
	if m.deliveries[deliveryID] {
		return false, nil
	}
	m.deliveries[deliveryID] = true
	return true, nil
}

func TestInstallStateSignAndVerify(t *testing.T) {
	secret := "test-state-secret"
	state, err := signInstallState("user_2abc", secret)
	if err != nil {
		t.Fatalf("signInstallState failed: %v", err)
	}
	userID, err := verifyInstallState(state, secret)
	if err != nil || userID != "user_2abc" {
		t.Fatalf("verifyInstallState failed: user=%q err=%v", userID, err)
	}
}

func TestWebhookSignatureAndDeduplication(t *testing.T) {
	ghStore := newMemoryGitHubAppStore()
	srv := NewServer(ServerDeps{
		GitHubDB:  ghStore,
		GitHubCfg: GitHubAppConfig{WebhookSecret: "wh-secret"},
	})

	body := []byte(`{"action":"created","installation":{"id":77},"repositories":[{"id":555,"full_name":"org/echo","default_branch":"main"}]}`)
	mac := hmac.New(sha256.New, []byte("wh-secret"))
	mac.Write(body)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

	req1 := httptest.NewRequest(http.MethodPost, "/github/webhook", bytes.NewReader(body))
	req1.Header.Set("X-GitHub-Event", "installation")
	req1.Header.Set("X-GitHub-Delivery", "deliv-1")
	req1.Header.Set("X-Hub-Signature-256", sig)

	rec1 := httptest.NewRecorder()
	srv.HandleGitHubWebhook(rec1, req1)
	if rec1.Code != http.StatusOK || len(ghStore.repos) != 1 {
		t.Fatalf("expected repo synced on first webhook, code=%d repos=%d", rec1.Code, len(ghStore.repos))
	}

	// Duplicate delivery ID should be ignored cleanly
	req2 := httptest.NewRequest(http.MethodPost, "/github/webhook", bytes.NewReader(body))
	req2.Header.Set("X-GitHub-Event", "installation")
	req2.Header.Set("X-GitHub-Delivery", "deliv-1")
	req2.Header.Set("X-Hub-Signature-256", sig)

	rec2 := httptest.NewRecorder()
	srv.HandleGitHubWebhook(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected duplicate webhook to return 200, got %d", rec2.Code)
	}
}
