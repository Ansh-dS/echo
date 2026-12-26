package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github/Ansh-dS/echo/internal/store"
)

// GitHubAppConfig holds GitHub App settings used by the API server.
type GitHubAppConfig struct {
	AppName       string
	WebhookSecret string
	StateSecret   string
}

// GetGitHubInstallURL handles GET /github/install-url and returns a signed GitHub App install URL.
func (s *Server) GetGitHubInstallURL(w http.ResponseWriter, r *http.Request) {
	userID := ClerkUserIDFromContext(r.Context())
	if userID == "" {
		writeJSONError(w, http.StatusUnauthorized, "authentication required")
		return
	}
	if s.githubCfg.AppName == "" {
		writeJSONError(w, http.StatusServiceUnavailable, "github app is not configured")
		return
	}

	state, err := signInstallState(userID, s.githubCfg.StateSecret)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to generate install state")
		return
	}

	installURL := fmt.Sprintf(
		"https://github.com/apps/%s/installations/new?state=%s",
		url.PathEscape(s.githubCfg.AppName),
		url.QueryEscape(state),
	)
	writeJSON(w, http.StatusOK, map[string]string{"install_url": installURL})
}

// HandleGitHubInstallCallback handles GET /github/callback after a user installs the GitHub App.
func (s *Server) HandleGitHubInstallCallback(w http.ResponseWriter, r *http.Request) {
	if s.githubStore == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "github store is not configured")
		return
	}

	installationID, err := strconv.ParseInt(r.URL.Query().Get("installation_id"), 10, 64)
	if err != nil || installationID <= 0 {
		writeJSONError(w, http.StatusBadRequest, "valid installation_id is required")
		return
	}

	clerkUserID, err := verifyInstallState(r.URL.Query().Get("state"), s.githubCfg.StateSecret)
	if err != nil {
		writeJSONError(w, http.StatusUnauthorized, "invalid or expired install state")
		return
	}

	if err := s.githubStore.SaveUserGitHubConnection(r.Context(), installationID, clerkUserID, ""); err != nil {
		slog.Error("failed to bind github installation", "installation_id", installationID, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to save github connection")
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"status":          "connected",
		"installation_id": installationID,
	})
}

// ListConnectedRepos handles GET /github/repos and returns active repositories for the signed-in user.
func (s *Server) ListConnectedRepos(w http.ResponseWriter, r *http.Request) {
	if s.githubStore == nil {
		writeJSON(w, http.StatusOK, []store.ConnectedGitHubRepo{})
		return
	}

	userID := ClerkUserIDFromContext(r.Context())
	if userID == "" {
		writeJSONError(w, http.StatusUnauthorized, "authentication required")
		return
	}

	repos, err := s.githubStore.ListUserConnectedRepos(r.Context(), userID)
	if err != nil {
		slog.Error("failed to list connected repos", "user_id", userID, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to list connected repositories")
		return
	}
	if repos == nil {
		repos = []store.ConnectedGitHubRepo{}
	}
	writeJSON(w, http.StatusOK, repos)
}

// HandleGitHubWebhook handles POST /github/webhook for installation and repository sync events.
func (s *Server) HandleGitHubWebhook(w http.ResponseWriter, r *http.Request) {
	if s.githubStore == nil {
		writeJSONError(w, http.StatusServiceUnavailable, "github store is not configured")
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "failed to read webhook body")
		return
	}

	if s.githubCfg.WebhookSecret != "" && !verifyWebhookSignature(body, r.Header.Get("X-Hub-Signature-256"), s.githubCfg.WebhookSecret) {
		writeJSONError(w, http.StatusUnauthorized, "invalid webhook signature")
		return
	}

	eventName := r.Header.Get("X-GitHub-Event")
	deliveryID := r.Header.Get("X-GitHub-Delivery")
	isNew, err := s.githubStore.MarkWebhookProcessed(r.Context(), deliveryID, eventName)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "failed to record webhook delivery")
		return
	}
	if !isNew {
		writeJSON(w, http.StatusOK, map[string]string{"status": "duplicate_ignored"})
		return
	}

	if err := s.processGitHubWebhookEvent(r, eventName, body); err != nil {
		slog.Error("failed to process github webhook", "event", eventName, "error", err)
		writeJSONError(w, http.StatusInternalServerError, "failed to process webhook")
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

type githubWebhookRepo struct {
	ID            int64  `json:"id"`
	FullName      string `json:"full_name"`
	DefaultBranch string `json:"default_branch"`
}

type githubWebhookPayload struct {
	Action       string `json:"action"`
	Installation struct {
		ID      int64 `json:"id"`
		Account struct {
			Login string `json:"login"`
		} `json:"account"`
	} `json:"installation"`
	Repositories        []githubWebhookRepo `json:"repositories"`
	RepositoriesAdded   []githubWebhookRepo `json:"repositories_added"`
	RepositoriesRemoved []githubWebhookRepo `json:"repositories_removed"`
}

func (s *Server) processGitHubWebhookEvent(r *http.Request, eventName string, body []byte) error {
	var payload githubWebhookPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		return err
	}

	ctx := r.Context()
	installID := payload.Installation.ID

	switch eventName {
	case "installation":
		switch payload.Action {
		case "created":
			return s.githubStore.UpsertConnectedRepos(ctx, installID, toStoreRepos(installID, payload.Repositories))
		case "deleted":
			return s.githubStore.UpdateConnectionStatus(ctx, installID, "deleted")
		case "suspend":
			return s.githubStore.UpdateConnectionStatus(ctx, installID, "suspended")
		case "unsuspend":
			return s.githubStore.UpdateConnectionStatus(ctx, installID, "active")
		}

	case "installation_repositories":
		if len(payload.RepositoriesAdded) > 0 {
			if err := s.githubStore.UpsertConnectedRepos(ctx, installID, toStoreRepos(installID, payload.RepositoriesAdded)); err != nil {
				return err
			}
		}
		if len(payload.RepositoriesRemoved) > 0 {
			removedIDs := make([]int64, 0, len(payload.RepositoriesRemoved))
			for _, repo := range payload.RepositoriesRemoved {
				removedIDs = append(removedIDs, repo.ID)
			}
			if err := s.githubStore.RevokeConnectedRepos(ctx, installID, removedIDs); err != nil {
				return err
			}
		}
	}
	return nil
}

func toStoreRepos(installationID int64, raw []githubWebhookRepo) []store.ConnectedGitHubRepo {
	repos := make([]store.ConnectedGitHubRepo, 0, len(raw))
	for _, r := range raw {
		repos = append(repos, store.ConnectedGitHubRepo{
			GitHubRepoID:   r.ID,
			InstallationID: installationID,
			RepoFullName:   r.FullName,
			DefaultBranch:  r.DefaultBranch,
			HasAccess:      true,
		})
	}
	return repos
}

func verifyWebhookSignature(payload []byte, headerSig string, secret string) bool {
	if !strings.HasPrefix(headerSig, "sha256=") {
		return false
	}
	expectedMAC := hmac.New(sha256.New, []byte(secret))
	expectedMAC.Write(payload)
	expectedHex := "sha256=" + hex.EncodeToString(expectedMAC.Sum(nil))
	return hmac.Equal([]byte(expectedHex), []byte(headerSig))
}

func signInstallState(clerkUserID string, secret string) (string, error) {
	if secret == "" {
		return "", fmt.Errorf("state signing secret is empty")
	}
	payload := fmt.Sprintf("%s|%d", clerkUserID, time.Now().Add(15*time.Minute).Unix())
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(payload))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	encodedPayload := base64.RawURLEncoding.EncodeToString([]byte(payload))
	return encodedPayload + "." + sig, nil
}

func verifyInstallState(state string, secret string) (string, error) {
	if secret == "" || state == "" {
		return "", fmt.Errorf("missing state or secret")
	}
	parts := strings.SplitN(state, ".", 2)
	if len(parts) != 2 {
		return "", fmt.Errorf("malformed state")
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", err
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payloadBytes)
	expectedSig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(expectedSig), []byte(parts[1])) {
		return "", fmt.Errorf("invalid state signature")
	}

	fields := strings.SplitN(string(payloadBytes), "|", 2)
	if len(fields) != 2 || fields[0] == "" {
		return "", fmt.Errorf("invalid state payload")
	}
	expUnix, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || time.Now().Unix() > expUnix {
		return "", fmt.Errorf("expired state")
	}
	return fields[0], nil
}
