package api

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"
)

type clerkContextKey string

const clerkUserIDContextKey clerkContextKey = "clerk_user_id"

// ClerkUserIDFromContext returns the verified Clerk user ID attached by ClerkAuthMiddleware.
func ClerkUserIDFromContext(ctx context.Context) string {
	userID, _ := ctx.Value(clerkUserIDContextKey).(string)
	return userID
}

// ClerkAuthConfig configures local RS256 verification of Clerk JWTs via JWKS.
type ClerkAuthConfig struct {
	JWKSURL          string
	Issuer           string
	AllowDevFallback bool
}

// ClerkAuthMiddleware verifies Clerk Bearer JWTs locally in memory using cached JWKS keys.
type ClerkAuthMiddleware struct {
	cfg        ClerkAuthConfig
	httpClient *http.Client
	mu         sync.RWMutex
	keysByKID  map[string]*rsa.PublicKey
	fetchedAt  time.Time
}

// NewClerkAuthMiddleware constructs a ClerkAuthMiddleware.
func NewClerkAuthMiddleware(cfg ClerkAuthConfig) *ClerkAuthMiddleware {
	return &ClerkAuthMiddleware{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 5 * time.Second},
		keysByKID:  make(map[string]*rsa.PublicKey),
	}
}

// Authenticate verifies the Bearer JWT and stores the verified clerk_user_id in r.Context().
func (m *ClerkAuthMiddleware) Authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if m.cfg.JWKSURL == "" && m.cfg.AllowDevFallback {
			userID := strings.TrimSpace(r.Header.Get("X-User-ID"))
			if userID == "" {
				userID = "default"
			}
			ctx := context.WithValue(r.Context(), clerkUserIDContextKey, userID)
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		rawToken := extractBearerToken(r)
		if rawToken == "" {
			writeJSONError(w, http.StatusUnauthorized, "missing bearer token")
			return
		}

		userID, err := m.verifyJWT(r.Context(), rawToken)
		if err != nil {
			writeJSONError(w, http.StatusUnauthorized, "invalid or expired token")
			return
		}

		ctx := context.WithValue(r.Context(), clerkUserIDContextKey, userID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func extractBearerToken(r *http.Request) string {
	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(authHeader) > 7 && strings.EqualFold(authHeader[:7], "Bearer ") {
		return strings.TrimSpace(authHeader[7:])
	}
	return ""
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
}

type jwtClaims struct {
	Sub string `json:"sub"`
	Iss string `json:"iss"`
	Exp int64  `json:"exp"`
	Nbf int64  `json:"nbf"`
}

func (m *ClerkAuthMiddleware) verifyJWT(ctx context.Context, rawToken string) (string, error) {
	parts := strings.Split(rawToken, ".")
	if len(parts) != 3 {
		return "", errors.New("malformed jwt")
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return "", err
	}
	var hdr jwtHeader
	if err := json.Unmarshal(headerBytes, &hdr); err != nil || hdr.Alg != "RS256" || hdr.Kid == "" {
		return "", errors.New("unsupported jwt header")
	}

	pubKey, err := m.getPublicKey(ctx, hdr.Kid)
	if err != nil {
		return "", err
	}

	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(pubKey, crypto.SHA256, digest[:], sigBytes); err != nil {
		return "", errors.New("invalid jwt signature")
	}

	claimsBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", err
	}
	var claims jwtClaims
	if err := json.Unmarshal(claimsBytes, &claims); err != nil {
		return "", err
	}

	now := time.Now().Unix()
	if claims.Sub == "" || (claims.Exp > 0 && now >= claims.Exp) || (claims.Nbf > 0 && now < claims.Nbf) {
		return "", errors.New("jwt expired or not yet valid")
	}
	if m.cfg.Issuer != "" && claims.Iss != m.cfg.Issuer {
		return "", errors.New("unexpected jwt issuer")
	}
	return claims.Sub, nil
}

func (m *ClerkAuthMiddleware) getPublicKey(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	m.mu.RLock()
	key, found := m.keysByKID[kid]
	fresh := time.Since(m.fetchedAt) < 5*time.Minute
	m.mu.RUnlock()
	if found && fresh {
		return key, nil
	}

	if err := m.refreshJWKS(ctx); err != nil {
		return nil, err
	}

	m.mu.RLock()
	key, found = m.keysByKID[kid]
	m.mu.RUnlock()
	if !found {
		return nil, fmt.Errorf("jwks key %q not found", kid)
	}
	return key, nil
}

func (m *ClerkAuthMiddleware) refreshJWKS(ctx context.Context) error {
	if m.cfg.JWKSURL == "" {
		return errors.New("CLERK_JWKS_URL not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.cfg.JWKSURL, nil)
	if err != nil {
		return err
	}
	resp, err := m.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("jwks returned HTTP %d", resp.StatusCode)
	}

	var payload struct {
		Keys []struct {
			Kid string `json:"kid"`
			Kty string `json:"kty"`
			N   string `json:"n"`
			E   string `json:"e"`
		} `json:"keys"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return err
	}

	updated := make(map[string]*rsa.PublicKey, len(payload.Keys))
	for _, k := range payload.Keys {
		if k.Kty != "RSA" || k.Kid == "" {
			continue
		}
		if pub, err := parseRSAPublicKey(k.N, k.E); err == nil {
			updated[k.Kid] = pub
		}
	}

	m.mu.Lock()
	m.keysByKID = updated
	m.fetchedAt = time.Now()
	m.mu.Unlock()
	return nil
}

func parseRSAPublicKey(nStr string, eStr string) (*rsa.PublicKey, error) {
	nBytes, err := base64.RawURLEncoding.DecodeString(nStr)
	if err != nil {
		return nil, err
	}
	eBytes, err := base64.RawURLEncoding.DecodeString(eStr)
	if err != nil {
		return nil, err
	}
	var eInt int
	for _, b := range eBytes {
		eInt = (eInt << 8) | int(b)
	}
	if eInt == 0 {
		return nil, errors.New("invalid rsa exponent")
	}
	return &rsa.PublicKey{
		N: new(big.Int).SetBytes(nBytes),
		E: eInt,
	}, nil
}
