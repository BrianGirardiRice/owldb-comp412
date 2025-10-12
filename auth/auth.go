// Package auth implements user authentication for the OwlDB server.
//
// It defines an AuthService that provides login, logout, and token validation
// endpoints. Tokens are stored and managed through an injected TokenStore.
package auth

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// LoginRequest represents the minimal JSON payload used for login.
type LoginRequest struct {
	Username string `json:"username"`
}

// AuthService handles authentication and token management logic.
// It depends on a TokenStore (injected)
type AuthService struct {
	store TokenStore
}

// NewAuthService constructs and returns an AuthService
// using the provided TokenStore.
func NewAuthService(store TokenStore) *AuthService {
	return &AuthService{store: store}
}

// Login handles POST /auth requests.
//
// It expects a JSON body containing a username, generates a random token,
// stores it with an expiration time (1 hour), and returns the token in JSON form.
//
// Returns HTTP 400 for invalid payloads, and HTTP 500 for internal errors.
func (s *AuthService) Login(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	var loginReq LoginRequest
	if err := json.NewDecoder(r.Body).Decode(&loginReq); err != nil {
		http.Error(w, "Invalid request payload", http.StatusBadRequest)
		slog.Error("Login: invalid request payload")
		return
	}
	if loginReq.Username == "" {
		http.Error(w, "Username is required", http.StatusBadRequest)
		slog.Error("Login: username is required")
		return
	}

	//Generate secure random token (32 bytes)
	token, err := GenerateToken(32)
	if err != nil {
		http.Error(w, "Error generating token", http.StatusInternalServerError)
		slog.Error("Login: error generating token:")
		return
	}

	expiry := time.Now().UTC().Add(time.Hour)
	if err := s.store.Save(token, loginReq.Username, expiry); err != nil {
		http.Error(w, "Error saving token", http.StatusInternalServerError)
		slog.Error("Login: error saving token")
		return
	}

	resp := map[string]string{"token": token}
	response, err := json.Marshal(resp)
	if err != nil {
		http.Error(w, "Error preparing response", http.StatusInternalServerError)
		slog.Error("Login: error preparing response")
		return
	}

	slog.Info("User logged in", "username", loginReq.Username, "token", token, "expiry", expiry)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(response)
}

// Logout handles DELETE /auth requests.
//
// It expects an `Authorization: Bearer <token>` header, removes the corresponding
// token from storage, and responds with HTTP 204 on success.
//
// Returns HTTP 401 if the token is missing, malformed, or invalid.
func (s *AuthService) Logout(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		http.Error(w, "No token provided", http.StatusUnauthorized)
		slog.Error("Logout: no token provided")
		return
	}
	if !strings.HasPrefix(authHeader, "Bearer ") {
		http.Error(w, "Invalid authorization header", http.StatusUnauthorized)
		slog.Error("Logout: invalid authorization header")
		return
	}
	token := strings.TrimSpace(authHeader[len("Bearer "):])

	removed, err := s.store.Delete(token)
	if err != nil || !removed {
		http.Error(w, "Invalid token", http.StatusUnauthorized)
		slog.Error("Logout: invalid token")
		return
	}

	slog.Info("User logged out", "token", token)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNoContent)
}

// ValidateToken checks whether a given raw token string is valid and unexpired.
//
// Returns:
//
//	(username, true) if the token exists and has not expired.
//	("", false) if the token is invalid or expired.
//
// Expired tokens are automatically removed from the TokenStore.
func (s *AuthService) ValidateToken(token string) (string, bool) {
	t, ok, err := s.store.Get(token)
	if err != nil || !ok {
		return "", false
	}
	if time.Now().UTC().After(t.Expiry) {
		// token expired; remove it (ignore error)
		_, _ = s.store.Delete(token)
		return "", false
	}
	return t.User, true
}
