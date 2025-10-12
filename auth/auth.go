package auth

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// LoginRequest is the minimal login payload
type LoginRequest struct {
	Username string `json:"username"`
}

// AuthService implements authentication logic and depends on a TokenStore (injected)
type AuthService struct {
	store TokenStore
}

// NewAuthService constructs an AuthService with given TokenStore
func NewAuthService(store TokenStore) *AuthService {
	return &AuthService{store: store}
}

// Login handles POST /auth, creates a random token, stores it and returns it to the client
func (s *AuthService) Login(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	var loginReq LoginRequest
	if err := json.NewDecoder(r.Body).Decode(&loginReq); err != nil {
		slog.Error("Login: invalid request payload")
		http.Error(w, "Invalid request payload", http.StatusBadRequest)
		return
	}
	if loginReq.Username == "" {
		slog.Error("Login: username is required")
		http.Error(w, "Username is required", http.StatusBadRequest)
		return
	}

	//Generate secure random token (32 bytes)
	token, err := GenerateToken(32)
	if err != nil {
		slog.Error("Login: error generating token:")
		http.Error(w, "Error generating token", http.StatusInternalServerError)
		return
	}

	expiry := time.Now().UTC().Add(time.Hour)
	if err := s.store.Save(token, loginReq.Username, expiry); err != nil {
		slog.Error("Login: error saving token")
		http.Error(w, "Error saving token", http.StatusInternalServerError)
		return
	}

	resp := map[string]string{"token": token}
	response, err := json.Marshal(resp)
	if err != nil {
		slog.Error("Login: error preparing response")
		http.Error(w, "Error preparing response", http.StatusInternalServerError)
		return
	}

	slog.Info("User logged in", "username", loginReq.Username, "token", token, "expiry", expiry)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(response)
}

// Logout handles DELETE /auth, expecting Authorization: Bearer <token>
func (s *AuthService) Logout(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		slog.Error("Logout: no token provided")
		http.Error(w, "No token provided", http.StatusUnauthorized)
		return
	}
	if !strings.HasPrefix(authHeader, "Bearer ") {
		slog.Error("Logout: invalid authorization header")
		http.Error(w, "Invalid authorization header", http.StatusUnauthorized)
		return
	}
	token := strings.TrimSpace(authHeader[len("Bearer "):])

	removed, err := s.store.Delete(token)
	if err != nil || !removed {
		slog.Error("Logout: invalid token")
		http.Error(w, "Invalid token", http.StatusUnauthorized)
		return
	}

	slog.Info("User logged out", "token", token)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNoContent)
}

// ValidateToken checks a raw token string and returns the associated username if valid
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
