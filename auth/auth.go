// Package auth implements user authentication for the OwlDB server.
//
// It defines an Auth object that provides login, logout, and token validation
// endpoints. Tokens are stored and managed through an injected tokenStore.
package auth

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"
)

// loginRequest represents the minimal JSON payload used for login.
type loginRequest struct {
	Username string `json:"username"` // The name of the user attempting to log in.
}

// auth handles authentication and token management logic.
// It depends on a tokenStore.
type auth struct {
	store tokenStore //Represents an instance of tokenStore interface implementation
}

// NewAuth constructs and returns a new instance of an Auth object using the
// provided tokenStore.
func NewAuth(store tokenStore) *auth {
	return &auth{store: store}
}

// Login handles POST /auth requests.
//
// It expects a JSON body containing a username, generates a random token,
// stores it with an expiration time (1 hour), and returns the token in JSON form.
//
// Returns HTTP 400 for invalid payloads, and HTTP 500 for internal errors.
func (a *auth) Login(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	var loginReq loginRequest
	if err := json.NewDecoder(r.Body).Decode(&loginReq); err != nil {
		slog.Error("Login: invalid request payload")
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte("\"Invalid request payload\""))
		return
	}
	if loginReq.Username == "" {
		slog.Error("Login: username is required")
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte("\"Username is required\""))
		return
	}

	//Generate secure random token (32 bytes)
	token, err := generateToken(32)
	if err != nil {
		slog.Error("Login: error generating token:")
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("\"Error generating token\""))
		return
	}

	expiry := time.Now().UTC().Add(time.Hour)
	if err := a.store.Save(token, loginReq.Username, expiry); err != nil {
		slog.Error("Login: error saving token")
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("\"Error saving token\""))
		return
	}

	resp := map[string]string{"token": token}
	response, err := json.Marshal(resp)
	if err != nil {
		slog.Error("Login: error preparing response")
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte("\"Error preparing response\""))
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
func (a *auth) Logout(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		slog.Error("Logout: no token provided")
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("\"No token provided\""))
		return
	}
	if !strings.HasPrefix(authHeader, "Bearer ") {
		slog.Error("Logout: invalid authorization header")
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("\"Invalid authorization header\""))
		return
	}
	token := strings.TrimSpace(authHeader[len("Bearer "):])

	removed, err := a.store.Delete(token)
	if err != nil || !removed {
		slog.Error("Logout: invalid token")
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("\"Invalid token\""))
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
// Expired tokens are automatically removed from the tokenStore.
func (a *auth) ValidateToken(token string) (string, bool) {
	t, ok, err := a.store.Get(token)
	if err != nil || !ok {
		return "", false
	}
	if time.Now().UTC().After(t.expiry) {
		// token expired, so remove it.
		_, _ = a.store.Delete(token)
		return "", false
	}
	return t.user, true
}
