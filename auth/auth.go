package auth

import (
	"encoding/json"
	"net/http"
)

// TokenManager manages user tokens for authentication.
type LoginRequest struct {
    Username string `json:"username"`
}

// Login handles user login requests, generating and returning a token.
func (tm *TokenManager) Login(w http.ResponseWriter, r *http.Request) {
	var loginReq LoginRequest

	// Decode the JSON request body into the LoginRequest struct
	if err := json.NewDecoder(r.Body).Decode(&loginReq); err != nil {
		http.Error(w, "Invalid request payload", http.StatusBadRequest)
		return
	}

	// Basic validation: ensure username is provided
	if loginReq.Username == "" {
		http.Error(w, "Username is required", http.StatusBadRequest)
		return
	}
	
	// Generate a token for the user
	token, err := tm.AddToken(loginReq.Username)
	if err != nil {
		http.Error(w, "Error generating token", http.StatusInternalServerError)
		return
	}
	
	// Return the token in the response
	response, err := json.Marshal(map[string]string{"token": token})
	if err != nil {
		http.Error(w, "Internal error.", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(response)
}


// Logout handles user logout requests, invalidating the provided token.
func (tm *TokenManager) Logout(w http.ResponseWriter, r *http.Request) {
	// Extract token from Authorization header
	token := r.Header.Get("Authorization")
	if token == "" {
		http.Error(w, "No token provided", http.StatusUnauthorized)
		return
	}

	tm.mtx.Lock()
	defer tm.mtx.Unlock()

	// Remove the token to invalidate it
	removed := tm.RemoveToken(token)
	if !removed {
		http.Error(w, "Invalid token", http.StatusUnauthorized)
		return
	}

	// Successfully logged out
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(`{"message": "Logged out successfully."}`))
}
