// Package auth implements user authentication for the OwlDB server.
//
// It defines an AuthService that provides login, logout, and token validation
// endpoints. Tokens are stored and managed through an injected TokenStore.
package auth

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"sync"
	"time"
)

// TokenStore defines an interface for managing authentication tokens.
// The storage mechanism is abstract, enabling different implementations
type TokenStore interface {
	Save(token string, user string, expiry time.Time) error
	Get(token string) (Token, bool, error)
	Delete(token string) (bool, error)
}

// Token represents an issued authentication token along with its metadata.
// (user and expiry time).
type Token struct {
	User      string
	CreatedAt time.Time
	Expiry    time.Time
}

// TokenStorage is an in-memory implementation of TokenStore.
// It is safe for concurrent use. It automatically removes expired tokens
// every 30 minutes via a background cleanup goroutine.
type TokenStorage struct {
	mtx    sync.RWMutex
	tokens map[string]Token
}

// NewTokenStorage constructs and returns a new TokenStorage. It launches a cleanup
// goroutine that periodically removes expired tokens
// from memory every 30 minutes. This method should be called once per
// server instance.
func NewTokenStorage() *TokenStorage {
	s := &TokenStorage{tokens: make(map[string]Token)}
	// start a janitor to cleanup expired tokens every 30 min
	go func() {
        ticker := time.NewTicker(30 * time.Minute)
        defer ticker.Stop()
        for range ticker.C {
            s.CleanupExpired(time.Now().UTC())
        }
    }()
	return s
}

// Save stores a new token for a given user with an expiry time.
// Returns an error if the token already exists.
func (s *TokenStorage) Save(token string, user string, expiry time.Time) error {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if _, exists := s.tokens[token]; exists {
		return errors.New("token already exists")
	}
	s.tokens[token] = Token{User: user, CreatedAt: time.Now().UTC(), Expiry: expiry}
	return nil
}

// Get retrieves a token by its value.
//
// Returns the token, a boolean indicating if it was found, and an error
// (should always be nil for in-memory storage).
func (s *TokenStorage) Get(token string) (Token, bool, error) {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	t, ok := s.tokens[token]
	return t, ok, nil
}

// Delete removes a token by value.
//
// Returns true if the token was successfully deleted, or false if it was not found.
func (s *TokenStorage) Delete(token string) (bool, error) {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if _, ok := s.tokens[token]; !ok {
		return false, nil
	}
	delete(s.tokens, token)
	return true, nil
}

// GenerateToken creates a cryptographically secure, URL-safe base64 token.
//
// The generated token length depends on the provided byte count `n` (default 32).
// Returns the encoded token string or an error if randomness could not be generated.
func GenerateToken(n int) (string, error) {
	if n <= 0 {
		n = 32
	}
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func (s *TokenStorage) CleanupExpired(now time.Time) {
    s.mtx.Lock()
    defer s.mtx.Unlock()
    for k, v := range s.tokens {
        if now.After(v.Expiry) {
            delete(s.tokens, k)
        }
    }
}
