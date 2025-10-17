package auth

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"sync"
	"time"
)

// tokenStore defines an interface for managing authentication tokens.
// The storage mechanism is abstract, enabling different implementations
type tokenStore interface {
	Save(token string, user string, expiry time.Time) error // Save stores a token for a user with an expiry time
	Get(token string) (token, bool, error)                  // Get retrieves a token and its metadata, returning false if not found
	Delete(token string) (bool, error)                      // Delete removes a token, returning true if it existed
}

// token represents an issued authentication token along with its metadata.
// (user and expiry time).
type token struct {
	user      string    // Represents the user associated with the token
	createdAt time.Time // The time when the token was created
	expiry    time.Time // The time when the token becomes invalid
}

// tokenStorage is an in-memory implementation of tokenStore.
// It is safe for concurrent use. It automatically removes expired tokens
// every 30 minutes via a background cleanup goroutine.
type tokenStorage struct {
	mtx    sync.RWMutex     // Protects concurrent access to the tokens map
	tokens map[string]token // Maps token strings to their token metadata
}

// NewTokenStorage constructs and returns a new tokenStorage. It launches a cleanup
// goroutine that periodically removes expired tokens
// from memory every 30 minutes. This method should be called once per
// server instance.
func NewTokenStorage() *tokenStorage {
	s := &tokenStorage{tokens: make(map[string]token)}
	// start a janitor to cleanup expired tokens every 30 min
	go func() {
		ticker := time.NewTicker(30 * time.Minute)
		defer ticker.Stop()
		for range ticker.C {
			s.GC(time.Now().UTC())
		}
	}()
	return s
}

// Save stores a new token for a given user with an expiry time.
// Returns an error if the token already exists.
func (s *tokenStorage) Save(tok string, user string, expiry time.Time) error {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if _, exists := s.tokens[tok]; exists {
		return errors.New("token already exists")
	}
	s.tokens[tok] = token{user: user, createdAt: time.Now().UTC(), expiry: expiry}
	return nil
}

// Get retrieves a token by its value.
//
// Returns the token, a boolean indicating if it was found, and an error
// (should always be nil for in-memory storage).
func (s *tokenStorage) Get(token string) (token, bool, error) {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	t, ok := s.tokens[token]
	return t, ok, nil
}

// Delete removes a token by value.
//
// Returns true if the token was successfully deleted, or false if it was not found.
func (s *tokenStorage) Delete(token string) (bool, error) {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if _, ok := s.tokens[token]; !ok {
		return false, nil
	}
	delete(s.tokens, token)
	return true, nil
}

// generateToken creates a cryptographically secure, URL-safe base64 token.
//
// The generated token length depends on the provided byte count `n` (default 32).
// Returns the encoded token string or an error if randomness could not be generated.
func generateToken(n int) (string, error) {
	if n <= 0 {
		n = 32
	}
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// GC runs a garbage collection on the token storage, and deletes
// any tokens that have been expired from the it was run.
func (s *tokenStorage) GC(now time.Time) {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	for k, v := range s.tokens {
		if now.After(v.expiry) {
			delete(s.tokens, k)
		}
	}
}
