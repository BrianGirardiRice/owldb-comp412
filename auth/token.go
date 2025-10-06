package auth

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"sync"
	"time"
)

//DI interface for token storage
type TokenStore interface {
	Save(token string, user string, expiry time.Time) error
	Get(token string) (Token, bool, error)
	Delete(token string) (bool, error)
}

//Token represents an authentication token associated with a user and an expiry time.
type Token struct {
	User string
	CreatedAt time.Time
	Expiry time.Time
}

//InMemoryTokenStore is an implementation of TokenStore.
type InMemoryTokenStore struct {
	mtx    sync.RWMutex
	tokens map[string]Token
}

//NewInMemoryTokenStore constructs a new in-memory token store.
func NewInMemoryTokenStore() *InMemoryTokenStore {
	s := &InMemoryTokenStore{tokens: make(map[string]Token)}
	// start a janitor to cleanup expired tokens every 30 min
	go func() {
		ticker := time.NewTicker(30 * time.Minute)
		defer ticker.Stop()
		for range ticker.C {
			now := time.Now().UTC()
			s.mtx.Lock()
			for k, v := range s.tokens {
				if now.After(v.Expiry) {
					delete(s.tokens, k)
				}
			}
			s.mtx.Unlock()
		}
	}()
	return s
}

//Saves a new token. Returns an error if the token already exists.
func (s *InMemoryTokenStore) Save(token string, user string, expiry time.Time) error {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if _, exists := s.tokens[token]; exists {
		return errors.New("token already exists")
	}
	s.tokens[token] = Token{User: user, CreatedAt: time.Now().UTC(), Expiry: expiry}
	return nil
}

//Gets a token. Returns the token, a boolean indicating if it was found, and an error if any.
func (s *InMemoryTokenStore) Get(token string) (Token, bool, error) {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	t, ok := s.tokens[token]
	return t, ok, nil
}

//Deletes a token. Returns a boolean indicating if it was deleted, and an error if any.
func (s *InMemoryTokenStore) Delete(token string) (bool, error) {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if _, ok := s.tokens[token]; !ok {
		return false, nil
	}
	delete(s.tokens, token)
	return true, nil
}

//GenerateToken generates a URL-safe base64 encoded securely generated random token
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
