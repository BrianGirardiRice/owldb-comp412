package auth
import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"sync"
	"time"
)

//Token represents an authentication token associated with a user and an expiry time.
type Token struct {
	User string
	Expiry int64
}

//Token Manager manages authentication tokens, allowing for their creation, validation, and removal.
type TokenManager struct {
	mtx    sync.RWMutex
	tokens map[string]Token
}

//NewTokenManager initializes and returns a new TokenManager instance.
func NewTokenManager() *TokenManager {
	return &TokenManager{
		tokens: make(map[string]Token),
	}
}

// GenerateToken generates a URL-safe base64 encoded securely generated random token
func GenerateToken(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.URLEncoding.EncodeToString(b), nil
}

// AddToken creates a new token for the specified user, stores it in the TokenManager, and returns the token string.
func (tm *TokenManager) AddToken(user string) (string, error) {
	tokenStr, err := GenerateToken(12)
	if err != nil {
		return "", err
	}
	expiry := time.Now().Add(time.Hour).Unix()

	tm.mtx.Lock()
	tm.tokens[tokenStr] = Token{User: user, Expiry: expiry}
	tm.mtx.Unlock()

	return tokenStr, nil
}

// ValidateToken checks if the provided token is valid and not expired, returning the associated user if valid.
func (tm *TokenManager) ValidateToken(token string) (string, error) {
	tm.mtx.RLock()
	defer tm.mtx.RUnlock()

	t, ok := tm.tokens[token]
	if !ok {
		return "", errors.New("invalid token")
	}

	if time.Now().Unix() > t.Expiry {
		return "", errors.New("token expired")
	}

	return t.User, nil
}

// RemoveToken deletes the specified token from the TokenManager, effectively invalidating it.
func (tm *TokenManager) RemoveToken(token string) (bool) {
	tm.mtx.Lock()
	defer tm.mtx.Unlock()

	// Check if the token exists
	if _, exists := tm.tokens[token]; !exists {
		return false
	}
	delete(tm.tokens, token)
	return true
}
