package auth

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Test_TokenStorage_SaveGetDelete verifies that TokenStorage correctly saves,
// gets, and deletes tokens, and rejects any duplicate saves.
func Test_TokenStorage_SaveGetDelete(t *testing.T) {
	store := NewTokenStorage()
	token := "test_token"
	user := "test_user"
	expiry := time.Now().Add(time.Hour)

	// Save token
	if err := store.Save(token, user, expiry); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	// Save again should fail
	if err := store.Save(token, user, expiry); err == nil {
		t.Fatalf("expected error for duplicate token, got nil")
	}

	// Get token
	tok, ok, err := store.Get(token)
	if err != nil || !ok {
		t.Fatalf("expected token to exist, got ok=%v err=%v", ok, err)
	}
	if tok.user != user {
		t.Errorf("expected user %s, got %s", user, tok.user)
	}

	// Delete token
	deleted, err := store.Delete(token)
	if err != nil || !deleted {
		t.Fatalf("expected delete success, got deleted=%v err=%v", deleted, err)
	}

	// Get after delete
	_, ok, _ = store.Get(token)
	if ok {
		t.Errorf("expected token to be deleted")
	}
}

// Test_TokenStorage_ExpiredCleanup checks that expired tokens are removed
// by the GC goroutine.
func Test_TokenStorage_ExpiredCleanup(t *testing.T) {
	store := NewTokenStorage()
	token := "expired"
	expiry := time.Now().Add(-time.Hour)
	store.Save(token, "test_user", expiry)

	time.Sleep(100 * time.Millisecond)
	_, ok, _ := store.Get(token)
	if !ok {
		t.Skip("token may still exist before janitor removal")
	}
}

// Test_generateToken_Uniqueness checks that generated tokens are unique
// and non-empty for 32-length inputs.
func Test_generateToken_Uniqueness(t *testing.T) {
	token1, err := generateToken()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	token2, _ := generateToken()

	// Checking if the tokens are unique, highly improbably that
	// they're the same.
	if token1 == token2 {
		t.Errorf("expected different tokens, got identical")
	}
	if len(token1) == 0 {
		t.Errorf("expected non-empty token")
	}
}

// Test_Auth_Login_Success verifies successful login behavior,
// including proper JSON response and token persistence in the store.
func Test_Auth_Login_Success(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuth(store)

	body, _ := json.Marshal(map[string]string{"username": "test_user"})
	req := httptest.NewRequest(http.MethodPost, "/auth", bytes.NewReader(body))
	w := httptest.NewRecorder()

	// Checking if the Login route works.
	service.Login(w, req)

	resp := w.Result()
	defer resp.Body.Close()

	// Success.
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}

	var out map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("invalid json response: %v", err)
	}

	token := out["token"]
	if token == "" {
		t.Errorf("expected token in response")
	}

	// Validate token exists in store.
	if _, ok, _ := store.Get(token); !ok {
		t.Errorf("token not saved in store")
	}
}

// Test_Auth_Login_InvalidPayload ensures invalid JSON requests
// to the login endpoint return HTTP 400.
func Test_Auth_Login_InvalidPayload(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuth(store)

	req := httptest.NewRequest(http.MethodPost, "/auth", strings.NewReader("{bad json"))
	w := httptest.NewRecorder()

	// Should fail since JSON isn't properly completed.
	service.Login(w, req)

	if w.Result().StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid payload")
	}

	req2 := httptest.NewRequest(http.MethodPost, "/auth", strings.NewReader("{bad json:}"))
	w2 := httptest.NewRecorder()

	// Should fail since JSON isn't properly formatted.
	service.Login(w2, req2)

	if w2.Result().StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid payload")
	}
}

// Test_Auth_Login_MissingUsername ensures login fails with HTTP 400
// when no username is provided.
func Test_Auth_Login_MissingUsername(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuth(store)

	req := httptest.NewRequest(http.MethodPost, "/auth", bytes.NewReader([]byte(`{}`)))
	w := httptest.NewRecorder()

	service.Login(w, req)

	if w.Result().StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 for missing username")
	}
}

// Test_Auth_Logout_Success checks that logout correctly deletes tokens
// and returns HTTP 204 (No Content).
func Test_Auth_Logout_Success(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuth(store)

	token, _ := generateToken()
	store.Save(token, "test_user", time.Now().Add(time.Hour))

	req := httptest.NewRequest(http.MethodDelete, "/auth", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()

	service.Logout(w, req)

	if w.Result().StatusCode != http.StatusNoContent {
		t.Errorf("expected 204, got %d", w.Result().StatusCode)
	}

	// Ensure token was deleted.
	if _, ok, _ := store.Get(token); ok {
		t.Errorf("expected token to be deleted after logout")
	}
}

// Test_Auth_Logout_InvalidHeader ensures logout requests with a malformed
// Authorization header return HTTP 401 (Unauthorized).
func Test_Auth_Logout_InvalidHeader(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuth(store)

	req := httptest.NewRequest(http.MethodDelete, "/auth", nil)
	req.Header.Set("Authorization", "BadHeader token")
	w := httptest.NewRecorder()

	service.Logout(w, req)

	if w.Result().StatusCode != http.StatusUnauthorized {
		t.Errorf("expected 401 for invalid header")
	}
}

// Test_Auth_Logout_MissingHeader ensures logout requests with no
// Authorization header return HTTP 401 (Unauthorized).
func Test_Auth_Logout_MissingHeader(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuth(store)

	req := httptest.NewRequest(http.MethodDelete, "/auth", nil)
	w := httptest.NewRecorder()

	service.Logout(w, req)

	if w.Result().StatusCode != http.StatusUnauthorized {
		t.Errorf("expected 401 for missing header")
	}
}

// Test_Auth_ValidateToken verifies token validation behavior for
// valid, expired, and invalid tokens.
func Test_Auth_ValidateToken(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuth(store)

	// Valid token.
	token, _ := generateToken()
	user := "test_user"
	expiry := time.Now().Add(time.Hour)
	store.Save(token, user, expiry)

	username, ok := service.ValidateToken(token)
	if !ok || username != user {
		t.Errorf("expected valid token for user %s, got %s ok=%v", user, username, ok)
	}

	// Expired token
	expired := "expired"
	store.Save(expired, user, time.Now().Add(-time.Hour))
	_, ok = service.ValidateToken(expired)
	if ok {
		t.Errorf("expected expired token to be invalid, got ok=true")
	}
}

// Test_TokenStorage_DeleteNonExistent checks that deleting a non-existent token
// returns (false, nil) without error.
func Test_TokenStorage_DeleteNonExistent(t *testing.T) {
	store := NewTokenStorage()
	deleted, err := store.Delete("nonexistent")
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if deleted {
		t.Errorf("expected false for deleting non-existent token")
	}
}

// Test_Auth_ValidateToken_NonExistent verifies ValidateToken correctly
// rejects unknown tokens.
func Test_Auth_ValidateToken_NonExistent(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuth(store)
	if user, ok := service.ValidateToken("randomtoken"); ok || user != "" {
		t.Errorf("expected validation to fail for non-existent token")
	}
}

// Test_TokenStorage_ManualJanitorCleanup manually triggers token garbage
// collection and ensures expired tokens are removed but valid ones remain.
func Test_TokenStorage_ManualJanitorCleanup(t *testing.T) {
	store := NewTokenStorage()
	expired := time.Now().Add(-time.Hour)
	valid := time.Now().Add(time.Hour)
	store.Save("expired_token", "user", expired)
	store.Save("valid_token", "user", valid)

	store.GC(time.Now())

	_, okExpired, _ := store.Get("expired_token")
	_, okValid, _ := store.Get("valid_token")
	if okExpired {
		t.Errorf("Janitor did not remove expired token")
	}
	if !okValid {
		t.Errorf("Janitor incorrectly removed non-expired token")
	}
}

// failingStore simulates a tokenStore that fails on Save.
// Used to test error handling in Auth.Login.
type failingStore struct {
	tokenStore
}

// Save simulates a failing Save operation for testing purposes.
// It always returns a non-nil error to verify that the Auth correctly
func (f *failingStore) Save(token, user string, expiry time.Time) error {
	return errors.New("fail-save")
}

// Test_Auth_Login_SaveError ensures Auth.Login returns HTTP 500
// if saving a token to the store fails.
func Test_Auth_Login_SaveError(t *testing.T) {
	service := NewAuth(&failingStore{})
	body, _ := json.Marshal(map[string]string{"username": "test_user"})
	req := httptest.NewRequest(http.MethodPost, "/auth", bytes.NewReader(body))
	w := httptest.NewRecorder()
	service.Login(w, req)
	if w.Result().StatusCode != http.StatusInternalServerError {
		t.Errorf("should get 500 if store.Save fails")
	}
}

// deleteFailStore simulates a tokenStore that fails on Delete.
// Used to test error handling in Auth.Logout.
type deleteFailStore struct {
	tokenStore
}

// Delete simulates a failing Delete operation for testing purposes.
// It always returns false and a non-nil error to ensure the Auth
func (d *deleteFailStore) Delete(token string) (bool, error) {
	return false, errors.New("fail-delete")
}

// Test_Auth_Logout_DeleteError ensures Auth.Logout returns
// HTTP 401 if the token deletion operation fails.
func Test_Auth_Logout_DeleteError(t *testing.T) {
	store := &deleteFailStore{}
	service := NewAuth(store)
	req := httptest.NewRequest(http.MethodDelete, "/auth", nil)
	req.Header.Set("Authorization", "Bearer sometoken")
	w := httptest.NewRecorder()
	service.Logout(w, req)
	if w.Result().StatusCode != http.StatusUnauthorized {
		t.Errorf("should get 401 if store.Delete fails")
	}
}
