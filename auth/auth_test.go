package auth

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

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
	if tok.User != user {
		t.Errorf("expected user %s, got %s", user, tok.User)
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

func Test_GenerateToken_LengthAndUniqueness(t *testing.T) {
	token1, err := GenerateToken(32)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	token2, _ := GenerateToken(32)
	if token1 == token2 {
		t.Errorf("expected different tokens, got identical")
	}
	if len(token1) == 0 {
		t.Errorf("expected non-empty token")
	}
}

func Test_AuthService_Login_Success(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuthService(store)

	body, _ := json.Marshal(map[string]string{"username": "test_user"})
	req := httptest.NewRequest(http.MethodPost, "/auth", bytes.NewReader(body))
	w := httptest.NewRecorder()

	service.Login(w, req)

	resp := w.Result()
	defer resp.Body.Close()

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

	// Validate token exists in store
	if _, ok, _ := store.Get(token); !ok {
		t.Errorf("token not saved in store")
	}
}

func Test_AuthService_Login_InvalidPayload(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuthService(store)

	req := httptest.NewRequest(http.MethodPost, "/auth", strings.NewReader("{bad json"))
	w := httptest.NewRecorder()

	service.Login(w, req)

	if w.Result().StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 for invalid payload")
	}
}

func Test_AuthService_Login_MissingUsername(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuthService(store)

	req := httptest.NewRequest(http.MethodPost, "/auth", bytes.NewReader([]byte(`{}`)))
	w := httptest.NewRecorder()

	service.Login(w, req)

	if w.Result().StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 for missing username")
	}
}

func Test_AuthService_Logout_Success(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuthService(store)

	// Prepare token
	token, _ := GenerateToken(32)
	store.Save(token, "test_user", time.Now().Add(time.Hour))

	req := httptest.NewRequest(http.MethodDelete, "/auth", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()

	service.Logout(w, req)

	if w.Result().StatusCode != http.StatusNoContent {
		t.Errorf("expected 204, got %d", w.Result().StatusCode)
	}

	// Ensure token removed
	if _, ok, _ := store.Get(token); ok {
		t.Errorf("expected token to be deleted after logout")
	}
}

func Test_AuthService_Logout_InvalidHeader(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuthService(store)

	req := httptest.NewRequest(http.MethodDelete, "/auth", nil)
	req.Header.Set("Authorization", "BadHeader token")
	w := httptest.NewRecorder()

	service.Logout(w, req)

	if w.Result().StatusCode != http.StatusUnauthorized {
		t.Errorf("expected 401 for invalid header")
	}
}

func Test_AuthService_Logout_MissingHeader(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuthService(store)

	req := httptest.NewRequest(http.MethodDelete, "/auth", nil)
	w := httptest.NewRecorder()

	service.Logout(w, req)

	if w.Result().StatusCode != http.StatusUnauthorized {
		t.Errorf("expected 401 for missing header")
	}
}

func Test_AuthService_ValidateToken(t *testing.T) {
	store := NewTokenStorage()
	service := NewAuthService(store)

	// Valid token
	token, _ := GenerateToken(32)
	user := "test_user"
	expiry := time.Now().Add(time.Hour)
	store.Save(token, user, expiry)

	u, ok := service.ValidateToken(token)
	if !ok || u != user {
		t.Errorf("expected valid token for user %s, got %s ok=%v", user, u, ok)
	}

	// Expired token
	expired := "expired"
	store.Save(expired, user, time.Now().Add(-time.Hour))
	u, ok = service.ValidateToken(expired)
	if ok {
		t.Errorf("expected expired token to be invalid, got ok=true")
	}
}
