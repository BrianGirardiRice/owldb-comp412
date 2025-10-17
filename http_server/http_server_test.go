package http_server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Mock database that just writes the method name to verify routing works
type mockDatabase struct{}

func (m *mockDatabase) Get(w http.ResponseWriter, r *http.Request, username string) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("GET"))
}

func (m *mockDatabase) Post(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("POST"))
}

func (m *mockDatabase) Put(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("PUT"))
}

func (m *mockDatabase) Delete(w http.ResponseWriter, r *http.Request, username string) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("DELETE"))
}

func (m *mockDatabase) Patch(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("PATCH"))
}

// Mock Auth that always validates successfully
type mockAuth struct {
	loginCalled  bool
	logoutCalled bool
}

func (a *mockAuth) Login(w http.ResponseWriter, r *http.Request) {
	a.loginCalled = true
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("LOGIN"))
}

func (a *mockAuth) Logout(w http.ResponseWriter, r *http.Request) {
	a.logoutCalled = true
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("LOGOUT"))
}

func (a *mockAuth) ValidateToken(token string) (string, bool) {
	if token == "valid_token" {
		return "test_user", true
	}
	return "", false
}

func TestOptionsMiddleware(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodOptions, "/v1/some-db/some-doc", nil)
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d; body=%s", http.StatusOK, rec.Code, rec.Body.String())
	}
	if allow := rec.Header().Get("Allow"); allow == "" || !strings.Contains(allow, "GET") {
		t.Fatalf("expected Allow header to contain GET, got %q", allow)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("expected Access-Control-Allow-Origin '*', got %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Methods"); !strings.Contains(got, "GET") {
		t.Fatalf("expected Access-Control-Allow-Methods to contain GET, got %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Headers"); !strings.Contains(got, "Authorization") {
		t.Fatalf("expected Access-Control-Allow-Headers to include Authorization, got %q", got)
	}
}

func TestRouting_GET(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodGet, "/v1/mydb/doc1", nil)
	req.Header.Set("Authorization", "Bearer valid_token")
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}
	if body := rec.Body.String(); body != "GET" {
		t.Fatalf("expected body 'GET', got %q", body)
	}
}

func TestRouting_POST(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodPost, "/v1/mydb/", strings.NewReader("{}"))
	req.Header.Set("Authorization", "Bearer valid_token")
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}
	if body := rec.Body.String(); body != "POST" {
		t.Fatalf("expected body 'POST', got %q", body)
	}
}

func TestRouting_PUT(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodPut, "/v1/mydb/doc1", strings.NewReader("{}"))
	req.Header.Set("Authorization", "Bearer valid_token")
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}
	if body := rec.Body.String(); body != "PUT" {
		t.Fatalf("expected body 'PUT', got %q", body)
	}
}

func TestRouting_DELETE(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodDelete, "/v1/mydb/doc1", nil)
	req.Header.Set("Authorization", "Bearer valid_token")
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}
	if body := rec.Body.String(); body != "DELETE" {
		t.Fatalf("expected body 'DELETE', got %q", body)
	}
}

func TestRouting_PATCH(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodPatch, "/v1/mydb/doc1", strings.NewReader("{}"))
	req.Header.Set("Authorization", "Bearer valid_token")
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d", http.StatusOK, rec.Code)
	}
	if body := rec.Body.String(); body != "PATCH" {
		t.Fatalf("expected body 'PATCH', got %q", body)
	}
}

func TestAuthenticationRequired(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	// Request without Authorization header
	req := httptest.NewRequest(http.MethodGet, "/v1/mydb/doc1", nil)
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected status %d for missing auth, got %d", http.StatusUnauthorized, rec.Code)
	}
}

func TestInvalidToken(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodGet, "/v1/mydb/doc1", nil)
	req.Header.Set("Authorization", "Bearer invalid_token")
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected status %d for invalid token, got %d", http.StatusUnauthorized, rec.Code)
	}
}

func TestUnsupportedMethod(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodHead, "/v1/mydb/doc1", nil)
	req.Header.Set("Authorization", "Bearer valid_token")
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected status %d for unsupported method, got %d", http.StatusMethodNotAllowed, rec.Code)
	}
}

// Test POST /auth - Login (no authentication required)
func TestAuthLogin(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodPost, "/auth", strings.NewReader(`{"username":"testuser"}`))
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d for login, got %d", http.StatusOK, rec.Code)
	}
	if body := rec.Body.String(); body != "LOGIN" {
		t.Fatalf("expected body 'LOGIN', got %q", body)
	}
	if !auth.loginCalled {
		t.Fatal("expected Login to be called")
	}
}

// Test DELETE /auth - Logout (requires authentication)
func TestAuthLogout(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodDelete, "/auth", nil)
	req.Header.Set("Authorization", "Bearer valid_token")
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d for logout, got %d", http.StatusOK, rec.Code)
	}
	if body := rec.Body.String(); body != "LOGOUT" {
		t.Fatalf("expected body 'LOGOUT', got %q", body)
	}
	if !auth.logoutCalled {
		t.Fatal("expected Logout to be called")
	}
}

// Test DELETE /auth without authentication
func TestAuthLogoutWithoutToken(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodDelete, "/auth", nil)
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected status %d for logout without token, got %d", http.StatusUnauthorized, rec.Code)
	}
	if auth.logoutCalled {
		t.Fatal("expected Logout NOT to be called without valid token")
	}
}

// Test unsupported method on /auth route
func TestAuthUnsupportedMethod(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodGet, "/auth", nil)
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected status %d for unsupported method on /auth, got %d", http.StatusMethodNotAllowed, rec.Code)
	}
}