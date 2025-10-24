package http_server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// mockDatabase is a simple in-memory implementation of the DB interface for
// testing. Each method writes its HTTP method name to the response body to
// verify routing.
type mockDatabase struct{}

// Get is a mock implementation that responds with "GET" to any request.
func (m *mockDatabase) Get(w http.ResponseWriter, r *http.Request, username string) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("GET"))
}

// Post is a mock implementation that responds with "POST" to any request.
func (m *mockDatabase) Post(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("POST"))
}

// Put is a mock implementation that responds with "PUT" to any request.
func (m *mockDatabase) Put(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("PUT"))
}

// Delete is a mock implementation that responds with "DELETE" to any request.
func (m *mockDatabase) Delete(w http.ResponseWriter, r *http.Request, username string) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("DELETE"))
}

// Patch is a mock implementation that responds with "PATCH" to any request.
func (m *mockDatabase) Patch(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("PATCH"))
}

// mockAuth is a test implementation of the IAuth interface. It tracks whether
// Login or Logout have been called and provides token validation for testing
// authentication.
type mockAuth struct {
	loginCalled  bool
	logoutCalled bool
}

// Login records that the login method was called and responds with "LOGIN".
func (a *mockAuth) Login(w http.ResponseWriter, r *http.Request) {
	a.loginCalled = true
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("LOGIN"))
}

// Logout records that the login method was called and responds with "LOGOUT".
func (a *mockAuth) Logout(w http.ResponseWriter, r *http.Request) {
	a.logoutCalled = true
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("LOGOUT"))
}

// ValidateToken returns a username if the token is "valid_token", false
// otherwise. This allows tests to simulate authenticated and unauthenticated
// requests.
func (a *mockAuth) ValidateToken(token string) (string, bool) {
	if token == "valid_token" {
		return "testUser1", true
	}
	return "", false
}

// TestOptionsMiddleware verifies that the OPTIONS HTTP method works correctly,
// including setting the Allow header, CORS headers, and Access-Control-Allow-*
// headers.
func TestOptionsMiddleware(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodOptions, "/v1/testDB/testDoc1", nil)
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

// TestRouting_GET verifies that a GET request to /v1/{db}/{doc} is routed
// to the database Get method and requires valid authentication.
func TestRouting_GET(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodGet, "/v1/testDB/testDoc1", nil)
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

// TestRouting_POST verifies that a POST request to /v1/{db}/ is routed
// to the database Post method and requires valid authentication.
func TestRouting_POST(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodPost, "/v1/testDB/", strings.NewReader("{}"))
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

// TestRouting_PUT verifies that a PUT request to /v1/{db}/{doc} is routed to the
// database Put method and requires valid authentication.
func TestRouting_PUT(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodPut, "/v1/testDB/testDoc1", strings.NewReader("{}"))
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

// TestRouting_DELETE verifies that a DELETE request to /v1/{db}/{doc} is routed
// to the database Delete method and requires valid authentication.
func TestRouting_DELETE(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodDelete, "/v1/testDB/testDoc1", nil)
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

// TestRouting_PATCH verifies that a PATCH request to /v1/{db}/{doc} is routed
// to the database Patch method and requires valid authentication.
func TestRouting_PATCH(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodPatch, "/v1/testDB/testDoc1", strings.NewReader("{}"))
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

// TestAuthenticationRequired verifies that a request without an Authorization
// header is rejected with HTTP 401 Unauthorized.
func TestAuthenticationRequired(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	// Request without Authorization header
	req := httptest.NewRequest(http.MethodGet, "/v1/testDB/testDoc1", nil)
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected status %d for missing auth, got %d", http.StatusUnauthorized, rec.Code)
	}
}

// TestInvalidToken verifies that requests with an invalid token are rejected
// with HTTP 401 Unauthorized.
func TestInvalidToken(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodGet, "/v1/testDB/testDoc1", nil)
	req.Header.Set("Authorization", "Bearer invalid_token")
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected status %d for invalid token, got %d", http.StatusUnauthorized, rec.Code)
	}
}

// TestUnsupportedMethod verifies that unsupported HTTP methods return HTTP 405
// Method Not Allowed.
func TestUnsupportedMethod(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodHead, "/v1/testDB/testDoc1", nil)
	req.Header.Set("Authorization", "Bearer valid_token")
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected status %d for unsupported method, got %d", http.StatusMethodNotAllowed, rec.Code)
	}
}

// TestAuthLogin verifies that POST /auth triggers the Login method on the
// authentication provider, even if no Authorization token is provided.
func TestAuthLogin(t *testing.T) {
	db := &mockDatabase{}
	auth := &mockAuth{}
	h := NewHandler(db, nil, auth)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodPost, "/auth", strings.NewReader(`{"username":"testUser1"}`))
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

// TestAuthLogout verifies that DELETE /auth triggers the Logout method on the
// authentication provider when a valid Authorization token is provided.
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

// TestAuthLogoutWithoutToken verifies that DELETE /auth without a valid token
// does not call Logout and returns HTTP 401 Unauthorized.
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

// TestAuthUnsupportedMethod verifies that unsupported methods on /auth
// return HTTP 405 Method Not Allowed.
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
