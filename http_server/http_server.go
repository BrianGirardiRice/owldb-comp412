// Package http_server implements HTTP handlers that interact with the document
// database. It definds endpoints that call helper functions from database to create,
// retrieve, upload, modify, and delete databases, collections, and documents.
package http_server

import (
	"log/slog"
	"net/http"
	"os"

	//"sync"

	"strings"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/logger"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Auth defines the interface for authentication providers.
// Used as dependency injection to avoid importing from package auth.
// Implementations must handle login, logout, and token validation.
type Auth interface {
	Login(w http.ResponseWriter, r *http.Request)
	Logout(w http.ResponseWriter, r *http.Request)
	ValidateToken(token string) (string, bool)
}

// New configures and returns a fully initialized http.Handler for OwlDB.
// It sets up the request multiplexer, applies authentication and CORS
// middleware, and connects the REST endpoints to database operations.
//
// The provided JSON schema is used to validate all uploaded documents,
// and the given Auth implementation enforces authentication.
//
// Returned handler can be passed directly to http.ListenAndServe.
func New(schema *jsonschema.Schema, auth Auth) http.Handler {
	//Setting up logger
	logOpts := &logger.PrettyHandlerOptions{
		Level:    slog.LevelDebug, // log level you want
		Colorize: true,            // true or false
	}

	handler := logger.NewPrettyHandler(os.Stdout, logOpts)
	logger := slog.New(handler)
	slog.SetDefault(logger)

	// TODO: Should this go here? Or in main.go?
	// Initialize root of OwlDB
	root := database.NewRootDocument()
	h := NewHandler(root, schema, auth)

	/*// DEBUG for testing
	data := map[string]string{"bob": "yay"}
	marshalled, _ := json.Marshal(data)

	collection := root.CreateDatabaseCollection("a")
	collection.UpsertDocument("b", marshalled)*/

	mux := http.NewServeMux()

	mux.HandleFunc("PUT /v1/{database}", h.CreateDatabase)
	mux.HandleFunc("PUT /v1/{database}/{path...}", h.Put)
	mux.HandleFunc("POST /v1/{database}/{path...}", h.Post)
	mux.HandleFunc("GET /v1/{database}/{path...}", h.Get)
	mux.HandleFunc("DELETE /v1/{database}", h.DeleteDatabase)
	mux.HandleFunc("DELETE /v1/{database}/{documentPath...}", h.Delete)
	mux.HandleFunc("POST /auth", h.auth.Login)
	mux.HandleFunc("DELETE /auth", h.auth.Logout)

	wrapped := authMiddleware(mux, auth)
	return optionsMiddleware(wrapped)
}

// authMiddleware enforces authentication for all incoming requests except
// OPTIONS requests and the login endpoint (POST /auth).
//
// It expects an Authorization header in the format "Bearer <token>".
// If the token is missing or invalid, the middleware returns HTTP 401 Unauthorized.
// On success, it logs the authenticated username and calls the next handler
func authMiddleware(next http.Handler, authImpl Auth) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		// Allow OPTIONS without auth
		if r.Method == http.MethodOptions {
			slog.Info("OPTIONS request")
			next.ServeHTTP(w, r)
			return
		}

		// Allow POST /auth (login) without auth
		path := strings.Trim(r.URL.Path, "/")
		if r.Method == http.MethodPost && path == "auth" {
			slog.Info("Login request")
			next.ServeHTTP(w, r)
			return
		}

		// For all other requests, require Authorization: Bearer <token>
		slog.Info("Authenticating request", "method", r.Method, "path", r.URL.Path, "header", r.Header)
		authHeader := r.Header.Get("Authorization")

		if authHeader == "" || !strings.HasPrefix(authHeader, "Bearer ") {
			slog.Error("Unauthorized request", "reason", "missing or invalid Authorization header")
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		slog.Info("Auth header present:", "authHeader", authHeader)
		token := strings.TrimSpace(authHeader[len("Bearer "):])

		if token == "" {
			slog.Error("Unauthorized request", "reason", "empty token")
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		username, ok := authImpl.ValidateToken(token)
		if !ok {
			slog.Error("Unauthorized request", "reason", "invalid token")
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		// Store username in context for handlers
		slog.Info("Authorized request", "method", r.Method, "path", r.URL.Path, "user", username)
		next.ServeHTTP(w, r)
	})
}

// optionsMiddleware handles CORS preflight (OPTIONS) requests for all endpoints.
// It adds the necessary CORS and Allow headers to the response and terminates
// OPTIONS requests early with HTTP status 200 (OK). All other requests are passed to
// the next handler unchanged.
func optionsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions {
			slog.Info("Handling OPTIONS request")
			w.Header().Add("Allow", "GET, POST, PUT, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("Non-OPTIONS request")
		next.ServeHTTP(w, r)
	})
}
