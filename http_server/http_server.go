// Package http_server implements HTTP handlers that interact with the document
// database. It definds endpoints that call helper functions from database to create,
// retrieve, upload, modify, and delete databases, collections, and documents.
package http_server

import (
	"cmp"
	"context"
	"iter"
	"log/slog"
	"net/http"
	"os"

	//"sync"

	"strings"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/logger"
)

// DBIndex is the interface for database indexes
type DBIndex[K cmp.Ordered, V any] interface {
	Upsert(key K, onUpsert func(key K, currValue V, exists bool) (newValue V, err error)) (updated bool, err error)
	Remove(key K, onRemove func(key K, currValue V) (err error)) (removedValue V, removed bool, err error)
	Find(key K) (foundValue V, found bool)
	Query(ctx context.Context, start K, end K) (iter.Seq2[K, V], error)
}

// IAuth defines the interface for authentication providers.
// Used as dependency injection to avoid importing from package auth.
// Implementations must handle login, logout, and token validation.
type IAuth interface {
	Login(w http.ResponseWriter, r *http.Request)
	Logout(w http.ResponseWriter, r *http.Request)
	ValidateToken(token string) (string, bool)
}

// New creates a new http.Handler. You must pass it a Handler.
// It configures and returns a fully initialized http.Handler for OwlDB.
// It sets up the request multiplexer, applies authentication and CORS
// middleware, and connects the REST endpoints to database operations.
//
// The provided JSON schema is used to validate all uploaded documents,
// and the given Auth implementation enforces authentication.
//
// Returned handler can be passed directly to http.ListenAndServe.
func New(h *Handler) http.Handler {
	//Setting up logger
	logOpts := &logger.PrettyHandlerOptions{
		Level:    slog.LevelDebug, // log level you want
		Colorize: true,            // true or false
	}

	logHandler := logger.NewPrettyHandler(os.Stdout, logOpts)
	logger := slog.New(logHandler)
	slog.SetDefault(logger)

	mux := http.NewServeMux()

	mux.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		// Checks auth before running any of these routes since it's required
		username, ok := authMiddleware(w, r, h.auth)
		if !ok {
			return
		}

		// Passes the username into all of them, even though not required for some of them
		switch r.Method {
			case http.MethodGet:
				h.Get(w, r, username)
			case http.MethodPost:
				h.Post(w, r, username)
			case http.MethodPut:
				slog.Info("Reached the put")
				h.Put(w, r, username)
			case http.MethodPatch:
				h.Patch(w, r, username)
			case http.MethodDelete:
				h.Delete(w, r, username)
			default:
				http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			}
	})

	// Handles the /auth routes
	mux.HandleFunc("/auth", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
			// No middleware required for this route
			case http.MethodPost:
				slog.Info("Logging in user")
				h.auth.Login(w, r)
			case http.MethodDelete:
				username, ok := authMiddleware(w, r, h.auth)
				if !ok {
					return
				}
				slog.Info("Logout authorized", "user", username)
				h.auth.Logout(w, r)
			default:
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			}
	})

	return optionsMiddleware(mux)
}

// authMiddleware enforces authentication for all incoming requests except
// OPTIONS requests and the login endpoint (POST /auth).
//
// It expects an Authorization header in the format "Bearer <token>".
// If the token is missing or invalid, the middleware returns HTTP 401 Unauthorized.
// On success, it logs the authenticated username and calls the next handler
func authMiddleware(w http.ResponseWriter, r *http.Request, auth IAuth) (string, bool) {
	w.Header().Set("Access-Control-Allow-Origin", "*")

	authHeader := r.Header.Get("Authorization")
	if authHeader == "" || !strings.HasPrefix(authHeader, "Bearer ") {
		http.Error(w, "Unauthorized: missing or invalid Authorization header", http.StatusUnauthorized)
		return "", false
	}

	token := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
	if token == "" {
		http.Error(w, "Unauthorized: empty token", http.StatusUnauthorized)
		return "", false
	}

	username, ok := auth.ValidateToken(token)
	if !ok {
		http.Error(w, "Unauthorized: invalid or expired token", http.StatusUnauthorized)
		return "", false
	}

	slog.Info("Authorized request", "method", r.Method, "path", r.URL.Path, "user", username)
	return username, true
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
