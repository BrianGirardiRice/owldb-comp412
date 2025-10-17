// Package http_server implements HTTP handlers that interact with the document
// database. It defines endpoints that call helper functions from the database
// package to create, retrieve, upload, modify, and delete databases,
// collections, and documents.
package http_server

import (
	"log/slog"
	"net/http"
	"os"

	"strings"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/logger"
)

// IAuth defines the interface for authentication providers.
// Used as dependency injection to avoid importing from package auth.
// Implementations must handle login, logout, and token validation.
type IAuth interface {
	Login(w http.ResponseWriter, r *http.Request)  // Handles user login requests
	Logout(w http.ResponseWriter, r *http.Request) // Handles user logout requests
	ValidateToken(token string) (string, bool)     // Checks if the provided token is valid.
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
			h.Put(w, r, username)
		case http.MethodPatch:
			h.Patch(w, r, username)
		case http.MethodDelete:
			h.Delete(w, r, username)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
			w.Write([]byte("\"Method not allowed\""))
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
			w.WriteHeader(http.StatusMethodNotAllowed)
			w.Write([]byte("\"method not allowed\""))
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
	w.Header().Set("Content-Type", "application/json")

	authHeader := r.Header.Get("Authorization")
	if authHeader == "" || !strings.HasPrefix(authHeader, "Bearer ") {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("\"Unauthorized: missing or invalid Authorization header\""))
		return "", false
	}

	token := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
	if token == "" {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("\"Unauthorized: empty token\""))
		return "", false
	}

	username, ok := auth.ValidateToken(token)
	if !ok {
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte("\"Unauthorized: invalid or expired token\""))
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
			w.Header().Add("Allow", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
			w.WriteHeader(http.StatusOK)
			return
		}

		slog.Info("Non-OPTIONS request")
		next.ServeHTTP(w, r)
	})
}
