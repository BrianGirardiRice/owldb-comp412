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

type Auth interface {
	Login(w http.ResponseWriter, r *http.Request)
	Logout(w http.ResponseWriter, r *http.Request)
	ValidateToken(token string) (string, bool)
}

// New creates a new http.Handler. You must pass it a Handler.
func New(h *Handler) http.Handler {
	//Setting up logger
	logOpts := &logger.PrettyHandlerOptions{
		Level:    slog.LevelDebug, // log level you want
		Colorize: true,            // true or false
	}

	logHandler := logger.NewPrettyHandler(os.Stdout, logOpts)
	logger := slog.New(logHandler)
	slog.SetDefault(logger)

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

	wrapped := authMiddleware(mux, h.auth)
	return optionsMiddleware(wrapped)
}

// authMiddleware enforces that all requests (except POST /auth and OPTIONS)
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

// im looking thru the documentation to see if he specified after permissions for certain methods
// okok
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
