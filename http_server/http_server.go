package http_server

import (
	"context"
	"log/slog"
	"net/http"
	"os"

	//"sync"

	"strings"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/logger"
)

type Auth interface {
	Login(w http.ResponseWriter, r *http.Request)
	Logout(w http.ResponseWriter, r *http.Request)
	ValidateToken(token string) (string, bool)
}

func New(auth Auth) http.Handler {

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
	h := NewHandler(root, auth)

	/*// DEBUG for testing
	data := map[string]string{"bob": "yay"}
	marshalled, _ := json.Marshal(data)

	collection := root.CreateDatabaseCollection("a")
	collection.UpsertDocument("b", marshalled)*/

	mux := http.NewServeMux()

	mux.HandleFunc("PUT /v1/{database}", h.CreateDatabase)
	mux.HandleFunc("GET /v1/{database}/", h.GetAllDocumentsFromCollection)
	mux.HandleFunc("PUT /v1/{database}/{documentPath}", h.UploadDocument)
	mux.HandleFunc("GET /v1/{database}/{documentPath}", h.GetDocument)
	mux.HandleFunc("POST /auth", h.auth.Login)
	mux.HandleFunc("DELETE /auth", h.auth.Logout)

	wrapped := authMiddleware(mux, auth)
	return optionsMiddleware(wrapped)
}

// authMiddleware enforces that all requests (except POST /auth and OPTIONS)
func authMiddleware(next http.Handler, authImpl Auth) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
		ctx := context.WithValue(r.Context(), userContextKey{}, username)
		r = r.WithContext(ctx)
		next.ServeHTTP(w, r)
	})
}

// typed context key for username
type userContextKey struct{}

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
