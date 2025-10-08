package http_server

import (
	"log/slog"
	"net/http"
	"os"

	//"sync"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/logger"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// New creates a new http.Handler. You must pass it a schema parameter, to which all uploaded JSON
// documents will be validated against.
func New(schema *jsonschema.Schema) http.Handler {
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
	h := NewHandler(root, schema)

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
	//mux.HandleFunc("DELETE /v1/{database}", h.DeleteCollection)
	mux.HandleFunc("DELETE /v1/{database}/{documentPath}", h.DeleteDocument)

	// DEBUG
	return optionsMiddleware(mux)
}

// im looking thru the documentation to see if he specified after permissions for certain methods
// okok
func optionsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions {
			w.Header().Add("Allow", "GET, POST, PUT, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}
