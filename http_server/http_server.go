package http_server

import (
	"log/slog"
	"net/http"
	"os"
	//"sync"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/logger"
)

func New() http.Handler {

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
	h := NewHandler(root)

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

	// DEBUG
	return mux
}
