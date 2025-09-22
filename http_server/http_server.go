package http_server

import (
	"encoding/json"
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

	// Initialize root of OwlDB
	root := database.NewRootDocument()
	h := NewHandler(root)

	// DEBUG for testing
	data := map[string]string{"bob": "yay"}
	marshalled, _ := json.Marshal(data)

	collection := root.CreateDatabaseCollection("a")
	collection.UpsertDocument("b", marshalled)

	mux := http.NewServeMux()

	mux.HandleFunc("PUT /v1/{database}", root.CreateDatabase)
	mux.HandleFunc("GET /v1/{database}", h.GetAllDocumentsFromCollection)
	mux.HandleFunc("PUT /v1/{database}/{documentPath}", root.UploadDocument)
	mux.HandleFunc("GET /v1/{database}/{documentName}", root.GetDocument)

	// DEBUG
	return mux
}
