package http_server

import (
	"encoding/json"
	"net/http"
	"os"
	"log/slog"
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


	collection := database.NewCollection("a")
	doc := database.Document{Path:"a/b", Doc: nil, SchemaData: nil, Meta: nil, Children: make(map[string]*database.Collection)}
	collection.Children["b"] = &doc
	rootDoc := database.RootDocument{Children: map[string]*database.Collection{"a": collection}}
	everythingInCollectionA := rootDoc.Children["a"].ListAllInCollection()
	println(everythingInCollectionA)
	marshalled, _ := json.Marshal(everythingInCollectionA)
	println(marshalled)
	myString := string(marshalled[:])
	println(myString)

	mux := http.NewServeMux()

	mux.HandleFunc("PUT /v1/{database}", rootDoc.CreateDatabase)
	mux.HandleFunc("GET /v1/{database}", rootDoc.GetAllDocuments)
	mux.HandleFunc("PUT /v1/{database}/{documentPath}", rootDoc.UploadDocument)
	mux.HandleFunc("GET /v1/{database}/{documentName}", rootDoc.GetDocument)

	// DEBUG
	return mux
}

