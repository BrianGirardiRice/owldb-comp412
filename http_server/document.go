package http_server

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
)

// This package describes HTTP operations as it relates to Documents in our database, calling
// helper functions from database.Document.

// Handler is a wrapper to hold extra context — in this case, the database.RootDocument of the DB.
// This will make it easier to test and avoids the use of a singleton / global variable for the root.
type Handler struct {
	root *database.RootDocument
}

func NewHandler(root *database.RootDocument) *Handler {
	return &Handler{root: root}
}

// GetAllDocumentsFromCollection fetches all documents in the specified database
func (h *Handler) GetAllDocumentsFromCollection(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 2 || parts[1] == "" {
		http.Error(w, "No child collection specified in path.", http.StatusBadRequest)
		return
	}

	databaseName := parts[1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		http.Error(w, "Database does not exist", http.StatusNotFound)
		return
	}

	// We need to Marshal each document, and then append them all to a list
	// json.RawMessage is basically []byte but doesn't get double encoded
	allDocs := make([]json.RawMessage, 0)
	for _, doc := range db.ListAllInCollection() {
		marshalled, err := doc.MarshalJSON()
		if err != nil {
			slog.Error("GetAllDocuments: error marshaling documents", "error", err)
			http.Error(w, `"internal server error"`, http.StatusInternalServerError)
			return
		}
		allDocs = append(allDocs, marshalled)
	}

	encoded, err := json.Marshal(allDocs)
	if err != nil {
		slog.Error("GetAllDocuments: error marshaling documents", "error", err)
		http.Error(w, `"internal server error"`, http.StatusInternalServerError)
		return
	}

	slog.Info("GetAllDocuments: success")
	w.WriteHeader(http.StatusOK)
	w.Write(encoded)
}
