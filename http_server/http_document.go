package http_server

import (
	"encoding/json"
	"io"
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
	auth Auth
}

func NewHandler(root *database.RootDocument, auth Auth) *Handler {
	return &Handler{root: root, auth: auth}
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
		http.Error(w, "not found", http.StatusNotFound)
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

// Given a path, returns the document at that path from the root node
func (h *Handler) GetDocument(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 {
		http.Error(w, "Tried to traverse empty path.", http.StatusBadRequest)
		return
	}

	databaseName := parts[1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		http.Error(w, "Database not found: "+databaseName, http.StatusNotFound)
		return
	}

	documentPath := strings.Join(parts[2:], "/")
	doc, err := database.TraversePath(db, documentPath)
	if err != nil {
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}

	document, ok := doc.(*database.Document)
	if !ok {
		http.Error(w, "Error: path does not lead to a valid document.", http.StatusBadRequest)
		return
	}

	marshalled, err := json.Marshal(document)
	if err != nil {
		http.Error(w, "Error marshalling document: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(marshalled)
	w.Header().Set("Content-Type", "application/json")
}

// Creates a new database with the name provided in the URL
func (h *Handler) CreateDatabase(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 2 || parts[1] == "" {
		http.Error(w, "No database name specified in path.", http.StatusBadRequest)
		return
	}
	databaseName := parts[1]

	//If database already exists, throw error
	if _, exists := h.root.GetChildCollectionByName(databaseName); exists {
		http.Error(w, "unable to create database "+databaseName+": exists", http.StatusBadRequest)
		return
	}

	h.root.CreateDatabaseCollection(databaseName)

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName})
	if err != nil {
		http.Error(w, "Internal error.", http.StatusInternalServerError)
	}
	w.WriteHeader(http.StatusCreated)
	w.Write(response)

	//Unsure if we should return a message or not
	//w.Write([]byte(`{"message": "Database created successfully."}`))
}

// Uploads a new document to the specified database at the specified path
func (h *Handler) UploadDocument(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 {
		http.Error(w, "No document path specified in URL.", http.StatusBadRequest)
		return
	}

	databaseName := parts[1]
	path_len := len(parts)
	documentName := parts[path_len-1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		http.Error(w, "containing collection/document does not exist", http.StatusNotFound)
		return
	}

	pathPartsToCollection := parts[2 : path_len-1]
	//var collection *database.Collection
	collectionPath := strings.Join(pathPartsToCollection, "/")
	coll, err := database.TraversePath(db, collectionPath)
	if err != nil {
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}
	collection, ok := coll.(*database.Collection)
	if !ok {
		http.Error(w, "Error: path does not lead to a valid collection.", http.StatusBadRequest)
		return
	}

	bytes, err := io.ReadAll(r.Body)
	if err != nil {
		// handle error
		return
	}

	// TODO: We're going to want to check this against the schema
	// Upsert our document into the collection!
	// Extract username from context (set by auth middleware)
	userIface := r.Context().Value(userContextKey{})
	user := ""
	if userIface != nil {
		if us, ok := userIface.(string); ok {
			user = us
		}
	}

	document, replaced := collection.UpsertDocument(documentName, bytes, user)

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName + document.GetPath()})
	if err != nil {
		http.Error(w, "Internal error.", http.StatusInternalServerError)
	}
	if replaced {
		w.WriteHeader(http.StatusOK)
	} else {
		w.WriteHeader(http.StatusCreated)
	}
	w.Write(response)
}
