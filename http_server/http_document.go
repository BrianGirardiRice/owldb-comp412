package http_server

import (
	"encoding/json"
	"fmt"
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

	doc, err := database.TraversePath(db, parts[2:])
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
func (h *Handler) Upload(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 {
		http.Error(w, "No document/collection path specified in URL.", http.StatusBadRequest)
		return
	}

	databaseName := parts[1]
	path_len := len(parts)
	fileName := parts[path_len-1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		http.Error(w, "containing collection/document does not exist", http.StatusNotFound)
		return
	}

	pathPartsToParent := parts[2 : path_len-1]
	parent, err := database.TraversePath(db, pathPartsToParent)
	if err != nil {
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}
	collection, isCollection := parent.(*database.Collection)
	document, isDocument := parent.(*database.Document)
	if isCollection {
		// Parent is a Collection. Uploading Docmeunt
		bytes, err := io.ReadAll(r.Body)
		if err != nil {
			// handle error
			return
		}
		document, replaced := collection.UpsertDocument(fileName, bytes)
		response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName + document.GetPath()})
		if replaced {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusCreated)
		}
		w.Write(response)
		if err != nil {
			http.Error(w, "Internal error.", http.StatusInternalServerError)
		}

	} else if isDocument {
		// Parent is a Document. Uploading collection.
		collection, replaced := document.UpsertCollection(fileName)
		response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName + collection.GetPath()})
		if replaced {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusCreated)
		}
		w.Write(response)
		if err != nil {
			http.Error(w, "Internal error.", http.StatusInternalServerError)
		}
	} else {
		http.Error(w, "Error: path does not lead to a valid document or collection.", http.StatusBadRequest)
		return
	}

	// TODO: We're going to want to check this against the schema
	// Upsert our document into the collection!
}

// Uploads a new collection to the specified database at the specified path
// func (h *Handler) UploadCollection(w http.ResponseWriter, r *http.Request) {
// 	w.Header().Set("Access-Control-Allow-Origin", "*")
// 	w.Header().Set("Content-Type", "application/json")

// 	path := r.URL.Path
// 	trimmed_path := strings.Trim(path, "/")
// 	parts := strings.Split(trimmed_path, "/")
// 	if len(parts) < 3 {
// 		http.Error(w, "No document path specified in URL.", http.StatusBadRequest)
// 		return
// 	}

// 	databaseName := parts[1]
// 	path_len := len(parts)
// 	collectionName := parts[path_len-1]
// 	db, ok := h.root.GetChildCollectionByName(databaseName)
// 	if !ok {
// 		http.Error(w, "containing collection/document does not exist", http.StatusNotFound)
// 		return
// 	}

// 	pathPartsToDocument := parts[2 : path_len-1]
// 	//var collection *database.Collection
// 	documentPath := strings.Join(pathPartsToDocument, "/")
// 	doc, err := database.TraversePath(db, documentPath)
// 	if err != nil {
// 		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
// 		return
// 	}
// 	document, ok := doc.(*database.Document)
// 	if !ok {
// 		http.Error(w, "Error: path does not lead to a valid collection.", http.StatusBadRequest)
// 		return
// 	}

// 	// bytes, err := io.ReadAll(r.Body)
// 	// if err != nil {
// 	// 	// handle error
// 	// 	return
// 	// }
// 	collection, replaced := document.UpsertCollection(collectionName)

// 	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName + collection.GetPath()})
// 	if err != nil {
// 		http.Error(w, "Internal error.", http.StatusInternalServerError)
// 	}
// 	if replaced {
// 		w.WriteHeader(http.StatusOK)
// 	} else {
// 		w.WriteHeader(http.StatusCreated)
// 	}
// 	w.Write(response)
// }

func (h *Handler) DeleteDocument(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 {
		http.Error(w, "No document path specified in URL.", http.StatusBadRequest)
		return
	}
	databaseName := parts[1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		http.Error(w, "containing collection/document does not exist", http.StatusNotFound)
		return
	}

	parentPathParts := parts[2 : len(parts)-1]
	coll, err := database.TraversePath(db, parentPathParts)
	if err != nil {
		collectionPath := strings.Join(parentPathParts, "/")
		slog.Error("TraversePath failed", "requested_path", collectionPath, "error", err)
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}

	collection, ok := coll.(*database.Collection)
	if !ok {
		collectionPath := strings.Join(parentPathParts, "/")
		slog.Error("Type assertion to *Collection failed", "requested_path", collectionPath, "actual_type", fmt.Sprintf("%T", coll))
		http.Error(w, "Error: path does not lead to a valid parent collection.", http.StatusBadRequest)
		return
	}

	documentName := parts[len(parts)-1]
	deleted, err := collection.DeleteDocument(documentName)
	if err != nil {
		slog.Error("DeleteDocument: internal error", "error", err, "document", documentName)
		http.Error(w, "Internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if !deleted {
		slog.Warn("DeleteDocument: document not found", "document", documentName)
		http.Error(w, "Document not found: "+documentName, http.StatusNotFound)
		return
	}

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName})
	if err != nil {
		slog.Error("JSON marshaling failed", "database", databaseName, "error", err)
		http.Error(w, "Internal error.", http.StatusInternalServerError)
		return
	}
	slog.Info("DeleteDocument: success")
	w.WriteHeader(http.StatusCreated)
	w.Write(response)
}

func (h *Handler) DeleteCollection(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 {
		http.Error(w, "No collection path specified in URL.", http.StatusBadRequest)
		return
	}
	databaseName := parts[1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		http.Error(w, "containing collection/document does not exist", http.StatusNotFound)
		return
	}

	parentPathParts := parts[2 : len(parts)-1]
	doc, err := database.TraversePath(db, parentPathParts)
	if err != nil {
		parentPath := strings.Join(parentPathParts, "/")
		slog.Error("TraversePath failed", "requested_path", parentPath, "error", err)
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}

	document, ok := doc.(*database.Document)
	if !ok {
		parentPath := strings.Join(parentPathParts, "/")
		slog.Error("Type assertion to *Document failed", "requested_path", parentPath, "actual_type", fmt.Sprintf("%T", doc))
		http.Error(w, "Error: path does not lead to a valid parent document.", http.StatusBadRequest)
		return
	}

	collectionName := parts[len(parts)-1]
	deleted, err := document.DeleteCollection(collectionName)
	if err != nil {
		slog.Error("DeleteCollection: internal error", "error", err, "document", collectionName)
		http.Error(w, "Internal error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	if !deleted {
		slog.Warn("DeleteCollection: document not found", "document", collectionName)
		http.Error(w, "Document not found: "+collectionName, http.StatusNotFound)
		return
	}

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName})
	if err != nil {
		slog.Error("JSON marshaling failed", "database", databaseName, "error", err)
		http.Error(w, "Internal error.", http.StatusInternalServerError)
		return
	}
	slog.Info("DeleteCollection: success")
	w.WriteHeader(http.StatusCreated)
	w.Write(response)
}
