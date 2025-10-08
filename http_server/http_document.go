package http_server

import (
	"crypto/rand"
	"encoding/base64"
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
func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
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
		http.Error(w, "Database not found: "+databaseName, http.StatusNotFound)
		return
	}

	file, err := database.TraversePath(db, parts[2:])
	if err != nil {
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}

	collection, isCollection := file.(*database.Collection)
	document, isDocument := file.(*database.Document)
	if isCollection {
		// Getting All Documents in Collection
		// We need to Marshal each document, and then append them all to a list
		// json.RawMessage is basically []byte but doesn't get double encoded
		// TODO: Let's make this of type JSONValue instead ?
		allDocs := make([]json.RawMessage, 0)
		for _, doc := range collection.ListAllInCollection() {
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
	} else if isDocument {
		// Getting document
		marshalled, err := json.Marshal(document)
		if err != nil {
			http.Error(w, "Error marshalling document: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write(marshalled)
		w.Header().Set("Content-Type", "application/json")
	} else {
		http.Error(w, "Error: path does not lead to a valid document or collection.", http.StatusBadRequest)
		return
	}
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
}

// Perminintly deletes a base level database
func (h *Handler) DeleteDatabase(w http.ResponseWriter, r *http.Request) {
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

	//If database doesn't exists, throw error
	if _, exists := h.root.GetChildCollectionByName(databaseName); !exists {
		http.Error(w, "unable to delete database "+databaseName+": does not exist", http.StatusBadRequest)
		return
	}

	h.root.DeleteDatabaseCollection(databaseName)

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName})
	if err != nil {
		http.Error(w, "Internal error.", http.StatusInternalServerError)
	}
	w.WriteHeader(http.StatusNoContent)
	w.Write(response)

	//Unsure if we should return a message or not
	w.Write([]byte(`{"message": "Database deleted successfully."}`))
}

// Uploads a new collection or document to the specified database at the specified path
func (h *Handler) Put(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 {
		http.Error(w, "No document/collection path specified in URL.", http.StatusBadRequest)
		return
	}

	path_len := len(parts)
	fileName := parts[path_len-1]
	databaseName := parts[1]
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
	h.uploadHandler(w, r, parent, fileName, databaseName, trimmed_path)
}

func (h *Handler) Post(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	path_len := len(parts)
	if path_len < 2 || parts[1] == "" {
		http.Error(w, "No database name specified in path.", http.StatusBadRequest)
		return
	}
	databaseName := parts[1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		http.Error(w, "containing collection/document does not exist", http.StatusNotFound)
		return
	}

	var pathPartsToParent []string
	if path_len == 2 {
		pathPartsToParent = make([]string, 0)
	} else {
		pathPartsToParent = parts[2:]
	}
	parent, err := database.TraversePath(db, pathPartsToParent)
	if err != nil {
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}
	parentCollection, isCollection := parent.(*database.Collection)
	if !isCollection {
		http.Error(w, "Attempting to post document to another document.", http.StatusBadRequest)
		return
	}

	//Generate random name (32 bytes)
	var fileName string
	for {
		randName, err := GenerateToken(32)
		if err != nil {
			http.Error(w, "Error generating name for document", http.StatusInternalServerError)
			slog.Error("Post: error generating document name:")
			return
		}
		_, exists := parentCollection.GetChildByName(fileName)
		if !exists {
			fileName = randName
			break
		}

	}

	h.uploadHandler(w, r, parent, fileName, databaseName, trimmed_path)
}

func (h *Handler) uploadHandler(w http.ResponseWriter, r *http.Request, parent interface{}, fileName string, databaseName string, trimmed_path string) {
	collection, isCollection := parent.(*database.Collection)
	document, isDocument := parent.(*database.Document)
	if isCollection {
		// Parent is a Collection. Uploading Docmeunt
		mode := r.URL.Query().Get("mode")
		// Check if document already exists with given name
		if mode == "nooverwrite" {
			_, exists := collection.GetChildByName(fileName)
			if exists {
				slog.Error("Error uploading document: No overwrite allowed", "requested_path", trimmed_path, "document_name", fileName)
				http.Error(w, "Document already exists at this path; overwrite not permitted.", http.StatusPreconditionFailed)
				return
			}
		}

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
		_, exists := document.GetChildCollectionByName(fileName)
		if exists {
			slog.Error("Error uploading collection: already exists", "requested_path", trimmed_path, "collection_name", fileName)
			http.Error(w, "Collection already exists at this path.", http.StatusBadRequest)
			return
		}
		collection, _ := document.UpsertCollection(fileName)
		response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName + collection.GetPath()})
		w.WriteHeader(http.StatusCreated)
		w.Write(response)
		if err != nil {
			http.Error(w, "Internal error.", http.StatusInternalServerError)
		}
	} else {
		http.Error(w, "Error: path does not lead to a valid document or collection.", http.StatusBadRequest)
		return
	}
}

func (h *Handler) Delete(w http.ResponseWriter, r *http.Request) {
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
	parent, err := database.TraversePath(db, parentPathParts)
	if err != nil {
		parentPath := strings.Join(parentPathParts, "/")
		slog.Error("TraversePath failed", "requested_path", parentPath, "error", err)
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}

	childName := parts[len(parts)-1]
	collection, isCollection := parent.(*database.Collection)
	document, isDocument := parent.(*database.Document)
	if isCollection {
		// Parent is a Collection. Deleting Documeunt
		deleted, err := collection.DeleteDocument(childName)
		if err != nil {
			slog.Error("DeleteDocument: internal error", "error", err, "document", childName)
			http.Error(w, "Internal error: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if !deleted {
			slog.Warn("DeleteDocument: document not found", "document", childName)
			http.Error(w, "Document not found: "+childName, http.StatusNotFound)
			return
		}
	} else if isDocument {
		//Parent is a Document. Deleting Collection
		deleted, err := document.DeleteCollection(childName)
		if err != nil {
			slog.Error("DeleteCollection: internal error", "error", err, "collection", childName)
			http.Error(w, "Internal error: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if !deleted {
			slog.Warn("DeleteCollection: collection not found", "collection", childName)
			http.Error(w, "Collection not found: "+childName, http.StatusNotFound)
			return
		}
	} else {
		http.Error(w, "Error: path does not lead to a valid document or collection.", http.StatusBadRequest)
		return
	}

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName})
	if err != nil {
		slog.Error("JSON marshaling failed", "database", databaseName, "error", err)
		http.Error(w, "Internal error.", http.StatusInternalServerError)
		return
	}
	//MEETING TODO: Do we want this more specific?
	slog.Info("Delete: success")
	w.WriteHeader(http.StatusNoContent)
	w.Write(response)
}

// Rahul's GenerateToken, generates a URL-safe base64 encoded securely generated random token
func GenerateToken(n int) (string, error) {
	if n <= 0 {
		n = 32
	}
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}
