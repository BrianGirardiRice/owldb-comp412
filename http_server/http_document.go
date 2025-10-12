// Package http_server implements HTTP handlers that interact with the document
// database. It definds endpoints that call helper functions from database to create,
// retrieve, upload, modify, and delete databases, collections, and documents.
package http_server

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/jsondata"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Package http_server implements HTTP handlers that interact with the document database.
// It provides functions to create, read, update, and delete databases, collections, and documents.
// This makes it easier to test and avoids the use of a singleton / global variable for the root.
type Handler struct {
	root   *database.RootDocument
	schema *jsonschema.Schema
	auth   Auth
}

// NewHandler creates a new Handler bound to the provided root document, schema,
// and authentication manager. This should be called once per HTTP server
// instance.
func NewHandler(root *database.RootDocument, schema *jsonschema.Schema, auth Auth) *Handler {
	return &Handler{root: root, schema: schema, auth: auth}
}

// Get handles GET requests for a specific path. Depending on the URL, it can
// return a single document or all documents in a nested collection.
func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 2 || parts[1] == "" {
		slog.Error("Insufficient path length for GET", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "No child collection specified in path.", http.StatusBadRequest)
		return
	}

	databaseName := parts[1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Database does not exist", "requested_path", strings.Join(parts[:2], "/"))
		http.Error(w, "Database not found: "+databaseName, http.StatusNotFound)
		return
	}

	file, err := database.TraversePath(db, parts[2:])
	if err != nil {
		slog.Error("TraversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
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
		allDocsJson := make([]json.RawMessage, 0)
		docs, err := collection.ListAllInCollection()
		if err != nil {
			slog.Error("Get: error listing all docs in collection", "error", err)
			http.Error(w, `"internal server error"`, http.StatusInternalServerError)
			return
		}
		for _, doc := range docs {
			marshalled, err := doc.MarshalJSON()
			if err != nil {
				slog.Error("Get: error marshaling documents", "error", err)
				http.Error(w, `"internal server error"`, http.StatusInternalServerError)
				return
			}
			allDocsJson = append(allDocsJson, marshalled)
		}

		encoded, err := json.Marshal(allDocsJson)
		if err != nil {
			slog.Error("Get: error marshaling documents", "error", err)
			http.Error(w, `"internal server error"`, http.StatusInternalServerError)
			return
		}

		slog.Info("Get: success")
		w.WriteHeader(http.StatusOK)
		w.Write(encoded)
	} else if isDocument {
		// Getting document
		marshalled, err := json.Marshal(document)
		if err != nil {
			slog.Error("Get: error marshaling documents", "error", err)
			http.Error(w, "Error marshalling document: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write(marshalled)
		w.Header().Set("Content-Type", "application/json")
	} else {
		slog.Error("Path does not lead to a valid document or collection", "requested_path", strings.Join(parts, "/"), "error", err)
		http.Error(w, "Path does not lead to a valid document or collection.", http.StatusBadRequest)
		return
	}
}

// CreateDatabase handles POST requests to create a new top-level database.
// It fails if a database with the same name already exists.
func (h *Handler) CreateDatabase(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 2 || parts[1] == "" {
		slog.Error("Insufficient path length for PUT", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "No database name specified in path.", http.StatusBadRequest)
		return
	}
	databaseName := parts[1]

	//If database already exists, throw error
	if _, exists := h.root.GetChildCollectionByName(databaseName); exists {
		slog.Error("CreateDatabase failed: Database already exists", "requested_path", strings.Join(parts[:2], "/"))
		http.Error(w, "unable to create database "+databaseName+": exists", http.StatusBadRequest)
		return
	}

	h.root.CreateDatabaseCollection(databaseName)

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName})
	if err != nil {
		slog.Error("JSON marshaling failed", "database", databaseName, "error", err)
		http.Error(w, "Internal error.", http.StatusInternalServerError)
	}
	w.WriteHeader(http.StatusCreated)
	w.Write(response)
}

// DeleteDatabase permanently removes a top-level database and all its contents.
// Returns 400 if the database does not exist.
func (h *Handler) DeleteDatabase(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 2 || parts[1] == "" {
		slog.Error("Insufficient path length for DELETE", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "No database name specified in path.", http.StatusBadRequest)
		return
	}
	databaseName := parts[1]

	//If database doesn't exists, throw error
	if _, exists := h.root.GetChildCollectionByName(databaseName); !exists {
		slog.Error("Database does not exist", "requested_path", strings.Join(parts[:2], "/"))
		http.Error(w, "unable to delete database "+databaseName+": does not exist", http.StatusBadRequest)
		return
	}

	h.root.DeleteDatabaseCollection(databaseName)

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName})
	if err != nil {
		slog.Error("JSON marshaling failed", "database", databaseName, "error", err)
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
		slog.Error("Insufficient path length for PUT", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "No document/collection path specified in URL.", http.StatusBadRequest)
		return
	}

	path_len := len(parts)
	fileName := parts[path_len-1]
	databaseName := parts[1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Database does not exist", "requested_path", strings.Join(parts[:2], "/"))
		http.Error(w, "Database not found: "+databaseName, http.StatusNotFound)
		return
	}

	pathPartsToParent := parts[2 : path_len-1]
	parent, err := database.TraversePath(db, pathPartsToParent)
	if err != nil {
		slog.Error("TraversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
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
		slog.Error("Insufficient path length for POST", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "No database name specified in path.", http.StatusBadRequest)
		return
	}
	databaseName := parts[1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Database does not exist", "requested_path", strings.Join(parts[:2], "/"))
		http.Error(w, "Database not found: "+databaseName, http.StatusNotFound)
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
		slog.Error("TraversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}
	parentCollection, isCollection := parent.(*database.Collection)
	if !isCollection {
		slog.Error("Attempting to post document to another document", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "Attempting to post document to another document.", http.StatusBadRequest)
		return
	}

	//Generate random name (32 bytes)
	var fileName string
	for {
		randName, err := GenerateToken(32)
		if err != nil {
			slog.Error("Post: error generating document name:")
			http.Error(w, "Error generating name for document", http.StatusInternalServerError)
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

		var username string

		token := r.Header.Get("Authorization")
		if strings.HasPrefix(token, "Bearer ") {
			username, _ = h.auth.ValidateToken(strings.TrimPrefix(token, "Bearer "))
		}

		// Per the requirements, unmarshal the data into JSONValue to validate it.
		var docValue jsondata.JSONValue
		if err := json.Unmarshal(bytes, &docValue); err != nil {
			slog.Error("failed to unmarshal document for validation", "error", err)
			http.Error(w, `{"error": "invalid JSON format"}`, http.StatusBadRequest)
			return
		}

		// Validate the document against the provided schema.
		if err := docValue.Validate(h.schema); err != nil {
			slog.Error("document failed schema validation", "error", err)
			validationErr := fmt.Sprintf(`{"error": "document failed validation: %s"}`, err)
			http.Error(w, validationErr, http.StatusBadRequest)
			return
		}

		document, replaced := collection.UpsertDocument(fileName, bytes, username)
		response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName + document.GetPath()})
		if replaced {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusCreated)
		}
		w.Write(response)
		if err != nil {
			slog.Error("JSON marshaling failed", "database", databaseName, "error", err)
			http.Error(w, "Internal error.", http.StatusInternalServerError)
		}

	} else if isDocument {
		// Parent is a Document. Uploading collection.

		collection, err1 := document.InsertCollectionIfNotExists(fileName)
		if err1 != nil {
			slog.Error("Error uploading collection: already exists", "requested_path", trimmed_path, "collection_name", fileName)
			http.Error(w, "Collection already exists at this path.", http.StatusBadRequest)
			return
		}
		response, err2 := json.Marshal(map[string]string{"uri": "/v1/" + databaseName + collection.GetPath()})
		w.WriteHeader(http.StatusCreated)
		w.Write(response)
		if err2 != nil {
			slog.Error("JSON marshaling failed", "database", databaseName, "path", document.GetPath(), "error", err2)
			http.Error(w, "Internal error.", http.StatusInternalServerError)
		}
	} else {
		slog.Error("Upload path does not lead to valid document or collection", "requested_path", trimmed_path)
		http.Error(w, "Path does not lead to a valid document or collection.", http.StatusBadRequest)
		return
	}
}

func (h *Handler) Delete(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 {
		slog.Error("Insufficient path length for DELETE", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "No document path specified in URL.", http.StatusBadRequest)
		return
	}
	databaseName := parts[1]
	db, ok := h.root.GetChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Database does not exist", "requested_path", strings.Join(parts[:2], "/"))
		http.Error(w, "Database not found: "+databaseName, http.StatusNotFound)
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
			slog.Error("DeleteDocument: document not found", "document", childName)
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
			slog.Error("DeleteCollection: collection not found", "collection", childName)
			http.Error(w, "Collection not found: "+childName, http.StatusNotFound)
			return
		}
	} else {
		slog.Error("Delete path does not lead to valid document or collection", "requested_path", strings.Join(parts, "/"))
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
