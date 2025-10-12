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

// Handler routes HTTP requests to operations on the document database.
// It holds references to the root document, a JSON schema for validation,
// and an authentication manager. This makes it easier to test and avoids
// the use of a singleton / global variable for the root.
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

// Get handles GET requests for a specific path "GET /v1/{database}/{path...}".
// Returns 200 (OK) with the requested document or all documents in
// the requested collection or database.
//
// Returns 400 (Bad Request) if the path is malformed, and 404 (Not Found) if
// the database/document/collection doesn't exist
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

// CreateDatabase handles PUT requests to create a new top-level database
// "PUT /v1/{database}". Returns 201 (Created) with the URI of the newly
// created database.
//
// Returns 400 (Bad Request) if the database name is missing or if a database
// with the same name already exists, and 500 (Internal Server Error) for
// unexpected errors.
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

// DeleteDatabase handles DELETE requests to remove a top-level database "DELETE /v1/{database}".
// Returns 204 (No Content) if deletion is successful.
//
// Returns 400 (Bad Request) if the database does not exist, and 500 (Internal Server Error)
// for unexpected errors.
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

// Put handles PUT requests to upload a document or collection "PUT /v1/{database}/{path...}".
// Returns 201 (Created) if a new document/collection is created,
// 200 (OK) if an existing document is replaced.
//
// Returns 400 (Bad Request) if the path is malformed or operation is invalid,
// 404 (Not Found) if the parent database/collection does not exist,
// 412 (Precondition Failed) if "mode=nooverwrite" is set and the document exists,
// and 500 (Internal Server Error) for unexpected errors.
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
		slog.Error("TraversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}
	h.uploadHandler(w, r, parent, fileName, databaseName, trimmed_path)
}

// Post handles POST requests to create a new document with a random name
// "POST /v1/{database}/{path...}".
// POST generates a random 32-byte name for the new document. Names are
// re-randomized until a unique name is generated.
// Returns 201 (Created) with the URI of the newly created document.
//
// Returns 400 (Bad Request) if the path is invalid or points to a document,
// 404 (Not Found) if the parent collection does not exist, and 500 (Internal Server Error)
// if random name generation or upload fails.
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

// uploadHandler performs the actual upload of a document or collection.
// This is an internal helper called by PUT and POST handlers.
// parent must be either *database.Collection (to upload a document) or *database.Document
// (to create a nested collection). Writes HTTP responses directly.
//
// Returns 201 (Created) for new resources, 200 (OK) if an existing document
// is replaced,
//
// Returns 400 (Bad Request) if the path is malformed or operation is invalid,
// 404 (Not Found) if the parent database/collection does not exist,
// 412 (Precondition Failed) if "mode=nooverwrite" is set and the document exists,
// and 500 (Internal Server Error) for unexpected errors.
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
			http.Error(w, "Internal error.", http.StatusInternalServerError)
		}
	} else {
		http.Error(w, "Error: path does not lead to a valid document or collection.", http.StatusBadRequest)
		return
	}
}

// Delete handles DELETE requests to remove a specific document or collection "DELETE /v1/{database}/{path...}".
// Returns 204 (No Content) if the deletion is successful.
//
// Returns 400 (Bad Request) if the path is malformed,
// 404 (Not Found) if the target document/collection does not exist,
// and 500 (Internal Server Error) for unexpected errors.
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

// generateToken creates a cryptographically secure random string of n bytes,
// encoded in URL-safe base64 form. Used here for assigning document names.
//
// Returns the token string and an error if generation fails. If n <= 0, defaults to 32 bytes.
func generateToken(n int) (string, error) {
	if n <= 0 {
		n = 32
	}
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}
