// Package database defines the in-memory data structures and logic for managing
// hierarchical databases composed of collections and documents.
//
// It supports full CRUD operations, path-based traversal, and schema validation
// integration. The package serves as the core data layer for the HTTP server.
//
// It also implements Server-Sent Events (SSE) subscriptions, providing  mechanisms
// to manage real-time subscriptions for documents and collections, allowing clients
// to receive live updates and deletions through persistent HTTP connections.
// Subscriptions are tied to specific resource instances, so recreated resources
// with the same name will not trigger events for existing subscriptions.
package database

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/jsondata"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// indexFactory creates new index instances for the database package.
// This enables dependency injection - the concrete index implementation
// is provided by the caller, main, rather than hardcoded here.
type indexFactory interface {
	NewDocumentIndex() DBIndex[string, *Document]     // Creates an index for documents
	NewCollectionIndex() DBIndex[string, *Collection] // Creates an index for collections
}

// DBIndex defines the interface used by the databsae to manage indexed data.
//
// It is dependency-injected so different index implementations can be used
// without changing database logic.
type DBIndex[K cmp.Ordered, V any] interface {
	// Upsert inserts a new value or updates an existing one atomically.
	// The callback receives the current value (if any) and returns the new
	// value
	Upsert(key K, onUpsert func(key K, currValue V, exists bool) (newValue V, err error)) (updated bool, err error)
	// Remove deletes the value for a key, invoking a callback with the removed
	// value. Returns the removed value, a boolean indicating if a value was
	// removed, and an error.
	Remove(key K, onRemove func(key K, currValue V) (err error)) (removedValue V, removed bool, err error)
	// Find looks up a value by key. Returns the value and whether it was found.
	Find(key K) (foundValue V, found bool)
	// Query returns a sequence of key-value pairs within the range [start, end].
	// Useful for iterating or range queries.
	Query(ctx context.Context, start K, end K) (iter.Seq2[K, V], error)
}

// Get retrieves the document, collection, or database specified by the path.
// It returns the corresponding JSON data or an error if the path is invalid
// or the resource does not exist.
//
// Called by the HTTP handler layer to serve GET requests
func (rd *rootDocument) Get(w http.ResponseWriter, r *http.Request, username string) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 2 || parts[1] == "" {
		slog.Error("Insufficient path length for GET", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"No child collection specified in path.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	databaseName := parts[1]
	db, ok := rd.getChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Database does not exist", "requested_path", strings.Join(parts[:2], "/"))
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"Database not found: " + databaseName + "\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	file, err := traversePath(db, parts[2:])
	if err != nil {
		slog.Error("traversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"Error traversing path: " + err.Error() + "\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	collection, isCollection := file.(*Collection)
	document, isDocument := file.(*Document)

	mode := r.URL.Query().Get("mode")
	if mode == "subscribe" {
		subscriptionPath := "/" + strings.Join(parts[1:], "/")

		slog.Info("Setting up subscription",
			"subscription_path", subscriptionPath,
			"url_path", path,
			"parts", parts)

		rd.subscriptions.subscribeHandler(w, r, file, subscriptionPath, isDocument, isCollection, document, collection)
		return
	}

	interval := r.URL.Query().Get("interval")
	if interval == "" {
		interval = "[,]"
	}

	interval = strings.TrimPrefix(interval, "[")
	interval = strings.TrimSuffix(interval, "]")
	intervalParts := strings.Split(interval, ",")
	if len(intervalParts) != 2 {
		slog.Error("Get: Interval is not well formed", "interval", r.URL.Query().Get("interval"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"Error: Interval is not well formed.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}
	start := intervalParts[0]
	end := intervalParts[1]

	if isCollection {
		// Getting All Documents in Collection
		// We need to Marshal each document, and then append them all to a list
		allDocsJson := make([]json.RawMessage, 0)
		docs, err := collection.queryCollection(start, end)
		if err != nil {
			slog.Error("Get: error listing all docs in collection", "error", err)
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte(`"internal server error"`))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}
		for _, doc := range docs {
			marshalled, err := doc.MarshalJSON()
			if err != nil {
				slog.Error("Get: error marshaling documents", "error", err)
				w.WriteHeader(http.StatusInternalServerError)
				_, err := w.Write([]byte(`"internal server error"`))
				if err != nil {
					slog.Error("Failed to write HTTP error response", "error", err)
				}
				return
			}
			allDocsJson = append(allDocsJson, marshalled)
		}

		response, err := json.Marshal(allDocsJson)
		if err != nil {
			slog.Error("Get: error marshaling documents", "error", err)
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte(`"internal server error"`))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}

		slog.Info("GetCollection: success")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(response); err != nil {
			slog.Error("Failed to write HTTP response body to server", "error", err)
		}
	} else if isDocument {
		if r.URL.Query().Get("interval") != "" {
			slog.Error("Get: Should not specify an interval for GET on a document", "interval", r.URL.Query().Get("interval"))
			w.WriteHeader(http.StatusBadRequest)
			_, err := w.Write([]byte("\"Should not specify an interval for GET on a document\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}

		}
		// Getting document
		response, err := json.Marshal(document)
		if err != nil {
			slog.Error("Get: error marshaling documents", "error", err)
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte("\"Error marshalling document: " + err.Error() + "\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}
		slog.Info("GetDocument: success")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(response); err != nil {
			slog.Error("Failed to write HTTP response body to server", "error", err)
		}
	} else {
		slog.Error("Path does not lead to a valid document or collection", "requested_path", strings.Join(parts, "/"), "error", err)
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"Error: path does not lead to a valid document or collection.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}
}

// Post creates a new document within the specified collection using a random name.
// It validates the input, generates a random identifier, and stores the new
// document.
//
// Generates a random 32-byte name for the new document, re-randomizing until a
// unique name is generated. Returns 201 (Created) with the URI of the newly
// created document.
//
// Called by the HTTP handler layer to serve POST requests
func (rd *rootDocument) Post(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	path_len := len(parts)
	if path_len < 2 || parts[1] == "" {
		slog.Error("Insufficient path length for PUT", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"No database name specified in path.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}
	databaseName := parts[1]
	db, ok := rd.getChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Containing collection/document does not exist", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"containing collection/document does not exist\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	var pathPartsToParent []string
	if path_len == 2 {
		pathPartsToParent = make([]string, 0)
	} else {
		pathPartsToParent = parts[2:]
	}
	parent, err := traversePath(db, pathPartsToParent)
	if err != nil {
		slog.Error("traversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"Error traversing path: " + err.Error() + "\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}
	parentCollection, isCollection := parent.(*Collection)
	if !isCollection {
		slog.Error("Attempting to post document to another document", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"Attempting to post document to another document.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	//Generate random name (32 bytes)
	var fileName string
	for {
		randName, err := genDocName(32)
		if err != nil {
			slog.Error("Post: error generating document name:")
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte("\"Error generating name for document\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}
		_, exists := parentCollection.getChildByName(randName)
		if !exists {
			fileName = randName
			break
		}

	}

	rd.uploadHandler(w, r, parent, fileName, databaseName, trimmed_path, username, schema)
}

// Put uploads a document or collection at the specified path, creating or replacing it as needed.
// It validates the JSON payload and schema before committing the data.
//
// Called by the HTTP handler layer to serve PUT requests.
func (rd *rootDocument) Put(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.Split(trimmed, "/")

	if len(parts) == 2 && parts[0] == "v1" {
		rd.createDatabase(w, r, username)
	} else if len(parts) > 2 && parts[0] == "v1" {
		rd.putPath(w, r, username, schema)
	} else {
		slog.Error("Malformed path", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"Malformed path\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
	}
}

// createDatabase creates a new top-level database with the given name.
// It returns an error if a database with that name already exists.
//
// Called by the HTTP handler layer to serve PUT requests on the database root.
func (rd *rootDocument) createDatabase(w http.ResponseWriter, r *http.Request, username string) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 2 || parts[1] == "" {
		slog.Error("Insufficient path length for PUT", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"No database name specified in path.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}
	databaseName := parts[1]

	//If database already exists, throw error
	if _, exists := rd.getChildCollectionByName(databaseName); exists {
		slog.Error("CreateDatabase failed: Database already exists", "requested_path", strings.Join(parts[:2], "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"unable to create database " + databaseName + ": exists\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	rd.createDatabaseCollection(databaseName)
	slog.Info("Writing location header for database creation")
	uri := "/v1/" + databaseName
	w.Header().Set("Location", uri)

	response, err := json.Marshal(map[string]string{"uri": uri})
	if err != nil {
		slog.Error("JSON marshaling failed", "database", databaseName, "error", err)
		w.WriteHeader(http.StatusInternalServerError)
		_, err := w.Write([]byte("\"Internal error.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
	}

	w.WriteHeader(http.StatusCreated)
	if _, err := w.Write(response); err != nil {
		slog.Error("Failed to write HTTP response body to server", "error", err)
	}
}

// putPath handles writing a new document or collection at the given database path.
// It delegates to uploadHandler for the actual creation or replacement logic.
//
// Called by the HTTP handler layer to serve PUT requests with a nested path.
func (rd *rootDocument) putPath(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 {
		slog.Error("Insufficient path length for PUT", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"No document/collection path specified in URL.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	path_len := len(parts)
	fileName := parts[path_len-1]
	databaseName := parts[1]
	db, ok := rd.getChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Containing collection/document does not exist", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"containing collection/document does not exist\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	pathPartsToParent := parts[2 : path_len-1]
	parent, err := traversePath(db, pathPartsToParent)
	if err != nil {
		slog.Error("traversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"Error traversing path: " + err.Error() + "\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}
	rd.uploadHandler(w, r, parent, fileName, databaseName, trimmed_path, username, schema)
}

// uploadHandler performs the low-level logic of uploading a document or collection.
// It validates JSON, applies schema checks, handles overwrite modes, and updates
// metadata.
//
// Called internally by higher-level Put and Post operations.
func (rd *rootDocument) uploadHandler(w http.ResponseWriter, r *http.Request, parent interface{}, fileName string, databaseName string, trimmed_path string, username string, schema *jsonschema.Schema) {
	collection, isCollection := parent.(*Collection)
	document, isDocument := parent.(*Document)
	if isCollection {
		// Parent is a Collection. Uploading Docmeunt
		mode := r.URL.Query().Get("mode")
		// Check if document already exists with given name
		if mode == "nooverwrite" {
			_, exists := collection.getChildByName(fileName)
			if exists {
				slog.Error("Error uploading document: No overwrite allowed", "requested_path", trimmed_path, "document_name", fileName)
				w.WriteHeader(http.StatusPreconditionFailed)
				_, err := w.Write([]byte("\"Document already exists at this path; overwrite not permitted.\""))
				if err != nil {
					slog.Error("Failed to write HTTP error response", "error", err)
				}
				return
			}
		}

		bytes, err := io.ReadAll(r.Body)
		if err != nil {
			// handle error
			slog.Error("Error reading body", "error", err)
			w.WriteHeader(http.StatusBadRequest)
			_, err := w.Write([]byte("\"Error reading request body.\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}

		// Per the requirements, unmarshal the data into JSONValue to validate it.
		var docValue jsondata.JSONValue
		if err := json.Unmarshal(bytes, &docValue); err != nil {
			slog.Error("failed to unmarshal document for validation", "error", err)
			w.WriteHeader(http.StatusBadRequest)
			_, err := w.Write([]byte(`{"error": "invalid JSON format"}`))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}

		// Validate the document against the provided schema (only if schema is not nil).
		if schema != nil {
			if err := docValue.Validate(schema); err != nil {
				slog.Error("document failed schema validation", "error", err)
				validationErr := fmt.Sprintf(`{"error": "document failed validation: %s"}`, err)
				w.WriteHeader(http.StatusBadRequest)
				_, err := w.Write([]byte(validationErr))
				if err != nil {
					slog.Error("Failed to write HTTP error response", "error", err)
				}
				return
			}
		}

		document, replaced := collection.upsertDocument(fileName, bytes, username)
		slog.Info("Setting Location header")
		fullDocPath := "/" + databaseName + document.getPath()
		uri := "/v1" + fullDocPath
		w.Header().Set("Location", uri)

		response, err := json.Marshal(map[string]string{"uri": uri})
		if err != nil {
			slog.Error("JSON marshaling failed", "database", databaseName, "path", document.getPath(), "error", err)
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte("\"Internal error.\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
		}
		if replaced {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusCreated)
		}
		if _, err := w.Write(response); err != nil {
			slog.Error("Failed to write HTTP response body to server", "error", err)
		}

		slog.Info("Broadcasting document update", "path", fullDocPath)
		rd.subscriptions.broadcastUpdate(fullDocPath, document, collection)

	} else if isDocument {
		// Parent is a Document. Uploading collection.

		collection, err := document.insertCollectionIfNotExists(fileName)
		if err != nil {
			slog.Error("Error uploading collection: already exists", "requested_path", trimmed_path, "collection_name", fileName)
			w.WriteHeader(http.StatusBadRequest)
			_, err := w.Write([]byte("\"Collection already exists at this path.\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}

		slog.Info("Setting Location header")
		uri := "/v1/" + databaseName + collection.getPath()
		w.Header().Set("Location", uri)

		response, err := json.Marshal(map[string]string{"uri": uri})
		if err != nil {
			slog.Error("JSON marshaling failed", "database", databaseName, "path", document.getPath(), "error", err)
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte("\"Internal error.\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
		}
		w.WriteHeader(http.StatusCreated)
		if _, err := w.Write(response); err != nil {
			slog.Error("Failed to write HTTP response body to server", "error", err)
		}

		// Shouldn't broadcast collection creation for a document
		//fullDocPath := "/" + databaseName + document.getPath()
		//slog.Info("Broadcasting document update", "path", fullDocPath)
		//broadcastUpdate(fullDocPath, document)

	} else {
		slog.Error("Delete path does not lead to valid document or collection", "trimmed_path", trimmed_path)
		w.WriteHeader(http.StatusBadRequest)
		_, err :=
			w.Write([]byte("\"Error: path does not lead to a valid document or collection.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}
}

// Patch applies partial modifications to an existing document. It traverses the
// path to locate the target document, parses the patch operations, validates the
// patched document against the schema, applies the changes atomically using the
// collection's index Upsert mechanism, and broadcasts the update.
//
// Called by the HTTP handler to serve PATCH requests.
func (rd *rootDocument) Patch(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")

	// Need at least v1/database/document
	if len(parts) < 3 || parts[1] == "" {
		slog.Error("Insufficient path length for PATCH", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"No document path specified in URL.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	databaseName := parts[1]
	db, ok := rd.getChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Database does not exist", "requested_path", strings.Join(parts[:2], "/"))
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"Database not found: " + databaseName + "\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	// Navigate to the document
	file, err := traversePath(db, parts[2:])
	if err != nil {
		slog.Error("traversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"Error traversing path: " + err.Error() + "\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	// PATCH only works on documents, not collections
	document, isDocument := file.(*Document)
	if !isDocument {
		slog.Error("PATCH can only be applied to documents", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"PATCH can only be applied to documents\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	// Read the patch operations from the request body
	patchData, err := io.ReadAll(r.Body)
	if err != nil {
		slog.Error("Error reading PATCH body", "error", err)
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"Error reading request body.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	// Parse the patch operations
	operations, err := parsePatchOperations(patchData)
	if err != nil {
		slog.Error("Error parsing patch operations", "error", err)
		documentURI := "/v1/" + databaseName + document.getPath()
		response := map[string]interface{}{
			"uri":         documentURI,
			"patchFailed": true,
			"message":     fmt.Sprintf("Invalid patch format: %s", err.Error()),
		}
		responseBytes, _ := json.Marshal(response)
		w.Header().Set("Location", documentURI)
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(responseBytes); err != nil {
			slog.Error("Failed to write HTTP response body to server", "error", err)
		}
		return
	}

	// Get the parent collection
	parentPathParts := parts[2 : len(parts)-1]
	var parentCollection *Collection
	if len(parentPathParts) == 0 {
		parentCollection = db
	} else {
		parent, err := traversePath(db, parentPathParts)
		if err != nil {
			slog.Error("Error finding parent collection", "error", err)
			w.WriteHeader(http.StatusNotFound)
			_, err := w.Write([]byte("\"Parent collection not found\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}
		var ok bool
		parentCollection, ok = parent.(*Collection)
		if !ok {
			slog.Error("Parent is not a collection")
			w.WriteHeader(http.StatusBadRequest)
			_, err := w.Write([]byte("\"Invalid parent type\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}
	}

	// Get the document name
	documentName := parts[len(parts)-1]

	// Apply the actual patch
	updatedDoc, failed := patchDocument(w, parentCollection, documentName, databaseName, operations, schema, username)
	if failed {
		return
	}

	// Broadcast the update
	fullDocPath := "/" + databaseName + updatedDoc.getPath()
	slog.Info("Broadcasting document update after patch", "path", fullDocPath)
	rd.subscriptions.broadcastUpdate(fullDocPath, updatedDoc, parentCollection)
}

// patchDocument applies a set of patch operations to a document atomically. It uses
// the parent collection's index Upsert with an onUpsert callback to ensure
// thread-safe modifications.
//
// Called internally by higher level Patch operations.
//
// Returns the updated document and a boolean indicating if the operation failed.
func patchDocument(w http.ResponseWriter, parentCollection *Collection, documentName string, databaseName string, operations []patchOperation, schema *jsonschema.Schema, username string) (*Document, bool) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	var documentPath string

	// If this is set, do not return a response — we're dealing with it in the handler.
	skipResponse := false

	// Use the index's Upsert with onUpsert callback for atomic modification
	_, err := parentCollection.index.Upsert(documentName, func(key string, currDoc *Document, exists bool) (*Document, error) {
		if !exists {
			slog.Error("patchDocument failed — not found")
			w.WriteHeader(http.StatusNotFound)
			_, err := w.Write([]byte("\"Document not found\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			skipResponse = true
			return nil, fmt.Errorf("patchDocument failed — not found")
		}

		// Capture the document path for response construction
		documentPath = currDoc.getPath()

		// Create a copy of the new doc
		newDoc := *currDoc

		// Get the current document content
		currentDocBytes := newDoc.doc

		// Unmarshal into JSONValue
		var currentDoc jsondata.JSONValue
		if err := json.Unmarshal(currentDocBytes, &currentDoc); err != nil {
			slog.Error("Internal error: could not parse current document.")
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte("\"Could not parse current document\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			skipResponse = true
			return nil, fmt.Errorf("Internal error: could not parse current document.")
		}

		// Apply the patch operations atomically
		patchedDoc, err := applyPatchOperations(currentDoc, operations)
		if err != nil {
			return nil, err
		}

		// Validate the patched document against the provided schema (only if schema is not nil)
		if schema != nil {
			if err := patchedDoc.Validate(schema); err != nil {
				return nil, fmt.Errorf("patched document failed validation: %s", err.Error())
			}
		}

		// Marshal the patched document back to bytes
		patchedBytes, err := json.Marshal(patchedDoc)
		if err != nil {
			slog.Error("Internal error: could not serialize patched document.")
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte("\"Could not serialize patched document\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			skipResponse = true
			return nil, fmt.Errorf("Internal error: could not serialize patched document.")
		}

		// Update the document fields in place
		newDoc.doc = patchedBytes
		newDoc.meta.lastModifiedBy = username
		newDoc.meta.lastModifiedAt = time.Now().UnixMilli()

		return &newDoc, nil
	})

	if !skipResponse {
		// Build response based on result
		documentURI := "/v1/" + databaseName + documentPath
		var response map[string]interface{}
		if err != nil {
			slog.Info("Patch failed", "error", err, "path", documentPath)
			response = map[string]interface{}{
				"uri":         documentURI,
				"patchFailed": true,
				"message":     err.Error(),
			}
		} else {
			response = map[string]interface{}{
				"uri":         documentURI,
				"patchFailed": false,
				"message":     "patch applied",
			}
			slog.Info("Patch applied successfully", "path", documentPath)
		}

		responseBytes, _ := json.Marshal(response)
		w.Header().Set("Location", documentURI)
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(responseBytes); err != nil {
			slog.Error("Failed to write HTTP response body to server", "error", err)
		}

		if err != nil {
			return nil, true
		}
	}

	// Retrieve the updated document for broadcasting
	doc, exists := parentCollection.getChildByName(documentName)
	if !exists {
		slog.Error("Document not found after patch", "name", documentName)
		return nil, true
	}

	return doc, false
}

// Delete removes the specified document or collection from the database.
// It verifies the path, deletes the target, and returns an appropriate status code.
//
// Called by the HTTP handler layer to serve DELETE requests.
func (rd *rootDocument) Delete(w http.ResponseWriter, r *http.Request, username string) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.Split(trimmed, "/")

	if len(parts) == 2 && parts[0] == "v1" {
		rd.deleteDatabase(w, r, username)
	} else if len(parts) > 2 && parts[0] == "v1" {
		rd.deletePath(w, r, username)
	} else {
		slog.Error("Malformed path", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"Malformed path\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
	}
}

// deleteDatabase removes an entire top-level database and all of its contents.
// It returns an error if the database does not exist.
//
// Called by the HTTP handler layer to serve DELETE requests on the database root.
func (rd *rootDocument) deleteDatabase(w http.ResponseWriter, r *http.Request, username string) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 2 || parts[1] == "" {
		slog.Error("Insufficient path length for DELETE", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"No database name specified in path.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}
	databaseName := parts[1]

	//If database doesn't exists, throw error
	if _, exists := rd.getChildCollectionByName(databaseName); !exists {
		slog.Error("Database does not exist", "requested_path", strings.Join(parts[:2], "/"))
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"unable to delete database " + databaseName + ": does not exist\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	rd.deleteDatabaseCollection(databaseName)

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName})
	if err != nil {
		slog.Error("JSON marshaling failed", "database", databaseName, "error", err)
		w.WriteHeader(http.StatusInternalServerError)
		_, err := w.Write([]byte("\"Internal error.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
	}
	slog.Info("Database deleted successfully", "name", databaseName)
	w.WriteHeader(http.StatusNoContent)
	if _, err := w.Write(response); err != nil {
		slog.Error("Failed to write HTTP response body to server", "error", err)
	}
}

// deletePath deletes a document or collection at the specified nested path.
// It verifies the parent database and path validity before removing the target.
//
// Called internally by Delete to handle nested deletions.
func (rd *rootDocument) deletePath(w http.ResponseWriter, r *http.Request, username string) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")

	slog.Info("DeletePath called", "url_path", path, "trimmed", trimmed_path, "parts", parts)

	if len(parts) < 3 {
		slog.Error("Insufficient path length for DELETE", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"No document path specified in URL.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}
	databaseName := parts[1]
	db, ok := rd.getChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Containing collection/document does not exist", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"containing collection/document does not exist\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	parentPathParts := parts[2 : len(parts)-1]
	parent, err := traversePath(db, parentPathParts)
	if err != nil {
		parentPath := strings.Join(parentPathParts, "/")
		slog.Error("traversePath failed", "requested_path", parentPath, "error", err)
		w.WriteHeader(http.StatusNotFound)
		_, err := w.Write([]byte("\"Error traversing path: " + err.Error() + "\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}

	childName := parts[len(parts)-1]
	collection, isCollection := parent.(*Collection)
	document, isDocument := parent.(*Document)

	if isCollection {
		// Parent is a Collection. Deleting Document

		// Check if document exists before trying to delete
		_, exists := collection.getChildByName(childName)
		if !exists {
			slog.Warn("DeleteDocument: document not found", "document", childName)
			w.WriteHeader(http.StatusNotFound)
			_, err := w.Write([]byte("\"Document not found: " + childName + "\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}

		// Construct the full path for broadcast
		// The subscription path should match what was used in subscribeHandler
		fullDocPath := "/" + strings.Join(parts[1:], "/")

		slog.Info("Broadcasting document delete",
			"full_path", fullDocPath,
			"database", databaseName,
			"parts", parts,
			"childName", childName)

		// Check if there are any subscribers before broadcasting
		rd.subscriptions.subscribersMtx.Lock()
		subCount := len(rd.subscriptions.docSubscribers[fullDocPath])
		collectionPath := getParentPath(fullDocPath)
		collSubCount := len(rd.subscriptions.collectionSubscribers[collectionPath])
		slog.Info("Subscriber counts before delete",
			"docPath", fullDocPath,
			"docSubs", subCount,
			"collectionPath", collectionPath,
			"collectionSubs", collSubCount)
		rd.subscriptions.subscribersMtx.Unlock()

		// Broadcast before deleting
		rd.subscriptions.broadcastDelete(fullDocPath, collection)

		deleted, err := collection.deleteDocument(childName)
		if err != nil {
			slog.Error("DeleteDocument: internal error", "error", err, "document", childName)
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte("\"Internal error: " + err.Error() + "\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}
		if !deleted {
			slog.Warn("DeleteDocument: document not found after check", "document", childName)
			w.WriteHeader(http.StatusNotFound)
			_, err := w.Write([]byte("\"Document not found: " + childName + "\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}

	} else if isDocument {
		// Parent is a Document. Deleting Collection
		// Check if collection exists before trying to delete
		coll, exists := document.getChildCollectionByName(childName)
		if !exists {
			slog.Warn("deleteCollection: collection not found", "collection", childName)
			w.WriteHeader(http.StatusNotFound)
			_, err := w.Write([]byte("\"Collection not found: " + childName + "\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}

		// Construct the full path for broadcast
		fullCollPath := "/" + strings.Join(parts[1:], "/")

		slog.Info("Broadcasting collection delete",
			"full_path", fullCollPath,
			"database", databaseName,
			"parts", parts,
			"childName", childName)

		// Check if there are any subscribers before broadcasting
		rd.subscriptions.subscribersMtx.Lock()
		subCount := len(rd.subscriptions.collectionSubscribers[fullCollPath])
		slog.Info("Subscriber counts before delete",
			"collectionPath", fullCollPath,
			"collectionSubs", subCount)
		rd.subscriptions.subscribersMtx.Unlock()

		// IMPORTANT: Broadcast BEFORE deleting so subscribers receive the event
		// Pass the actual collection instance for instance tracking
		rd.subscriptions.broadcastCollectionDelete(fullCollPath, coll)
		deleted, err := document.deleteCollection(childName)
		if err != nil {
			slog.Error("deleteCollection: internal error", "error", err, "collection", childName)
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte("\"Internal error: " + err.Error() + "\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}
		if !deleted {
			slog.Warn("deleteCollection: collection not found after check", "collection", childName)
			w.WriteHeader(http.StatusNotFound)
			_, err := w.Write([]byte("\"Collection not found: " + childName + "\""))
			if err != nil {
				slog.Error("Failed to write HTTP error response", "error", err)
			}
			return
		}

	} else {
		slog.Error("Delete path does not lead to valid document or collection", "requested_path", strings.Join(parts, "/"))
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte("\"Error: path does not lead to a valid document or collection.\""))
		return
	}

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName})
	if err != nil {
		slog.Error("JSON marshaling failed", "database", databaseName, "error", err)
		w.WriteHeader(http.StatusInternalServerError)
		_, err := w.Write([]byte("\"Internal error.\""))
		if err != nil {
			slog.Error("Failed to write HTTP error response", "error", err)
		}
		return
	}
	slog.Info("Deleted file successfully", "path", "/"+strings.Join(parts[1:], "/"))
	w.WriteHeader(http.StatusNoContent)
	if _, err := w.Write(response); err != nil {
		slog.Error("Failed to write HTTP response body to server", "error", err)
	}
}

// genDocName creates a cryptographically secure random string of n bytes,
// encoded in URL-safe base64 form. Used here for assigning document names.
//
// Returns the token string and an error if generation fails. If n <= 0, defaults
// to 32 bytes.
func genDocName(n int) (string, error) {
	if n <= 0 {
		n = 32
	}
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}
