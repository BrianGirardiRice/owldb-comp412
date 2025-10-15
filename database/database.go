package database

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/jsondata"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// IndexFactory creates new index instances for the database package.
// This enables dependency injection - the concrete index implementation
// is provided by the caller, main, rather than hardcoded here.
type IndexFactory interface {
	NewDocumentIndex() DBIndex[string, *Document]
	NewCollectionIndex() DBIndex[string, *Collection]
}


// Get handles GET requests for a specific path "GET /v1/{database}/{path...}".
// Returns 200 (OK) with the requested document or all documents in
// the requested collection or database.
//
// Returns 400 (Bad Request) if the path is malformed, and 404 (Not Found) if
// the database/document/collection doesn't exist
func (rd *RootDocument) Get(w http.ResponseWriter, r *http.Request, username string) {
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
	db, ok := rd.GetChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Database does not exist", "requested_path", strings.Join(parts[:2], "/"))
		http.Error(w, "Database not found: "+databaseName, http.StatusNotFound)
		return
	}

	file, err := TraversePath(db, parts[2:])
	if err != nil {
		slog.Error("TraversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}

	mode := r.URL.Query().Get("mode")
	if mode == "subscribe" {
		subscriptionPath := "/" + strings.Join(parts[1:], "/")
		
		slog.Info("Setting up subscription", 
			"subscription_path", subscriptionPath,
			"url_path", path,
			"parts", parts)

		SubscribeHandler(w, r, file, subscriptionPath)
		return 
	}

	collection, isCollection := file.(*Collection)
	document, isDocument := file.(*Document)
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
		http.Error(w, "Error: path does not lead to a valid document or collection.", http.StatusBadRequest)
		return
	}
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
func (rd *RootDocument) Post(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Content-Type", "application/json")

	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	path_len := len(parts)
	if path_len < 2 || parts[1] == "" {
		slog.Error("Insufficient path length for PUT", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "No database name specified in path.", http.StatusBadRequest)
		return
	}
	databaseName := parts[1]
	db, ok := rd.GetChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Containing collection/document does not exist", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "containing collection/document does not exist", http.StatusNotFound)
		return
	}

	var pathPartsToParent []string
	if path_len == 2 {
		pathPartsToParent = make([]string, 0)
	} else {
		pathPartsToParent = parts[2:]
	}
	parent, err := TraversePath(db, pathPartsToParent)
	if err != nil {
		slog.Error("TraversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}
	parentCollection, isCollection := parent.(*Collection)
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
		_, exists := parentCollection.GetChildByName(randName)
		if !exists {
			fileName = randName
			break
		}

	}

	rd.uploadHandler(w, r, parent, fileName, databaseName, trimmed_path, username, schema)
}

// Put handles PUT requests to upload a document or collection "PUT /v1/{database}/{path...}".
// Returns 201 (Created) if a new document/collection is created,
// 200 (OK) if an existing document is replaced.
//
// Returns 400 (Bad Request) if the path is malformed or operation is invalid,
// 404 (Not Found) if the parent database/collection does not exist,
// 412 (Precondition Failed) if "mode=nooverwrite" is set and the document exists,
// and 500 (Internal Server Error) for unexpected errors.
func (rd *RootDocument) Put(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.Split(trimmed, "/")

	if len(parts) == 2 && parts[0] == "v1" {
		rd.CreateDatabase(w, r, username)
	} else if len(parts) > 2 && parts[0] == "v1" {
		rd.PutPath(w, r, username, schema)
	} else {
		slog.Error("Malformed path", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "Malformed path", http.StatusBadRequest)
	}
}

// CreateDatabase handles PUT requests to create a new top-level database
// "PUT /v1/{database}". Returns 201 (Created) with the URI of the newly
// created database.
//
// Returns 400 (Bad Request) if the database name is missing or if a database
// with the same name already exists, and 500 (Internal Server Error) for
// unexpected errors.
func (rd *RootDocument) CreateDatabase(w http.ResponseWriter, r *http.Request, username string) {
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
	if _, exists := rd.GetChildCollectionByName(databaseName); exists {
		slog.Error("CreateDatabase failed: Database already exists", "requested_path", strings.Join(parts[:2], "/"))
		http.Error(w, "unable to create database "+databaseName+": exists", http.StatusBadRequest)
		return
	}

	rd.CreateDatabaseCollection(databaseName)

	response, err := json.Marshal(map[string]string{"uri": "/v1/" + databaseName})
	if err != nil {
		slog.Error("JSON marshaling failed", "database", databaseName, "error", err)
		http.Error(w, "Internal error.", http.StatusInternalServerError)
	}
	w.WriteHeader(http.StatusCreated)
	w.Write(response)
}

// Uploads a new collection or document to the specified database at the specified path
func (rd *RootDocument) PutPath(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) {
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
	db, ok := rd.GetChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Containing collection/document does not exist", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "containing collection/document does not exist", http.StatusNotFound)
		return
	}

	pathPartsToParent := parts[2 : path_len-1]
	parent, err := TraversePath(db, pathPartsToParent)
	if err != nil {
		slog.Error("TraversePath failed", "requested_path", strings.Join(parts, "/"), "error", err)
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}
	rd.uploadHandler(w, r, parent, fileName, databaseName, trimmed_path, username, schema)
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
func (rd *RootDocument) uploadHandler(w http.ResponseWriter, r *http.Request, parent interface{}, fileName string, databaseName string, trimmed_path string, username string, schema *jsonschema.Schema) {
	collection, isCollection := parent.(*Collection)
	document, isDocument := parent.(*Document)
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

		// Per the requirements, unmarshal the data into JSONValue to validate it.
		var docValue jsondata.JSONValue
		if err := json.Unmarshal(bytes, &docValue); err != nil {
			slog.Error("failed to unmarshal document for validation", "error", err)
			http.Error(w, `{"error": "invalid JSON format"}`, http.StatusBadRequest)
			return
		}

		//CHOOSE BETWEEN ONE OF THESE TWO

		// Validate the document against the provided schema (only if schema is not nil).
		if schema != nil {
			if err := docValue.Validate(schema); err != nil {
				slog.Error("document failed schema validation", "error", err)
				validationErr := fmt.Sprintf(`{"error": "document failed validation: %s"}`, err)
				http.Error(w, validationErr, http.StatusBadRequest)
				return
			}
		}
		// Validate the document against the provided schema.
		// if err := docValue.Validate(schema); err != nil {
		// 	slog.Error("document failed schema validation", "error", err)
		// 	validationErr := fmt.Sprintf(`{"error": "document failed validation: %s"}`, err)
		// 	http.Error(w, validationErr, http.StatusBadRequest)
		// 	return
		// }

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

		fullDocPath := "/" + databaseName + document.GetPath()
		slog.Info("Broadcasting document update", "path", fullDocPath)
		BroadcastUpdate(fullDocPath, document)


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

		fullDocPath := "/" + databaseName + document.GetPath()
		slog.Info("Broadcasting document update", "path", fullDocPath)
		BroadcastUpdate(fullDocPath, document)

	} else {
		slog.Error("Delete path does not lead to valid document or collection", "trimmed_path", trimmed_path)
		http.Error(w, "Error: path does not lead to a valid document or collection.", http.StatusBadRequest)
		return
	}
}

// NEED TO IMPLEMENT
func (rd *RootDocument) Patch(w http.ResponseWriter, r *http.Request, username string) {
	w.Write([]byte("RootDocument Patch called for user: " + username))
}

// Delete handles DELETE requests to remove a specific document or collection "DELETE /v1/{database}/{path...}".
// Returns 204 (No Content) if the deletion is successful.
//
// Returns 400 (Bad Request) if the path is malformed,
// 404 (Not Found) if the target document/collection does not exist,
// and 500 (Internal Server Error) for unexpected errors.
func (rd *RootDocument) Delete(w http.ResponseWriter, r *http.Request, username string) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.Split(trimmed, "/")

	if len(parts) == 2 && parts[0] == "v1" {
		rd.DeleteDatabase(w, r, username)
	} else if len(parts) > 2 && parts[0] == "v1" {
		rd.DeletePath(w, r, username)
	} else {
		slog.Error("Malformed path", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "Malformed path", http.StatusBadRequest)
	}
}

// DeleteDatabase handles DELETE requests to remove a top-level database "DELETE /v1/{database}".
// Returns 204 (No Content) if deletion is successful.
//
// Returns 400 (Bad Request) if the database does not exist, and 500 (Internal Server Error)
// for unexpected errors.
func (rd *RootDocument) DeleteDatabase(w http.ResponseWriter, r *http.Request, username string) {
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
	if _, exists := rd.GetChildCollectionByName(databaseName); !exists {
		slog.Error("Database does not exist", "requested_path", strings.Join(parts[:2], "/"))
		http.Error(w, "unable to delete database "+databaseName+": does not exist", http.StatusBadRequest)
		return
	}

	rd.DeleteDatabaseCollection(databaseName)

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

func (rd *RootDocument) DeletePath(w http.ResponseWriter, r *http.Request, username string) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	
	slog.Info("DeletePath called", "url_path", path, "trimmed", trimmed_path, "parts", parts)
	
	if len(parts) < 3 {
		slog.Error("Insufficient path length for DELETE", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "No document path specified in URL.", http.StatusBadRequest)
		return
	}
	databaseName := parts[1]
	db, ok := rd.GetChildCollectionByName(databaseName)
	if !ok {
		slog.Error("Containing collection/document does not exist", "requested_path", strings.Join(parts, "/"))
		http.Error(w, "containing collection/document does not exist", http.StatusNotFound)
		return
	}

	parentPathParts := parts[2 : len(parts)-1]
	parent, err := TraversePath(db, parentPathParts)
	if err != nil {
		parentPath := strings.Join(parentPathParts, "/")
		slog.Error("TraversePath failed", "requested_path", parentPath, "error", err)
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}

	childName := parts[len(parts)-1]
	collection, isCollection := parent.(*Collection)
	document, isDocument := parent.(*Document)
	
	if isCollection {
		// Parent is a Collection. Deleting Document
		
		// Check if document exists before trying to delete
		_, exists := collection.GetChildByName(childName)
		if !exists {
			slog.Warn("DeleteDocument: document not found", "document", childName)
			http.Error(w, "Document not found: "+childName, http.StatusNotFound)
			return
		}
		
		// Construct the full path for broadcast
		// The subscription path should match what was used in SubscribeHandler
		fullDocPath := "/" + strings.Join(parts[1:], "/")
		
		slog.Info("Broadcasting document delete", 
			"full_path", fullDocPath, 
			"database", databaseName, 
			"parts", parts,
			"childName", childName)
		
		// Check if there are any subscribers before broadcasting
		subscribersMtx.Lock()
		subCount := len(docSubscribers[fullDocPath])
		collectionPath := getParentPath(fullDocPath)
		collSubCount := len(collectionSubscribers[collectionPath])
		slog.Info("Subscriber counts before delete", 
			"docPath", fullDocPath,
			"docSubs", subCount,
			"collectionPath", collectionPath,
			"collectionSubs", collSubCount)
		subscribersMtx.Unlock()
		
		// Broadcast before deleting
		BroadcastDelete(fullDocPath)
		
		deleted, err := collection.DeleteDocument(childName)
		if err != nil {
			slog.Error("DeleteDocument: internal error", "error", err, "document", childName)
			http.Error(w, "Internal error: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if !deleted {
			slog.Warn("DeleteDocument: document not found after check", "document", childName)
			http.Error(w, "Document not found: "+childName, http.StatusNotFound)
			return
		}
		
	} else if isDocument {
		// Parent is a Document. Deleting Collection
		
		// Check if collection exists before trying to delete
		_, exists := document.GetChildCollectionByName(childName)
		if !exists {
			slog.Warn("DeleteCollection: collection not found", "collection", childName)
			http.Error(w, "Collection not found: "+childName, http.StatusNotFound)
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
		subscribersMtx.Lock()
		subCount := len(collectionSubscribers[fullCollPath])
		slog.Info("Subscriber counts before delete",
			"collectionPath", fullCollPath,
			"collectionSubs", subCount)
		subscribersMtx.Unlock()
		
		// Broadcast before deleting
		BroadcastCollectionDelete(fullCollPath)
		deleted, err := document.DeleteCollection(childName)
		if err != nil {
			slog.Error("DeleteCollection: internal error", "error", err, "collection", childName)
			http.Error(w, "Internal error: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if !deleted {
			slog.Warn("DeleteCollection: collection not found after check", "collection", childName)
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

// generateToken creates a cryptographically secure random string of n bytes,
// encoded in URL-safe base64 form. Used here for assigning document names.
//
// Returns the token string and an error if generation fails. If n <= 0, defaults to 32 bytes.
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
