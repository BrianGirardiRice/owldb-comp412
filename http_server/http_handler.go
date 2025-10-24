package http_server

import (
	"net/http"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Handler routes HTTP requests for CRUD operations on a database, applying
// JSON schema validation and authentication.
type Handler struct {
	db     IDatabase          // The database instance to operate on, implementing IDatabase
	schema *jsonschema.Schema // JSON schema used to validate request bodies
	auth   IAuth              // Authentication provider to verify users/bearer tokens
}

// IDatabase defines the basic CRUD interface that a database implementation
// must satisfy for the HTTP handlers to interact with it.
type IDatabase interface {
	Get(w http.ResponseWriter, r *http.Request, username string)                              //Generic GET route implemented by a concrete database
	Post(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema)  //Generic POST route implemented by a concrete database
	Put(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema)   //Generic PUT route implemented by a concrete database
	Patch(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema) //Generic PATCH route implemented by a concrete database
	Delete(w http.ResponseWriter, r *http.Request, username string)                           //Generic DELETE route implemented by a concrete database
}

// NewHandler creates a new Handler bound to the provided IDatabase, schema,
// and authentication manager. This should be called once per HTTP server instance.
func NewHandler(db IDatabase, schema *jsonschema.Schema, auth IAuth) *Handler {
	return &Handler{db: db, schema: schema, auth: auth}
}

// Get handles GET requests for a specific path
// "GET /v1/{database}/{path...}".

// Returns 200 (OK) with the requested document or all documents in
// the requested collection or database.
//
// Returns 400 (Bad Request) if the path is malformed, and 404 (Not Found) if
// the database/document/collection doesn't exist
func (h *Handler) Get(w http.ResponseWriter, r *http.Request, username string) {
	h.db.Get(w, r, username)
}

// Put handles PUT requests to upload a document or collection
// "PUT /v1/{database}/{path...}".
//
// Returns 201 (Created) if a new document/collection is created,
// 200 (OK) if an existing document is replaced.
//
// Returns 400 (Bad Request) if the path is malformed or operation is invalid,
// 404 (Not Found) if the parent database/collection does not exist,
// 412 (Precondition Failed) if "mode=nooverwrite" is set and the document exists,
// and 500 (Internal Server Error) for unexpected errors.
func (h *Handler) Put(w http.ResponseWriter, r *http.Request, username string) {
	h.db.Put(w, r, username, h.schema)
}

// Patch handles PATCH requests to apply partial modifications to a document.
// "PATCH /v1/{database}/{path...}".
//
// Returns 200 (OK) with "patchFailed: false" in the body if the patch was applied
// successfully, and 200 (OK) with "patchFailed: true" in the body if patch
// operations cannot be applied due to document validation errors or missing target
// document.
//
// Returns 400 (Bad Request) if the path is malformed, the parent is invalid,
// or the patch operations are malformed. Returns 404 (Not Found) if the database,
// collection, or document does not exist.
func (h *Handler) Patch(w http.ResponseWriter, r *http.Request, username string) {
	h.db.Patch(w, r, username, h.schema)
}

// Post handles POST requests to create a new document with a random name
// "POST /v1/{database}/{path...}".
//
// Returns 201 (Created) with the URI of the newly created document.
//
// Returns 400 (Bad Request) if the path is invalid or points to a document,
// 404 (Not Found) if the parent collection does not exist, and 500 (Internal Server Error)
// if random name generation or upload fails.

// Post handles POST requests to create a new document with a random name
// "POST /v1/{database}/{path...}".
// Returns 201 (Created) with the URI of the newly created document.
//
// Returns 400 (Bad Request) if the path is invalid or points to a document,
// 404 (Not Found) if the parent collection does not exist,
// and 500 (Internal Server Error) for unexpected errors.
func (h *Handler) Post(w http.ResponseWriter, r *http.Request, username string) {
	h.db.Post(w, r, username, h.schema)
}

// Delete handles DELETE requests to remove a specific document or collection "DELETE /v1/{database}/{path...}".
// Returns 204 (No Content) if the deletion is successful.
//
// Returns 400 (Bad Request) if the path is malformed,
// 404 (Not Found) if the target document/collection does not exist,
// and 500 (Internal Server Error) for unexpected errors.
func (h *Handler) Delete(w http.ResponseWriter, r *http.Request, username string) {
	h.db.Delete(w, r, username)
}
