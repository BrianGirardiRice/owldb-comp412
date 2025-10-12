// Package http_server implements HTTP handlers that interact with the document
// database. It definds endpoints that call helper functions from database to create,
// retrieve, upload, modify, and delete databases, collections, and documents.
package http_server

import (
	"net/http"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Package http_server implements HTTP handlers that interact with the document database.
// It provides functions to create, read, update, and delete databases, collections, and documents.
// It also holds references a JSON schema for validation,
// and an authentication manager.
// This makes it easier to test and avoids the use of a singleton / global variable for the root.
type Handler struct {
	db     IDatabase
	schema *jsonschema.Schema
	auth   IAuth
}

// Package http_server implements an IDatabase interface that must implement the basic CRUD
// operations.
type IDatabase interface {
	Get(w http.ResponseWriter, r *http.Request, username string)
	Post(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema)
	Put(w http.ResponseWriter, r *http.Request, username string, schema *jsonschema.Schema)
	Patch(w http.ResponseWriter, r *http.Request, username string)
	Delete(w http.ResponseWriter, r *http.Request, username string)
}

// NewHandler creates a new Handler bound to the provided root document, schema,
// and authentication manager. This should be called once per HTTP server
// instance.
func NewHandler(db IDatabase, schema *jsonschema.Schema, auth IAuth) *Handler {
	return &Handler{db: db, schema: schema, auth: auth}
}

// TODO
func (h *Handler) Get(w http.ResponseWriter, r *http.Request, username string) {
	h.db.Get(w, r, username)
}

// TODO
func (h *Handler) Put(w http.ResponseWriter, r *http.Request, username string) {
	h.db.Put(w, r, username, h.schema)
}

// TODO
func (h *Handler) Patch(w http.ResponseWriter, r *http.Request, username string) {
	h.db.Patch(w, r, username)
}

// TODO
func (h *Handler) Post(w http.ResponseWriter, r *http.Request, username string) {
	h.db.Post(w, r, username, h.schema)
}

// TODO
func (h *Handler) Delete(w http.ResponseWriter, r *http.Request, username string) {
	h.db.Delete(w, r, username)
}
