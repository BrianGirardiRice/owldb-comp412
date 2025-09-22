package database

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	//"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
)

// All types of Documents will embed a BaseDocument's fields
type BaseDocument struct {
	mtx      sync.RWMutex
	children map[string]*Collection
}

func newBaseDocument() BaseDocument {
	return BaseDocument{children: make(map[string]*Collection)}
}

// Returns the child Collection with the specified name from the Document.
func (d *BaseDocument) GetChildCollectionByName(name string) (c *Collection, error bool) {
	d.mtx.RLock()
	defer d.mtx.RUnlock()
	collection, ok := d.children[name]
	return collection, ok
}

type RootDocument struct {
	BaseDocument
}

func NewRootDocument() *RootDocument {
	return &RootDocument{BaseDocument: newBaseDocument()}
}

// CreateDatabaseCollection creates an empty child Collection with the specified name as a top-level database
// on the root.
func (d *RootDocument) CreateDatabaseCollection(name string) *Collection {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	newCollection := newCollection(name)
	d.children[name] = newCollection
	return newCollection
}

type Document struct {
	BaseDocument

	path       string
	doc        []byte                 //Raw JSON bytes
	schemaData map[string]interface{} //Map of schema fields to data
	meta       map[string]string
}

// Document constructor — supply JSON data
func NewDocument(path string, doc []byte) *Document {
	// TODO: We should probably be doing this under the context of an authenticated user,
	//  rather than passing the createdBy as a parameter.
	res := &Document{
		BaseDocument: newBaseDocument(),

		path:       path,
		doc:        doc,
		schemaData: make(map[string]interface{}),
		// TODO: Fill in default metadata
		meta: make(map[string]string),
	}
	return res
}

// Adds one pair of schema field and data
func (d *Document) SetSchemaField(field string, value interface{}) {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	d.schemaData[field] = value
}

func (d *BaseDocument) GetChildByName(name string) (*Collection, bool) {
	d.mtx.RLock()
	defer d.mtx.RUnlock()
	doc, ok := d.children[name]
	return doc, ok
}

// Creates an empty child Collection with the specified name. returns the new Collection.
func (d *Document) CreateChildCollection(name string) *Collection {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	newCollection := newCollection(d.path + "/" + name)
	d.children[name] = newCollection
	return newCollection
}

// Marshals our document into JSON ready to be exported
func (d *Document) MarshalJSON() ([]byte, error) {
	d.mtx.RLock()
	defer d.mtx.RUnlock()

	// d.doc is raw JSON bytes — use json.RawMessage to embed it as JSON
	type exportDoc struct {
		Path string            `json:"path"`
		Doc  json.RawMessage   `json:"doc"`
		Meta map[string]string `json:"meta"`
	}

	ed := exportDoc{
		Path: d.path,
		Doc:  json.RawMessage(d.doc),
		Meta: d.meta,
	}

	return json.Marshal(ed)
}

// Given a path, returns the document at that path from the root node
func (rd *RootDocument) GetDocument(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 {
		http.Error(w, "Tried to traverse empty path.", http.StatusBadRequest)
		return
	}

	databaseName := parts[1]
	database, ok := rd.children[databaseName]
	if !ok {
		http.Error(w, "Database not found: "+databaseName, http.StatusNotFound)
		return
	}

	documentPath := strings.Join(parts[2:], "/")
	doc, err := TraversePath(database, documentPath)
	if err != nil {
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}

	document, ok := doc.(*Document)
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
func (root *RootDocument) CreateDatabase(w http.ResponseWriter, r *http.Request) {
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
	if _, exists := root.children[databaseName]; exists {
		http.Error(w, "Database already exists.", http.StatusConflict)
		return
	}

	root.children[databaseName] = newCollection(databaseName)

	w.WriteHeader(http.StatusCreated)

	//Unsure if we should return a message or not
	//w.Write([]byte(`{"message": "Database created successfully."}`))
}

// Uploads a new document to the specified database at the specified path
func (root *RootDocument) UploadDocument(w http.ResponseWriter, r *http.Request) {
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
	database, ok := root.children[databaseName]
	if !ok {
		http.Error(w, "Database not found: "+databaseName, http.StatusNotFound)
		return
	}

	collectionPath := strings.Join(parts[2:path_len], "/")
	coll, err := TraversePath(database, collectionPath)
	if err != nil {
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
		return
	}

	collection, ok := coll.(*Collection)
	if !ok {
		http.Error(w, "Error: path does not lead to a valid collection.", http.StatusBadRequest)
		return
	}

	// DEBUG
	println(collection)
	println(documentName)

	// TODO: Finish this
	/*// Look into this
	var doc Document
	err = json.NewDecoder(r.Body).Decode(&doc)
	if err != nil {
		// handle error
		return
	}
	// Add document to collection
	collection.children[documentName] = &doc

	// Or look into this
	collection.children[documentName] = &Document{
		path:       collectionPath + "/" + documentName,
		doc:        nil,
		schemaData: nil,
		meta:       nil,
		Children:   make(map[string]*Collection)}
	w.WriteHeader(http.StatusCreated)*/
}
