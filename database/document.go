package database

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	//"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
)

type RootDocument struct {
	//mtx sync.Mutex

	// DEBUG: make this private
	Children map[string]*Collection // Each collection is a top-level database
}

type Document struct {
	Path string

	Doc []byte //Raw JSON bytes

	SchemaData map[string]interface{} //Map of schema fields to data

	Meta map[string]string

	Children map[string]*Collection `json:"-"` //Children files. Map of pointers to collections
}

// Document constructor
func NewDocument(createdBy string, createdAt int64) *Document {
	doc := &Document{
		SchemaData: make(map[string]interface{}),
		Children:   make(map[string]*Collection),
		// TODO: Fill in default metadata
		Meta: make(map[string]string),
	}
	return doc
}

// Adds one pair of schema field and data
func (d *Document) SetSchemaField(field string, value interface{}) {
	d.SchemaData[field] = value
}

// Creates an empty collection with the specified name
func (d *Document) CreateCollection(name string) {
	d.Children[name] = NewCollection(d.Path + "/" + name)
}

//Returns all documents in the specified database
func (root *RootDocument) GetAllDocuments(w http.ResponseWriter, r *http.Request) {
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
	database, ok := root.Children[databaseName]
	if !ok {
		http.Error(w, "Database not found.", http.StatusNotFound)
		return
	}

	allDocs := []Document{}
	for _, doc := range database.Children {
		allDocs = append(allDocs, *doc)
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

//Given a path, returns the document at that path from the root node
func (rd *RootDocument) GetDocument(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 {
		http.Error(w, "Tried to traverse empty path.", http.StatusBadRequest)
		return
	}

	databaseName := parts[1]
	database, ok := rd.Children[databaseName]
	if !ok {
		http.Error(w, "Database not found: "+databaseName, http.StatusNotFound)
		return
	}

	documentPath := strings.Join(parts[2:], "/")
	document, err := TraversePath(database, documentPath)
	if err != nil {
		http.Error(w, "Error traversing path: "+err.Error(), http.StatusNotFound)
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

//Creates a new database with the name provided in the URL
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
	if _, exists := root.Children[databaseName]; exists {
		http.Error(w, "Database already exists.", http.StatusConflict)
		return
	}

	root.Children[databaseName] = NewCollection(databaseName)

	w.WriteHeader(http.StatusCreated)
	
	//Unsure if we should return a message or not
	//w.Write([]byte(`{"message": "Database created successfully."}`))
}