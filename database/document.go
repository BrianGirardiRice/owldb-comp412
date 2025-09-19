package database

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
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
	childName := parts[1]
	coll, ok := root.Children[childName]
	if !ok {
		http.Error(w, "Child collection not found.", http.StatusNotFound)
		return
	}

	allDocs := []Document{}
	for _, doc := range coll.Children {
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

func (rd *RootDocument) GetDocument(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) < 3 || parts[1] == "" || parts[2] == "" {
		http.Error(w, "Tried to traverse empty path.", http.StatusBadRequest)
		return
	}
	coll, coll_exists := rd.Children[parts[1]]
	if !coll_exists {
		http.Error(w, "Collection not found: "+parts[1], http.StatusNotFound)
		return
	}
	documentPath := strings.Join(parts[1:], "/")
	doc := coll.GetDocumentInCollection(documentPath)
	if doc == nil {
		http.Error(w, "Document not found: "+documentPath, http.StatusNotFound)
		return
	}
	marshalled, err := json.Marshal(doc)
	if err != nil {
		http.Error(w, "Error marshalling document: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(marshalled)
}
