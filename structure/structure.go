package structure

import (
	"errors"
	"strings"
)

type Document struct {
	Data           []byte                 //Raw JSON bytes
	SchemaData     map[string]interface{} //Map of schema fields to data
	CreatedBy      string                 //Metadata: creator
	CreatedAt      int64                  //Metadata: creation time (ms)
	LastModifiedBy string                 //Metadata: last editor
	LastModifiedAt int64                  //Metadata: last modified time (ms)
	Collections    map[string]*Collection //Children files. Map of pointers to collections
}
type Collection struct {
	Documents map[string]*Document
}

// Document constructor
func NewDocument(createdBy string, createdAt int64) *Document {
	doc := &Document{
		SchemaData:     make(map[string]interface{}),
		Collections:    make(map[string]*Collection),
		CreatedBy:      createdBy,
		CreatedAt:      createdAt,
		LastModifiedBy: createdBy,
		LastModifiedAt: createdAt,
	}
	return doc
}

// Adds one pair of schema field and data
func (d *Document) SetSchemaField(field string, value interface{}) {
	d.SchemaData[field] = value
}

// Collection constructor
func NewCollection() *Collection {
	collect := &Collection{
		Documents: make(map[string]*Document),
	}
	return collect
}

// Adds a named collection to a documents collections
func (d *Document) AddCollection(name string, collection *Collection) {
	d.Collections[name] = collection
}

// Adds a named document to a collection
func (c *Collection) AddDocument(name string, doc *Document) {
	c.Documents[name] = doc
}

// Traverse path to find collection OR document. Returns a pointer.
// KEY Note: Currently assumes root and first domain in path are same.
func TraversePath(root *Collection, path string) (interface{}, error) {
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) == 0 || parts[0] == "" {
		return nil, errors.New("Tried to traverse empty path.")
	}
	return TraverseColl(root, parts[1:])
}

// Continues traversal by checking for the Desired Document in current Collection
func TraverseColl(coll *Collection, parts []string) (interface{}, error) {
	if len(parts) == 0 { //Traversal is at target Collection
		return coll, nil
	}
	doc, doc_exists := coll.Documents[parts[0]]
	if !doc_exists {
		return nil, errors.New("Document not found: " + parts[0])
	}
	return TraverseDoc(doc, parts[1:])
}

// Continues traversal by checking for the Desired Collection in current Document
func TraverseDoc(doc *Document, parts []string) (interface{}, error) {
	if len(parts) == 0 { //Traversal is at target Document
		return doc, nil
	}
	coll, coll_exists := doc.Collections[parts[0]]
	if !coll_exists {
		return nil, errors.New("Collection not found: " + parts[0])
	}
	return TraverseColl(coll, parts[1:])
}
