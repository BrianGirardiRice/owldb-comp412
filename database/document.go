// Package database provides utilities for managing and traversing hierarchical
// document and collection structures in memory.
package database

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

// BaseDocument is embedded by all document types.
// It provides locking and child collection management functionality.
type BaseDocument struct {
	mtx      sync.RWMutex
	children map[string]*Collection
}

// newBaseDocument creates a new BaseDocument with an initialized child map.
func newBaseDocument() BaseDocument {
	return BaseDocument{children: make(map[string]*Collection)}
}

// GetChildCollectionByName returns the child Collection with the specified name.
// The second return value indicates whether the collection exists.
func (d *BaseDocument) GetChildCollectionByName(name string) (c *Collection, error bool) {
	d.mtx.RLock()
	defer d.mtx.RUnlock()
	collection, ok := d.children[name]
	return collection, ok
}

// RootDocument represents the root containing all databases.
type RootDocument struct {
	BaseDocument
}

// NewRootDocument creates and returns a new RootDocument.
func NewRootDocument() *RootDocument {
	return &RootDocument{BaseDocument: newBaseDocument()}
}

// CreateDatabaseCollection creates an empty child Collection with the specified name
// as a top-level database on the root.
func (d *RootDocument) CreateDatabaseCollection(name string) *Collection {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	newCollection := newCollection("") // Path is empty string for top-level databases.
	d.children[name] = newCollection
	return newCollection
}

// DeleteDatabaseCollection removes the child Collection with the given name
// from the root. It returns true if the collection was deleted.
func (d *RootDocument) DeleteDatabaseCollection(name string) (deleted bool) {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	if _, exists := d.children[name]; exists {
		delete(d.children, name)
		return true
	}
	return false
}

// Meta stores metadata about a Document, such as creation and modification details.
type Meta struct {
	createdBy      string
	createdAt      int64
	lastModifiedBy string
	lastModifiedAt int64
}

// MarshalJSON converts the Meta struct into JSON with exported field names.
func (m Meta) MarshalJSON() ([]byte, error) {
	// Create a struct that has public fields solely for the sake of marshalling
	type exportMeta struct {
		CreatedBy      string `json:"createdBy"`
		CreatedAt      int64  `json:"createdAt"`
		LastModifiedBy string `json:"lastModifiedBy"`
		LastModifiedAt int64  `json:"lastModifiedAt"`
	}
	return json.Marshal(exportMeta{
		CreatedBy:      m.createdBy,
		CreatedAt:      m.createdAt,
		LastModifiedBy: m.lastModifiedBy,
		LastModifiedAt: m.lastModifiedAt,
	})
}

// Document represents a single stored JSON document and its metadata.
// It can contain nested child collections.
type Document struct {
	BaseDocument

	path       string                 // The path of a document begins with the "/" after the database
	doc        []byte                 //Raw JSON bytes
	schemaData map[string]interface{} //Map of schema fields to data
	meta       Meta
}

// NewDocument creates a new Document with the specified path, JSON data, and creator name.
func NewDocument(path string, doc []byte, creator string) *Document {
	// TODO: We should probably be doing this under the context of an authenticated user,
	//  rather than passing the createdBy as a parameter.
	res := &Document{
		BaseDocument: newBaseDocument(),

		path:       path,
		doc:        doc,
		schemaData: make(map[string]interface{}),
		// TODO: Fill in default metadata
		meta: Meta{
			createdBy:      creator,
			createdAt:      time.Now().UnixMilli(),
			lastModifiedBy: creator,
			lastModifiedAt: time.Now().UnixMilli(),
		},
	}
	return res
}

// UpdateContent replaces the current document bytes and updates its metadata.
// Returns true if the document previously contained content.
func (d *Document) UpdateContent(newDoc []byte, user string) (replaced bool) {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	replaced = len(d.doc) != 0
	d.doc = newDoc
	d.meta.lastModifiedBy = user
	d.meta.lastModifiedAt = time.Now().UnixMilli()
	return replaced
}

// SetSchemaField adds or updates a field-value pair in the document schema.
func (d *Document) SetSchemaField(field string, value interface{}) {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	d.schemaData[field] = value
}

// CreateChildCollection creates and returns a new child Collection under the document.
func (d *Document) CreateChildCollection(name string) *Collection {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	newCollection := newCollection(d.path + "/" + name)
	d.children[name] = newCollection
	return newCollection
}

// GetPath returns the document's path.
func (d *Document) GetPath() string {
	return d.path
}

// MarshalJSON serializes the document into JSON format, including path, data, and metadata.
func (d *Document) MarshalJSON() ([]byte, error) {
	d.mtx.RLock()
	defer d.mtx.RUnlock()

	metaBytes, err := d.meta.MarshalJSON()
	if err != nil {
		return nil, err
	}

	// d.doc is raw JSON bytes — use json.RawMessage to embed it as JSON
	type exportDoc struct {
		Path string          `json:"path"`
		Doc  json.RawMessage `json:"doc"`
		Meta json.RawMessage `json:"meta"`
	}

	ed := exportDoc{
		Path: d.path,
		Doc:  json.RawMessage(d.doc),
		Meta: json.RawMessage(metaBytes),
	}

	return json.Marshal(ed)
}

// InsertCollectionIfNotExists inserts a new child Collection if one with the
// given name does not already exist. Returns an error if it does.
func (d *Document) InsertCollectionIfNotExists(name string) (c *Collection, err error) {
	_, exists := d.GetChildCollectionByName(name)
	// Returns an error if the collection with name `name` already exists.
	if exists {
		return nil, fmt.Errorf("collection already exists: %v", name)
	}
	d.mtx.Lock()
	defer d.mtx.Unlock()
	collection := newCollection(d.path + "/" + name)
	d.children[name] = collection

	return collection, nil
}

// DeleteCollection removes a child Collection by name.
//
// Returns true if a collection was deleted.
func (d *Document) DeleteCollection(name string) (deleted bool, err error) {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	if _, exists := d.children[name]; exists {
		delete(d.children, name)
		return true, nil
	}
	return false, nil
}
