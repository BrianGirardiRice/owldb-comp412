// Package database provides utilities for managing and traversing hierarchical
// document and collection structures in memory.
package database

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	// TODO: Get rid of this dependency
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database/index"
)

// BaseDocument is embedded by all document types.
// It provides child collection management functionality using a concurrent index.
type BaseDocument struct {
	index index.DBIndex[string, *Collection] // An index that maps strings (each child is uniquely named) to Doc pointers.
}

// newBaseDocument creates a new BaseDocument with an initialized child index.
func newBaseDocument() BaseDocument {
	return BaseDocument{index: index.NewSimpleMapIndex[string, *Collection]()}
}

// GetChildCollectionByName returns the child Collection with the specified name.
// The second return value indicates whether the collection exists.
func (d *BaseDocument) GetChildCollectionByName(name string) (c *Collection, exists bool) {
	return d.index.Find(name)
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
// as a top-level database on the root. It overwrites any existing collection with the same name.
func (d *RootDocument) CreateDatabaseCollection(name string) *Collection {
	var newC *Collection
	// We use Upsert, which atomically handles the create/update logic.
	// Our callback doesn't return errors, so we can ignore the error from Upsert.
	_, err := d.index.Upsert(name, func(key string, currValue *Collection, exists bool) (*Collection, error) {
		// Always create a new collection, effectively overwriting if one exists.
		newC = newCollection("") // Path is empty string for top-level databases.
		return newC, nil
	})
	if err != nil {
		slog.Error("CreateDatabaseCollection", "error", err)
		return nil
	}
	return newC
}

// DeleteDatabaseCollection removes the child Collection with the given name
// from the root. It returns true if the collection was deleted.
func (d *RootDocument) DeleteDatabaseCollection(name string) (deleted bool) {
	// The Remove method's callback is nil since no pre-remove checks are needed.
	// We only care about the 'removed' boolean that it returns.
	_, deleted, _ = d.index.Remove(name, nil)
	return deleted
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

	mtx        sync.RWMutex           // Mutex to protect the document's own data fields.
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
		// Default metadata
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
// It overwrites any existing collection with the same name.
func (d *Document) CreateChildCollection(name string) *Collection {
	var newC *Collection
	// We use Upsert, which atomically handles the create/update logic.
	_, err := d.index.Upsert(name, func(key string, currValue *Collection, exists bool) (*Collection, error) {
		// Create a new collection. This will overwrite an existing one with the same name.
		newC = newCollection(d.path + "/" + name)
		return newC, nil
	})
	if err != nil {
		slog.Error("CreateChildCollection", "error", err)
		return nil
	}
	return newC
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
	var collection *Collection
	_, upsertErr := d.index.Upsert(name, func(key string, currValue *Collection, exists bool) (*Collection, error) {
		// If the collection already exists, return an error as per the function's contract.
		if exists {
			return nil, fmt.Errorf("collection already exists: %v", name)
		}
		// Otherwise, create the new collection.
		collection = newCollection(d.path + "/" + name)
		return collection, nil
	})

	if upsertErr != nil {
		return nil, upsertErr
	}

	return collection, nil
}

// DeleteCollection removes a child Collection by name.
// Returns true if a collection was deleted.
func (d *Document) DeleteCollection(name string) (deleted bool, err error) {
	// Remove the collection by name. No pre-remove checks are needed.
	// The Remove method returns the removed value, a boolean indicating if it was removed, and an error.
	_, deleted, err = d.index.Remove(name, nil)
	return deleted, err
}
