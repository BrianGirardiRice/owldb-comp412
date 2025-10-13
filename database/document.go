// Package database defines the in-memory data structures and logic for managing
// hierarchical databases composed of collections and documents.
//
// It supports full CRUD operations, path-based traversal, and schema validation
// integration. The package serves as the core data layer for the HTTP server.
package database

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// BaseDocument is embedded by all document types.
// It provides child collection management functionality using a concurrent index.
type BaseDocument struct {
	index   DBIndex[string, *Collection] // An index that maps strings (each child is uniquely named) to Doc pointers.
	factory IndexFactory                 // Factory for creating new indexes
}

// newBaseDocument creates a new BaseDocument with an initialized child index.
//
// Returns the constructed BaseDocument.
func newBaseDocument(factory IndexFactory) BaseDocument {
	return BaseDocument{
		index:   factory.NewCollectionIndex(),
		factory: factory,
	}
}

// GetChildCollectionByName returns the child Collection with the specified name,
// along with a boolean indicating whether the collection exists.
func (d *BaseDocument) GetChildCollectionByName(name string) (c *Collection, exists bool) {
	return d.index.Find(name)
}

// RootDocument represents the root containing all databases.
type RootDocument struct {
	BaseDocument
}

// NewRootDocument creates and returns a new RootDocument.
// The factory parameter enables dependency injection of the index implementation.
func NewRootDocument(factory IndexFactory) *RootDocument {
	return &RootDocument{BaseDocument: newBaseDocument(factory)}
}

// createDatabaseCollection creates or replaces a top-level Collection under the
// root. This operation is atomic and overwrites any existing database with the
// same name.
func (rd *RootDocument) createDatabaseCollection(name string) *Collection {
	var newC *Collection
	// We use Upsert, which atomically handles the create/update logic.
	_, err := rd.index.Upsert(name, func(key string, currValue *Collection, exists bool) (*Collection, error) {
		// Always create a new collection, effectively overwriting if one exists.
		// Path is empty string for top-level databases.
		newC = newCollection("", rd.factory)
		return newC, nil
	})
	// Our callback doesn't return — the below code will never run
	if err != nil {
		slog.Error("CreateDatabaseCollection", "error", err)
		return nil
	}
	return newC
}

// deleteDatabaseCollection removes a top-level Collection (database) by name.
// Returns true if a collection was successfully deleted.
func (rd *RootDocument) deleteDatabaseCollection(name string) (deleted bool) {
	// The Remove method's callback is nil since no pre-remove checks are needed.
	// We only care about the 'removed' boolean that it returns.
	_, deleted, _ = rd.index.Remove(name, nil)
	return deleted
}

// Meta stores metadata for a Document, such as creation and modification details.
// It is automatically maintained by the Document whenever its contents are updated.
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
// It can contain nested child collections. Access to document data is
// synchronized to ensure thread safety.
type Document struct {
	BaseDocument

	mtx  sync.RWMutex // Mutex to protect the document's own data fields.
	path string       // The path of a document begins with the "/" after the database
	doc  []byte       //Raw JSON bytes
	meta Meta
}

// NewDocument creates a new Document with the specified path, JSON data,
// creator name, and index factory. The factory parameter enables dependency
// injection of the index implementation.
//
// Returns a pointer to the constructed Document.
func NewDocument(path string, doc []byte, creator string, factory IndexFactory) *Document {
	res := &Document{
		BaseDocument: newBaseDocument(factory),

		path: path,
		doc:  doc,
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
//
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

// TODO: We can remove this, as it is unused.
func (d *Document) CreateChildCollection(name string) *Collection {
	var newC *Collection
	// We use Upsert, which atomically handles the create/update logic.
	_, err := d.index.Upsert(name, func(key string, currValue *Collection, exists bool) (*Collection, error) {
		// Create a new collection. This will overwrite an existing one with the same name.
		newC = newCollection(d.path+"/"+name, d.factory)
		return newC, nil
	})
	// Our callback doesn't return — the below code will never run
	if err != nil {
		slog.Error("CreateChildCollection", "error", err)
		return nil
	}
	return newC
}

// GetPath returns the document’s hierarchical path as a string.
func (d *Document) GetPath() string {
	return d.path
}

// MarshalJSON serializes the document into JSON format, including path, data, and
// metadata.
//
// Returns the serialized bytes or an error if marshalling fails.
//
// TODO: Does this do anything? Seems to not be used in favor of json.Marshal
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

// insertCollectionIfNotExists inserts a new child Collection if one with the
// given name does not already exist.
//
// Returns a pointer to the new Collection and nil on success.
// Returns a non-nil error if a collection with that name already exists or if
// an internal index error occurs.
func (d *Document) insertCollectionIfNotExists(name string) (c *Collection, err error) {
	var collection *Collection
	_, upsertErr := d.index.Upsert(name, func(key string, currValue *Collection, exists bool) (*Collection, error) {
		// If the collection already exists, return an error as per the function's contract.
		if exists {
			slog.Error("InsertCollectionIfNotExists: collection already exists", "collection_name", name, "parent_path", d.path)
			return nil, fmt.Errorf("collection already exists: %v", name)
		}
		// Otherwise, create the new collection.
		collection = newCollection(d.path+"/"+name, d.factory)
		return collection, nil
	})

	if upsertErr != nil {
		return nil, upsertErr
	}

	return collection, nil
}

// deleteCollection removes a child Collection by name.
//
// Returns true if the collection was deleted, and false otherwise.
// If the underlying index operation fails, a non-nil error is returned.
func (d *Document) deleteCollection(name string) (deleted bool, err error) {
	// Remove the collection by name. No pre-remove checks are needed.
	// The Remove method returns the removed value, a boolean indicating if it was removed, and an error.
	_, deleted, err = d.index.Remove(name, nil)
	return deleted, err
}
