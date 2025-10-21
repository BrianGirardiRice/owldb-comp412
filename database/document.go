package database

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"time"
	"strings"
)

// baseDocument is embedded by all document types.
// It provides child collection management functionality using a concurrent index.
type baseDocument struct {
	index   DBIndex[string, *Collection] // An index that maps strings (each child is uniquely named) to Doc pointers.
	factory indexFactory                 // Factory for creating new indexes
}

// newBaseDocument creates a new BaseDocument with an initialized child index.
//
// Returns the constructed BaseDocument.
func newBaseDocument(factory indexFactory) baseDocument {
	return baseDocument{
		index:   factory.NewCollectionIndex(),
		factory: factory,
	}
}

// getChildCollectionByName returns the child Collection with the specified name,
// along with a boolean indicating whether the collection exists.
func (d *baseDocument) getChildCollectionByName(name string) (c *Collection, exists bool) {
	return d.index.Find(name)
}

// rootDocument represents the root containing all databases.
type rootDocument struct {
	baseDocument                       // Base functionality embeded by all document types.
	subscriptions *subscriptionHandler // Handles clients subscribed to document changes
}

// NewRootDocument creates and returns a new RootDocument.
// The factory parameter enables dependency injection of the index implementation.
func NewRootDocument(factory indexFactory) *rootDocument {
	return &rootDocument{baseDocument: newBaseDocument(factory), subscriptions: newSubscriptionHandler()}
}

// createDatabaseCollection creates or replaces a top-level Collection under the
// root. This operation is atomic and overwrites any existing database with the
// same name.
func (rd *rootDocument) createDatabaseCollection(name string) *Collection {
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
		slog.Error("createDatabaseCollection", "error", err)
		return nil
	}
	return newC
}

// deleteDatabaseCollection removes a top-level Collection (database) by name.
// Returns true if a collection was successfully deleted.
func (rd *rootDocument) deleteDatabaseCollection(name string) (deleted bool) {
	// The Remove method's callback is nil since no pre-remove checks are needed.
	// We only care about the 'removed' boolean that it returns.
	_, deleted, _ = rd.index.Remove(name, nil)
	return deleted
}

// meta stores metadata for a Document, such as creation and modification details.
// It is automatically maintained by the Document whenever its contents are updated.
type meta struct {
	createdBy      string // Username of the creator
	createdAt      int64  // Creation timestamp
	lastModifiedBy string // Username or ID of the last modifier
	lastModifiedAt int64  // Last modification timestamp
}

// MarshalJSON converts the meta struct into JSON with exported field names.
// This is necessary because meta's fields are unexported and cannot be directly
// marshalled by the encoding/json package.
//
// Called by MarshalJSON run on a document object as a helper function.
//
// Returns a list of bytes representing the JSON encoded metadata, or a non-nil
// error if marshalling fails.
func (m meta) MarshalJSON() ([]byte, error) {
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
	baseDocument // Base functionality embeded by all document types.

	path string // The path of a document begins with the "/" after the database
	doc  []byte // Raw JSON bytes
	meta meta   // Metadata for the document
}

// newDocument creates a new Document with the specified path, JSON data,
// creator name, and index factory. The factory parameter enables dependency
// injection of the index implementation.
//
// Returns a pointer to the constructed Document.
func newDocument(path string, doc []byte, creator string, factory indexFactory) *Document {
	res := &Document{
		baseDocument: newBaseDocument(factory),

		path: path,
		doc:  doc,
		// Default metadata
		meta: meta{
			createdBy:      creator,
			createdAt:      time.Now().UnixMilli(),
			lastModifiedBy: creator,
			lastModifiedAt: time.Now().UnixMilli(),
		},
	}
	return res
}

// getPath returns the document’s hierarchical path as a string.
func (d *Document) getPath() string {
	return d.path
}

// MarshalJSON serializes the document into JSON format, including path, data, and
// metadata.
//
// Returns a list of bytes representing the JSON encoded document, or a non-nil
// error if sterlization fails at any stage.
func (d *Document) MarshalJSON() ([]byte, error) {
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

// getDocumentName extracts the document name from a full document path.
// Example: "/testDB/doc1" -> "doc1"
// Example: "/testDB/users/user123" -> "user123"
func getDocumentName(path string) string {
	if path == "" || path == "/" {
		return ""
	}
	path = strings.TrimRight(path, "/")
	idx := strings.LastIndex(path, "/")
	if idx < 0 {
		return path
	}
	return path[idx+1:]
}
