// Package database defines the in-memory data structures and logic for managing
// hierarchical databases composed of collections and documents.
//
// It supports full CRUD operations, path-based traversal, and schema validation
// integration. The package serves as the core data layer for the HTTP server.
package database

import (
	"cmp"
	"context"
	"iter"
	"log/slog"
)

// DBIndex is the interface for database indexes
type DBIndex[K cmp.Ordered, V any] interface {
	Upsert(key K, onUpsert func(key K, currValue V, exists bool) (newValue V, err error)) (updated bool, err error)
	Remove(key K, onRemove func(key K, currValue V) (err error)) (removedValue V, removed bool, err error)
	Find(key K) (foundValue V, found bool)
	Query(ctx context.Context, start K, end K) (iter.Seq2[K, V], error)
}

// Collection represents a group of named Documents. Collections can be nested,
// forming a tree-like hierarchy under Documents.
type Collection struct {
	path    string                     // The path is a string
	index   DBIndex[string, *Document] // An index that maps strings (each child is uniquely named) to Doc pointers.
	factory indexFactory               // Factory for creating new indexes for child collections
}

// newCollection creates a new Collection with the specified path and factory.
//
// This function is internal — Collections should be created through Documents or
// the RootDocument rather than directly.
func newCollection(path string, factory indexFactory) *Collection {
	return &Collection{
		path:    path,
		factory: factory,
		// Create a new index that maps string to Document pointers.
		index: factory.NewDocumentIndex(),
	}
}

// queryCollection returns all Documents contained in the Collection.
// You must specify a well-formatted start and end interval. If empty string, no start or end.
// The returned slice is a snapshot — concurrent modifications may not be reflected.
func (c *Collection) queryCollection(start string, end string) (d []*Document, err error) {
	// Query full range: here we pass zero-values for start/end to indicate "all".
	ctx := context.Background()
	seq, err := c.index.Query(ctx, start, end)
	if err != nil {
		slog.Error("ListAllInCollection: Error listing docs in collection", "error", err)
		return nil, err
	}

	var docs = make([]*Document, 0)
	for _, v := range seq {
		docs = append(docs, v)
	}
	return docs, nil
}

// getChildByName retrieves a Document by name from the Collection.
// The second return value indicates whether the document exists.
func (c *Collection) getChildByName(name string) (*Document, bool) {
	doc, ok := c.index.Find(name)
	return doc, ok
}

// getPath returns the Collection's path.
func (c *Collection) getPath() string {
	return c.path
}

// upsertDocument inserts or updates a Document in the Collection. If a Document
// with the given name already exists, it is updated and its metadata modified to
// reflect the given user.
//
// Returns the resulting Document and a flag indicating whether it was replaced.
func (c *Collection) upsertDocument(name string, doc []byte, user string) (d *Document, replaced bool) {
	// use Upsert on the index so the whole callback runs while the index is locked.
	_, err := c.index.Upsert(name, func(key string, currValue *Document, exists bool) (*Document, error) {
		if exists {
			// update in-place
			currValue.updateContent(doc, user)
			d = currValue
			replaced = true
			// return the same pointer (modified)
			return currValue, nil
		}
		// create new document with the factory injected into this collection
		newDoc := newDocument(c.path+"/"+name, doc, user, c.factory)
		d = newDoc
		replaced = false
		return newDoc, nil
	})
	if err != nil {
		// in this simple flow, we don't expect errors from callback.
		slog.Error("upsertDocument: Error upserting document", "error", err)
		return nil, false
	}
	return d, replaced
}

// deleteDocument removes a Document from the Collection by name.
//
// It returns true if a document was deleted, and nil error for API consistency.
func (c *Collection) deleteDocument(name string) (deleted bool, err error) {
	_, removed, err := c.index.Remove(name, func(key string, currValue *Document) error {
		// no pre-remove checks in default behavior
		return nil
	})
	if err != nil {
		slog.Error("DeleteDocument: Error deleting document", "error", err)
		return false, err
	}
	return removed, nil
}
