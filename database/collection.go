// Package database provides utilities for managing and traversing hierarchical
// document and collection structures in memory.
package database

import (
	"sync"
)

// Collection represents a group of named Documents. Collections can be nested,
// forming a tree-like hierarchy under Documents.
type Collection struct {
	mtx sync.RWMutex

	path     string
	children map[string]*Document // Each document is uniquely named
}

// newCollection creates a new Collection with the specified path.
// This function is internal — Collections should be created through
// Documents or the RootDocument rather than directly.
func newCollection(path string) *Collection {
	collect := &Collection{
		path:     path,
		children: make(map[string]*Document),
	}
	return collect
}

// ListAllInCollection returns all Documents contained in the Collection.
// The returned slice is a snapshot — concurrent modifications may not be reflected.
func (c *Collection) ListAllInCollection() []*Document {
	c.mtx.RLock()
	defer c.mtx.RUnlock()
	documents := make([]*Document, 0)
	for _, doc := range c.children {
		documents = append(documents, doc)
	}
	return documents
}

// GetChildByName retrieves a Document by name from the Collection.
// The second return value indicates whether the document exists.
func (c *Collection) GetChildByName(name string) (*Document, bool) {
	c.mtx.RLock()
	defer c.mtx.RUnlock()
	doc, ok := c.children[name]
	return doc, ok
}

// GetPath returns the Collection's path.
func (c *Collection) GetPath() string {
	return c.path
}

// UpsertDocument inserts or updates a Document in the Collection.
// If a Document with the given name already exists, it is updated and
// its metadata modified to reflect the given user. Returns the resulting
// Document and a flag indicating whether it was replaced.
func (c *Collection) UpsertDocument(name string, doc []byte, user string) (d *Document, replaced bool) {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	existing, exists := c.children[name]
	if exists {
		replaced = existing.UpdateContent(doc, user)
		return existing, replaced
	}
	// create new document
	document := NewDocument(c.path+"/"+name, doc, user)
	c.children[name] = document
	return document, false
}

// GetDocumentInCollection gets a document you want to find in a collection by the relative path
// func (c *Collection) GetDocumentInCollection(documentPath string) *Document {
// 	//split the document's path
// 	parts := strings.Split(documentPath, "/")

// 	//start in the collection
// 	currCollection := c
// 	var currDoc *Document

// 	for i := 0; i < len(parts); i++ {
// 		if i%2 == 0 {
// 			if currCollection.path != parts[i] {
// 				return nil
// 			}
// 		} else {
// 			doc, ok := currCollection.GetChildByName(parts[i])
// 			if !ok {
// 				return nil
// 			}
// 			currDoc = doc

// 			if i+1 < len(parts) {
// 				nextCollectionName := parts[i+1]
// 				nextCollection, ok := doc.GetChildCollectionByName(nextCollectionName)
// 				if !ok {
// 					return nil
// 				}
// 				currCollection = nextCollection
// 			}
// 		}
// 	}

// 	return currDoc
// }

// DeleteDocument removes a Document from the Collection by name.
// It returns true if a document was deleted, and nil error for API consistency.
func (c *Collection) DeleteDocument(name string) (deleted bool, err error) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if _, exists := c.children[name]; exists {
		delete(c.children, name)
		return true, nil
	}
	return false, nil
}
