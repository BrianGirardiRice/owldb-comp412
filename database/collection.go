package database

import (
	"strings"
	"sync"
)

type Collection struct {
	mtx sync.RWMutex

	path     string
	children map[string]*Document // Each document is uniquely named
}

// Collection constructor. This should not be manually called — but rather only called from a Document trying
// to add a child collection.
func newCollection(path string) *Collection {
	collect := &Collection{
		path:     path,
		children: make(map[string]*Document),
	}
	return collect
}

func (c *Collection) ListAllInCollection() []*Document {
	documents := make([]*Document, 0)
	for _, doc := range c.children {
		documents = append(documents, doc)
	}
	return documents
}

func (c *Collection) GetChildByName(name string) (*Document, bool) {
	c.mtx.RLock()
	defer c.mtx.RUnlock()
	doc, ok := c.children[name]
	return doc, ok
}

// UpsertDocument returns true if the item didn't already exist, false otherwise. Creates a new Document and
// upserts it to the Collection it's called on.
func (c *Collection) UpsertDocument(name string, doc []byte) bool {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	// ok is true if the key exists
	_, ok := c.children[name]
	c.children[name] = NewDocument(c.path+"/"+name, doc)
	return ok
}

// GetDocumentInCollection gets a document you want to find in a collection by the relative path
func (c *Collection) GetDocumentInCollection(documentPath string) *Document {
	//split the document's path
	parts := strings.Split(documentPath, "/")

	//start in the collection
	currCollection := c
	var currDoc *Document

	for i := 0; i < len(parts); i++ {
		if i%2 == 0 {
			if currCollection.path != parts[i] {
				return nil
			}
		} else {
			doc, ok := currCollection.GetChildByName(parts[i])
			if !ok {
				return nil
			}
			currDoc = doc

			if i+1 < len(parts) {
				nextCollectionName := parts[i+1]
				// TODO: Change to method
				nextCollection, ok := doc.children[nextCollectionName]
				if !ok {
					return nil
				}
				currCollection = nextCollection
			}
		}
	}

	return currDoc
}
