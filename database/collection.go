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
	c.mtx.RLock()
	defer c.mtx.RUnlock()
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

func (c *Collection) GetPath() string {
	return c.path
}

// UpsertDocument creates a new Document from the byte array, and upserts it to the Collection its called on.
func (c *Collection) UpsertDocument(name string, doc []byte) (d *Document, replaced bool) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	document := NewDocument(c.path+"/"+name, doc)
	// Check if a document already existed at this path (http server will need it for a response code)
	_, exists := c.children[name]
	c.children[name] = document

	// We
	return document, exists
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
				nextCollection, ok := doc.GetChildCollectionByName(nextCollectionName)
				if !ok {
					return nil
				}
				currCollection = nextCollection
			}
		}
	}

	return currDoc
}

func (c *Collection) DeleteDocument(name string) (deleted bool, err error) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if _, exists := c.children[name]; exists {
		delete(c.children, name)
		return true, nil
	}
	return false, nil
}
