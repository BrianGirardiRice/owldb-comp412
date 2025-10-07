package database

import (
	"encoding/json"
	"sync"
	"time"
	//"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
)

// All types of Documents will embed a BaseDocument's fields
type BaseDocument struct {
	mtx      sync.RWMutex
	children map[string]*Collection
}

func newBaseDocument() BaseDocument {
	return BaseDocument{children: make(map[string]*Collection)}
}

// Returns the child Collection with the specified name from the Document.
func (d *BaseDocument) GetChildCollectionByName(name string) (c *Collection, error bool) {
	d.mtx.RLock()
	defer d.mtx.RUnlock()
	collection, ok := d.children[name]
	return collection, ok
}

type RootDocument struct {
	BaseDocument
}

func NewRootDocument() *RootDocument {
	return &RootDocument{BaseDocument: newBaseDocument()}
}

// CreateDatabaseCollection creates an empty child Collection with the specified name as a top-level database
// on the root.
func (d *RootDocument) CreateDatabaseCollection(name string) *Collection {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	newCollection := newCollection("") // Path is empty string for top-level databases.
	d.children[name] = newCollection
	return newCollection
}

type Meta struct {
	createdBy      string
	createdAt      int64
	lastModifiedBy string
	lastModifiedAt int64
}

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

type Document struct {
	BaseDocument

	path       string                 // The path of a document begins with the "/" after the database
	doc        []byte                 //Raw JSON bytes
	schemaData map[string]interface{} //Map of schema fields to data
	meta       Meta
}

// Document constructor — supply JSON data and the creating user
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

// UpdateContent updates the document bytes and metadata for the modifying user.
func (d *Document) UpdateContent(newDoc []byte, user string) (replaced bool) {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	replaced = len(d.doc) != 0
	d.doc = newDoc
	d.meta.lastModifiedBy = user
	d.meta.lastModifiedAt = time.Now().UnixMilli()
	return replaced
}

// Adds one pair of schema field and data
func (d *Document) SetSchemaField(field string, value interface{}) {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	d.schemaData[field] = value
}

// Creates an empty child Collection with the specified name. returns the new Collection.
func (d *Document) CreateChildCollection(name string) *Collection {
	d.mtx.Lock()
	defer d.mtx.Unlock()
	newCollection := newCollection(d.path + "/" + name)
	d.children[name] = newCollection
	return newCollection
}

func (d *Document) GetPath() string {
	return d.path
}

// Marshals our document into JSON ready to be exported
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