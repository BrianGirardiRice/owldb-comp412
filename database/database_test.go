package database

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database/index"
)

// mustMarshal is a helper that panics if a value cannot be marshalled to JSON.
func mustMarshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("failed to marshal json: %v", err))
	}
	return b
}

// TODO: Should we not be importing this
type SimpleMapIndexFactory struct{}

// NewDocumentIndex creates a new index for document storage.
func (f *SimpleMapIndexFactory) NewDocumentIndex() DBIndex[string, *Document] {
	return index.NewSimpleMapIndex[string, *Document]()
}

// NewCollectionIndex creates a new index for collection storage.
func (f *SimpleMapIndexFactory) NewCollectionIndex() DBIndex[string, *Collection] {
	return index.NewSimpleMapIndex[string, *Collection]()
}

// TestRootDocument covers the creation and management of top-level database collections.
func TestRootDocument(t *testing.T) {
	// Create the index factory
	indexFactory := &SimpleMapIndexFactory{}

	// Create our root document which will hold all databases
	root := NewRootDocument(indexFactory)
	if root == nil {
		t.Fatal("NewRootDocument() returned nil")
	}

	dbName := "testDB"

	t.Run("Create and Get Database", func(t *testing.T) {
		db := root.CreateDatabaseCollection(dbName)
		if db == nil {
			t.Fatal("CreateDatabaseCollection() returned nil")
		}

		gotDb, exists := root.GetChildCollectionByName(dbName)
		if !exists {
			t.Fatal("expected to find the created database collection")
		}
		if gotDb != db {
			t.Error("retrieved database is not the one that was created")
		}
	})

	t.Run("Delete Database", func(t *testing.T) {
		if deleted := root.DeleteDatabaseCollection(dbName); !deleted {
			t.Fatal("expected to delete the database collection")
		}

		_, exists := root.GetChildCollectionByName(dbName)
		if exists {
			t.Error("database should not exist after deletion")
		}
	})

	t.Run("Delete non-existent Database", func(t *testing.T) {
		if deleted := root.DeleteDatabaseCollection("nonExistentDB"); deleted {
			t.Error("should not report deletion for a non-existent database")
		}
	})
}

// TestCollection covers document management within a collection.
func TestCollection(t *testing.T) {
	// Create the index factory
	indexFactory := &SimpleMapIndexFactory{}

	// Create our root document which will hold all databases
	root := NewRootDocument(indexFactory)
	db := root.CreateDatabaseCollection("testDB")
	docName := "doc1"
	user := "testUser"
	docContent := mustMarshal(map[string]string{"hello": "world"})

	t.Run("Upsert new Document", func(t *testing.T) {
		doc, replaced := db.UpsertDocument(docName, docContent, user)
		if replaced {
			t.Error("replaced should be false for a new document")
		}
		if doc == nil {
			t.Fatal("UpsertDocument returned a nil document")
		}
		if doc.GetPath() != "/doc1" {
			t.Errorf("incorrect document path, got %s", doc.GetPath())
		}
	})

	t.Run("Get Document", func(t *testing.T) {
		gotDoc, exists := db.GetChildByName(docName)
		if !exists {
			t.Fatal("expected to find document by name")
		}
		if !bytes.Equal(gotDoc.doc, docContent) {
			t.Error("document content does not match")
		}
	})

	t.Run("Upsert existing Document", func(t *testing.T) {
		newContent := mustMarshal(map[string]string{"foo": "bar"})
		doc, replaced := db.UpsertDocument(docName, newContent, "updater")
		if !replaced {
			t.Error("replaced should be true for an existing document")
		}
		if !bytes.Equal(doc.doc, newContent) {
			t.Errorf("document content was not updated, got %s", doc.doc)
		}
		if doc.meta.lastModifiedBy != "updater" {
			t.Error("lastModifiedBy was not updated")
		}
	})

	t.Run("List All Documents", func(t *testing.T) {
		db.UpsertDocument("doc2", []byte(`{}`), user)
		db.UpsertDocument("doc3", []byte(`{}`), user)

		docs, err := db.ListAllInCollection()
		if err != nil {
			t.Fatalf("ListAllInCollection failed: %v", err)
		}
		if len(docs) != 3 {
			t.Errorf("expected 3 documents, got %d", len(docs))
		}
	})

	t.Run("Delete Document", func(t *testing.T) {
		deleted, err := db.DeleteDocument(docName)
		if err != nil {
			t.Fatalf("DeleteDocument failed: %v", err)
		}
		if !deleted {
			t.Error("expected to delete the document")
		}
		_, exists := db.GetChildByName(docName)
		if exists {
			t.Error("document should not exist after deletion")
		}
	})
}

// TestDocument covers content updates, metadata, and nested collection management.
func TestDocument(t *testing.T) {
	// Create the index factory
	indexFactory := &SimpleMapIndexFactory{}

	doc := NewDocument("/doc1", []byte(`{"initial":"data"}`), "creator", indexFactory)
	if doc.meta.createdBy != "creator" || doc.meta.lastModifiedBy != "creator" {
		t.Fatal("incorrect initial metadata")
	}

	t.Run("Update Content", func(t *testing.T) {
		time.Sleep(2 * time.Millisecond) // Ensure timestamp changes
		newContent := []byte(`{"updated":"data"}`)
		replaced := doc.UpdateContent(newContent, "updater")
		if !replaced {
			t.Error("replaced should be true when updating content")
		}
		if !bytes.Equal(doc.doc, newContent) {
			t.Error("document content was not updated")
		}
		if doc.meta.lastModifiedBy != "updater" {
			t.Error("lastModifiedBy was not updated")
		}
		if doc.meta.lastModifiedAt <= doc.meta.createdAt {
			t.Error("lastModifiedAt was not updated")
		}
	})

	t.Run("Nested Collections", func(t *testing.T) {
		subCollectionName := "sub"
		subC := doc.CreateChildCollection(subCollectionName)
		if subC == nil {
			t.Fatal("CreateChildCollection returned nil")
		}
		if subC.GetPath() != "/doc1/sub" {
			t.Errorf("incorrect sub-collection path: %s", subC.GetPath())
		}
		gotSubC, exists := doc.GetChildCollectionByName(subCollectionName)
		if !exists {
			t.Fatal("failed to get child collection by name")
		}
		if gotSubC != subC {
			t.Error("retrieved sub-collection does not match created one")
		}
	})

	t.Run("Insert Collection If Not Exists", func(t *testing.T) {
		coll, err := doc.InsertCollectionIfNotExists("newColl")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if coll == nil {
			t.Fatal("expected a non-nil collection")
		}

		// Try to insert again
		_, err = doc.InsertCollectionIfNotExists("newColl")
		if err == nil {
			t.Fatal("expected an error when inserting an existing collection")
		}
	})

	t.Run("Delete Nested Collection", func(t *testing.T) {
		deleted, err := doc.DeleteCollection("sub")
		if err != nil {
			t.Fatalf("unexpected error on delete: %v", err)
		}
		if !deleted {
			t.Fatal("expected to delete sub-collection")
		}
		_, exists := doc.GetChildCollectionByName("sub")
		if exists {
			t.Error("sub-collection should not exist after deletion")
		}
	})

	t.Run("MarshalJSON", func(t *testing.T) {
		jsonBytes, err := doc.MarshalJSON()
		if err != nil {
			t.Fatalf("failed to marshal document to JSON: %v", err)
		}
		// Check for key fields
		if !bytes.Contains(jsonBytes, []byte(`"path":"/doc1"`)) {
			t.Error("marshalled JSON missing path")
		}
		if !bytes.Contains(jsonBytes, []byte(`"doc":{"updated":"data"}`)) {
			t.Error("marshalled JSON missing doc content")
		}
		if !bytes.Contains(jsonBytes, []byte(`"meta":{"createdBy":"creator"`)) {
			t.Error("marshalled JSON missing meta")
		}
	})
}
