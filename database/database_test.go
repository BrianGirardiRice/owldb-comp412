package database

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)


// === simpleMapIndex ===
// Just for the sake of testing, we assume this works perfectly

// simpleMapIndex: coarse-grained map-backed index that implements DBIndex.
// Upsert/Remove take the callback and invoke it while holding the index lock,
// so the provided callback runs atomically with respect to other index ops.
type simpleMapIndex[K cmp.Ordered, V any] struct {
	mtx sync.RWMutex
	m   map[K]V
}

// newSimpleMapIndex constructs a new SimpleMapIndex.
func newSimpleMapIndex[K cmp.Ordered, V any]() *simpleMapIndex[K, V] {
	return &simpleMapIndex[K, V]{m: make(map[K]V)}
}

// Upsert upserts a key to the index. We lock the entire index for this simple upsert implementation
func (s *simpleMapIndex[K, V]) Upsert(
	key K,
	onUpsert func(key K, currValue V, exists bool) (newValue V, err error),
) (bool, error) {
	// lock for write during callback to provide atomicity
	s.mtx.Lock()
	defer s.mtx.Unlock()

	curr, ok := s.m[key]
	newVal, err := onUpsert(key, curr, ok)
	if err != nil {
		return false, err
	}
	// commit insert/update
	s.m[key] = newVal
	return true, nil
}

// Remove removes a key from the index. We lock the entire index for this simple remove implementation
func (s *simpleMapIndex[K, V]) Remove(
	key K,
	onRemove func(key K, currValue V) (err error),
) (removedValue V, removed bool, err error) {
	s.mtx.Lock()
	defer s.mtx.Unlock()

	curr, ok := s.m[key]
	if !ok {
		var zero V
		return zero, false, nil
	}
	if onRemove != nil {
		if err := onRemove(key, curr); err != nil {
			var zero V
			return zero, false, err
		}
	}
	// commit remove
	delete(s.m, key)
	return curr, true, nil
}

// Find finds a key in the index. We read-lock the entire index in this implementation
func (s *simpleMapIndex[K, V]) Find(key K) (foundValue V, found bool) {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	v, ok := s.m[key]
	return v, ok
}

// Query queries the index with a read lock
func (s *simpleMapIndex[K, V]) Query(ctx context.Context, start K, end K) (iter.Seq2[K, V], error) {
	// Check context before doing any work
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	// Snapshot map under read-lock. Respect ctx cancellation while snapshotting.
	s.mtx.RLock()
	snapshot := make(map[K]V, len(s.m))
	for k, v := range s.m {
		select {
		case <-ctx.Done():
			s.mtx.RUnlock()
			return nil, ctx.Err()
		default:
		}
		snapshot[k] = v
	}
	s.mtx.RUnlock()

	// collect keys and sort them (K is Ordered)
	keys := make([]K, 0, len(snapshot))
	for k := range snapshot {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	// Build the seq that yields keys in [start,end] inclusive.
	// We need to return a iter.Seq2[K, V]
	// https://pkg.go.dev/iter
	// type Seq2[K, V any] func(yield func(K, V) bool)
	seq := func(yield func(K, V) bool) {
		var zeroK K
		for _, k := range keys {
			// check ctx each iteration to allow cancellation during the iteration setup
			select {
			case <-ctx.Done():
				return
			default:
			}
			if start != zeroK && k < start {
				continue
			}
			if end != zeroK && k > end {
				continue
			}
			v := snapshot[k]
			if !yield(k, v) {
				return
			}
		}
	}
	return seq, nil
}

// mustMarshal is a helper that panics if a value cannot be marshalled to JSON.
func mustMarshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("failed to marshal json: %v", err))
	}
	return b
}

type SimpleMapIndexFactory struct{}

// NewDocumentIndex creates a new index for document storage.
func (f *SimpleMapIndexFactory) NewDocumentIndex() DBIndex[string, *Document] {
	return newSimpleMapIndex[string, *Document]()
}

// NewCollectionIndex creates a new index for collection storage.
func (f *SimpleMapIndexFactory) NewCollectionIndex() DBIndex[string, *Collection] {
	return newSimpleMapIndex[string, *Collection]()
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
		db := root.createDatabaseCollection(dbName)
		if db == nil {
			t.Fatal("createDatabaseCollection() returned nil")
		}

		gotDb, exists := root.getChildCollectionByName(dbName)
		if !exists {
			t.Fatal("expected to find the created database collection")
		}
		if gotDb != db {
			t.Error("retrieved database is not the one that was created")
		}
	})

	t.Run("Delete Database", func(t *testing.T) {
		if deleted := root.deleteDatabaseCollection(dbName); !deleted {
			t.Fatal("expected to delete the database collection")
		}

		_, exists := root.getChildCollectionByName(dbName)
		if exists {
			t.Error("database should not exist after deletion")
		}
	})

	t.Run("Delete non-existent Database", func(t *testing.T) {
		if deleted := root.deleteDatabaseCollection("nonExistentDB"); deleted {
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
	db := root.createDatabaseCollection("testDB")
	docName := "doc1"
	user := "testUser"
	docContent := mustMarshal(map[string]string{"hello": "world"})

	t.Run("Upsert new Document", func(t *testing.T) {
		doc, replaced := db.upsertDocument(docName, docContent, user)
		if replaced {
			t.Error("replaced should be false for a new document")
		}
		if doc == nil {
			t.Fatal("upsertDocument returned a nil document")
		}
		if doc.getPath() != "/doc1" {
			t.Errorf("incorrect document path, got %s", doc.getPath())
		}
	})

	t.Run("Get Document", func(t *testing.T) {
		gotDoc, exists := db.getChildByName(docName)
		if !exists {
			t.Fatal("expected to find document by name")
		}
		if !bytes.Equal(gotDoc.doc, docContent) {
			t.Error("document content does not match")
		}
	})

	t.Run("Upsert existing Document", func(t *testing.T) {
		newContent := mustMarshal(map[string]string{"foo": "bar"})
		doc, replaced := db.upsertDocument(docName, newContent, "updater")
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
		db.upsertDocument("doc2", []byte(`{}`), user)
		db.upsertDocument("doc3", []byte(`{}`), user)

		docs, err := db.queryCollection("","")
		if err != nil {
			t.Fatalf("ListAllInCollection failed: %v", err)
		}
		if len(docs) != 3 {
			t.Errorf("expected 3 documents, got %d", len(docs))
		}
	})

	t.Run("Delete Document", func(t *testing.T) {
		deleted, err := db.deleteDocument(docName)
		if err != nil {
			t.Fatalf("DeleteDocument failed: %v", err)
		}
		if !deleted {
			t.Error("expected to delete the document")
		}
		_, exists := db.getChildByName(docName)
		if exists {
			t.Error("document should not exist after deletion")
		}
	})

	t.Run("Get Path", func(t *testing.T) {
		path := db.getPath()
		if path != "" {
			t.Errorf("expected empty path for root collection, got %s", path)
		}
	})
}

// TestDocument covers content updates, metadata, and nested collection management.
func TestDocument(t *testing.T) {
	// Create the index factory
	indexFactory := &SimpleMapIndexFactory{}
	doc := newDocument("/doc1", []byte(`{"initial":"data"}`), "creator", indexFactory)
	if doc.meta.createdBy != "creator" || doc.meta.lastModifiedBy != "creator" {
		t.Fatal("incorrect initial metadata")
	}

	t.Run("Update Content", func(t *testing.T) {
		time.Sleep(2 * time.Millisecond) // Ensure timestamp changes
		newContent := []byte(`{"updated":"data"}`)
		replaced := doc.updateContent(newContent, "updater")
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
		// TODO: insertCollectionIfNotExists? or insertCollectionIfNotExists?
		subC, err := doc.insertCollectionIfNotExists(subCollectionName)
		if err != nil {
			t.Fatal("insertCollectionIfNotExists failed")
		}
		if subC.getPath() != "/doc1/sub" {
			t.Errorf("incorrect sub-collection path: %s", subC.getPath())
		}
		gotSubC, exists := doc.getChildCollectionByName(subCollectionName)
		if !exists {
			t.Fatal("failed to get child collection by name")
		}
		if gotSubC != subC {
			t.Error("retrieved sub-collection does not match created one")
		}
	})

	t.Run("Insert Collection If Not Exists", func(t *testing.T) {
		coll, err := doc.insertCollectionIfNotExists("newColl")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if coll == nil {
			t.Fatal("expected a non-nil collection")
		}

		// Try to insert again
		_, err = doc.insertCollectionIfNotExists("newColl")
		if err == nil {
			t.Fatal("expected an error when inserting an existing collection")
		}
	})

	t.Run("Delete Nested Collection", func(t *testing.T) {
		deleted, err := doc.deleteCollection("sub")
		if err != nil {
			t.Fatalf("unexpected error on delete: %v", err)
		}
		if !deleted {
			t.Fatal("expected to delete sub-collection")
		}
		_, exists := doc.getChildCollectionByName("sub")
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

	t.Run("Delete non-existent Collection", func(t *testing.T) {
		deleted, err := doc.deleteCollection("nonExistent")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if deleted {
			t.Error("should not report deletion for non-existent collection")
		}
	})
}

// TestTraversal covers path traversal functionality
func TestTraversal(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)
	db := root.createDatabaseCollection("testDB")

	doc1, _ := db.upsertDocument("doc1", []byte(`{"data":"value"}`), "user1")
	coll1, _ := doc1.insertCollectionIfNotExists("coll1")
	doc2, _ := coll1.upsertDocument("doc2", []byte(`{"nested":"data"}`), "user2")

	t.Run("Traverse to Collection", func(t *testing.T) {
		result, err := traversePath(db, []string{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if result != db {
			t.Error("expected to get the root collection")
		}
	})

	t.Run("Traverse to Document", func(t *testing.T) {
		result, err := traversePath(db, []string{"doc1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if result != doc1 {
			t.Error("expected to get doc1")
		}
	})

	t.Run("Traverse to Nested Collection", func(t *testing.T) {
		result, err := traversePath(db, []string{"doc1", "coll1"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if result != coll1 {
			t.Error("expected to get coll1")
		}
	})

	t.Run("Traverse to Nested Document", func(t *testing.T) {
		result, err := traversePath(db, []string{"doc1", "coll1", "doc2"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if result != doc2 {
			t.Error("expected to get doc2")
		}
	})

	t.Run("Traverse Invalid Document Path", func(t *testing.T) {
		_, err := traversePath(db, []string{"nonExistent"})
		if err == nil {
			t.Fatal("expected error for non-existent document")
		}
		if !strings.Contains(err.Error(), "Document not found") {
			t.Errorf("unexpected error message: %v", err)
		}
	})

	t.Run("Traverse Invalid Collection Path", func(t *testing.T) {
		_, err := traversePath(db, []string{"doc1", "nonExistent"})
		if err == nil {
			t.Fatal("expected error for non-existent collection")
		}
		if !strings.Contains(err.Error(), "Collection not found") {
			t.Errorf("unexpected error message: %v", err)
		}
	})
}

// TestHTTPGet covers GET request handling
func TestHTTPGet(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)
	db := root.createDatabaseCollection("testDB")
	db.upsertDocument("doc1", []byte(`{"key":"value"}`), "user1")

	t.Run("Get Database Not Found", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/v1/nonExistent", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "user1")

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}
	})

	t.Run("Get Collection Success", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/v1/testDB", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "user1")

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}
	})

	t.Run("Get Document Success", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/v1/testDB/doc1", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "user1")

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}
	})

	t.Run("Get Invalid Path", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/v1/testDB/nonExistent", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "user1")

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}
	})

	t.Run("Get Malformed Path", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/v1/", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "user1")

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})
}

// TestHTTPPut covers PUT request handling
func TestHTTPPut(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Create Database Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		req := httptest.NewRequest("PUT", "/v1/newDB", nil)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}
	})

	t.Run("Create Database Already Exists", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("existingDB")
		req := httptest.NewRequest("PUT", "/v1/existingDB", nil)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})

	t.Run("Put Document Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")
		body := bytes.NewBuffer([]byte(`{"test":"data"}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/doc1", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}
	})

	t.Run("Put Document Replace Existing", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"old":"data"}`), "user1")

		body := bytes.NewBuffer([]byte(`{"new":"data"}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/doc1", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}
	})

	t.Run("Put Document NoOverwrite Mode", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"existing":"data"}`), "user1")

		body := bytes.NewBuffer([]byte(`{"new":"data"}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/doc1?mode=nooverwrite", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusPreconditionFailed {
			t.Errorf("expected 412, got %d", w.Code)
		}
	})

	t.Run("Put Collection Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{}`), "user1")

		req := httptest.NewRequest("PUT", "/v1/testDB/doc1/coll1", nil)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}
	})

	t.Run("Put Collection Already Exists", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		doc, _ := db.upsertDocument("doc1", []byte(`{}`), "user1")
		_, _ = doc.insertCollectionIfNotExists("coll1")

		req := httptest.NewRequest("PUT", "/v1/testDB/doc1/coll1", nil)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})

	t.Run("Put Invalid JSON", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")
		body := bytes.NewBuffer([]byte(`{invalid json}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/doc1", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})

	t.Run("Put Database Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		body := bytes.NewBuffer([]byte(`{"data":"value"}`))
		req := httptest.NewRequest("PUT", "/v1/nonExistentDB/doc1", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}
	})

	t.Run("Put Malformed Path", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		req := httptest.NewRequest("PUT", "/invalid", nil)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})
}

// TestHTTPPost covers POST request handling
func TestHTTPPost(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Post Document Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")
		body := bytes.NewBuffer([]byte(`{"test":"data"}`))
		req := httptest.NewRequest("POST", "/v1/testDB", body)
		w := httptest.NewRecorder()
		root.Post(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}

		var response map[string]string
		json.Unmarshal(w.Body.Bytes(), &response)
		if _, ok := response["uri"]; !ok {
			t.Error("response missing uri field")
		}
	})

	t.Run("Post Database Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		body := bytes.NewBuffer([]byte(`{"test":"data"}`))
		req := httptest.NewRequest("POST", "/v1/nonExistentDB", body)
		w := httptest.NewRecorder()
		root.Post(w, req, "user1", nil)

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}
	})

	t.Run("Post to Document Instead of Collection", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{}`), "user1")

		body := bytes.NewBuffer([]byte(`{"test":"data"}`))
		req := httptest.NewRequest("POST", "/v1/testDB/doc1", body)
		w := httptest.NewRecorder()
		root.Post(w, req, "user1", nil)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})

	t.Run("Post Malformed Path", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		body := bytes.NewBuffer([]byte(`{"test":"data"}`))
		req := httptest.NewRequest("POST", "/v1/", body)
		w := httptest.NewRecorder()
		root.Post(w, req, "user1", nil)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})
}

// TestHTTPDelete covers DELETE request handling
func TestHTTPDelete(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Delete Database Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")
		req := httptest.NewRequest("DELETE", "/v1/testDB", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

		if w.Code != http.StatusNoContent {
			t.Errorf("expected 204, got %d", w.Code)
		}
	})

	t.Run("Delete Database Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		req := httptest.NewRequest("DELETE", "/v1/nonExistentDB", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})

	t.Run("Delete Document Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{}`), "user1")

		req := httptest.NewRequest("DELETE", "/v1/testDB/doc1", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

		if w.Code != http.StatusNoContent {
			t.Errorf("expected 204, got %d", w.Code)
		}
	})

	t.Run("Delete Document Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		req := httptest.NewRequest("DELETE", "/v1/testDB/nonExistent", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}
	})

	t.Run("Delete Collection Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		doc, _ := db.upsertDocument("doc1", []byte(`{}`), "user1")
		doc.insertCollectionIfNotExists("coll1")

		req := httptest.NewRequest("DELETE", "/v1/testDB/doc1/coll1", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

		if w.Code != http.StatusNoContent {
			t.Errorf("expected 204, got %d", w.Code)
		}
	})

	t.Run("Delete Collection Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{}`), "user1")

		req := httptest.NewRequest("DELETE", "/v1/testDB/doc1/nonExistent", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}
	})

	t.Run("Delete Malformed Path", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		req := httptest.NewRequest("DELETE", "/invalid", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})

	t.Run("Delete Parent Path Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		req := httptest.NewRequest("DELETE", "/v1/testDB/nonExistent/doc1", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}
	})
}

// TestGenerateToken covers random token generation
func TestGenerateToken(t *testing.T) {
	t.Run("Generate Token Default Size", func(t *testing.T) {
		token, err := generateToken(32)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(token) == 0 {
			t.Error("generated token is empty")
		}
	})

	t.Run("Generate Token Zero Size", func(t *testing.T) {
		token, err := generateToken(0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(token) == 0 {
			t.Error("generated token is empty")
		}
	})

	t.Run("Generate Token Negative Size", func(t *testing.T) {
		token, err := generateToken(-1)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(token) == 0 {
			t.Error("generated token is empty")
		}
	})

	t.Run("Generate Unique Tokens", func(t *testing.T) {
		token1, _ := generateToken(32)
		token2, _ := generateToken(32)
		if token1 == token2 {
			t.Error("generated tokens should be unique")
		}
	})
}

// TestMetaMarshalJSON covers metadata JSON marshaling
func TestMetaMarshalJSON(t *testing.T) {
	meta := Meta{
		createdBy:      "user1",
		createdAt:      1234567890,
		lastModifiedBy: "user2",
		lastModifiedAt: 1234567900,
	}

	jsonBytes, err := meta.MarshalJSON()
	if err != nil {
		t.Fatalf("failed to marshal meta: %v", err)
	}

	if !bytes.Contains(jsonBytes, []byte(`"createdBy":"user1"`)) {
		t.Error("marshalled JSON missing createdBy")
	}
	if !bytes.Contains(jsonBytes, []byte(`"lastModifiedBy":"user2"`)) {
		t.Error("marshalled JSON missing lastModifiedBy")
	}
}

// TestHTTPPatch covers PATCH request handling
func TestHTTPPatch(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Patch ArrayAdd Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"tags":["a","b"],"name":"test"}`), "user1")

		patchOps := `[{"op":"ArrayAdd","path":"/tags","value":"c"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user2", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != false {
			t.Errorf("expected patchFailed=false, got %v", response["patchFailed"])
		}

		// Verify the document was updated
		doc, _ := db.getChildByName("doc1")
		if !bytes.Contains(doc.doc, []byte(`"c"`)) {
			t.Error("document should contain added tag 'c'")
		}
	})

	t.Run("Patch ArrayAdd Idempotent", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"tags":["a","b"]}`), "user1")

		// Add element that already exists
		patchOps := `[{"op":"ArrayAdd","path":"/tags","value":"a"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != false {
			t.Error("idempotent ArrayAdd should succeed")
		}
	})

	t.Run("Patch ArrayRemove Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"tags":["a","b","c"]}`), "user1")

		patchOps := `[{"op":"ArrayRemove","path":"/tags","value":"b"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user2", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		// Verify the element was removed
		doc, _ := db.getChildByName("doc1")
		if bytes.Contains(doc.doc, []byte(`"b"`)) {
			t.Error("document should not contain removed tag 'b'")
		}
		if !bytes.Contains(doc.doc, []byte(`"a"`)) || !bytes.Contains(doc.doc, []byte(`"c"`)) {
			t.Error("document should still contain tags 'a' and 'c'")
		}
	})

	t.Run("Patch ArrayRemove Idempotent", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"tags":["a","b"]}`), "user1")

		// Remove element that doesn't exist
		patchOps := `[{"op":"ArrayRemove","path":"/tags","value":"z"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != false {
			t.Error("idempotent ArrayRemove should succeed")
		}
	})

	t.Run("Patch ObjectAdd Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"name":"test"}`), "user1")

		patchOps := `[{"op":"ObjectAdd","path":"/age","value":25}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user2", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		// Verify the property was added
		doc, _ := db.getChildByName("doc1")
		if !bytes.Contains(doc.doc, []byte(`"age"`)) || !bytes.Contains(doc.doc, []byte(`25`)) {
			t.Error("document should contain added property 'age'")
		}
	})

	t.Run("Patch ObjectAdd Idempotent", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"name":"test","age":30}`), "user1")

		// Add property that already exists
		patchOps := `[{"op":"ObjectAdd","path":"/age","value":25}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != false {
			t.Error("idempotent ObjectAdd should succeed")
		}

		// Verify original value is preserved
		doc, _ := db.getChildByName("doc1")
		if !bytes.Contains(doc.doc, []byte(`30`)) {
			t.Error("document should preserve original age value")
		}
	})

	t.Run("Patch Multiple Operations", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"name":"test","tags":["a","b"]}`), "user1")

		patchOps := `[
			{"op":"ArrayAdd","path":"/tags","value":"c"},
			{"op":"ObjectAdd","path":"/age","value":25},
			{"op":"ArrayRemove","path":"/tags","value":"a"}
		]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user2", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != false {
			t.Errorf("expected patchFailed=false, got %v: %v", response["patchFailed"], response["message"])
		}

		// Verify all operations were applied
		doc, _ := db.getChildByName("doc1")
		if bytes.Contains(doc.doc, []byte(`"a"`)) {
			t.Error("document should not contain removed tag 'a'")
		}
		if !bytes.Contains(doc.doc, []byte(`"c"`)) {
			t.Error("document should contain added tag 'c'")
		}
		if !bytes.Contains(doc.doc, []byte(`"age"`)) {
			t.Error("document should contain added property 'age'")
		}
	})

	t.Run("Patch Nested Path", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"user":{"tags":["a","b"]}}`), "user1")

		patchOps := `[{"op":"ArrayAdd","path":"/user/tags","value":"c"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != false {
			t.Errorf("expected patchFailed=false, got %v: %v", response["patchFailed"], response["message"])
		}
	})

	t.Run("Patch Document Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		patchOps := `[{"op":"ArrayAdd","path":"/tags","value":"a"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/nonexistent", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}
	})

	t.Run("Patch Database Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)

		patchOps := `[{"op":"ArrayAdd","path":"/tags","value":"a"}]`
		req := httptest.NewRequest("PATCH", "/v1/nonexistentDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}
	})

	t.Run("Patch On Collection", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		patchOps := `[{"op":"ArrayAdd","path":"/tags","value":"a"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})

	t.Run("Patch Invalid JSON", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"name":"test"}`), "user1")

		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(`{invalid json}`))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != true {
			t.Error("expected patchFailed=true for invalid JSON")
		}
	})

	t.Run("Patch Invalid Operation", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"name":"test"}`), "user1")

		patchOps := `[{"op":"InvalidOp","path":"/name","value":"new"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != true {
			t.Error("expected patchFailed=true for invalid operation")
		}
	})

	t.Run("Patch Path Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"name":"test"}`), "user1")

		patchOps := `[{"op":"ArrayAdd","path":"/nonexistent/tags","value":"a"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != true {
			t.Error("expected patchFailed=true for nonexistent path")
		}
		if !strings.Contains(response["message"].(string), "path not found") {
			t.Errorf("expected 'path not found' in message, got: %v", response["message"])
		}
	})

	t.Run("Patch ArrayAdd To Non-Array", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"name":"test"}`), "user1")

		patchOps := `[{"op":"ArrayAdd","path":"/name","value":"a"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != true {
			t.Error("expected patchFailed=true when adding to non-array")
		}
	})

	t.Run("Patch ObjectAdd To Array", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"tags":["a","b"]}`), "user1")

		patchOps := `[{"op":"ObjectAdd","path":"/tags/newprop","value":"x"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != true {
			t.Error("expected patchFailed=true when adding property to array")
		}
	})

	t.Run("Patch Malformed Path", func(t *testing.T) {
		root := NewRootDocument(indexFactory)

		patchOps := `[{"op":"ArrayAdd","path":"/tags","value":"a"}]`
		req := httptest.NewRequest("PATCH", "/v1/", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}
	})

	t.Run("Patch Updates Metadata", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"tags":["a"]}`), "user1")

		time.Sleep(2 * time.Millisecond)

		patchOps := `[{"op":"ArrayAdd","path":"/tags","value":"b"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user2", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		doc, _ := db.getChildByName("doc1")
		if doc.meta.lastModifiedBy != "user2" {
			t.Errorf("expected lastModifiedBy to be 'user2', got '%s'", doc.meta.lastModifiedBy)
		}
		if doc.meta.lastModifiedAt <= doc.meta.createdAt {
			t.Error("lastModifiedAt should be updated")
		}
	})

	t.Run("Patch Atomic Operations", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"tags":["a","b"],"name":"test"}`), "user1")

		// One valid and one invalid operation - all should fail
		patchOps := `[
			{"op":"ArrayAdd","path":"/tags","value":"c"},
			{"op":"ArrayAdd","path":"/nonexistent","value":"x"}
		]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != true {
			t.Error("expected patchFailed=true when any operation fails")
		}

		// Verify document was not modified at all
		doc, _ := db.getChildByName("doc1")
		if bytes.Contains(doc.doc, []byte(`"c"`)) {
			t.Error("document should not be modified when patch fails")
		}
	})

	t.Run("Patch Concurrent Updates Same Document", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"tags":[],"count":0}`), "user1")

		numClients := 20
		var wg sync.WaitGroup
		errors := make(chan error, numClients)

		for i := 0; i < numClients; i++ {
			wg.Add(1)
			go func(clientID int) {
				defer wg.Done()

				tag := fmt.Sprintf("tag%d", clientID)
				patchOps := fmt.Sprintf(`[{"op":"ArrayAdd","path":"/tags","value":"%s"}]`, tag)
				req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
				w := httptest.NewRecorder()
				root.Patch(w, req, fmt.Sprintf("user%d", clientID), nil)

				if w.Code != http.StatusOK {
					errors <- fmt.Errorf("client %d: expected 200, got %d", clientID, w.Code)
					return
				}

				var response map[string]interface{}
				json.Unmarshal(w.Body.Bytes(), &response)
				if response["patchFailed"] == true {
					errors <- fmt.Errorf("client %d: patch failed: %v", clientID, response["message"])
				}
			}(i)
		}

		wg.Wait()
		close(errors)

		for err := range errors {
			t.Error(err)
		}

		// Verify all tags were added
		doc, _ := db.getChildByName("doc1")
		for i := 0; i < numClients; i++ {
			tag := fmt.Sprintf("tag%d", i)
			if !bytes.Contains(doc.doc, []byte(tag)) {
				t.Errorf("document should contain tag '%s'", tag)
			}
		}
	})

	t.Run("Patch Concurrent Different Documents", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")

		numDocs := 20
		for i := 0; i < numDocs; i++ {
			db.upsertDocument(fmt.Sprintf("doc%d", i), []byte(`{"tags":[]}`), "user1")
		}

		var wg sync.WaitGroup
		errors := make(chan error, numDocs)

		for i := 0; i < numDocs; i++ {
			wg.Add(1)
			go func(docID int) {
				defer wg.Done()

				patchOps := `[{"op":"ArrayAdd","path":"/tags","value":"new"}]`
				req := httptest.NewRequest("PATCH", fmt.Sprintf("/v1/testDB/doc%d", docID), bytes.NewBufferString(patchOps))
				w := httptest.NewRecorder()
				root.Patch(w, req, "user1", nil)

				if w.Code != http.StatusOK {
					errors <- fmt.Errorf("doc %d: expected 200, got %d", docID, w.Code)
					return
				}

				var response map[string]interface{}
				json.Unmarshal(w.Body.Bytes(), &response)
				if response["patchFailed"] == true {
					errors <- fmt.Errorf("doc %d: patch failed: %v", docID, response["message"])
				}
			}(i)
		}

		wg.Wait()
		close(errors)

		for err := range errors {
			t.Error(err)
		}

		// Verify all documents were patched
		for i := 0; i < numDocs; i++ {
			doc, exists := db.getChildByName(fmt.Sprintf("doc%d", i))
			if !exists {
				t.Errorf("doc%d should exist", i)
				continue
			}
			if !bytes.Contains(doc.doc, []byte(`"new"`)) {
				t.Errorf("doc%d should contain patched value", i)
			}
		}
	})

	t.Run("Patch Concurrent Mixed Operations", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"items":["initial"],"props":{}}`), "user1")

		numOperations := 30
		var wg sync.WaitGroup
		successCount := sync.WaitGroup{}
		successCount.Add(0)

		for i := 0; i < numOperations; i++ {
			wg.Add(1)
			go func(opID int) {
				defer wg.Done()

				var patchOps string
				if opID%3 == 0 {
					patchOps = fmt.Sprintf(`[{"op":"ArrayAdd","path":"/items","value":"item%d"}]`, opID)
				} else if opID%3 == 1 {
					patchOps = fmt.Sprintf(`[{"op":"ObjectAdd","path":"/prop%d","value":%d}]`, opID, opID)
				} else {
					patchOps = `[{"op":"ArrayRemove","path":"/items","value":"initial"}]`
				}

				req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
				w := httptest.NewRecorder()
				root.Patch(w, req, fmt.Sprintf("user%d", opID), nil)

				if w.Code == http.StatusOK {
					var response map[string]interface{}
					json.Unmarshal(w.Body.Bytes(), &response)
					if response["patchFailed"] == false {
						successCount.Add(1)
					}
				}
			}(i)
		}

		wg.Wait()

		// Just verify the document is still valid JSON and not corrupted
		doc, exists := db.getChildByName("doc1")
		if !exists {
			t.Fatal("document should still exist")
		}

		var parsed map[string]interface{}
		if err := json.Unmarshal(doc.doc, &parsed); err != nil {
			t.Errorf("document should still be valid JSON: %v", err)
		}
	})

	t.Run("Patch With Schema Validation", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"name":"test","age":25}`), "user1")

		// A simple schema that requires 'name' to be a string and 'age' to be a number
		compiler := jsonschema.NewCompiler()
		schema, err := compiler.Compile("../test_files/schemas/schema1.json")
		if err != nil {
			t.Fatalf("Failed to compile schema: %v", err)
		}

		// Valid patch
		patchOps := `[{"op":"ObjectAdd","path":"/tags","value":["a","b"]}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", schema)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != false {
			t.Errorf("valid patch should succeed: %v", response["message"])
		}
	})

	t.Run("Patch Array Index Access", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"items":[{"tags":["a","b"]},{"tags":["c","d"]}]}`), "user1")

		// Add to nested array at index 0
		patchOps := `[{"op":"ArrayAdd","path":"/items/0/tags","value":"z"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != false {
			t.Errorf("expected patchFailed=false, got %v: %v", response["patchFailed"], response["message"])
		}

		// Verify the nested array was updated
		doc, _ := db.getChildByName("doc1")
		if !bytes.Contains(doc.doc, []byte(`"z"`)) {
			t.Error("document should contain added tag 'z' in nested array")
		}
	})

	t.Run("Patch Empty Path Error", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"name":"test"}`), "user1")

		patchOps := `[{"op":"ArrayAdd","path":"","value":"a"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != true {
			t.Error("expected patchFailed=true for empty path")
		}
	})

	t.Run("Patch Missing Required Fields", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"name":"test"}`), "user1")

		// Missing 'op' field
		patchOps := `[{"path":"/tags","value":"a"}]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/doc1", bytes.NewBufferString(patchOps))
		w := httptest.NewRecorder()
		root.Patch(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != true {
			t.Error("expected patchFailed=true for missing op field")
		}
	})
}

// TestBroadcastFunctions covers subscription broadcasting
func TestBroadcastFunctions(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("BroadcastUpdate", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		doc := newDocument("/testDB/doc1", []byte(`{"test":"data"}`), "user1", indexFactory)
		coll := newCollection("/testDB", indexFactory)

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.docSubscribers, "/testDB/doc1", ch, doc)

		sh.BroadcastUpdate("/testDB/doc1", doc, coll)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Errorf("expected update event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("expected to receive update event")
		}

		sh.removeSubscriber(sh.docSubscribers, "/testDB/doc1", ch)
		close(ch)
	})

	t.Run("BroadcastUpdate Nil Document", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		sh.BroadcastUpdate("/testDB/doc1", nil, nil)
	})

	t.Run("BroadcastUpdate Different Instance", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		doc1 := newDocument("/testDB/doc1", []byte(`{"test":"data"}`), "user1", indexFactory)
		doc2 := newDocument("/testDB/doc1", []byte(`{"test":"data2"}`), "user2", indexFactory)
		coll := newCollection("/testDB", indexFactory)

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.docSubscribers, "/testDB/doc1", ch, doc1)

		// Broadcast update for doc2 (different instance)
		sh.BroadcastUpdate("/testDB/doc1", doc2, coll)

		select {
		case <-ch:
			t.Error("should not receive event for different instance")
		case <-time.After(100 * time.Millisecond):
			// Correct - no event received
		}

		sh.removeSubscriber(sh.docSubscribers, "/testDB/doc1", ch)
		close(ch)
	})

	t.Run("BroadcastUpdate To Collection Subscriber", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		doc := newDocument("/testDB/doc1", []byte(`{"test":"data"}`), "user1", indexFactory)
		coll := newCollection("/testDB", indexFactory)

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.collectionSubscribers, "/testDB", ch, coll)

		sh.BroadcastUpdate("/testDB/doc1", doc, coll)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Errorf("expected update event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("expected collection subscriber to receive update event")
		}

		sh.removeSubscriber(sh.collectionSubscribers, "/testDB", ch)
		close(ch)
	})

	t.Run("BroadcastUpdate To Collection Subscriber Different Instance", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		doc := newDocument("/testDB/doc1", []byte(`{"test":"data"}`), "user1", indexFactory)
		coll1 := newCollection("/testDB", indexFactory)
		coll2 := newCollection("/testDB", indexFactory) // Different instance

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.collectionSubscribers, "/testDB", ch, coll1)

		// Broadcast with coll2 (different instance)
		sh.BroadcastUpdate("/testDB/doc1", doc, coll2)

		select {
		case <-ch:
			t.Error("collection subscriber should not receive event for different collection instance")
		case <-time.After(100 * time.Millisecond):
			// Correct - no event received
		}

		sh.removeSubscriber(sh.collectionSubscribers, "/testDB", ch)
		close(ch)
	})

	t.Run("BroadcastDelete", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		coll := newCollection("/testDB", indexFactory)

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.docSubscribers, "/testDB/doc1", ch, nil)

		sh.BroadcastDelete("/testDB/doc1", coll)

		select {
		case ev := <-ch:
			if ev.eventType != "delete" {
				t.Errorf("expected delete event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("expected to receive delete event")
		}

		sh.removeSubscriber(sh.docSubscribers, "/testDB/doc1", ch)
		close(ch)
	})

	t.Run("BroadcastDelete To Collection Subscriber", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		coll := newCollection("/testDB", indexFactory)

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.collectionSubscribers, "/testDB", ch, coll)

		sh.BroadcastDelete("/testDB/doc1", coll)

		select {
		case ev := <-ch:
			if ev.eventType != "delete" {
				t.Errorf("expected delete event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("expected collection subscriber to receive delete event")
		}

		sh.removeSubscriber(sh.collectionSubscribers, "/testDB", ch)
		close(ch)
	})

	t.Run("BroadcastCollectionDelete", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		coll := newCollection("/testDB/coll1", indexFactory)

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.collectionSubscribers, "/testDB/coll1", ch, coll)

		sh.BroadcastCollectionDelete("/testDB/coll1", coll)

		select {
		case ev := <-ch:
			if ev.eventType != "delete" {
				t.Errorf("expected delete event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("expected to receive delete event")
		}

		sh.removeSubscriber(sh.collectionSubscribers, "/testDB/coll1", ch)
		close(ch)
	})

	t.Run("BroadcastCollectionDelete Different Instance", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		coll1 := newCollection("/testDB/coll1", indexFactory)
		coll2 := newCollection("/testDB/coll1", indexFactory) // Different instance

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.collectionSubscribers, "/testDB/coll1", ch, coll1)

		sh.BroadcastCollectionDelete("/testDB/coll1", coll2)

		select {
		case <-ch:
			t.Error("should not receive event for different collection instance")
		case <-time.After(100 * time.Millisecond):
			// Correct - no event received
		}

		sh.removeSubscriber(sh.collectionSubscribers, "/testDB/coll1", ch)
		close(ch)
	})
}

// TestSubscriptionHelpers covers subscription helper functions
func TestSubscriptionHelpers(t *testing.T) {
	t.Run("NextEventID", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		id1 := sh.nextEventID()
		id2 := sh.nextEventID()

		if id1 == id2 {
			t.Error("event IDs should be unique")
		}
	})

	t.Run("GetParentPath", func(t *testing.T) {
		tests := []struct {
			path     string
			expected string
		}{
			{"/db/doc", "/db"},
			{"/db/doc/coll", "/db/doc"},
			{"/db", ""},
			{"", ""},
			{"/", ""},
			{"/db/", ""},
		}

		for _, tt := range tests {
			result := getParentPath(tt.path)
			if result != tt.expected {
				t.Errorf("getParentPath(%q) = %q, want %q", tt.path, result, tt.expected)
			}
		}
	})

	t.Run("AddSubscriber", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		indexFactory := &SimpleMapIndexFactory{}
		ch := make(chan sseEvent, 1)
		doc := newDocument("/test/path", []byte(`{}`), "user1", indexFactory)

		sh.addSubscriber(sh.docSubscribers, "/test/path", ch, doc)

		if len(sh.docSubscribers["/test/path"]) != 1 {
			t.Error("subscriber was not added")
		}

		if sh.docSubscribers["/test/path"][0].instance != doc {
			t.Error("subscriber instance not set correctly")
		}

		sh.removeSubscriber(sh.docSubscribers, "/test/path", ch)
		close(ch)
	})

	t.Run("RemoveSubscriber", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		ch := make(chan sseEvent, 1)
		sh.docSubscribers["/test/path"] = []subscriptionInfo{{ch: ch, instance: nil}}

		sh.removeSubscriber(sh.docSubscribers, "/test/path", ch)

		if len(sh.docSubscribers["/test/path"]) != 0 {
			t.Error("subscriber was not removed")
		}

		close(ch)
	})

	t.Run("SendToSubscribers", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		indexFactory := &SimpleMapIndexFactory{}
		doc := newDocument("/test/doc", []byte(`{}`), "user1", indexFactory)

		ch1 := make(chan sseEvent, 1)
		ch2 := make(chan sseEvent, 1)
		subs := []subscriptionInfo{
			{ch: ch1, instance: doc},
			{ch: ch2, instance: doc},
		}

		ev := sseEvent{eventType: "test", data: "data", id: "1"}
		sh.sendToSubscribers(subs, ev, doc)

		select {
		case received := <-ch1:
			if received.eventType != "test" {
				t.Error("incorrect event type received")
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("expected to receive event")
		}

		close(ch1)
		close(ch2)
	})

	t.Run("SendToSubscribers Different Instance", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		indexFactory := &SimpleMapIndexFactory{}
		doc1 := newDocument("/test/doc", []byte(`{}`), "user1", indexFactory)
		doc2 := newDocument("/test/doc", []byte(`{}`), "user2", indexFactory)

		ch := make(chan sseEvent, 1)
		subs := []subscriptionInfo{{ch: ch, instance: doc1}}

		ev := sseEvent{eventType: "test", data: "data", id: "1"}
		sh.sendToSubscribers(subs, ev, doc2) // Different instance

		select {
		case <-ch:
			t.Error("should not receive event for different instance")
		case <-time.After(100 * time.Millisecond):
			// Correct - no event received
		}

		close(ch)
	})

	t.Run("SendToSubscribers Full Channel", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		indexFactory := &SimpleMapIndexFactory{}
		doc := newDocument("/test/doc", []byte(`{}`), "user1", indexFactory)

		ch := make(chan sseEvent) // No buffer
		subs := []subscriptionInfo{{ch: ch, instance: doc}}

		ev := sseEvent{eventType: "test", data: "data", id: "1"}

		done := make(chan bool)
		go func() {
			sh.sendToSubscribers(subs, ev, doc)
			done <- true
		}()

		select {
		case <-done:
			// Success - didn't block (event was dropped)
		case <-time.After(200 * time.Millisecond):
			t.Error("sendToSubscribers blocked on full channel")
		}

		close(ch)
	})
}

// TestSubscribeHandler covers SSE subscription handling
func TestSubscribeHandler(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Subscribe to Document", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		doc := newDocument("/testDB/doc1", []byte(`{"test":"data"}`), "user1", indexFactory)

		req := httptest.NewRequest("GET", "/v1/testDB/doc1?mode=subscribe", nil)
		w := httptest.NewRecorder()

		done := make(chan bool)
		go func() {
			sh.SubscribeHandler(w, req, doc, "/testDB/doc1", true, false, doc, nil)
			done <- true
		}()

		time.Sleep(50 * time.Millisecond)

		sh.subscribersMtx.Lock()
		subCount := len(sh.docSubscribers["/testDB/doc1"])
		sh.subscribersMtx.Unlock()

		if subCount != 1 {
			t.Errorf("expected 1 subscriber, got %d", subCount)
		}

		// Clean up by removing from map (channel will be closed by SubscribeHandler)
		sh.subscribersMtx.Lock()
		delete(sh.docSubscribers, "/testDB/doc1")
		sh.subscribersMtx.Unlock()

		time.Sleep(50 * time.Millisecond)
	})

	t.Run("Subscribe to Collection", func(t *testing.T) {
		sh := NewSubscriptionHandler()
		coll := newCollection("/testDB", indexFactory)

		req := httptest.NewRequest("GET", "/v1/testDB?mode=subscribe", nil)
		w := httptest.NewRecorder()

		done := make(chan bool)
		go func() {
			sh.SubscribeHandler(w, req, coll, "/testDB", false, true, nil, coll)
			done <- true
		}()

		time.Sleep(50 * time.Millisecond)

		sh.subscribersMtx.Lock()
		subCount := len(sh.collectionSubscribers["/testDB"])
		sh.subscribersMtx.Unlock()

		if subCount != 1 {
			t.Errorf("expected 1 subscriber, got %d", subCount)
		}

		// Clean up by removing from map (channel will be closed by SubscribeHandler)
		sh.subscribersMtx.Lock()
		delete(sh.collectionSubscribers, "/testDB")
		sh.subscribersMtx.Unlock()

		time.Sleep(50 * time.Millisecond)
	})
}

// TestHTTPGetWithSubscribe covers GET request with subscribe mode
func TestHTTPGetWithSubscribe(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)
	db := root.createDatabaseCollection("testDB")
	db.upsertDocument("doc1", []byte(`{"key":"value"}`), "user1")

	t.Run("Get with Subscribe Mode", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/v1/testDB/doc1?mode=subscribe", nil)
		w := httptest.NewRecorder()

		done := make(chan bool)
		go func() {
			root.Get(w, req, "user1")
			done <- true
		}()

		time.Sleep(50 * time.Millisecond)

		root.subscriptions.subscribersMtx.Lock()
		subCount := len(root.subscriptions.docSubscribers["/testDB/doc1"])
		root.subscriptions.subscribersMtx.Unlock()

		if subCount != 1 {
			t.Errorf("expected 1 subscriber, got %d", subCount)
		}

		// Clean up by removing from map (channel will be closed by SubscribeHandler)
		root.subscriptions.subscribersMtx.Lock()
		delete(root.subscriptions.docSubscribers, "/testDB/doc1")
		root.subscriptions.subscribersMtx.Unlock()

		time.Sleep(50 * time.Millisecond)
	})
}

// TestComplexNestedOperations covers complex nested document/collection operations
func TestComplexNestedOperations(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)
	db := root.createDatabaseCollection("testDB")

	t.Run("Create Deeply Nested Structure", func(t *testing.T) {
		doc1, _ := db.upsertDocument("doc1", []byte(`{}`), "user1")
		coll1, _ := doc1.insertCollectionIfNotExists("coll1")
		doc2, _ := coll1.upsertDocument("doc2", []byte(`{}`), "user1")
		coll2, _ := doc2.insertCollectionIfNotExists("coll2")
		doc3, _ := coll2.upsertDocument("doc3", []byte(`{"deep":"value"}`), "user1")

		if doc3.getPath() != "/doc1/coll1/doc2/coll2/doc3" {
			t.Errorf("incorrect deeply nested path: %s", doc3.getPath())
		}

		result, err := traversePath(db, []string{"doc1", "coll1", "doc2", "coll2", "doc3"})
		if err != nil {
			t.Fatalf("traversal failed: %v", err)
		}
		if result != doc3 {
			t.Error("traversal did not return correct document")
		}
	})

	t.Run("HTTP PUT Deeply Nested", func(t *testing.T) {
		doc1, _ := db.upsertDocument("docA", []byte(`{}`), "user1")
		coll1, _ := doc1.insertCollectionIfNotExists("collA")

		body := bytes.NewBuffer([]byte(`{"nested":"data"}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/docA/collA/docB", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}

		docB, exists := coll1.getChildByName("docB")
		if !exists {
			t.Error("deeply nested document was not created")
		}
		if !bytes.Contains(docB.doc, []byte("nested")) {
			t.Error("document content incorrect")
		}
	})

	t.Run("HTTP DELETE Deeply Nested", func(t *testing.T) {
		req := httptest.NewRequest("DELETE", "/v1/testDB/docA/collA/docB", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

		if w.Code != http.StatusNoContent {
			t.Errorf("expected 204, got %d", w.Code)
		}
	})
}

// TestConcurrentAccess covers concurrent operations
func TestConcurrentAccess(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)
	db := root.createDatabaseCollection("testDB")

	t.Run("Concurrent Document Updates", func(t *testing.T) {
		doc, _ := db.upsertDocument("concurrent", []byte(`{"count":0}`), "user1")

		done := make(chan bool)
		for i := 0; i < 10; i++ {
			go func(n int) {
				content := []byte(fmt.Sprintf(`{"count":%d}`, n))
				doc.updateContent(content, fmt.Sprintf("user%d", n))
				done <- true
			}(i)
		}

		for i := 0; i < 10; i++ {
			<-done
		}

		if len(doc.doc) == 0 {
			t.Error("document content is empty after concurrent updates")
		}
	})

	t.Run("Concurrent Collection Operations", func(t *testing.T) {
		done := make(chan bool)

		for i := 0; i < 10; i++ {
			go func(n int) {
				name := fmt.Sprintf("doc%d", n)
				content := []byte(fmt.Sprintf(`{"id":%d}`, n))
				db.upsertDocument(name, content, "user1")
				done <- true
			}(i)
		}

		for i := 0; i < 10; i++ {
			<-done
		}

		docs, err := db.queryCollection("","")
		if err != nil {
			t.Fatalf("ListAllInCollection failed: %v", err)
		}
		if len(docs) < 10 {
			t.Errorf("expected at least 10 documents, got %d", len(docs))
		}
	})
}

// TestEdgeCases covers various edge cases
func TestEdgeCases(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Empty Document Content", func(t *testing.T) {
		doc := newDocument("/empty", []byte{}, "user1", indexFactory)
		if len(doc.doc) != 0 {
			t.Error("expected empty document content")
		}

		replaced := doc.updateContent([]byte(`{"new":"content"}`), "user2")
		if replaced {
			t.Error("should not report replaced for empty initial content")
		}
	})

	t.Run("Very Long Path", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("db")

		current := interface{}(db)
		for i := 0; i < 10; i++ {
			if coll, ok := current.(*Collection); ok {
				doc, _ := coll.upsertDocument(fmt.Sprintf("doc%d", i), []byte(`{}`), "user1")
				current = doc
			} else if doc, ok := current.(*Document); ok {
				coll, _ := doc.insertCollectionIfNotExists(fmt.Sprintf("coll%d", i))
				current = coll
			}
		}

		if current == nil {
			t.Error("failed to create long nested structure")
		}
	})

	t.Run("Special Characters in Names", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")

		specialNames := []string{
			"doc-with-dashes",
			"doc_with_underscores",
			"doc.with.dots",
			"doc123",
		}

		for _, name := range specialNames {
			doc, replaced := db.upsertDocument(name, []byte(`{}`), "user1")
			if replaced {
				t.Errorf("should not replace for new document: %s", name)
			}
			if doc == nil {
				t.Errorf("failed to create document with name: %s", name)
			}
		}
	})

	t.Run("Overwrite Collection with Same Name", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		doc, _ := db.upsertDocument("doc1", []byte(`{}`), "user1")

		coll1, err := doc.insertCollectionIfNotExists("coll")
		if err != nil {
			t.Fatalf("Failed to create initial collection: %v", err)
		}
		coll1.upsertDocument("child", []byte(`{"version":1}`), "user1")

		// Attempting to insert a collection with the same name should fail
		coll2, err := doc.insertCollectionIfNotExists("coll")
		if err == nil {
			t.Error("Expected error when inserting collection that already exists")
		}
		if coll2 != nil {
			t.Error("Should not return a collection when insert fails")
		}

		// Verify the original collection still exists with its data
		existingColl, exists := doc.getChildCollectionByName("coll")
		if !exists {
			t.Fatal("Original collection should still exist")
		}
		docs, _ := existingColl.queryCollection("","")
		if len(docs) != 1 {
			t.Error("Original collection should still have its document")
		}
	})
}

// TestHTTPResponseHeaders covers HTTP response header handling
func TestHTTPResponseHeaders(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)
	root.createDatabaseCollection("testDB")

	t.Run("CORS Headers on GET", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/v1/testDB", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "user1")

		if w.Header().Get("Access-Control-Allow-Origin") != "*" {
			t.Error("missing CORS header")
		}
	})

	t.Run("Content-Type on GET", func(t *testing.T) {
		req := httptest.NewRequest("GET", "/v1/testDB", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "user1")

		if w.Header().Get("Content-Type") != "application/json" {
			t.Error("incorrect content-type header")
		}
	})
}

// TestLocationHeader covers Location header in POST and PUT responses
func TestLocationHeader(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("POST Document - Location Header Set", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		body := bytes.NewBuffer([]byte(`{"name":"John","age":30}`))
		req := httptest.NewRequest("POST", "/v1/testDB", body)
		w := httptest.NewRecorder()

		root.Post(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location == "" {
			t.Error("Location header not set for POST")
		}

		if !strings.HasPrefix(location, "/v1/testDB/") {
			t.Errorf("Location header has wrong prefix: %s", location)
		}

		// Verify the location is valid by parsing response
		var response map[string]string
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["uri"] != location {
			t.Errorf("Location header (%s) doesn't match response uri (%s)", location, response["uri"])
		}
	})

	t.Run("POST Nested Document - Location Header Set", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		doc, _ := db.upsertDocument("doc1", []byte(`{}`), "user1")
		doc.insertCollectionIfNotExists("coll1")

		body := bytes.NewBuffer([]byte(`{"test":"data"}`))
		req := httptest.NewRequest("POST", "/v1/testDB/doc1/coll1", body)
		w := httptest.NewRecorder()

		root.Post(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location == "" {
			t.Error("Location header not set for nested POST")
		}

		if !strings.HasPrefix(location, "/v1/testDB/doc1/coll1/") {
			t.Errorf("Location header has wrong prefix: %s", location)
		}
	})

	t.Run("PUT New Document - Location Header Set", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		body := bytes.NewBuffer([]byte(`{"name":"Jane"}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/user1", body)
		w := httptest.NewRecorder()

		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location == "" {
			t.Error("Location header not set for PUT (new document)")
		}

		expectedLocation := "/v1/testDB/user1"
		if location != expectedLocation {
			t.Errorf("Location header = %s, want %s", location, expectedLocation)
		}

		// Verify the location matches response
		var response map[string]string
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["uri"] != location {
			t.Errorf("Location header (%s) doesn't match response uri (%s)", location, response["uri"])
		}
	})

	t.Run("PUT Update Existing Document - Location Header Set", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("user1", []byte(`{"name":"Original"}`), "user1")

		body := bytes.NewBuffer([]byte(`{"name":"Updated"}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/user1", body)
		w := httptest.NewRecorder()

		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusOK {
			t.Errorf("expected 200, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location == "" {
			t.Error("Location header not set for PUT (update)")
		}

		expectedLocation := "/v1/testDB/user1"
		if location != expectedLocation {
			t.Errorf("Location header = %s, want %s", location, expectedLocation)
		}
	})

	t.Run("PUT New Collection - Location Header Set", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{}`), "user1")

		req := httptest.NewRequest("PUT", "/v1/testDB/doc1/coll1", nil)
		w := httptest.NewRecorder()

		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location == "" {
			t.Error("Location header not set for PUT (new collection)")
		}

		expectedLocation := "/v1/testDB/doc1/coll1"
		if location != expectedLocation {
			t.Errorf("Location header = %s, want %s", location, expectedLocation)
		}

		// Verify the location matches response
		var response map[string]string
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["uri"] != location {
			t.Errorf("Location header (%s) doesn't match response uri (%s)", location, response["uri"])
		}
	})

	t.Run("PUT Deeply Nested Document - Location Header Set", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		doc1, _ := db.upsertDocument("doc1", []byte(`{}`), "user1")
		coll1, _ := doc1.insertCollectionIfNotExists("coll1")
		doc2, _ := coll1.upsertDocument("doc2", []byte(`{}`), "user1")
		doc2.insertCollectionIfNotExists("coll2")

		body := bytes.NewBuffer([]byte(`{"deep":"value"}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/doc1/coll1/doc2/coll2/doc3", body)
		w := httptest.NewRecorder()

		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location == "" {
			t.Error("Location header not set for deeply nested PUT")
		}

		expectedLocation := "/v1/testDB/doc1/coll1/doc2/coll2/doc3"
		if location != expectedLocation {
			t.Errorf("Location header = %s, want %s", location, expectedLocation)
		}
	})

	t.Run("PUT with NoOverwrite Mode - Location Header Set", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		body := bytes.NewBuffer([]byte(`{"data":"first"}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/doc1?mode=nooverwrite", body)
		w := httptest.NewRecorder()

		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusCreated {
			t.Errorf("expected 201, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location == "" {
			t.Error("Location header not set for PUT with nooverwrite mode")
		}

		expectedLocation := "/v1/testDB/doc1"
		if location != expectedLocation {
			t.Errorf("Location header = %s, want %s", location, expectedLocation)
		}
	})

	t.Run("POST Multiple Documents - Unique Locations", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		locations := make(map[string]bool)

		// Create 5 documents via POST
		for i := 0; i < 5; i++ {
			body := bytes.NewBuffer([]byte(fmt.Sprintf(`{"index":%d}`, i)))
			req := httptest.NewRequest("POST", "/v1/testDB", body)
			w := httptest.NewRecorder()

			root.Post(w, req, "user1", nil)

			if w.Code != http.StatusCreated {
				t.Errorf("POST %d: expected 201, got %d", i, w.Code)
			}

			location := w.Header().Get("Location")
			if location == "" {
				t.Errorf("POST %d: Location header not set", i)
			}

			// Check for uniqueness
			if locations[location] {
				t.Errorf("POST %d: Duplicate location %s", i, location)
			}
			locations[location] = true
		}

		// Should have 5 unique locations
		if len(locations) != 5 {
			t.Errorf("Expected 5 unique locations, got %d", len(locations))
		}
	})

	t.Run("Location Header Format", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("myDatabase")

		body := bytes.NewBuffer([]byte(`{"test":"value"}`))
		req := httptest.NewRequest("PUT", "/v1/myDatabase/myDocument", body)
		w := httptest.NewRecorder()

		root.Put(w, req, "user1", nil)

		location := w.Header().Get("Location")

		// Location should be an absolute path starting with /v1/
		if !strings.HasPrefix(location, "/v1/") {
			t.Errorf("Location should start with /v1/, got: %s", location)
		}

		// Should not have trailing slash
		if strings.HasSuffix(location, "/") {
			t.Errorf("Location should not have trailing slash: %s", location)
		}

		// Should contain database name
		if !strings.Contains(location, "myDatabase") {
			t.Errorf("Location should contain database name: %s", location)
		}

		// Should contain document name
		if !strings.Contains(location, "myDocument") {
			t.Errorf("Location should contain document name: %s", location)
		}
	})
}

// TestLocationHeaderErrors covers error cases that should not set Location header
func TestLocationHeaderErrors(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("PUT NoOverwrite Conflict - No Location Header", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"original":"data"}`), "user1")

		body := bytes.NewBuffer([]byte(`{"new":"data"}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/doc1?mode=nooverwrite", body)
		w := httptest.NewRecorder()

		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusPreconditionFailed {
			t.Errorf("expected 412, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location != "" {
			t.Errorf("Location header should not be set on error, got: %s", location)
		}
	})

	t.Run("POST Invalid JSON - No Location Header", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		body := bytes.NewBuffer([]byte(`{invalid json`))
		req := httptest.NewRequest("POST", "/v1/testDB", body)
		w := httptest.NewRecorder()

		root.Post(w, req, "user1", nil)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected 400, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location != "" {
			t.Errorf("Location header should not be set on error, got: %s", location)
		}
	})

	t.Run("POST to Non-existent Database - No Location Header", func(t *testing.T) {
		root := NewRootDocument(indexFactory)

		body := bytes.NewBuffer([]byte(`{"data":"value"}`))
		req := httptest.NewRequest("POST", "/v1/nonExistentDB", body)
		w := httptest.NewRecorder()

		root.Post(w, req, "user1", nil)

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location != "" {
			t.Errorf("Location header should not be set on error, got: %s", location)
		}
	})

	t.Run("PUT to Non-existent Path - No Location Header", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		body := bytes.NewBuffer([]byte(`{"data":"value"}`))
		req := httptest.NewRequest("PUT", "/v1/testDB/nonExistent/doc1", body)
		w := httptest.NewRecorder()

		root.Put(w, req, "user1", nil)

		if w.Code != http.StatusNotFound {
			t.Errorf("expected 404, got %d", w.Code)
		}

		location := w.Header().Get("Location")
		if location != "" {
			t.Errorf("Location header should not be set on error, got: %s", location)
		}
	})
}
