package database

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// ALL OF THESE ARE HELPERS FOR THE TESTS SINCE NO IMPORTS.

// loadSchema1 loads a JSON schema from a test file for validating documents.
func loadSchema1(t *testing.T) *jsonschema.Schema {
	t.Helper()
	compiler := jsonschema.NewCompiler()
	schema, err := compiler.Compile("../test_files/schemas/schema1.json")
	if err != nil {
		t.Fatalf("Failed to compile schema: %v", err)
	}
	return schema
}

// simpleMapIndex is a thread-safe in-memory map that implements DBIndex.
type simpleMapIndex[K comparable, V any] struct {
	mtx sync.RWMutex
	m   map[K]V
}

// newSimpleMapIndex creates a new empty simpleMapIndex.
func newSimpleMapIndex[K comparable, V any]() *simpleMapIndex[K, V] {
	return &simpleMapIndex[K, V]{m: make(map[K]V)}
}

// Upsert inserts or updates a value in the index using the provided callback.
//
// Returns true if the operation succeeded, or an error if the callback failed.
func (s *simpleMapIndex[K, V]) Upsert(
	key K,
	onUpsert func(key K, currValue V, exists bool) (newValue V, err error),
) (bool, error) {
	s.mtx.Lock()
	defer s.mtx.Unlock()

	curr, ok := s.m[key]
	newVal, err := onUpsert(key, curr, ok)
	if err != nil {
		return false, err
	}
	s.m[key] = newVal
	return true, nil
}

// Remove deletes a key from the index and optionally calls a callback.
//
// Returns the removed value, a boolean indicating success, and an error if any.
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
	delete(s.m, key)
	return curr, true, nil
}

// Find retrieves a value by key. Returns the value and true if found.
func (s *simpleMapIndex[K, V]) Find(key K) (foundValue V, found bool) {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	v, ok := s.m[key]
	return v, ok
}

// Query returns a sequence of key-value pairs between start and end.
// Supports cancellation via context.
func (s *simpleMapIndex[K, V]) Query(ctx context.Context, start K, end K) (iter.Seq2[K, V], error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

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

	keys := make([]K, 0, len(snapshot))
	for k := range snapshot {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		return fmt.Sprintf("%v", keys[i]) < fmt.Sprintf("%v", keys[j])
	})

	seq := func(yield func(K, V) bool) {
		var zeroK K
		for _, k := range keys {
			select {
			case <-ctx.Done():
				return
			default:
			}
			if fmt.Sprintf("%v", start) != fmt.Sprintf("%v", zeroK) && fmt.Sprintf("%v", k) < fmt.Sprintf("%v", start) {
				continue
			}
			if fmt.Sprintf("%v", end) != fmt.Sprintf("%v", zeroK) && fmt.Sprintf("%v", k) > fmt.Sprintf("%v", end) {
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

// mustMarshal serializes a value to JSON and panics on failure.
func mustMarshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("failed to marshal json: %v", err))
	}
	return b
}

// SimpleMapIndexFactory creates new simpleMapIndex instances for documents or collections.
type SimpleMapIndexFactory struct{}

// NewDocumentIndex creates a new document index.
func (f *SimpleMapIndexFactory) NewDocumentIndex() DBIndex[string, *Document] {
	return newSimpleMapIndex[string, *Document]()
}

// NewCollectionIndex creates a new collection index.
func (f *SimpleMapIndexFactory) NewCollectionIndex() DBIndex[string, *Collection] {
	return newSimpleMapIndex[string, *Collection]()
}

//TESTS BEGIN HERE

// TestRootDocument ensures basic database creation, retrieval, and deletion.
func TestRootDocument(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)

	// Create database
	db := root.createDatabaseCollection("testDB")
	if db == nil {
		t.Fatal("createDatabaseCollection() returned nil")
	}

	// Get database
	gotDb, exists := root.getChildCollectionByName("testDB")
	if !exists || gotDb != db {
		t.Error("failed to retrieve created database")
	}

	// Delete database
	if !root.deleteDatabaseCollection("testDB") {
		t.Error("failed to delete database")
	}
	if _, exists := root.getChildCollectionByName("testDB"); exists {
		t.Error("database still exists after deletion")
	}

	// Delete non-existent database
	if root.deleteDatabaseCollection("nonExistent") {
		t.Error("should not delete non-existent database")
	}
}

// TestCollection validates creating, updating, querying, and deleting documents.
func TestCollection(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)
	db := root.createDatabaseCollection("testDB")
	user := "testUser1"
	docContent := mustMarshal(map[string]string{"testDoc": "testInfo1"})

	// Upsert new document
	doc, replaced := db.upsertDocument("testDoc1", docContent, user)
	if replaced || doc == nil || doc.getPath() != "/testDoc1" {
		t.Error("new document upsert failed")
	}

	// Get document
	gotDoc, exists := db.getChildByName("testDoc1")
	if !exists || !bytes.Equal(gotDoc.doc, docContent) {
		t.Error("failed to retrieve document")
	}

	// Upsert existing document
	newContent := mustMarshal(map[string]string{"testDoc": "testInfo2"})
	doc, replaced = db.upsertDocument("testDoc1", newContent, "testUser2")
	if !replaced || !bytes.Equal(doc.doc, newContent) || doc.meta.lastModifiedBy != "testUser2" {
		t.Error("document update failed")
	}

	// List documents
	db.upsertDocument("testDoc2", []byte(`{}`), user)
	db.upsertDocument("testDoc3", []byte(`{}`), user)
	docs, err := db.queryCollection("", "")
	if err != nil || len(docs) != 3 {
		t.Errorf("queryCollection failed: got %d docs, want 3", len(docs))
	}

	// Delete document
	deleted, err := db.deleteDocument("testDoc1")
	if err != nil || !deleted {
		t.Error("failed to delete document")
	}
	if _, exists := db.getChildByName("testDoc1"); exists {
		t.Error("document still exists after deletion")
	}
}

// TestDocument checks document metadata, nested collections, and JSON marshaling.
func TestDocument(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	doc := newDocument("/testDoc1", []byte(`{"testDoc":"testInfo1"}`), "testUser1", indexFactory)

	if doc.meta.createdBy != "testUser1" || doc.meta.lastModifiedBy != "testUser1" {
		t.Error("incorrect initial metadata")
	}

	// Nested collections
	subC, err := doc.insertCollectionIfNotExists("testColl1")
	if err != nil || subC.getPath() != "/testDoc1/testColl1" {
		t.Error("failed to create sub-collection")
	}
	gotSubC, exists := doc.getChildCollectionByName("testColl1")
	if !exists || gotSubC != subC {
		t.Error("failed to retrieve sub-collection")
	}

	// Insert collection if not exists (duplicate)
	_, err = doc.insertCollectionIfNotExists("testColl1")
	if err == nil {
		t.Error("should fail when inserting existing collection")
	}

	// Delete nested collection
	deleted, err := doc.deleteCollection("testColl1")
	if err != nil || !deleted {
		t.Error("failed to delete sub-collection")
	}
	if _, exists := doc.getChildCollectionByName("testColl1"); exists {
		t.Error("sub-collection still exists")
	}

	// MarshalJSON
	jsonBytes, err := doc.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON failed: %v", err)
	}
	requiredFields := []string{`"path":"/testDoc1"`, `"doc":{"testDoc":"testInfo1"}`, `"meta":{"createdBy":"testUser1"`}
	for _, field := range requiredFields {
		if !bytes.Contains(jsonBytes, []byte(field)) {
			t.Errorf("marshalled JSON missing: %s", field)
		}
	}
}

// TestTraversal ensures proper path traversal through collections and documents.
func TestTraversal(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)
	db := root.createDatabaseCollection("testDB")
	doc1, _ := db.upsertDocument("testDoc1", []byte(`{"testInfo":"testInfo1"}`), "testUser1")
	coll1, _ := doc1.insertCollectionIfNotExists("testColl1")
	doc2, _ := coll1.upsertDocument("testDoc2", []byte(`{"testInfo":"testInfo2"}`), "testUser2")

	tests := []struct {
		name     string
		path     []string
		expected interface{}
		wantErr  bool
	}{
		{"Collection", []string{}, db, false},
		{"Document", []string{"testDoc1"}, doc1, false},
		{"Nested Collection", []string{"testDoc1", "testColl1"}, coll1, false},
		{"Nested Document", []string{"testDoc1", "testColl1", "testDoc2"}, doc2, false},
		{"Invalid Document", []string{"nonExistent"}, nil, true},
		{"Invalid Collection", []string{"testDoc1", "nonExistent"}, nil, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := traversePath(db, tt.path)
			if (err != nil) != tt.wantErr {
				t.Errorf("error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && result != tt.expected {
				t.Errorf("got %v, want %v", result, tt.expected)
			}
		})
	}
}

// TestHTTPOperations covers GET, PUT, POST, and DELETE operations.
func TestHTTPOperations(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	schema := loadSchema1(t)

	t.Run("GET Database Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		req := httptest.NewRequest("GET", "/v1/nonExistent", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "testUser1")

		if w.Code != http.StatusNotFound {
			t.Errorf("expected %d, got %d", http.StatusNotFound, w.Code)
		}
	})

	t.Run("GET Collection Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		req := httptest.NewRequest("GET", "/v1/testDB", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "testUser1")

		if w.Code != http.StatusOK {
			t.Errorf("expected %d, got %d", http.StatusOK, w.Code)
		}
	})

	t.Run("GET Document Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"testInfo":"testInfo1"}`), "testUser1")

		req := httptest.NewRequest("GET", "/v1/testDB/testDoc1", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "testUser1")

		if w.Code != http.StatusOK {
			t.Errorf("expected %d, got %d", http.StatusOK, w.Code)
		}
	})

	t.Run("GET Document Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		req := httptest.NewRequest("GET", "/v1/testDB/nonExistent", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "testUser1")

		if w.Code != http.StatusNotFound {
			t.Errorf("expected %d, got %d", http.StatusNotFound, w.Code)
		}
	})

	t.Run("GET Bad Path", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		req := httptest.NewRequest("GET", "/v1/", nil)
		w := httptest.NewRecorder()
		root.Get(w, req, "testUser1")

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected %d, got %d", http.StatusBadRequest, w.Code)
		}
	})

	t.Run("PUT Create Database", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		req := httptest.NewRequest("PUT", "/v1/testDB1", nil)
		w := httptest.NewRecorder()
		root.Put(w, req, "testUser1", schema)

		if w.Code != http.StatusCreated {
			t.Errorf("expected %d, got %d", http.StatusCreated, w.Code)
		}
	})

	t.Run("PUT Database Already Exists", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB1")

		req := httptest.NewRequest("PUT", "/v1/testDB1", nil)
		w := httptest.NewRecorder()
		root.Put(w, req, "testUser1", schema)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected %d, got %d", http.StatusBadRequest, w.Code)
		}
	})

	t.Run("PUT Document Create", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		body := bytes.NewBufferString(`{"name":"test_user","age":20}`)
		req := httptest.NewRequest("PUT", "/v1/testDB/testDoc1", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "testUser1", schema)

		if w.Code != http.StatusCreated {
			t.Errorf("expected %d, got %d", http.StatusCreated, w.Code)
		}
	})

	t.Run("PUT Document Replace", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20}`), "testUser1")

		body := bytes.NewBufferString(`{"name":"test_user","age":21}`)
		req := httptest.NewRequest("PUT", "/v1/testDB/testDoc1", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "testUser1", schema)

		if w.Code != http.StatusOK {
			t.Errorf("expected %d, got %d", http.StatusOK, w.Code)
		}
	})

	t.Run("PUT NoOverwrite Mode", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20}`), "testUser1")

		body := bytes.NewBufferString(`{"name":"test_user","age":21}`)
		req := httptest.NewRequest("PUT", "/v1/testDB/testDoc1?mode=nooverwrite", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "testUser1", schema)

		if w.Code != http.StatusPreconditionFailed {
			t.Errorf("expected %d, got %d", http.StatusPreconditionFailed, w.Code)
		}
	})

	t.Run("PUT Invalid JSON", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		body := bytes.NewBufferString(`{invalid json}`)
		req := httptest.NewRequest("PUT", "/v1/testDB/testDoc1", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "testUser1", schema)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected %d, got %d", http.StatusBadRequest, w.Code)
		}
	})

	t.Run("PUT Schema Validation Failure", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		body := bytes.NewBufferString(`{"name":"Invalid"}`)
		req := httptest.NewRequest("PUT", "/v1/testDB/testDoc1", body)
		w := httptest.NewRecorder()
		root.Put(w, req, "testUser1", schema)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected %d, got %d", http.StatusBadRequest, w.Code)
		}
	})

	t.Run("PUT Collection to Document", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20}`), "testUser1")

		req := httptest.NewRequest("PUT", "/v1/testDB/testDoc1/testColl1", nil)
		w := httptest.NewRecorder()
		root.Put(w, req, "testUser1", schema)

		if w.Code != http.StatusCreated {
			t.Errorf("expected %d, got %d", http.StatusCreated, w.Code)
		}

		doc, _ := db.getChildByName("testDoc1")
		coll, exists := doc.getChildCollectionByName("testColl1")
		if !exists || coll.getPath() != "/testDoc1/testColl1" {
			t.Error("collection not created correctly")
		}
	})

	t.Run("PUT Collection Already Exists", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		doc, _ := db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20}`), "testUser1")
		doc.insertCollectionIfNotExists("testColl1")

		req := httptest.NewRequest("PUT", "/v1/testDB/testDoc1/testColl1", nil)
		w := httptest.NewRecorder()
		root.Put(w, req, "testUser1", schema)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected %d, got %d", http.StatusBadRequest, w.Code)
		}
	})

	t.Run("POST Document Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		body := bytes.NewBufferString(`{"name":"test_user","age":20}`)
		req := httptest.NewRequest("POST", "/v1/testDB", body)
		w := httptest.NewRecorder()
		root.Post(w, req, "testUser1", schema)

		if w.Code != http.StatusCreated {
			t.Errorf("expected %d, got %d", http.StatusCreated, w.Code)
		}

		var response map[string]string
		json.Unmarshal(w.Body.Bytes(), &response)
		if _, ok := response["uri"]; !ok {
			t.Error("response missing uri field")
		}
	})

	t.Run("POST Schema Validation Failure", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		body := bytes.NewBufferString(`{"age":20}`)
		req := httptest.NewRequest("POST", "/v1/testDB", body)
		w := httptest.NewRecorder()
		root.Post(w, req, "testUser1", schema)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected %d, got %d", http.StatusBadRequest, w.Code)
		}
	})

	t.Run("POST Database Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		body := bytes.NewBufferString(`{"name":"test_user","age":20}`)
		req := httptest.NewRequest("POST", "/v1/nonExistentDB", body)
		w := httptest.NewRecorder()
		root.Post(w, req, "testUser1", schema)

		if w.Code != http.StatusNotFound {
			t.Errorf("expected %d, got %d", http.StatusNotFound, w.Code)
		}
	})

	t.Run("DELETE Database Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		req := httptest.NewRequest("DELETE", "/v1/testDB", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "testUser1")

		if w.Code != http.StatusNoContent {
			t.Errorf("expected %d, got %d", http.StatusNoContent, w.Code)
		}
	})

	t.Run("DELETE Database Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		req := httptest.NewRequest("DELETE", "/v1/nonExistentDB", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "testUser1")

		if w.Code != http.StatusNotFound {
			t.Errorf("expected %d, got %d", http.StatusNotFound, w.Code)
		}
	})

	t.Run("DELETE Document Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{}`), "testUser1")

		req := httptest.NewRequest("DELETE", "/v1/testDB/testDoc1", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "testUser1")

		if w.Code != http.StatusNoContent {
			t.Errorf("expected %d, got %d", http.StatusNoContent, w.Code)
		}
	})

	t.Run("DELETE Document Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		req := httptest.NewRequest("DELETE", "/v1/testDB/nonExistent", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "testUser1")

		if w.Code != http.StatusNotFound {
			t.Errorf("expected %d, got %d", http.StatusNotFound, w.Code)
		}
	})

	t.Run("DELETE Collection Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		doc, _ := db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20}`), "testUser1")
		doc.insertCollectionIfNotExists("testColl1")

		req := httptest.NewRequest("DELETE", "/v1/testDB/testDoc1/testColl1", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "testUser1")

		if w.Code != http.StatusNoContent {
			t.Errorf("expected %d, got %d", http.StatusNoContent, w.Code)
		}
	})

	t.Run("DELETE Collection Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20}`), "testUser1")

		req := httptest.NewRequest("DELETE", "/v1/testDB/testDoc1/nonexistent", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "testUser1")

		if w.Code != http.StatusNotFound {
			t.Errorf("expected %d, got %d", http.StatusNotFound, w.Code)
		}
	})
}

// TestHTTPPatch tests PATCH operations, including array and object modifications.
func TestHTTPPatch(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	schema := loadSchema1(t)

	t.Run("ArrayAdd Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20,"tags":["testInfo1","testInfo2"]}`), "testUser1")

		req := httptest.NewRequest("PATCH", "/v1/testDB/testDoc1", bytes.NewBufferString(`[{"op":"ArrayAdd","path":"/tags","value":"testInfo3"}]`))
		w := httptest.NewRecorder()
		root.Patch(w, req, "testUser1", schema)

		if w.Code != http.StatusOK {
			t.Errorf("expected %d, got %d", http.StatusOK, w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != false {
			t.Errorf("expected patchFailed=false, got %v", response["patchFailed"])
		}

		doc, _ := db.getChildByName("testDoc1")
		if !bytes.Contains(doc.doc, []byte(`"testInfo3"`)) {
			t.Error("tag 'testInfo3' not added")
		}
	})

	t.Run("ArrayRemove Success", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20,"tags":["testInfo1","testInfo2","testInfo3"]}`), "testUser1")

		req := httptest.NewRequest("PATCH", "/v1/testDB/testDoc1", bytes.NewBufferString(`[{"op":"ArrayRemove","path":"/tags","value":"testInfo2"}]`))
		w := httptest.NewRecorder()
		root.Patch(w, req, "testUser1", schema)

		if w.Code != http.StatusOK {
			t.Errorf("expected %d, got %d", http.StatusOK, w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != false {
			t.Errorf("expected patchFailed=false, got %v", response["patchFailed"])
		}

		doc, _ := db.getChildByName("testDoc1")
		if bytes.Contains(doc.doc, []byte(`"testInfo2"`)) {
			t.Error("tag 'testInfo2' still present")
		}
	})

	t.Run("Atomic Operations Rollback", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"tags":["testInfo1","testInfo2"],"name":"test_user","age":20}`), "testUser1")

		body := `[
			{"op":"ArrayAdd","path":"/tags","value":"testInfo3"},
			{"op":"ArrayAdd","path":"/nonexistent","value":"testInfo4"}
		]`
		req := httptest.NewRequest("PATCH", "/v1/testDB/testDoc1", bytes.NewBufferString(body))
		w := httptest.NewRecorder()
		root.Patch(w, req, "testUser1", schema)

		if w.Code != http.StatusOK {
			t.Errorf("expected %d, got %d", http.StatusOK, w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != true {
			t.Errorf("expected patchFailed=true, got %v", response["patchFailed"])
		}

		doc, _ := db.getChildByName("testDoc1")
		if bytes.Contains(doc.doc, []byte(`"testInfo3"`)) {
			t.Error("document should not be modified on failure")
		}
	})

	t.Run("Invalid JSON", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20}`), "testUser1")

		req := httptest.NewRequest("PATCH", "/v1/testDB/testDoc1", bytes.NewBufferString(`{invalid json}`))
		w := httptest.NewRecorder()
		root.Patch(w, req, "testUser1", schema)

		if w.Code != http.StatusOK {
			t.Errorf("expected %d, got %d", http.StatusOK, w.Code)
		}

		var response map[string]interface{}
		json.Unmarshal(w.Body.Bytes(), &response)
		if response["patchFailed"] != true {
			t.Errorf("expected patchFailed=true, got %v", response["patchFailed"])
		}
	})

	t.Run("Document Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		req := httptest.NewRequest("PATCH", "/v1/testDB/nonexistent", bytes.NewBufferString(`[{"op":"ObjectAdd","path":"/testInfo","value":"testInfo1"}]`))
		w := httptest.NewRecorder()
		root.Patch(w, req, "testUser1", schema)

		if w.Code != http.StatusNotFound {
			t.Errorf("expected %d, got %d", http.StatusNotFound, w.Code)
		}
	})

	t.Run("Patch On Collection", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		req := httptest.NewRequest("PATCH", "/v1/testDB", bytes.NewBufferString(`[{"op":"ObjectAdd","path":"/testInfo","value":"testInfo1"}]`))
		w := httptest.NewRecorder()
		root.Patch(w, req, "testUser1", schema)

		if w.Code != http.StatusBadRequest {
			t.Errorf("expected %d, got %d", http.StatusBadRequest, w.Code)
		}
	})

	t.Run("Parent Collection Not Found", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		root.createDatabaseCollection("testDB")

		req := httptest.NewRequest("PATCH", "/v1/testDB/nonexistent/testDoc1", bytes.NewBufferString(`[{"op":"ArrayAdd","path":"/tags","value":"testInfo1"}]`))
		w := httptest.NewRecorder()
		root.Patch(w, req, "testUser1", schema)

		if w.Code != http.StatusNotFound {
			t.Errorf("expected %d, got %d", http.StatusNotFound, w.Code)
		}
	})
}

// TestPatchConcurrency ensures PATCH operations are thread-safe under multiple clients.
func TestPatchConcurrency(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	schema := loadSchema1(t)
	root := NewRootDocument(indexFactory)
	db := root.createDatabaseCollection("testDB")
	db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20,"tags":["testInfo1","testInfo2"]}`), "testUser1")

	numClients := 20
	var wg sync.WaitGroup
	errors := make(chan error, numClients)

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()

			tag := fmt.Sprintf("testInfo%d", clientID+3)
			patchOps := fmt.Sprintf(`[{"op":"ArrayAdd","path":"/tags","value":"%s"}]`, tag)
			req := httptest.NewRequest("PATCH", "/v1/testDB/testDoc1", bytes.NewBufferString(patchOps))
			w := httptest.NewRecorder()
			root.Patch(w, req, fmt.Sprintf("testUser%d", clientID), schema)

			if w.Code != http.StatusOK {
				errors <- fmt.Errorf("client %d: expected 200, got %d", clientID, w.Code)
				return
			}

			var response map[string]interface{}
			json.Unmarshal(w.Body.Bytes(), &response)
			if response["patchFailed"] == true {
				errors <- fmt.Errorf("client %d: patch failed", clientID)
			}
		}(i)
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Error(err)
	}

	doc, _ := db.getChildByName("testDoc1")
	for i := 0; i < numClients; i++ {
		tag := fmt.Sprintf("testInfo%d", i+3)
		if !bytes.Contains(doc.doc, []byte(tag)) {
			t.Errorf("missing tag '%s'", tag)
		}
	}
}

// TestConcurrentAccess validates simultaneous document inserts.
func TestConcurrentAccess(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)
	db := root.createDatabaseCollection("testDB")

	done := make(chan bool)
	for i := 0; i < 10; i++ {
		go func(n int) {
			name := fmt.Sprintf("testDoc%d", n)
			content := []byte(fmt.Sprintf(`{"testInfo":%d}`, n))
			db.upsertDocument(name, content, "testUser1")
			done <- true
		}(i)
	}

	for i := 0; i < 10; i++ {
		<-done
	}

	docs, err := db.queryCollection("", "")
	if err != nil || len(docs) < 10 {
		t.Errorf("expected at least 10 documents, got %d", len(docs))
	}
}

// TestSSEBasicFunctionality tests server-sent events for document and collection changes.
func TestSSEBasicFunctionality(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)

	t.Run("Document Update Broadcast", func(t *testing.T) {
		db := root.createDatabaseCollection("testDB")
		doc := newDocument("/testDB/testDoc1", []byte(`{"testInfo":"testInfo1"}`), "testUser1", indexFactory)

		ch := make(chan sseEvent, 10)
		root.subscriptions.addSubscriber(root.subscriptions.docSubscribers, "/testDB/testDoc1", ch, doc)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.docSubscribers, "/testDB/testDoc1", ch)
			close(ch)
		}()

		root.subscriptions.broadcastUpdate("/testDB/testDoc1", doc, db)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Errorf("expected update event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive update event")
		}
	})

	t.Run("Document Delete Broadcast", func(t *testing.T) {
		db := root.createDatabaseCollection("testDB")

		ch := make(chan sseEvent, 10)
		root.subscriptions.addSubscriber(root.subscriptions.docSubscribers, "/testDB/testDoc1", ch, nil)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.docSubscribers, "/testDB/testDoc1", ch)
			close(ch)
		}()

		root.subscriptions.broadcastDelete("/testDB/testDoc1", db)

		select {
		case ev := <-ch:
			if ev.eventType != "delete" {
				t.Errorf("expected delete event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive delete event")
		}
	})

	t.Run("Collection Document Updates", func(t *testing.T) {
		coll := newCollection("/testDB", indexFactory)
		doc := newDocument("/testDB/testDoc1", []byte(`{"testInfo":1}`), "testUser1", indexFactory)

		ch := make(chan sseEvent, 10)
		root.subscriptions.addSubscriber(root.subscriptions.collectionSubscribers, "/testDB", ch, coll)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.collectionSubscribers, "/testDB", ch)
			close(ch)
		}()

		root.subscriptions.broadcastUpdate("/testDB/testDoc1", doc, coll)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Error("collection subscriber should receive update event")
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("collection subscriber did not receive event")
		}
	})

	t.Run("Collection Delete Event", func(t *testing.T) {
		coll := newCollection("/testDB", indexFactory)

		ch := make(chan sseEvent, 10)
		root.subscriptions.addSubscriber(root.subscriptions.collectionSubscribers, "/testDB/testColl1", ch, coll)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.collectionSubscribers, "/testDB/testColl1", ch)
			close(ch)
		}()

		root.subscriptions.broadcastCollectionDelete("/testDB/testColl1", coll)

		select {
		case ev := <-ch:
			if ev.eventType != "delete" {
				t.Error("expected delete event for collection")
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive collection delete")
		}
	})
}

// TestSSEInstanceTracking ensures events are only sent for the correct instances.
func TestSSEInstanceTracking(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Different Instance No Event", func(t *testing.T) {
		sh := newSubscriptionHandler()
		coll1 := newCollection("/testDB", indexFactory)
		coll2 := newCollection("/testDB", indexFactory)
		doc := newDocument("/testDB/testDoc1", []byte(`{"testInfo":1}`), "testUser1", indexFactory)

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.collectionSubscribers, "/testDB", ch, coll1)
		defer func() {
			sh.removeSubscriber(sh.collectionSubscribers, "/testDB", ch)
			close(ch)
		}()

		sh.broadcastUpdate("/testDB/testDoc1", doc, coll2)

		select {
		case <-ch:
			t.Error("should not receive event for different collection instance")
		case <-time.After(100 * time.Millisecond):
			// Correct - no event
		}
	})

	t.Run("Same Instance Receives Event", func(t *testing.T) {
		sh := newSubscriptionHandler()
		doc := newDocument("/testDB/testDoc1", []byte(`{"testInfo":1}`), "testUser1", indexFactory)
		coll := newCollection("/testDB", indexFactory)

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.docSubscribers, "/testDB/testDoc1", ch, doc)
		defer func() {
			sh.removeSubscriber(sh.docSubscribers, "/testDB/testDoc1", ch)
			close(ch)
		}()

		sh.broadcastUpdate("/testDB/testDoc1", doc, coll)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Error("should receive event for same instance")
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("should have received event")
		}
	})
}

// TestSSEInitialState verifies initial document/collection state is sent to subscribers.
func TestSSEInitialState(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Document Initial State", func(t *testing.T) {
		sh := newSubscriptionHandler()
		doc := newDocument("/testDB/testDoc1", []byte(`{"testInfo":"testInfo1"}`), "testUser1", indexFactory)
		path := "/testDB/testDoc1"

		req := httptest.NewRequest("GET", "/v1"+path+"?mode=subscribe", nil)
		w := httptest.NewRecorder()

		go func() {
			sh.subscribeHandler(w, req, doc, path, true, false, doc, nil)
		}()

		time.Sleep(100 * time.Millisecond)

		body := w.Body.String()
		if !bytes.Contains([]byte(body), []byte("event: update")) {
			t.Error("initial update event not sent")
		}
		if !bytes.Contains([]byte(body), []byte(`"testInfo":"testInfo1"`)) {
			t.Error("initial document data not sent")
		}

		// Cleanup
		sh.subscribersMtx.Lock()
		delete(sh.docSubscribers, path)
		sh.subscribersMtx.Unlock()
	})

	t.Run("Empty Collection No Initial State", func(t *testing.T) {
		sh := newSubscriptionHandler()
		coll := newCollection("/testDB", indexFactory)
		path := "/testDB"

		req := httptest.NewRequest("GET", "/v1"+path+"?mode=subscribe", nil)
		w := httptest.NewRecorder()

		go func() {
			sh.subscribeHandler(w, req, coll, path, false, true, nil, coll)
		}()

		time.Sleep(100 * time.Millisecond)

		body := w.Body.String()
		eventCount := bytes.Count([]byte(body), []byte("event: update"))
		if eventCount > 0 {
			t.Error("initial update should not be sent for empty collection")
		}

		// Cleanup
		sh.subscribersMtx.Lock()
		delete(sh.collectionSubscribers, path)
		sh.subscribersMtx.Unlock()
	})

	t.Run("Non-Empty Collection Initial State", func(t *testing.T) {
		sh := newSubscriptionHandler()
		coll := newCollection("/testDB", indexFactory)
		coll.upsertDocument("testDoc1", []byte(`{"name":"test_user1","age":25}`), "testUser1")
		coll.upsertDocument("testDoc2", []byte(`{"name":"test_user2","age":30}`), "testUser2")
		path := "/testDB"

		req := httptest.NewRequest("GET", "/v1"+path+"?mode=subscribe", nil)
		w := httptest.NewRecorder()

		go func() {
			sh.subscribeHandler(w, req, coll, path, false, true, nil, coll)
		}()

		time.Sleep(100 * time.Millisecond)

		body := w.Body.String()
		if !bytes.Contains([]byte(body), []byte("event: update")) {
			t.Error("initial update event not sent")
		}
		if !bytes.Contains([]byte(body), []byte("test_user1")) || !bytes.Contains([]byte(body), []byte("test_user2")) {
			t.Error("initial collection documents not sent")
		}

		// Cleanup
		sh.subscribersMtx.Lock()
		delete(sh.collectionSubscribers, path)
		sh.subscribersMtx.Unlock()
	})
}

// TestSSEMultipleSubscribers tests broadcasting events to multiple subscribers.
func TestSSEMultipleSubscribers(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	sh := newSubscriptionHandler()
	doc := newDocument("/testDB/testDoc1", []byte(`{"testInfo":1}`), "testUser1", indexFactory)
	coll := newCollection("/testDB", indexFactory)

	numSubscribers := 5
	channels := make([]chan sseEvent, numSubscribers)
	for i := 0; i < numSubscribers; i++ {
		ch := make(chan sseEvent, 10)
		channels[i] = ch
		sh.addSubscriber(sh.docSubscribers, "/testDB/testDoc1", ch, doc)
	}

	sh.broadcastUpdate("/testDB/testDoc1", doc, coll)

	for i, ch := range channels {
		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Errorf("subscriber %d: expected update event", i)
			}
		case <-time.After(100 * time.Millisecond):
			t.Errorf("subscriber %d: did not receive event", i)
		}
	}

	for _, ch := range channels {
		sh.removeSubscriber(sh.docSubscribers, "/testDB/testDoc1", ch)
		close(ch)
	}
}

// TestSSEConcurrentSubscribers ensures concurrent subscription updates work correctly.
func TestSSEConcurrentSubscribers(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	sh := newSubscriptionHandler()
	coll := newCollection("/testDB", indexFactory)

	numPaths := 10
	var wg sync.WaitGroup

	for i := 0; i < numPaths; i++ {
		wg.Add(1)
		go func(pathNum int) {
			defer wg.Done()

			docPath := fmt.Sprintf("/testDB/testDoc%d", pathNum)
			doc := newDocument(docPath, []byte(fmt.Sprintf(`{"testInfo":%d}`, pathNum)), "testUser1", indexFactory)

			ch := make(chan sseEvent, 10)
			sh.addSubscriber(sh.docSubscribers, docPath, ch, doc)
			defer func() {
				sh.removeSubscriber(sh.docSubscribers, docPath, ch)
				close(ch)
			}()

			sh.broadcastUpdate(docPath, doc, coll)

			select {
			case ev := <-ch:
				if ev.eventType != "update" {
					t.Errorf("path %s: expected update event", docPath)
				}
			case <-time.After(100 * time.Millisecond):
				t.Errorf("path %s: did not receive event", docPath)
			}
		}(i)
	}

	wg.Wait()
}

// TestSSEHelperFunctions validates helper functions like event IDs and parent paths.
func TestSSEHelperFunctions(t *testing.T) {
	t.Run("NextEventID Uniqueness", func(t *testing.T) {
		sh := newSubscriptionHandler()
		id1 := sh.nextEventID()
		id2 := sh.nextEventID()

		if id1 == id2 || id1 >= id2 {
			t.Error("event IDs should be unique and monotonically increasing")
		}
	})

	t.Run("GetParentPath", func(t *testing.T) {
		t.Run("document path returns database", func(t *testing.T) {
			result := getParentPath("/testDB/testDoc1")
			expected := "/testDB"
			if result != expected {
				t.Errorf("getParentPath(%q) = %q, want %q", "/testDB/testDoc1", result, expected)
			}
		})

		t.Run("nested collection path returns parent document", func(t *testing.T) {
			result := getParentPath("/testDB/testDoc1/testColl1")
			expected := "/testDB/testDoc1"
			if result != expected {
				t.Errorf("getParentPath(%q) = %q, want %q", "/testDB/testDoc1/testColl1", result, expected)
			}
		})

		t.Run("database path returns empty string", func(t *testing.T) {
			result := getParentPath("/testDB")
			expected := ""
			if result != expected {
				t.Errorf("getParentPath(%q) = %q, want %q", "/testDB", result, expected)
			}
		})

		t.Run("empty string returns empty string", func(t *testing.T) {
			result := getParentPath("")
			expected := ""
			if result != expected {
				t.Errorf("getParentPath(%q) = %q, want %q", "", result, expected)
			}
		})

		t.Run("root path returns empty string", func(t *testing.T) {
			result := getParentPath("/")
			expected := ""
			if result != expected {
				t.Errorf("getParentPath(%q) = %q, want %q", "/", result, expected)
			}
		})

		t.Run("path with trailing slash returns empty string", func(t *testing.T) {
			result := getParentPath("/testDB/")
			expected := ""
			if result != expected {
				t.Errorf("getParentPath(%q) = %q, want %q", "/testDB/", result, expected)
			}
		})
	})
	t.Run("EventID Concurrency", func(t *testing.T) {
		sh := newSubscriptionHandler()
		numGoroutines := 100
		ids := make([]string, numGoroutines)
		var wg sync.WaitGroup

		for i := 0; i < numGoroutines; i++ {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				ids[index] = sh.nextEventID()
			}(i)
		}

		wg.Wait()

		idMap := make(map[string]bool)
		for _, id := range ids {
			if idMap[id] {
				t.Errorf("duplicate event ID: %s", id)
			}
			idMap[id] = true
		}

		if len(idMap) != numGoroutines {
			t.Errorf("expected %d unique IDs, got %d", numGoroutines, len(idMap))
		}
	})
}

// TestSSESubscriberCleanup ensures subscribers are properly removed and channels closed.
func TestSSESubscriberCleanup(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Remove Single Subscriber", func(t *testing.T) {
		sh := newSubscriptionHandler()
		doc := newDocument("/testDB/testDoc1", []byte(`{}`), "testUser1", indexFactory)

		ch := make(chan sseEvent, 1)
		sh.addSubscriber(sh.docSubscribers, "/testDB/testDoc1", ch, doc)

		sh.subscribersMtx.Lock()
		count := len(sh.docSubscribers["/testDB/testDoc1"])
		sh.subscribersMtx.Unlock()
		if count != 1 {
			t.Error("subscriber not added")
		}

		sh.removeSubscriber(sh.docSubscribers, "/testDB/testDoc1", ch)

		sh.subscribersMtx.Lock()
		_, exists := sh.docSubscribers["/testDB/testDoc1"]
		sh.subscribersMtx.Unlock()
		if exists {
			t.Error("subscriber entry should be deleted")
		}

		close(ch)
	})

	t.Run("Remove One Of Multiple", func(t *testing.T) {
		sh := newSubscriptionHandler()
		doc := newDocument("/testDB/testDoc1", []byte(`{}`), "testUser1", indexFactory)

		ch1 := make(chan sseEvent, 1)
		ch2 := make(chan sseEvent, 1)

		sh.addSubscriber(sh.docSubscribers, "/testDB/testDoc1", ch1, doc)
		sh.addSubscriber(sh.docSubscribers, "/testDB/testDoc1", ch2, doc)

		sh.removeSubscriber(sh.docSubscribers, "/testDB/testDoc1", ch1)

		sh.subscribersMtx.Lock()
		count := len(sh.docSubscribers["/testDB/testDoc1"])
		sh.subscribersMtx.Unlock()
		if count != 1 {
			t.Error("should have one subscriber remaining")
		}

		sh.removeSubscriber(sh.docSubscribers, "/testDB/testDoc1", ch2)
		close(ch1)
		close(ch2)
	})
}

// TestSSEDeleteBroadcasting verifies that deleting a document or a collection
// triggers Server-Sent Events (SSE) to all subscribed channels.
func TestSSEDeleteBroadcasting(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)

	t.Run("Delete Document Broadcasts", func(t *testing.T) {
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20}`), "testUser1")

		ch := make(chan sseEvent, 10)
		root.subscriptions.addSubscriber(root.subscriptions.docSubscribers, "/testDB/testDoc1", ch, nil)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.docSubscribers, "/testDB/testDoc1", ch)
			close(ch)
		}()

		req := httptest.NewRequest("DELETE", "/v1/testDB/testDoc1", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "testUser1")

		if w.Code != http.StatusNoContent {
			t.Errorf("expected 204, got %d", w.Code)
		}

		select {
		case ev := <-ch:
			if ev.eventType != "delete" {
				t.Errorf("expected delete event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive delete event")
		}
	})

	t.Run("Delete Collection Broadcasts", func(t *testing.T) {
		db := root.createDatabaseCollection("testDB")
		doc, _ := db.upsertDocument("testDoc1", []byte(`{"name":"test_user","age":20}`), "testUser1")
		coll, _ := doc.insertCollectionIfNotExists("testColl1")

		ch := make(chan sseEvent, 10)
		root.subscriptions.addSubscriber(root.subscriptions.collectionSubscribers, "/testDB/testDoc1/testColl1", ch, coll)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.collectionSubscribers, "/testDB/testDoc1/testColl1", ch)
			close(ch)
		}()

		req := httptest.NewRequest("DELETE", "/v1/testDB/testDoc1/testColl1", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "testUser1")

		if w.Code != http.StatusNoContent {
			t.Errorf("expected 204, got %d", w.Code)
		}

		select {
		case ev := <-ch:
			if ev.eventType != "delete" {
				t.Errorf("expected delete event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive delete event")
		}
	})
}

// TestEdgeCases covers edge cases for documents and collections.
func TestEdgeCases(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Special Characters in Names", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")

		names := []string{"testDoc1-dash", "testDoc1_underscore", "testDoc1.dot", "testDoc123"}
		for _, name := range names {
			doc, replaced := db.upsertDocument(name, []byte(`{}`), "testUser1")
			if replaced || doc == nil {
				t.Errorf("failed for name: %s", name)
			}
		}
	})

	t.Run("Deeply Nested Structure", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")

		doc1, _ := db.upsertDocument("testDoc1", []byte(`{"testInfo":"testInfo1"}`), "testUser1")
		coll1, _ := doc1.insertCollectionIfNotExists("testColl1")
		doc2, _ := coll1.upsertDocument("testDoc2", []byte(`{"testInfo":"testInfo2"}`), "testUser2")
		coll2, _ := doc2.insertCollectionIfNotExists("testColl2")
		doc3, _ := coll2.upsertDocument("testDoc3", []byte(`{"testInfo":"testInfo3"}`), "testUser3")

		if doc3.getPath() != "/testDoc1/testColl1/testDoc2/testColl2/testDoc3" {
			t.Errorf("incorrect path: %s", doc3.getPath())
		}

		result, err := traversePath(db, []string{"testDoc1", "testColl1", "testDoc2", "testColl2", "testDoc3"})
		if err != nil || result != doc3 {
			t.Error("traversal failed")
		}
	})

	t.Run("Empty Document Content", func(t *testing.T) {
		doc := newDocument("/testDoc1", []byte{}, "testUser1", indexFactory)
		if len(doc.doc) != 0 {
			t.Error("expected empty content")
		}
	})

	t.Run("Metadata Updates on Upsert", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")

		doc1, _ := db.upsertDocument("testDoc1", []byte(`{"testInfo":1}`), "testUser1")
		time.Sleep(2 * time.Millisecond)
		doc2, replaced := db.upsertDocument("testDoc1", []byte(`{"testInfo":2}`), "testUser2")

		if !replaced || doc2.meta.lastModifiedBy != "testUser2" {
			t.Error("metadata not updated correctly")
		}
		if doc2.meta.lastModifiedAt <= doc1.meta.createdAt {
			t.Error("lastModifiedAt should be greater than createdAt")
		}
	})
}

// Test for interval-based subscriptions
func TestSSEIntervalSubscriptions(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	root := NewRootDocument(indexFactory)

	t.Run("Interval Subscription Update Within Range", func(t *testing.T) {
		db := root.createDatabaseCollection("testDB")

		// Create some documents
		db.upsertDocument("testDoc1", []byte(`{"testInfo":1}`), "testUser1")
		db.upsertDocument("testDoc5", []byte(`{"testInfo":5}`), "testUser1")
		db.upsertDocument("testDoc9", []byte(`{"testInfo":9}`), "testUser1")

		// Subscribe to interval [testDoc3, testDoc7]
		ch := make(chan sseEvent, 10)
		root.subscriptions.addIntervalSubscriber("/testDB", ch, db, "testDoc3", "testDoc7")
		defer func() {
			root.subscriptions.removeIntervalSubscriber("/testDB", ch)
			close(ch)
		}()

		// Update testDoc5 (within range) - should receive event
		doc5, _ := db.getChildByName("testDoc5")
		root.subscriptions.broadcastUpdate("/testDB/testDoc5", doc5, db)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Errorf("expected update event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive update event for doc within interval")
		}

		// Update testDoc1 (outside range) - should NOT receive event
		doc1, _ := db.getChildByName("testDoc1")
		root.subscriptions.broadcastUpdate("/testDB/testDoc1", doc1, db)

		select {
		case <-ch:
			t.Error("should not receive event for doc outside interval")
		case <-time.After(100 * time.Millisecond):
			// Correct - no event
		}
	})

	t.Run("Interval Subscription Delete Within Range", func(t *testing.T) {
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc2", []byte(`{"testInfo":2}`), "testUser1")
		db.upsertDocument("testDoc5", []byte(`{"testInfo":5}`), "testUser1")

		ch := make(chan sseEvent, 10)
		root.subscriptions.addIntervalSubscriber("/testDB", ch, db, "testDoc2", "testDoc6")
		defer func() {
			root.subscriptions.removeIntervalSubscriber("/testDB", ch)
			close(ch)
		}()

		// Delete testDoc5 (within range)
		root.subscriptions.broadcastDelete("/testDB/testDoc5", db)

		select {
		case ev := <-ch:
			if ev.eventType != "delete" {
				t.Errorf("expected delete event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive delete event for doc within interval")
		}
	})

	t.Run("Interval Subscription Open Start", func(t *testing.T) {
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"testInfo":1}`), "testUser1")
		db.upsertDocument("testDoc5", []byte(`{"testInfo":5}`), "testUser1")
		db.upsertDocument("testDoc9", []byte(`{"testInfo":9}`), "testUser1")

		// Subscribe to interval [, testDoc6] (everything up to testDoc6)
		ch := make(chan sseEvent, 10)
		root.subscriptions.addIntervalSubscriber("/testDB", ch, db, "", "testDoc6")
		defer func() {
			root.subscriptions.removeIntervalSubscriber("/testDB", ch)
			close(ch)
		}()

		// Update testDoc5 (within range)
		doc5, _ := db.getChildByName("testDoc5")
		root.subscriptions.broadcastUpdate("/testDB/testDoc5", doc5, db)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Errorf("expected update event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive update event")
		}

		// Update testDoc9 (outside range)
		doc9, _ := db.getChildByName("testDoc9")
		root.subscriptions.broadcastUpdate("/testDB/testDoc9", doc9, db)

		select {
		case <-ch:
			t.Error("should not receive event for doc outside interval")
		case <-time.After(100 * time.Millisecond):
			// Correct
		}
	})

	t.Run("Interval Subscription Open End", func(t *testing.T) {
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("testDoc1", []byte(`{"testInfo":1}`), "testUser1")
		db.upsertDocument("testDoc5", []byte(`{"testInfo":5}`), "testUser1")
		db.upsertDocument("testDoc9", []byte(`{"testInfo":9}`), "testUser1")

		// Subscribe to interval [testDoc5, ] (everything from testDoc5 onwards)
		ch := make(chan sseEvent, 10)
		root.subscriptions.addIntervalSubscriber("/testDB", ch, db, "testDoc5", "")
		defer func() {
			root.subscriptions.removeIntervalSubscriber("/testDB", ch)
			close(ch)
		}()

		// Update testDoc9 (within range)
		doc9, _ := db.getChildByName("testDoc9")
		root.subscriptions.broadcastUpdate("/testDB/testDoc9", doc9, db)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Errorf("expected update event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive update event")
		}

		// Update testDoc1 (outside range)
		doc1, _ := db.getChildByName("testDoc1")
		root.subscriptions.broadcastUpdate("/testDB/testDoc1", doc1, db)

		select {
		case <-ch:
			t.Error("should not receive event for doc outside interval")
		case <-time.After(100 * time.Millisecond):
			// Correct
		}
	})
}
