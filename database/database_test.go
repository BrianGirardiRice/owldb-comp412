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
	user := "testUser"
	docContent := mustMarshal(map[string]string{"hello": "world"})

	// Upsert new document
	doc, replaced := db.upsertDocument("doc1", docContent, user)
	if replaced || doc == nil || doc.getPath() != "/doc1" {
		t.Error("new document upsert failed")
	}

	// Get document
	gotDoc, exists := db.getChildByName("doc1")
	if !exists || !bytes.Equal(gotDoc.doc, docContent) {
		t.Error("failed to retrieve document")
	}

	// Upsert existing document
	newContent := mustMarshal(map[string]string{"foo": "bar"})
	doc, replaced = db.upsertDocument("doc1", newContent, "updater")
	if !replaced || !bytes.Equal(doc.doc, newContent) || doc.meta.lastModifiedBy != "updater" {
		t.Error("document update failed")
	}

	// List documents
	db.upsertDocument("doc2", []byte(`{}`), user)
	db.upsertDocument("doc3", []byte(`{}`), user)
	docs, err := db.queryCollection("", "")
	if err != nil || len(docs) != 3 {
		t.Errorf("queryCollection failed: got %d docs, want 3", len(docs))
	}

	// Delete document
	deleted, err := db.deleteDocument("doc1")
	if err != nil || !deleted {
		t.Error("failed to delete document")
	}
	if _, exists := db.getChildByName("doc1"); exists {
		t.Error("document still exists after deletion")
	}
}

// TestDocument checks document metadata, nested collections, and JSON marshaling.
func TestDocument(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	doc := newDocument("/doc1", []byte(`{"initial":"data"}`), "creator", indexFactory)

	if doc.meta.createdBy != "creator" || doc.meta.lastModifiedBy != "creator" {
		t.Error("incorrect initial metadata")
	}

	// Nested collections
	subC, err := doc.insertCollectionIfNotExists("sub")
	if err != nil || subC.getPath() != "/doc1/sub" {
		t.Error("failed to create sub-collection")
	}
	gotSubC, exists := doc.getChildCollectionByName("sub")
	if !exists || gotSubC != subC {
		t.Error("failed to retrieve sub-collection")
	}

	// Insert collection if not exists (duplicate)
	_, err = doc.insertCollectionIfNotExists("sub")
	if err == nil {
		t.Error("should fail when inserting existing collection")
	}

	// Delete nested collection
	deleted, err := doc.deleteCollection("sub")
	if err != nil || !deleted {
		t.Error("failed to delete sub-collection")
	}
	if _, exists := doc.getChildCollectionByName("sub"); exists {
		t.Error("sub-collection still exists")
	}

	// MarshalJSON
	jsonBytes, err := doc.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON failed: %v", err)
	}
	requiredFields := []string{`"path":"/doc1"`, `"doc":{"initial":"data"}`, `"meta":{"createdBy":"creator"`}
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
	doc1, _ := db.upsertDocument("doc1", []byte(`{"data":"value"}`), "user1")
	coll1, _ := doc1.insertCollectionIfNotExists("coll1")
	doc2, _ := coll1.upsertDocument("doc2", []byte(`{"nested":"data"}`), "user2")

	tests := []struct {
		name     string
		path     []string
		expected interface{}
		wantErr  bool
	}{
		{"Collection", []string{}, db, false},
		{"Document", []string{"doc1"}, doc1, false},
		{"Nested Collection", []string{"doc1", "coll1"}, coll1, false},
		{"Nested Document", []string{"doc1", "coll1", "doc2"}, doc2, false},
		{"Invalid Document", []string{"nonExistent"}, nil, true},
		{"Invalid Collection", []string{"doc1", "nonExistent"}, nil, true},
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

	tests := []struct {
		name       string
		method     string
		setup      func(*rootDocument)
		path       string
		body       string
		wantStatus int
		validate   func(*testing.T, *httptest.ResponseRecorder, *rootDocument)
	}{
		// GET tests
		{
			name:       "GET Database Not Found",
			method:     "GET",
			path:       "/v1/nonExistent",
			wantStatus: http.StatusNotFound,
		},
		{
			name:   "GET Collection Success",
			method: "GET",
			setup: func(r *rootDocument) {
				r.createDatabaseCollection("testDB")
			},
			path:       "/v1/testDB",
			wantStatus: http.StatusOK,
		},
		{
			name:   "GET Document Success",
			method: "GET",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				db.upsertDocument("doc1", []byte(`{"key":"value"}`), "user1")
			},
			path:       "/v1/testDB/doc1",
			wantStatus: http.StatusOK,
		},
		{
			name:   "GET Document Not Found",
			method: "GET",
			setup: func(r *rootDocument) {
				r.createDatabaseCollection("testDB")
			},
			path:       "/v1/testDB/nonExistent",
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "GET Malformed Path",
			method:     "GET",
			path:       "/v1/",
			wantStatus: http.StatusBadRequest,
		},

		// PUT tests
		{
			name:       "PUT Create Database",
			method:     "PUT",
			path:       "/v1/newDB",
			wantStatus: http.StatusCreated,
		},
		{
			name:   "PUT Database Already Exists",
			method: "PUT",
			setup: func(r *rootDocument) {
				r.createDatabaseCollection("existingDB")
			},
			path:       "/v1/existingDB",
			wantStatus: http.StatusBadRequest,
		},
		{
			name:   "PUT Document Create",
			method: "PUT",
			setup: func(r *rootDocument) {
				r.createDatabaseCollection("testDB")
			},
			path:       "/v1/testDB/doc1",
			body:       `{"name":"test_user","age":30}`,
			wantStatus: http.StatusCreated,
		},
		{
			name:   "PUT Document Replace",
			method: "PUT",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				db.upsertDocument("doc1", []byte(`{"name":"test_user","age":25}`), "user1")
			},
			path:       "/v1/testDB/doc1",
			body:       `{"name":"test_user","age":35}`,
			wantStatus: http.StatusOK,
		},
		{
			name:   "PUT NoOverwrite Mode",
			method: "PUT",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				db.upsertDocument("doc1", []byte(`{"name":"test_user","age":40}`), "user1")
			},
			path:       "/v1/testDB/doc1?mode=nooverwrite",
			body:       `{"name":"test_user","age":28}`,
			wantStatus: http.StatusPreconditionFailed,
		},
		{
			name:   "PUT Invalid JSON",
			method: "PUT",
			setup: func(r *rootDocument) {
				r.createDatabaseCollection("testDB")
			},
			path:       "/v1/testDB/doc1",
			body:       `{invalid json}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:   "PUT Schema Validation Failure",
			method: "PUT",
			setup: func(r *rootDocument) {
				r.createDatabaseCollection("testDB")
			},
			path:       "/v1/testDB/doc1",
			body:       `{"name":"Invalid"}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:   "PUT Collection to Document",
			method: "PUT",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				db.upsertDocument("doc1", []byte(`{"name":"test","age":25}`), "user1")
			},
			path:       "/v1/testDB/doc1/coll1",
			wantStatus: http.StatusCreated,
			validate: func(t *testing.T, w *httptest.ResponseRecorder, r *rootDocument) {
				db, _ := r.getChildCollectionByName("testDB")
				doc, _ := db.getChildByName("doc1")
				coll, exists := doc.getChildCollectionByName("coll1")
				if !exists || coll.getPath() != "/doc1/coll1" {
					t.Error("collection not created correctly")
				}
			},
		},
		{
			name:   "PUT Collection Already Exists",
			method: "PUT",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				doc, _ := db.upsertDocument("doc1", []byte(`{"name":"test","age":25}`), "user1")
				doc.insertCollectionIfNotExists("coll1")
			},
			path:       "/v1/testDB/doc1/coll1",
			wantStatus: http.StatusBadRequest,
		},

		// POST tests
		{
			name:   "POST Document Success",
			method: "POST",
			setup: func(r *rootDocument) {
				r.createDatabaseCollection("testDB")
			},
			path:       "/v1/testDB",
			body:       `{"name":"test_user","age":27}`,
			wantStatus: http.StatusCreated,
			validate: func(t *testing.T, w *httptest.ResponseRecorder, r *rootDocument) {
				var response map[string]string
				json.Unmarshal(w.Body.Bytes(), &response)
				if _, ok := response["uri"]; !ok {
					t.Error("response missing uri field")
				}
			},
		},
		{
			name:   "POST Schema Validation Failure",
			method: "POST",
			setup: func(r *rootDocument) {
				r.createDatabaseCollection("testDB")
			},
			path:       "/v1/testDB",
			body:       `{"age":25}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "POST Database Not Found",
			method:     "POST",
			path:       "/v1/nonExistentDB",
			body:       `{"name":"test_user","age":33}`,
			wantStatus: http.StatusNotFound,
		},

		// DELETE tests
		{
			name:   "DELETE Database Success",
			method: "DELETE",
			setup: func(r *rootDocument) {
				r.createDatabaseCollection("testDB")
			},
			path:       "/v1/testDB",
			wantStatus: http.StatusNoContent,
		},
		{
			name:       "DELETE Database Not Found",
			method:     "DELETE",
			path:       "/v1/nonExistentDB",
			wantStatus: http.StatusNotFound,
		},
		{
			name:   "DELETE Document Success",
			method: "DELETE",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				db.upsertDocument("doc1", []byte(`{}`), "user1")
			},
			path:       "/v1/testDB/doc1",
			wantStatus: http.StatusNoContent,
		},
		{
			name:   "DELETE Document Not Found",
			method: "DELETE",
			setup: func(r *rootDocument) {
				r.createDatabaseCollection("testDB")
			},
			path:       "/v1/testDB/nonExistent",
			wantStatus: http.StatusNotFound,
		},
		{
			name:   "DELETE Collection Success",
			method: "DELETE",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				doc, _ := db.upsertDocument("doc1", []byte(`{"name":"test","age":25}`), "user1")
				doc.insertCollectionIfNotExists("coll1")
			},
			path:       "/v1/testDB/doc1/coll1",
			wantStatus: http.StatusNoContent,
		},
		{
			name:   "DELETE Collection Not Found",
			method: "DELETE",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				db.upsertDocument("doc1", []byte(`{"name":"test","age":25}`), "user1")
			},
			path:       "/v1/testDB/doc1/nonexistent",
			wantStatus: http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := NewRootDocument(indexFactory)
			if tt.setup != nil {
				tt.setup(root)
			}

			body := bytes.NewBuffer([]byte(tt.body))
			req := httptest.NewRequest(tt.method, tt.path, body)
			w := httptest.NewRecorder()

			switch tt.method {
			case "GET":
				root.Get(w, req, "user1")
			case "PUT":
				root.Put(w, req, "user1", schema)
			case "POST":
				root.Post(w, req, "user1", schema)
			case "DELETE":
				root.Delete(w, req, "user1")
			}

			if w.Code != tt.wantStatus {
				t.Errorf("expected %d, got %d", tt.wantStatus, w.Code)
			}

			if tt.validate != nil {
				tt.validate(t, w, root)
			}
		})
	}
}

// TestHTTPPatch tests PATCH operations, including array and object modifications.
func TestHTTPPatch(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	schema := loadSchema1(t)

	tests := []struct {
		name       string
		setup      func(*rootDocument)
		path       string
		body       string
		wantStatus int
		wantFailed bool
		validate   func(*testing.T, *rootDocument)
	}{
		{
			name: "ArrayAdd Success",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				db.upsertDocument("doc1", []byte(`{"name":"test_user","age":25,"tags":["a","b"]}`), "user1")
			},
			path:       "/v1/testDB/doc1",
			body:       `[{"op":"ArrayAdd","path":"/tags","value":"c"}]`,
			wantStatus: http.StatusOK,
			wantFailed: false,
			validate: func(t *testing.T, r *rootDocument) {
				db, _ := r.getChildCollectionByName("testDB")
				doc, _ := db.getChildByName("doc1")
				if !bytes.Contains(doc.doc, []byte(`"c"`)) {
					t.Error("tag 'c' not added")
				}
			},
		},
		{
			name: "ArrayRemove Success",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				db.upsertDocument("doc1", []byte(`{"name":"test_user","age":25,"tags":["a","b","c"]}`), "user1")
			},
			path:       "/v1/testDB/doc1",
			body:       `[{"op":"ArrayRemove","path":"/tags","value":"b"}]`,
			wantStatus: http.StatusOK,
			wantFailed: false,
			validate: func(t *testing.T, r *rootDocument) {
				db, _ := r.getChildCollectionByName("testDB")
				doc, _ := db.getChildByName("doc1")
				if bytes.Contains(doc.doc, []byte(`"b"`)) {
					t.Error("tag 'b' still present")
				}
			},
		},
		{
			name: "Atomic Operations Rollback",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				db.upsertDocument("doc1", []byte(`{"tags":["a","b"],"name":"test_user","age":20}`), "user1")
			},
			path: "/v1/testDB/doc1",
			body: `[
				{"op":"ArrayAdd","path":"/tags","value":"c"},
				{"op":"ArrayAdd","path":"/nonexistent","value":"x"}
			]`,
			wantStatus: http.StatusOK,
			wantFailed: true,
			validate: func(t *testing.T, r *rootDocument) {
				db, _ := r.getChildCollectionByName("testDB")
				doc, _ := db.getChildByName("doc1")
				if bytes.Contains(doc.doc, []byte(`"c"`)) {
					t.Error("document should not be modified on failure")
				}
			},
		},
		{
			name: "Invalid JSON",
			setup: func(r *rootDocument) {
				db := r.createDatabaseCollection("testDB")
				db.upsertDocument("doc1", []byte(`{"name":"test","age":25}`), "user1")
			},
			path:       "/v1/testDB/doc1",
			body:       `{invalid json}`,
			wantStatus: http.StatusOK,
			wantFailed: true,
		},
		{
			name:       "Document Not Found",
			setup:      func(r *rootDocument) { r.createDatabaseCollection("testDB") },
			path:       "/v1/testDB/nonexistent",
			body:       `[{"op":"ObjectAdd","path":"/email","value":"test@example.com"}]`,
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "Patch On Collection",
			setup:      func(r *rootDocument) { r.createDatabaseCollection("testDB") },
			path:       "/v1/testDB",
			body:       `[{"op":"ObjectAdd","path":"/email","value":"test@example.com"}]`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "Parent Collection Not Found",
			setup:      func(r *rootDocument) { r.createDatabaseCollection("testDB") },
			path:       "/v1/testDB/nonexistent/doc1",
			body:       `[{"op":"ArrayAdd","path":"/tags","value":"a"}]`,
			wantStatus: http.StatusNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := NewRootDocument(indexFactory)
			if tt.setup != nil {
				tt.setup(root)
			}

			req := httptest.NewRequest("PATCH", tt.path, bytes.NewBufferString(tt.body))
			w := httptest.NewRecorder()
			root.Patch(w, req, "user1", schema)

			if w.Code != tt.wantStatus {
				t.Errorf("expected %d, got %d", tt.wantStatus, w.Code)
			}

			if tt.wantStatus == http.StatusOK {
				var response map[string]interface{}
				json.Unmarshal(w.Body.Bytes(), &response)
				if response["patchFailed"] != tt.wantFailed {
					t.Errorf("expected patchFailed=%v, got %v", tt.wantFailed, response["patchFailed"])
				}
			}

			if tt.validate != nil {
				tt.validate(t, root)
			}
		})
	}
}

// TestPatchConcurrency ensures PATCH operations are thread-safe under multiple clients.
func TestPatchConcurrency(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	schema := loadSchema1(t)
	root := NewRootDocument(indexFactory)
	db := root.createDatabaseCollection("testDB")
	db.upsertDocument("doc1", []byte(`{"name":"test_user","age":25,"tags":["a","b"]}`), "user1")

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
			root.Patch(w, req, fmt.Sprintf("user%d", clientID), schema)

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

	doc, _ := db.getChildByName("doc1")
	for i := 0; i < numClients; i++ {
		tag := fmt.Sprintf("tag%d", i)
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
			name := fmt.Sprintf("doc%d", n)
			content := []byte(fmt.Sprintf(`{"id":%d}`, n))
			db.upsertDocument(name, content, "user1")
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
		doc := newDocument("/testDB/doc1", []byte(`{"test":"data"}`), "user1", indexFactory)

		ch := make(chan sseEvent, 10)
		root.subscriptions.addSubscriber(root.subscriptions.docSubscribers, "/testDB/doc1", ch, doc)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.docSubscribers, "/testDB/doc1", ch)
			close(ch)
		}()

		root.subscriptions.broadcastUpdate("/testDB/doc1", doc, db)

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
		root.subscriptions.addSubscriber(root.subscriptions.docSubscribers, "/testDB/doc1", ch, nil)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.docSubscribers, "/testDB/doc1", ch)
			close(ch)
		}()

		root.subscriptions.broadcastDelete("/testDB/doc1", db)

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
		doc := newDocument("/testDB/doc1", []byte(`{"value":1}`), "user1", indexFactory)

		ch := make(chan sseEvent, 10)
		root.subscriptions.addSubscriber(root.subscriptions.collectionSubscribers, "/testDB", ch, coll)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.collectionSubscribers, "/testDB", ch)
			close(ch)
		}()

		root.subscriptions.broadcastUpdate("/testDB/doc1", doc, coll)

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
		root.subscriptions.addSubscriber(root.subscriptions.collectionSubscribers, "/testDB/coll1", ch, coll)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.collectionSubscribers, "/testDB/coll1", ch)
			close(ch)
		}()

		root.subscriptions.broadcastCollectionDelete("/testDB/coll1", coll)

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
		doc := newDocument("/testDB/doc1", []byte(`{"value":1}`), "user1", indexFactory)

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.collectionSubscribers, "/testDB", ch, coll1)
		defer func() {
			sh.removeSubscriber(sh.collectionSubscribers, "/testDB", ch)
			close(ch)
		}()

		sh.broadcastUpdate("/testDB/doc1", doc, coll2)

		select {
		case <-ch:
			t.Error("should not receive event for different collection instance")
		case <-time.After(100 * time.Millisecond):
			// Correct - no event
		}
	})

	t.Run("Same Instance Receives Event", func(t *testing.T) {
		sh := newSubscriptionHandler()
		doc := newDocument("/testDB/doc1", []byte(`{"value":1}`), "user1", indexFactory)
		coll := newCollection("/testDB", indexFactory)

		ch := make(chan sseEvent, 10)
		sh.addSubscriber(sh.docSubscribers, "/testDB/doc1", ch, doc)
		defer func() {
			sh.removeSubscriber(sh.docSubscribers, "/testDB/doc1", ch)
			close(ch)
		}()

		sh.broadcastUpdate("/testDB/doc1", doc, coll)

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

	tests := []struct {
		name          string
		setup         func() (interface{}, string, bool, bool, *Document, *Collection)
		expectEvents  bool
		validateEvent func(*testing.T, string)
	}{
		{
			name: "Document Initial State",
			setup: func() (interface{}, string, bool, bool, *Document, *Collection) {
				doc := newDocument("/testDB/doc1", []byte(`{"test":"data"}`), "user1", indexFactory)
				return doc, "/testDB/doc1", true, false, doc, nil
			},
			expectEvents: true,
			validateEvent: func(t *testing.T, body string) {
				if !bytes.Contains([]byte(body), []byte("event: update")) {
					t.Error("initial update event not sent")
				}
				if !bytes.Contains([]byte(body), []byte(`"test":"data"`)) {
					t.Error("initial document data not sent")
				}
			},
		},
		{
			name: "Empty Collection No Initial State",
			setup: func() (interface{}, string, bool, bool, *Document, *Collection) {
				coll := newCollection("/testDB", indexFactory)
				return coll, "/testDB", false, true, nil, coll
			},
			expectEvents: false,
			validateEvent: func(t *testing.T, body string) {
				eventCount := bytes.Count([]byte(body), []byte("event: update"))
				if eventCount > 0 {
					t.Error("initial update should not be sent for empty collection")
				}
			},
		},
		{
			name: "Non-Empty Collection Initial State",
			setup: func() (interface{}, string, bool, bool, *Document, *Collection) {
				coll := newCollection("/testDB", indexFactory)
				coll.upsertDocument("doc1", []byte(`{"name":"user1","age":25}`), "user1")
				coll.upsertDocument("doc2", []byte(`{"name":"user2","age":30}`), "user2")
				return coll, "/testDB", false, true, nil, coll
			},
			expectEvents: true,
			validateEvent: func(t *testing.T, body string) {
				if !bytes.Contains([]byte(body), []byte("event: update")) {
					t.Error("initial update event not sent")
				}
				if !bytes.Contains([]byte(body), []byte("user1")) || !bytes.Contains([]byte(body), []byte("user2")) {
					t.Error("initial collection documents not sent")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sh := newSubscriptionHandler()
			resource, path, isDoc, isColl, doc, coll := tt.setup()

			req := httptest.NewRequest("GET", "/v1"+path+"?mode=subscribe", nil)
			w := httptest.NewRecorder()

			go func() {
				sh.subscribeHandler(w, req, resource, path, isDoc, isColl, doc, coll)
			}()

			time.Sleep(100 * time.Millisecond)

			tt.validateEvent(t, w.Body.String())

			// Cleanup
			sh.subscribersMtx.Lock()
			if isDoc {
				delete(sh.docSubscribers, path)
			} else {
				delete(sh.collectionSubscribers, path)
			}
			sh.subscribersMtx.Unlock()
		})
	}
}

// TestSSEMultipleSubscribers tests broadcasting events to multiple subscribers.
func TestSSEMultipleSubscribers(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}
	sh := newSubscriptionHandler()
	doc := newDocument("/testDB/doc1", []byte(`{"value":1}`), "user1", indexFactory)
	coll := newCollection("/testDB", indexFactory)

	numSubscribers := 5
	channels := make([]chan sseEvent, numSubscribers)
	for i := 0; i < numSubscribers; i++ {
		ch := make(chan sseEvent, 10)
		channels[i] = ch
		sh.addSubscriber(sh.docSubscribers, "/testDB/doc1", ch, doc)
	}

	sh.broadcastUpdate("/testDB/doc1", doc, coll)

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
		sh.removeSubscriber(sh.docSubscribers, "/testDB/doc1", ch)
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

			docPath := fmt.Sprintf("/testDB/doc%d", pathNum)
			doc := newDocument(docPath, []byte(fmt.Sprintf(`{"id":%d}`, pathNum)), "user1", indexFactory)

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
		doc := newDocument("/testDB/doc1", []byte(`{}`), "user1", indexFactory)

		ch := make(chan sseEvent, 1)
		sh.addSubscriber(sh.docSubscribers, "/testDB/doc1", ch, doc)

		sh.subscribersMtx.Lock()
		count := len(sh.docSubscribers["/testDB/doc1"])
		sh.subscribersMtx.Unlock()
		if count != 1 {
			t.Error("subscriber not added")
		}

		sh.removeSubscriber(sh.docSubscribers, "/testDB/doc1", ch)

		sh.subscribersMtx.Lock()
		_, exists := sh.docSubscribers["/testDB/doc1"]
		sh.subscribersMtx.Unlock()
		if exists {
			t.Error("subscriber entry should be deleted")
		}

		close(ch)
	})

	t.Run("Remove One Of Multiple", func(t *testing.T) {
		sh := newSubscriptionHandler()
		doc := newDocument("/testDB/doc1", []byte(`{}`), "user1", indexFactory)

		ch1 := make(chan sseEvent, 1)
		ch2 := make(chan sseEvent, 1)

		sh.addSubscriber(sh.docSubscribers, "/testDB/doc1", ch1, doc)
		sh.addSubscriber(sh.docSubscribers, "/testDB/doc1", ch2, doc)

		sh.removeSubscriber(sh.docSubscribers, "/testDB/doc1", ch1)

		sh.subscribersMtx.Lock()
		count := len(sh.docSubscribers["/testDB/doc1"])
		sh.subscribersMtx.Unlock()
		if count != 1 {
			t.Error("should have one subscriber remaining")
		}

		sh.removeSubscriber(sh.docSubscribers, "/testDB/doc1", ch2)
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
		db.upsertDocument("doc1", []byte(`{"name":"test","age":25}`), "user1")

		ch := make(chan sseEvent, 10)
		root.subscriptions.addSubscriber(root.subscriptions.docSubscribers, "/testDB/doc1", ch, nil)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.docSubscribers, "/testDB/doc1", ch)
			close(ch)
		}()

		req := httptest.NewRequest("DELETE", "/v1/testDB/doc1", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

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
		doc, _ := db.upsertDocument("doc1", []byte(`{"name":"test","age":25}`), "user1")
		coll, _ := doc.insertCollectionIfNotExists("coll1")

		ch := make(chan sseEvent, 10)
		root.subscriptions.addSubscriber(root.subscriptions.collectionSubscribers, "/testDB/doc1/coll1", ch, coll)
		defer func() {
			root.subscriptions.removeSubscriber(root.subscriptions.collectionSubscribers, "/testDB/doc1/coll1", ch)
			close(ch)
		}()

		req := httptest.NewRequest("DELETE", "/v1/testDB/doc1/coll1", nil)
		w := httptest.NewRecorder()
		root.Delete(w, req, "user1")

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

// TestEdgeCases covers uncommon or boundary cases for documents and collections.
func TestEdgeCases(t *testing.T) {
	indexFactory := &SimpleMapIndexFactory{}

	t.Run("Special Characters in Names", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")

		names := []string{"doc-dash", "doc_underscore", "doc.dot", "doc123"}
		for _, name := range names {
			doc, replaced := db.upsertDocument(name, []byte(`{}`), "user1")
			if replaced || doc == nil {
				t.Errorf("failed for name: %s", name)
			}
		}
	})

	t.Run("Deeply Nested Structure", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")

		doc1, _ := db.upsertDocument("doc1", []byte(`{"data":"value"}`), "user1")
		coll1, _ := doc1.insertCollectionIfNotExists("coll1")
		doc2, _ := coll1.upsertDocument("doc2", []byte(`{"nested":"data"}`), "user2")
		coll2, _ := doc2.insertCollectionIfNotExists("coll2")
		doc3, _ := coll2.upsertDocument("doc3", []byte(`{"deep":"value"}`), "user3")

		if doc3.getPath() != "/doc1/coll1/doc2/coll2/doc3" {
			t.Errorf("incorrect path: %s", doc3.getPath())
		}

		result, err := traversePath(db, []string{"doc1", "coll1", "doc2", "coll2", "doc3"})
		if err != nil || result != doc3 {
			t.Error("traversal failed")
		}
	})

	t.Run("Empty Document Content", func(t *testing.T) {
		doc := newDocument("/empty", []byte{}, "user1", indexFactory)
		if len(doc.doc) != 0 {
			t.Error("expected empty content")
		}
	})

	t.Run("Metadata Updates on Upsert", func(t *testing.T) {
		root := NewRootDocument(indexFactory)
		db := root.createDatabaseCollection("testDB")

		doc1, _ := db.upsertDocument("doc1", []byte(`{"v":1}`), "user1")
		time.Sleep(2 * time.Millisecond)
		doc2, replaced := db.upsertDocument("doc1", []byte(`{"v":2}`), "user2")

		if !replaced || doc2.meta.lastModifiedBy != "user2" {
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
		db.upsertDocument("doc1", []byte(`{"value":1}`), "user1")
		db.upsertDocument("doc5", []byte(`{"value":5}`), "user1")
		db.upsertDocument("doc9", []byte(`{"value":9}`), "user1")

		// Subscribe to interval [doc3, doc7]
		ch := make(chan sseEvent, 10)
		root.subscriptions.addIntervalSubscriber("/testDB", ch, db, "doc3", "doc7")
		defer func() {
			root.subscriptions.removeIntervalSubscriber("/testDB", ch)
			close(ch)
		}()

		// Update doc5 (within range) - should receive event
		doc5, _ := db.getChildByName("doc5")
		root.subscriptions.broadcastUpdate("/testDB/doc5", doc5, db)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Errorf("expected update event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive update event for doc within interval")
		}

		// Update doc1 (outside range) - should NOT receive event
		doc1, _ := db.getChildByName("doc1")
		root.subscriptions.broadcastUpdate("/testDB/doc1", doc1, db)

		select {
		case <-ch:
			t.Error("should not receive event for doc outside interval")
		case <-time.After(100 * time.Millisecond):
			// Correct - no event
		}
	})

	t.Run("Interval Subscription Delete Within Range", func(t *testing.T) {
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc2", []byte(`{"value":2}`), "user1")
		db.upsertDocument("doc5", []byte(`{"value":5}`), "user1")

		ch := make(chan sseEvent, 10)
		root.subscriptions.addIntervalSubscriber("/testDB", ch, db, "doc2", "doc6")
		defer func() {
			root.subscriptions.removeIntervalSubscriber("/testDB", ch)
			close(ch)
		}()

		// Delete doc5 (within range)
		root.subscriptions.broadcastDelete("/testDB/doc5", db)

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
		db.upsertDocument("doc1", []byte(`{"value":1}`), "user1")
		db.upsertDocument("doc5", []byte(`{"value":5}`), "user1")
		db.upsertDocument("doc9", []byte(`{"value":9}`), "user1")

		// Subscribe to interval [, doc6] (everything up to doc6)
		ch := make(chan sseEvent, 10)
		root.subscriptions.addIntervalSubscriber("/testDB", ch, db, "", "doc6")
		defer func() {
			root.subscriptions.removeIntervalSubscriber("/testDB", ch)
			close(ch)
		}()

		// Update doc5 (within range)
		doc5, _ := db.getChildByName("doc5")
		root.subscriptions.broadcastUpdate("/testDB/doc5", doc5, db)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Errorf("expected update event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive update event")
		}

		// Update doc9 (outside range)
		doc9, _ := db.getChildByName("doc9")
		root.subscriptions.broadcastUpdate("/testDB/doc9", doc9, db)

		select {
		case <-ch:
			t.Error("should not receive event for doc outside interval")
		case <-time.After(100 * time.Millisecond):
			// Correct
		}
	})

	t.Run("Interval Subscription Open End", func(t *testing.T) {
		db := root.createDatabaseCollection("testDB")
		db.upsertDocument("doc1", []byte(`{"value":1}`), "user1")
		db.upsertDocument("doc5", []byte(`{"value":5}`), "user1")
		db.upsertDocument("doc9", []byte(`{"value":9}`), "user1")

		// Subscribe to interval [doc5, ] (everything from doc5 onwards)
		ch := make(chan sseEvent, 10)
		root.subscriptions.addIntervalSubscriber("/testDB", ch, db, "doc5", "")
		defer func() {
			root.subscriptions.removeIntervalSubscriber("/testDB", ch)
			close(ch)
		}()

		// Update doc9 (within range)
		doc9, _ := db.getChildByName("doc9")
		root.subscriptions.broadcastUpdate("/testDB/doc9", doc9, db)

		select {
		case ev := <-ch:
			if ev.eventType != "update" {
				t.Errorf("expected update event, got %s", ev.eventType)
			}
		case <-time.After(100 * time.Millisecond):
			t.Error("did not receive update event")
		}

		// Update doc1 (outside range)
		doc1, _ := db.getChildByName("doc1")
		root.subscriptions.broadcastUpdate("/testDB/doc1", doc1, db)

		select {
		case <-ch:
			t.Error("should not receive event for doc outside interval")
		case <-time.After(100 * time.Millisecond):
			// Correct
		}
	})
}