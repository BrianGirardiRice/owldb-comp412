package http_server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/auth"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database/index"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Helper: compile a schema file located under the repo
func compileSchemaFromFile(t *testing.T, relPath string) *jsonschema.Schema {
	t.Helper()

	compiler := jsonschema.NewCompiler()
	sch, err := compiler.Compile(relPath)
	if err != nil {
		t.Fatalf("failed to compile schema %s: %v", relPath, err)
	}
	return sch
}

// Helper: read a test data file into a string
func readDataFile(t *testing.T, relPath string) string {
	t.Helper()
	b, err := os.ReadFile(relPath)
	if err != nil {
		t.Fatalf("failed to read data file %s: %v", relPath, err)
	}
	return string(b)
}

// TODO: How do we test without importing?
type SimpleMapIndexFactory struct{}

// NewDocumentIndex creates a new index for document storage.
func (f *SimpleMapIndexFactory) NewDocumentIndex() database.DBIndex[string, *database.Document] {
	return index.NewSimpleMapIndex[string, *database.Document]()
}

// NewCollectionIndex creates a new index for collection storage.
func (f *SimpleMapIndexFactory) NewCollectionIndex() database.DBIndex[string, *database.Collection] {
	return index.NewSimpleMapIndex[string, *database.Collection]()
}

func TestOptionsMiddlewareWithHttpServerNew(t *testing.T) {
	// Assume test_files/schemas/schema1.json exists
	sch := compileSchemaFromFile(t, "../test_files/schemas/schema1.json")

	// TODO: Are we allowed to import auth in test?
	store := auth.NewTokenStorage()
	authSvc := auth.NewAuthService(store)

	// Create the index factory
	indexFactory := &SimpleMapIndexFactory{}

	// Create our root document which will hold all databases
	root := database.NewRootDocument(indexFactory)

	// Inject all dependencies
	h := NewHandler(root, sch, authSvc)

	// Create the top-level http.Handler from http_server.New(http_server.handler)
	topHandler := New(h)

	req := httptest.NewRequest(http.MethodOptions, "/v1/some-db/some-doc", nil)
	rec := httptest.NewRecorder()

	topHandler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d; body=%s", http.StatusOK, rec.Code, rec.Body.String())
	}
	if allow := rec.Header().Get("Allow"); allow == "" || !strings.Contains(allow, "GET") {
		t.Fatalf("expected Allow header to contain GET, got %q", allow)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "*" {
		t.Fatalf("expected Access-Control-Allow-Origin '*', got %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Methods"); !strings.Contains(got, "GET") {
		t.Fatalf("expected Access-Control-Allow-Methods to contain GET, got %q", got)
	}
	if got := rec.Header().Get("Access-Control-Allow-Headers"); !strings.Contains(got, "Authorization") {
		t.Fatalf("expected Access-Control-Allow-Headers to include Authorization, got %q", got)
	}
}

// - Create a database
// - Upload a named document (PUT) (data1.json against schema1.json)
// - Upload an auto-named document (POST)
// - List all documents and ensure the uploaded JSON is present
// - Delete the document and verify listing is empty again
func TestCreateUploadListDelete_WithSchemaFiles(t *testing.T) {
	// Compile schema1.json (matches data1.json)
	schema := compileSchemaFromFile(t, "../test_files/schemas/schema1.json")

	// Create a fresh database root and use the Handler directly for deterministic behavior
	// TODO: Are we allowed to import auth in test?
	store := auth.NewTokenStorage()
	authSvc := auth.NewAuthService(store)

	// Create the index factory
	indexFactory := &SimpleMapIndexFactory{}

	// Create our root document which will hold all databases
	root := database.NewRootDocument(indexFactory)

	// Inject all dependencies
	h := NewHandler(root, schema, authSvc)
	user := "test_user"

	// Create database: PUT /v1/mydb
	recCreate := httptest.NewRecorder()
	reqCreate := httptest.NewRequest(http.MethodPut, "/v1/mydb", nil)
	h.Put(recCreate, reqCreate, user)
	if recCreate.Code != http.StatusCreated {
		t.Fatalf("CreateDatabase: expected %d got %d; body=%s", http.StatusCreated, recCreate.Code, recCreate.Body.String())
	}

	// Upload named document using data1.json (PUT)
	jsonBody := readDataFile(t, "../test_files/data/data1.json")
	recUpload := httptest.NewRecorder()
	reqUpload := httptest.NewRequest(http.MethodPut, "/v1/mydb/doc1", strings.NewReader(jsonBody))
	h.Put(recUpload, reqUpload, user)

	if recUpload.Code != http.StatusCreated {
		t.Fatalf("UploadDocument: expected %d got %d; body=%s", http.StatusCreated, recUpload.Code, recUpload.Body.String())
	}
	var upResp map[string]string
	if err := json.Unmarshal(recUpload.Body.Bytes(), &upResp); err != nil {
		t.Fatalf("UploadDocument (PUT): response not JSON: %v", err)
	}
	if uri, ok := upResp["uri"]; !ok || !strings.Contains(uri, "/v1/mydb") {
		t.Fatalf("UploadDocument (PUT): unexpected uri: %v", upResp)
	}

	// Upload auto-named document: POST /v1/mydb/
	recPost := httptest.NewRecorder()
	reqPost := httptest.NewRequest(http.MethodPost, "/v1/mydb/", strings.NewReader(jsonBody))
	h.Post(recPost, reqPost, user)

	if recPost.Code != http.StatusCreated {
		t.Fatalf("Upload (POST): expected %d got %d; body=%s", http.StatusCreated, recPost.Code, recPost.Body.String())
	}
	var postResp map[string]string
	if err := json.Unmarshal(recUpload.Body.Bytes(), &postResp); err != nil {
		t.Fatalf("Upload (POST): response not JSON: %v", err)
	}
	if uri, ok := postResp["uri"]; !ok || !strings.Contains(uri, "/v1/mydb") {
		t.Fatalf("Upload (POST): unexpected uri: %v", postResp)
	}

	// List documents: GET /v1/mydb/
	recList := httptest.NewRecorder()
	reqList := httptest.NewRequest(http.MethodGet, "/v1/mydb/", nil)
	h.Get(recList, reqList, user)
	if recList.Code != http.StatusOK {
		t.Fatalf("GetAllDocumentsFromCollection: expected %d got %d; body=%s", http.StatusOK, recList.Code, recList.Body.String())
	}

	// Ensure uploaded content appears in list. Because documents are marshaled, we compare JSON
	// by unmarshalling the returned array and ensuring it has at least one entry.
	var listed []json.RawMessage
	if err := json.Unmarshal(recList.Body.Bytes(), &listed); err != nil {
		t.Fatalf("GetAllDocumentsFromCollection: returned body is not JSON array: %v; body=%s", err, recList.Body.String())
	}
	if len(listed) != 2 {
		t.Fatalf("expected two documents in list; got %d", len(listed))
	}

	// Delete document: DELETE /v1/mydb/doc1
	recDel := httptest.NewRecorder()
	reqDel := httptest.NewRequest(http.MethodDelete, "/v1/mydb/doc1", nil)
	h.Delete(recDel, reqDel, user)
	if recDel.Code != http.StatusNoContent {
		t.Fatalf("DeleteDocument: expected %d got %d; body=%s", http.StatusCreated, recDel.Code, recDel.Body.String())
	}

	// After deletion, should be 1 document left (from POST)
	recAfter := httptest.NewRecorder()
	reqAfter := httptest.NewRequest(http.MethodGet, "/v1/mydb/", nil)
	h.Get(recAfter, reqAfter, user)
	if recAfter.Code != http.StatusOK {
		t.Fatalf("GetAllDocumentsFromCollection after delete: expected %d got %d; body=%s", http.StatusOK, recAfter.Code, recAfter.Body.String())
	}
	var listedAfter []json.RawMessage
	if err := json.Unmarshal(recAfter.Body.Bytes(), &listedAfter); err != nil {
		t.Fatalf("GetAllDocumentsFromCollection after delete returned bad JSON: %v", err)
	}
	if len(listedAfter) != 1 {
		t.Fatalf("expected 1 documents after delete; got %d", len(listedAfter))
	}
}

// Test that uploading JSON that does NOT satisfy the schema returns a 400 Bad Request.
// We intentionally compile schema1.json but upload data from data2.json (which
// corresponds to schema2.json, so it should fail validation against schema1.json).
func TestUploadDocument_ValidationFailure(t *testing.T) {
	schema1 := compileSchemaFromFile(t, "../test_files/schemas/schema1.json")

	// TODO: Are we allowed to import auth in test?
	store := auth.NewTokenStorage()
	authSvc := auth.NewAuthService(store)

	// Create the index factory
	indexFactory := &SimpleMapIndexFactory{}

	// Create our root document which will hold all databases
	root := database.NewRootDocument(indexFactory)

	// Inject all dependencies
	h := NewHandler(root, schema1, authSvc)
	user := "test_user"

	// create db
	recCreate := httptest.NewRecorder()
	reqCreate := httptest.NewRequest(http.MethodPut, "/v1/valdberr", nil)
	h.Put(recCreate, reqCreate, user)
	if recCreate.Code != http.StatusCreated {
		t.Fatalf("CreateDatabase: expected %d got %d", http.StatusCreated, recCreate.Code)
	}

	// read data2.json (which should be valid for schema2.json but NOT for schema1.json)
	badJSON := readDataFile(t, "../test_files/data/data2.json")

	recUpload := httptest.NewRecorder()
	reqUpload := httptest.NewRequest(http.MethodPut, "/v1/valdberr/docX", strings.NewReader(badJSON))
	h.Put(recUpload, reqUpload, user)

	// Expect validation failure -> 400 Bad Request
	if recUpload.Code != http.StatusBadRequest {
		t.Fatalf("expected validation failure with status %d, got %d; body=%s", http.StatusBadRequest, recUpload.Code, recUpload.Body.String())
	}
}
