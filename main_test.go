package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/auth"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/http_server"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// testClient represents a simulated concurrent client interacting with the test server.
// It stores a user token, userID, and a reference to the httptest.Server.
type testClient struct {
	token  string
	userID int
	server *httptest.Server
	t      *testing.T
}

// setupTestServer initializes a test HTTP server with authentication, schema
// validation, and an in-memory database. Returns the httptest.Server instance.
func setupTestServer(t *testing.T) *httptest.Server {
	store := auth.NewTokenStorage()
	auth := auth.NewAuth(store)

	// Load schema
	compiler := jsonschema.NewCompiler()
	sch, err := compiler.Compile("test_files/schemas/schema1.json")
	if err != nil {
		t.Fatalf("Failed to compile schema: %v", err)
	}

	indexFactory := NewSkipListIndexFactory(32)
	root := database.NewRootDocument(indexFactory)
	h := http_server.NewHandler(root, sch, auth)
	handler := http_server.New(h)

	return httptest.NewServer(handler)
}

// createClient is a helper function called by other tests to create an
// authenticated client
//
// It logs in as a given userID and retrieves a token via /auth endpoint for
// subsequent requests.
//
// Returns an authenticated TestClient.
func createClient(t *testing.T, server *httptest.Server, userID int) *testClient {
	username := fmt.Sprintf("user%d", userID)

	// Login to get token
	loginReq := map[string]string{"username": username}
	body, _ := json.Marshal(loginReq)
	resp, err := http.Post(server.URL+"/auth", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("Login failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("Login returned status %d", resp.StatusCode)
	}

	var loginResp map[string]string
	json.NewDecoder(resp.Body).Decode(&loginResp)

	return &testClient{
		token:  loginResp["token"],
		userID: userID,
		server: server,
		t:      t,
	}
}

// makeRequest is a helper method for TestClient
//
// It performs an HTTP request using the TestClient's token. It sets Authorization
// and Content-Type headers automatically.
//
// Returns the HTTP response or error.
func (c *testClient) makeRequest(method, path string, body []byte) (*http.Response, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}

	req, err := http.NewRequest(method, c.server.URL+path, bodyReader)
	if err != nil {
		return nil, err
	}

	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")

	return http.DefaultClient.Do(req)
}

// createDatabase sends a PUT request to create a database.
//
// Returns an error if the operation fails (unexpected status code).
func (c *testClient) createDatabase(dbName string) error {
	resp, err := c.makeRequest("PUT", "/v1/"+dbName, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusBadRequest {
		return fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}
	return nil
}

// putDocument sends a PUT request to store a document at a given path.
// It accepts a map representing the JSON document.
//
// Returns an error if the request fails or receives an unexpected status code.
func (c *testClient) putDocument(path string, doc map[string]interface{}) error {
	body, _ := json.Marshal(doc)
	resp, err := c.makeRequest("PUT", path, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("unexpected status %d: %s", resp.StatusCode, string(bodyBytes))
	}
	return nil
}

// getDocument fetches a document from the given path via GET request.
//
// Returns the document as a map or an error if not found or decoding fails.
func (c *testClient) getDocument(path string) (map[string]interface{}, error) {
	resp, err := c.makeRequest("GET", path, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}

	var result map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result, nil
}

// deleteDocument sends a DELETE request to remove a document.
//
// Returns an error if the request fails or receives an unexpected status code.
func (c *testClient) deleteDocument(path string) error {
	resp, err := c.makeRequest("DELETE", path, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("unexpected status: %d", resp.StatusCode)
	}
	return nil
}

// TestConcurrentDatabaseCreation verifies that multiple clients can create
// databases concurrently without conflicts.
//
// Reports errors if any client fails to create a database.
func TestConcurrentDatabaseCreation(t *testing.T) {
	server := setupTestServer(t)
	defer server.Close()

	numClients := 10
	var wg sync.WaitGroup
	errors := make(chan error, numClients)

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			client := createClient(t, server, clientID)
			dbName := fmt.Sprintf("db%d", clientID)

			if err := client.createDatabase(dbName); err != nil {
				errors <- fmt.Errorf("client %d: %v", clientID, err)
			}
		}(i)
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Error(err)
	}
}

// TestConcurrentDocumentWrites verifies concurrent writes from multiple clients
// to the same database. Each client writes multiple documents.
func TestConcurrentDocumentWrites(t *testing.T) {
	server := setupTestServer(t)
	defer server.Close()

	// Setup: Create database
	client := createClient(t, server, 0)
	if err := client.createDatabase("testdb"); err != nil {
		t.Fatalf("Failed to create database: %v", err)
	}

	numClients := 20
	numDocsPerClient := 5
	var wg sync.WaitGroup
	errors := make(chan error, numClients*numDocsPerClient)

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			client := createClient(t, server, clientID)

			for j := 0; j < numDocsPerClient; j++ {
				docName := fmt.Sprintf("doc_%d_%d", clientID, j)
				doc := map[string]interface{}{
					"name": fmt.Sprintf("User %d Doc %d", clientID, j),
					"age":  clientID + j,
				}

				if err := client.putDocument("/v1/testdb/"+docName, doc); err != nil {
					errors <- fmt.Errorf("client %d doc %d: %v", clientID, j, err)
				}
			}
		}(i)
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Error(err)
	}
}

// TestConcurrentReadsAndWrites runs concurrent readers and writers on the same
// database for a short duration, checking for errors and ensuring reads and writes
// succeed concurrently.
func TestConcurrentReadsAndWrites(t *testing.T) {
	server := setupTestServer(t)
	defer server.Close()

	// Setup
	client := createClient(t, server, 0)
	client.createDatabase("testdb")

	// Pre-populate some documents
	for i := 0; i < 10; i++ {
		doc := map[string]interface{}{
			"name": fmt.Sprintf("Initial Doc %d", i),
			"age":  i,
		}
		client.putDocument(fmt.Sprintf("/v1/testdb/initial%d", i), doc)
	}

	numReaders := 10
	numWriters := 10
	duration := 2 * time.Second

	var wg sync.WaitGroup
	stopChan := make(chan struct{})
	errors := make(chan error, numReaders+numWriters)

	// Start readers
	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			client := createClient(t, server, readerID+1000)

			for {
				select {
				case <-stopChan:
					return
				default:
					docNum := readerID % 10
					_, err := client.getDocument(fmt.Sprintf("/v1/testdb/initial%d", docNum))
					if err != nil {
						errors <- fmt.Errorf("reader %d: %v", readerID, err)
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
		}(i)
	}

	// Start writers
	for i := 0; i < numWriters; i++ {
		wg.Add(1)
		go func(writerID int) {
			defer wg.Done()
			client := createClient(t, server, writerID+2000)

			counter := 0
			for {
				select {
				case <-stopChan:
					return
				default:
					doc := map[string]interface{}{
						"name": fmt.Sprintf("Writer %d Update %d", writerID, counter),
						"age":  writerID + counter,
					}
					docNum := writerID % 10
					err := client.putDocument(fmt.Sprintf("/v1/testdb/initial%d", docNum), doc)
					if err != nil {
						errors <- fmt.Errorf("writer %d: %v", writerID, err)
						return
					}
					counter++
					time.Sleep(50 * time.Millisecond)
				}
			}
		}(i)
	}

	// Run for specified duration
	time.Sleep(duration)
	close(stopChan)
	wg.Wait()
	close(errors)

	for err := range errors {
		t.Error(err)
	}
}

// TestConcurrentDocumentUpdates tests multiple clients updating the same document
// concurrently. Verifies that the final document exists and is non-nil.
func TestConcurrentDocumentUpdates(t *testing.T) {
	server := setupTestServer(t)
	defer server.Close()

	// Setup
	client := createClient(t, server, 0)
	client.createDatabase("testdb")

	initialDoc := map[string]interface{}{
		"name": "Initial",
		"age":  0,
	}
	client.putDocument("/v1/testdb/shared", initialDoc)

	numClients := 20
	updatesPerClient := 10
	var wg sync.WaitGroup
	errors := make(chan error, numClients*updatesPerClient)

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			client := createClient(t, server, clientID)

			for j := 0; j < updatesPerClient; j++ {
				doc := map[string]interface{}{
					"name": fmt.Sprintf("Client %d Update %d", clientID, j),
					"age":  clientID*100 + j,
				}

				if err := client.putDocument("/v1/testdb/shared", doc); err != nil {
					errors <- fmt.Errorf("client %d update %d: %v", clientID, j, err)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}(i)
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Error(err)
	}

	// Verify final document exists and is valid
	finalDoc, err := client.getDocument("/v1/testdb/shared")
	if err != nil {
		t.Errorf("Failed to get final document: %v", err)
	}
	if finalDoc == nil {
		t.Error("Final document is nil")
	}
}

// TestConcurrentDeletes tests concurrent deletion of documents by multiple clients.
// Confirms that all documents are successfully deleted.
func TestConcurrentDeletes(t *testing.T) {
	server := setupTestServer(t)
	defer server.Close()

	// Setup
	client := createClient(t, server, 0)
	client.createDatabase("testdb")

	numDocs := 50
	for i := 0; i < numDocs; i++ {
		doc := map[string]interface{}{
			"name": fmt.Sprintf("Doc %d", i),
			"age":  i,
		}
		client.putDocument(fmt.Sprintf("/v1/testdb/doc%d", i), doc)
	}

	numClients := 10
	var wg sync.WaitGroup
	deleteResults := make(chan bool, numDocs)

	// Each client tries to delete different documents
	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			client := createClient(t, server, clientID)

			// Each client deletes a subset of documents
			for j := clientID; j < numDocs; j += numClients {
				err := client.deleteDocument(fmt.Sprintf("/v1/testdb/doc%d", j))
				deleteResults <- (err == nil)
			}
		}(i)
	}

	wg.Wait()
	close(deleteResults)

	successCount := 0
	for success := range deleteResults {
		if success {
			successCount++
		}
	}

	if successCount != numDocs {
		t.Errorf("Expected %d successful deletes, got %d", numDocs, successCount)
	}
}

// TestConcurrentAuthentication tests concurrent login, token usage, and logout.
// Ensures tokens are invalidated after logout and cannot be reused.
func TestConcurrentAuthentication(t *testing.T) {
	server := setupTestServer(t)
	defer server.Close()

	numClients := 20
	var wg sync.WaitGroup
	errors := make(chan error, numClients)

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()

			// Login
			client := createClient(t, server, clientID)

			// Verify token works
			if err := client.createDatabase(fmt.Sprintf("db%d", clientID)); err != nil {
				errors <- fmt.Errorf("client %d failed to use token: %v", clientID, err)
				return
			}

			// Logout
			req, _ := http.NewRequest("DELETE", server.URL+"/auth", nil)
			req.Header.Set("Authorization", "Bearer "+client.token)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				errors <- fmt.Errorf("client %d logout failed: %v", clientID, err)
				return
			}
			resp.Body.Close()

			// Verify token no longer works
			err = client.createDatabase(fmt.Sprintf("db%d_after", clientID))
			if err == nil {
				errors <- fmt.Errorf("client %d: token still worked after logout", clientID)
			}
		}(i)
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Error(err)
	}
}

// TestStressTestMixedOperations runs a stress test with multiple clients performing
// mixed operations (writes, reads, deletes) for a fixed duration. It Logs operation
// counts and checks that a sufficient number of writes occurred.
func TestStressTestMixedOperations(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping stress test in short mode")
	}

	server := setupTestServer(t)
	defer server.Close()

	// Setup
	client := createClient(t, server, 0)
	client.createDatabase("stressdb")

	numClients := 15
	duration := 3 * time.Second

	var wg sync.WaitGroup
	stopChan := make(chan struct{})

	operationCounts := struct {
		sync.Mutex
		writes  int
		reads   int
		deletes int
	}{}

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			client := createClient(t, server, clientID+100)

			counter := 0
			for {
				select {
				case <-stopChan:
					return
				default:
					docName := fmt.Sprintf("doc_%d_%d", clientID, counter)

					// Mix of operations
					switch counter % 5 {
					case 0, 1, 2: // 60% writes
						doc := map[string]interface{}{
							"name": fmt.Sprintf("Client %d Doc %d", clientID, counter),
							"age":  clientID + counter,
						}
						if err := client.putDocument("/v1/stressdb/"+docName, doc); err == nil {
							operationCounts.Lock()
							operationCounts.writes++
							operationCounts.Unlock()
						}
					case 3: // 20% reads
						if counter > 0 {
							readDoc := fmt.Sprintf("doc_%d_%d", clientID, counter-1)
							if _, err := client.getDocument("/v1/stressdb/" + readDoc); err == nil {
								operationCounts.Lock()
								operationCounts.reads++
								operationCounts.Unlock()
							}
						}
					case 4: // 20% deletes
						if counter > 1 {
							delDoc := fmt.Sprintf("doc_%d_%d", clientID, counter-2)
							if err := client.deleteDocument("/v1/stressdb/" + delDoc); err == nil {
								operationCounts.Lock()
								operationCounts.deletes++
								operationCounts.Unlock()
							}
						}
					}

					counter++
					time.Sleep(10 * time.Millisecond)
				}
			}
		}(i)
	}

	time.Sleep(duration)
	close(stopChan)
	wg.Wait()

	t.Logf("Stress test completed: %d writes, %d reads, %d deletes",
		operationCounts.writes, operationCounts.reads, operationCounts.deletes)

	if operationCounts.writes < numClients {
		t.Errorf("Too few writes completed: %d", operationCounts.writes)
	}
}

// TestConcurrentPostOperations tests concurrent POST requests with automatic URI
// creation. Ensures all generated URIs are unique and verifies expected count of
// created documents.
func TestConcurrentPostOperations(t *testing.T) {
	server := setupTestServer(t)
	defer server.Close()

	client := createClient(t, server, 0)
	client.createDatabase("postdb")

	numClients := 15
	postsPerClient := 5
	var wg sync.WaitGroup
	createdURIs := make(chan string, numClients*postsPerClient)

	for i := 0; i < numClients; i++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			client := createClient(t, server, clientID)

			for j := 0; j < postsPerClient; j++ {
				doc := map[string]interface{}{
					"name": fmt.Sprintf("Posted by %d #%d", clientID, j),
					"age":  clientID*10 + j,
				}
				body, _ := json.Marshal(doc)

				resp, err := client.makeRequest("POST", "/v1/postdb", body)
				if err != nil {
					t.Errorf("POST failed: %v", err)
					continue
				}
				defer resp.Body.Close()

				if resp.StatusCode == http.StatusCreated {
					var result map[string]string
					json.NewDecoder(resp.Body).Decode(&result)
					if uri, ok := result["uri"]; ok {
						createdURIs <- uri
					}
				}
			}
		}(i)
	}

	wg.Wait()
	close(createdURIs)

	// Verify all URIs are unique
	uriSet := make(map[string]bool)
	for uri := range createdURIs {
		if uriSet[uri] {
			t.Errorf("Duplicate URI created: %s", uri)
		}
		uriSet[uri] = true
	}

	expectedCount := numClients * postsPerClient
	if len(uriSet) != expectedCount {
		t.Errorf("Expected %d unique URIs, got %d", expectedCount, len(uriSet))
	}
}
