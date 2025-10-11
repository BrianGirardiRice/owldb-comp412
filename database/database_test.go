package database

import (
	"context"
	"encoding/json"
	"testing"
)

var root *RootDocument

// https://pkg.go.dev/testing#hdr-Main
func TestMain(m *testing.M) {
	// Initialize root of OwlDB
	root = NewRootDocument()
	m.Run()
}

func TestCollection_UpsertDocument(t *testing.T) {
	dbCollection := root.CreateDatabaseCollection("database")
	allDocs, err := dbCollection.ListAllInCollection()
	if err != nil {
		t.Error(err)
	}
	if allDocs == nil {
		t.Error("Children of Collection should not be nil — should be empty")
	}
	if len(allDocs) != 0 {
		t.Error("DB index should be empty")
	}

	data := map[string]interface{}{"field 1": "value 1", "field 2": 2, "field 3": map[string]interface{}{"sub-value1": true}}
	marshalled, _ := json.Marshal(data)

	dbCollection.UpsertDocument("document1", marshalled, "tester")

	allDocs, err = dbCollection.ListAllInCollection()
	if err != nil {
		t.Error(err)
	}
	if len(allDocs) != 1 {
		t.Error("DB index should have length 1")
	}

	document, exists := dbCollection.GetChildByName("document1")
	if !exists {
		t.Error("Document does not exist, but should")
	}
	if document.path != "/document1" {
		t.Error("Path is wrong", document.path)
	}

	query, err := document.index.Query(context.Background(), "", "")
	// Count elements returned by query
	c := 0
	for range query {
		c++
	}
	// There should be nothing
	if c != 0 {
		t.Error("Children should be empty")
	}

	var unmarshalled map[string]interface{}
	json.Unmarshal(document.doc, &unmarshalled)

	if unmarshalled["field 1"] != "value 1" {
		t.Error("Value is wrong")
	}

	// Unmarshal gives a float64 according to my debugger
	if unmarshalled["field 2"].(float64) != 2 {
		t.Error("Value is wrong")
	}

	field3 := unmarshalled["field 3"].(map[string]interface{})
	if field3["sub-value1"] != true {
		t.Error("Value is wrong")
	}
}

func TestCollection_ListAllInCollection(t *testing.T) {
	dbCollection := root.CreateDatabaseCollection("database")

	allDocs, err := dbCollection.ListAllInCollection()
	if err != nil {
		t.Error(err)
	}
	if len(allDocs) != 0 {
		t.Error("Expected empty list in new collection")
	}

	data := map[string]interface{}{"key": "val"}
	docBytes, _ := json.Marshal(data)
	dbCollection.UpsertDocument("doc1", docBytes, "tester")

	allDocs, err = dbCollection.ListAllInCollection()
	if err != nil {
		t.Error(err)
	}
	if len(allDocs) != 1 {
		t.Error("Expected list length 1 after upsert")
	}
}

func TestCollection_GetChildByName(t *testing.T) {
	dbCollection := root.CreateDatabaseCollection("database")
	data := map[string]interface{}{"key": 123}
	docBytes, _ := json.Marshal(data)
	dbCollection.UpsertDocument("doc1", docBytes, "tester")

	doc, ok := dbCollection.GetChildByName("doc1")
	if !ok {
		t.Error("Expected to find doc1")
	}
	if doc.GetPath() != "/doc1" {
		t.Errorf("Wrong path, got %s", doc.GetPath())
	}

	_, ok = dbCollection.GetChildByName("nonexistent")
	if ok {
		t.Error("Did not expect to find nonexistent doc")
	}
}

func TestCollection_GetPath(t *testing.T) {
	dbCollection := root.CreateDatabaseCollection("database")
	if dbCollection.GetPath() != "" {
		t.Error("Top-level collection path should be empty string")
	}
}

func TestCollection_UpsertDocument_ReplacedFlag(t *testing.T) {
	dbCollection := root.CreateDatabaseCollection("database")
	data1 := []byte(`{"a":1}`)
	_, replaced := dbCollection.UpsertDocument("doc1", data1, "tester")
	if replaced {
		t.Error("First upsert of a document should not replace")
	}

	data2 := []byte(`{"a":2}`)
	_, replaced = dbCollection.UpsertDocument("doc1", data2, "tester")
	if !replaced {
		t.Error("Second upsert of the same document should replace")
	}
}
