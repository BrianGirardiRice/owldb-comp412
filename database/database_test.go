package database

import (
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
	if dbCollection.children == nil {
		t.Error("Children of Collection should not be nil — should be empty")
	}
	if len(dbCollection.children) != 0 {
		t.Error("DB children should be empty")
	}

	data := map[string]interface{}{"field 1": "value 1", "field 2": 2, "field 3": map[string]interface{}{"sub-value1": true}}
	marshalled, _ := json.Marshal(data)

	dbCollection.UpsertDocument("document1", marshalled)

	if len(dbCollection.children) != 1 {
		t.Error("DB children should have length 1")
	}

	// We should not ever use children like this in production — only going low-level for testing
	document := dbCollection.children["document1"]
	if document.path != "/document1" {
		t.Error("Path is wrong", document.path)
	}

	if len(document.children) != 0 {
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
