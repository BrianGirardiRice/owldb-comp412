package database

import (
	"errors"
	"strings"
)

// Traverse path to find collection OR document. Returns a pointer.
// KEY Note: Currently assumes root and first domain in path are same.
func TraversePath(root *Collection, path string) (interface{}, error) {
	trimmed_path := strings.Trim(path, "/")
	parts := strings.Split(trimmed_path, "/")
	if len(parts) == 0 || parts[0] == "" {
		return nil, errors.New("Tried to traverse empty path.")
	}
	return TraverseColl(root, parts[1:])
}

// Continues traversal by checking for the Desired Document in current Collection
func TraverseColl(coll *Collection, parts []string) (interface{}, error) {
	if len(parts) == 0 { //Traversal is at target Collection
		return coll, nil
	}
	doc, doc_exists := coll.children[parts[0]]
	if !doc_exists {
		return nil, errors.New("Document not found: " + parts[0])
	}
	return TraverseDoc(doc, parts[1:])
}

// Continues traversal by checking for the Desired Collection in current Document
func TraverseDoc(doc *Document, parts []string) (interface{}, error) {
	if len(parts) == 0 { //Traversal is at target Document
		return doc, nil
	}
	coll, coll_exists := doc.children[parts[0]]
	if !coll_exists {
		return nil, errors.New("Collection not found: " + parts[0])
	}
	return TraverseColl(coll, parts[1:])
}
