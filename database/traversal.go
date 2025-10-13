// Package database defines the in-memory data structures and logic for managing
// hierarchical databases composed of collections and documents.
//
// It supports full CRUD operations, path-based traversal, and schema validation
// integration. The package serves as the core data layer for the HTTP server.
package database

import (
	"errors"
)

// TraversePath traverses the given hierarchical path starting from the provided
// root Collection. The path alternates between document and collection names,
// allowing access to deeply nested elements.
//
// It returns the target Collection or Document if found, or an error if any step
// in the path is invalid.
func TraversePath(root *Collection, path []string) (interface{}, error) {
	return TraverseColl(root, path)
}

// TraverseColl continues traversal by checking for the target Document inside the
// given Collection.
//
// If the path is empty, it returns the current Collection.
// Otherwise, it attempts to find the Document specified by the first element of
// the path and continues traversal into it. Returns an error if the Document is
// not found.
func TraverseColl(coll *Collection, parts []string) (interface{}, error) {
	if len(parts) == 0 { //Traversal is at target Collection
		return coll, nil
	}
	doc, docExists := coll.GetChildByName(parts[0])
	if !docExists {
		return nil, errors.New("Document not found: " + parts[0])
	}
	return TraverseDoc(doc, parts[1:])
}

// TraverseDoc continues traversal by checking for the target Collection inside the
// given Document.
//
// If the path is empty, it returns the current Document. Otherwise, it attempts
// to find the Collection specified by the first element of the path and continues
// traversal into it. Returns an error if the Collection is not found.
func TraverseDoc(doc *Document, parts []string) (interface{}, error) {
	if len(parts) == 0 { //Traversal is at target Document
		return doc, nil
	}
	coll, collExists := doc.GetChildCollectionByName(parts[0])
	if !collExists {
		return nil, errors.New("Collection not found: " + parts[0])
	}
	return TraverseColl(coll, parts[1:])
}
