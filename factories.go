package main

import (
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database/index"
)

// === SkipListIndexFactory ===

// SkipListIndexFactory implements database.IndexFactory using SkipListIndex.
// This is the concrete implementation that connects the database package
// to the index package doing dependency injection.
type SkipListIndexFactory struct {
	maxLevel int
}

// NewSkipListIndexFactory creates a new factory with the specified maximum level.
// maxLevel determines the height of skip lists created by this factory:
func NewSkipListIndexFactory(maxLevel int) *SkipListIndexFactory {
	if maxLevel < 1 {
		maxLevel = 32 // Default to 32 for general-purpose use
	}
	return &SkipListIndexFactory{
		maxLevel: maxLevel,
	}
}

// NewDocumentIndex creates a new skip list index for document storage.
func (f *SkipListIndexFactory) NewDocumentIndex() database.DBIndex[string, *database.Document] {
	return index.NewSkipListIndex[string, *database.Document](f.maxLevel)
}

// NewCollectionIndex creates a new skip list index for collection storage.
func (f *SkipListIndexFactory) NewCollectionIndex() database.DBIndex[string, *database.Collection] {
	return index.NewSkipListIndex[string, *database.Collection](f.maxLevel)
}

// === SimpleMapIndexFactory ===

/*// SimpleMapIndexFactory implements database.IndexFactory using SimpleMapIndex.
// This is the concrete implementation that connects the database package
// to the index package, following the dependency injection pattern.
type SimpleMapIndexFactory struct{}

// NewDocumentIndex creates a new index for document storage.
func (f *SimpleMapIndexFactory) NewDocumentIndex() database.DBIndex[string, *database.Document] {
	return index.NewSimpleMapIndex[string, *database.Document]()
}

// NewCollectionIndex creates a new index for collection storage.
func (f *SimpleMapIndexFactory) NewCollectionIndex() database.DBIndex[string, *database.Collection] {
	return index.NewSimpleMapIndex[string, *database.Collection]()
}
*/
