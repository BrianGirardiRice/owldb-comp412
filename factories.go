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
	maxLevel int // Maximum height of skip lists created by this factory
}

// NewSkipListIndexFactory creates a new SkipListIndexFactory with the specified
// maximum level for skip lists. If maxLevel < 1, it defaults to 32.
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
