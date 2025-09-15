package database

type Collection struct {
	// DEBUG: Make these private
	Path     string
	Children map[string]*Document // Each document is uniquely named
}

// Collection constructor
func NewCollection(path string) *Collection {
	collect := &Collection{
		Path:     path,
		Children: make(map[string]*Document),
	}
	return collect
}

func (c *Collection) ListAllInCollection() []Document {
	documents := make([]Document, 0)
	for _, doc := range c.Children {
		documents = append(documents, *doc)
	}
	return documents
}
