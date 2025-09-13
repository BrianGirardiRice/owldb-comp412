package database

type Collection struct {
	// DEBUG: Make these private
	Path     string
	Children map[string]*Document // Each document is uniquely named
}

func NewCollection(path string) Collection {
	return Collection{path, make(map[string]*Document)}
}

func (c *Collection) ListAllInCollection() []Document {
	documents := make([]Document, 0)
	for _, doc := range c.Children {
		documents = append(documents, *doc)
	}
	return documents
}
