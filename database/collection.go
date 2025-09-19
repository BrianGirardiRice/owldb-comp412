package database

import(
    "strings"
)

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




//You have the path of the document you want to find in a database
func (c *Collection) GetDocumentInCollection(documentPath string) *Document{
    //split the document's path
    parts := strings.Split(documentPath, "/")

    //start in the collection
    currCollection := c
    var currDoc *Document

    for i := 0; i < len(parts); i++ {
        if i%2 == 0 {
            if currCollection.Path != parts[i] {
                return nil
            }
        } else {
            doc, ok := currCollection.Children[parts[i]]
            if !ok {
                return nil
            }
            currDoc = doc

            if i+1 < len(parts) {
                nextCollectionName := parts[i+1]
                nextCollection, ok := doc.Children[nextCollectionName]
                if !ok {
                    return nil
                }
                currCollection = nextCollection
            }
        }
    }

    return currDoc
}
