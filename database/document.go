package database

type RootDocument struct {
	//mtx sync.Mutex

	// DEBUG: make this private
	Children map[string]*Collection // Each collection is a top-level database
}

type Document struct {
	Path string

	Doc []byte //Raw JSON bytes

	SchemaData map[string]interface{} //Map of schema fields to data

	Meta map[string]string

	Children map[string]*Collection `json:"-"` //Children files. Map of pointers to collections
}

// Document constructor
func NewDocument(createdBy string, createdAt int64) *Document {
	doc := &Document{
		SchemaData: make(map[string]interface{}),
		Children:   make(map[string]*Collection),
		// TODO: Fill in default metadata
		Meta: make(map[string]string),
	}
	return doc
}

// Adds one pair of schema field and data
func (d *Document) SetSchemaField(field string, value interface{}) {
	d.SchemaData[field] = value
}

// Creates an empty collection with the specified name
func (d *Document) CreateCollection(name string) {
	d.Children[name] = NewCollection(d.Path + "/" + name)
}
