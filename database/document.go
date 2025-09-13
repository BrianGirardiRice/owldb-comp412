package database

type RootDocument struct {
	//mtx sync.Mutex

	// DEBUG: make this private
	Children map[string]*Collection // Each collection is a top-level database
}

type Document struct {
	//mtx sync.Mutex

	// DEBUG: make this private
	Path     string
	Doc      map[string]string
	Meta     map[string]string
	Children map[string]*Collection `json:"-"` // Each collection is uniquely named
}
