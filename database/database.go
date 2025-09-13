package database

import "sync"

type database struct {
	mtx       sync.Mutex
	documents []string
}

func (d *database) getAll() []string {
	d.mtx.Lock()
	defer d.mtx.Unlock()

	return d.documents
}
