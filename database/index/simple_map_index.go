package index

import (
	"cmp"
	"context"
	"iter"
	"sort"
	"sync"
)

// DBIndex is the interface
type DBIndex[K cmp.Ordered, V any] interface {
	Upsert(key K, onUpsert func(key K, currValue V, exists bool) (newValue V, err error)) (updated bool, err error)
	Remove(key K, onRemove func(key K, currValue V) (err error)) (removedValue V, removed bool, err error)
	Find(key K) (foundValue V, found bool)
	Query(ctx context.Context, start K, end K) (iter.Seq2[K, V], error)
}

// SimpleMapIndex: coarse-grained map-backed index that implements DBIndex.
// Upsert/Remove take the callback and invoke it while holding the index lock,
// so the provided callback runs atomically with respect to other index ops.
type SimpleMapIndex[K cmp.Ordered, V any] struct {
	mtx sync.RWMutex
	m   map[K]V
}

// NewSimpleMapIndex constructs a new SimpleMapIndex.
func NewSimpleMapIndex[K cmp.Ordered, V any]() *SimpleMapIndex[K, V] {
	return &SimpleMapIndex[K, V]{m: make(map[K]V)}
}

// Upsert upserts a key to the index. We lock the entire index for this simple upsert implementation
func (s *SimpleMapIndex[K, V]) Upsert(
	key K,
	onUpsert func(key K, currValue V, exists bool) (newValue V, err error),
) (bool, error) {
	// lock for write during callback to provide atomicity
	s.mtx.Lock()
	defer s.mtx.Unlock()

	curr, ok := s.m[key]
	newVal, err := onUpsert(key, curr, ok)
	if err != nil {
		return false, err
	}
	// commit insert/update
	s.m[key] = newVal
	return true, nil
}

// Remove removes a key from the index. We lock the entire index for this simple remove implementation
func (s *SimpleMapIndex[K, V]) Remove(
	key K,
	onRemove func(key K, currValue V) (err error),
) (removedValue V, removed bool, err error) {
	s.mtx.Lock()
	defer s.mtx.Unlock()

	curr, ok := s.m[key]
	if !ok {
		var zero V
		return zero, false, nil
	}
	if onRemove != nil {
		if err := onRemove(key, curr); err != nil {
			var zero V
			return zero, false, err
		}
	}
	// commit remove
	delete(s.m, key)
	return curr, true, nil
}

// Find finds a key in the index. We read-lock the entire index in this implementation
func (s *SimpleMapIndex[K, V]) Find(key K) (foundValue V, found bool) {
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	v, ok := s.m[key]
	return v, ok
}

// Query queries the index with a read lock
func (s *SimpleMapIndex[K, V]) Query(ctx context.Context, start K, end K) (iter.Seq2[K, V], error) {
	// Snapshot map under read-lock. Respect ctx cancellation while snapshotting.
	s.mtx.RLock()
	snapshot := make(map[K]V, len(s.m))
	for k, v := range s.m {
		select {
		case <-ctx.Done():
			s.mtx.RUnlock()
			return nil, ctx.Err()
		default:
		}
		snapshot[k] = v
	}
	s.mtx.RUnlock()

	// collect keys and sort them (K is Ordered)
	keys := make([]K, 0, len(snapshot))
	for k := range snapshot {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	// Build the seq that yields keys in [start,end] inclusive.
	seq := func(yield func(K, V) bool) {
		var zeroK K
		for _, k := range keys {
			// check ctx each iteration to allow cancellation during the iteration setup
			select {
			case <-ctx.Done():
				return
			default:
			}
			if start != zeroK && k < start {
				continue
			}
			if end != zeroK && k > end {
				continue
			}
			v := snapshot[k]
			if !yield(k, v) {
				return
			}
		}
	}
	return seq, nil
}
