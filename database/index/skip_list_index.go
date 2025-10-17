// Package index implements a concurrent skip list for ordered key-value storage.
// It supports fast insert, lookup, update, delete, and range queries on any key type.
//
// The skip list provides lock-free reads and uses fine-grained locking for writes
// to handle concurrent access efficiently.
package index

import (
	"cmp"
	"context"
	"iter"
	"math/rand"
	"sync"
	"sync/atomic"
)

// node represents an individual element in the skip list.
//
// Each node holds a key-value pair, its highest level (topLevel), and atomic
// pointers to the next node at each level. The "marked" and "fullyLinked" flags
// control concurrent insert/remove visibility. "marked" indicates logical
// deletion, while `fullyLinked` marks completion of insertion across all levels.
type node[K cmp.Ordered, V any] struct {
	mtx         sync.Mutex                   // Lock for insert/remove operations
	key         K                            // Generic, orderable key
	value       atomic.Value                 // Generic value, stored atomicallys
	topLevel    int                          // Highest level containing this node
	marked      atomic.Bool                  // Marked for removal?
	fullyLinked atomic.Bool                  // Fully added to all levels?
	next        []atomic.Pointer[node[K, V]] // Next pointers for each level
}

// SkipListIndex is a concurrent skip list supporting generic comparable
// keys and arbitrary values.
// It's multi-level structure to achieve expected O(log n) time complexity for
// inserts, lookups, and removals. Timestamp tracks updates for consistent reads.
type SkipListIndex[K cmp.Ordered, V any] struct {
	head      *node[K, V]   // Pointer to head
	tail      *node[K, V]   // Pointer to tail
	maxLevel  int           // The max level of the skiplist
	timestamp atomic.Uint64 // For range query linearizability
}

// NewSkipListIndex creates a skip list with a given maximum level.
//
// Returns a fully linked empty list with head and tail nodes connected at all
// levels.
func NewSkipListIndex[K cmp.Ordered, V any](maxLevel int) *SkipListIndex[K, V] {
	head := &node[K, V]{
		topLevel: maxLevel,
		next:     make([]atomic.Pointer[node[K, V]], maxLevel+1),
	}
	tail := &node[K, V]{
		topLevel: maxLevel,
		next:     make([]atomic.Pointer[node[K, V]], maxLevel+1),
	}

	// Set head and tail to fully linked
	head.fullyLinked.Store(true)
	tail.fullyLinked.Store(true)

	// Connect head to tail at all levels
	for i := 0; i <= maxLevel; i++ {
		head.next[i].Store(tail)
	}

	return &SkipListIndex[K, V]{
		head:     head,
		tail:     tail,
		maxLevel: maxLevel,
	}
}

// randomLevel is a helper called by Upsert to determine the height of a new node.
//
// It generates a random level for a new node using a geometric
// distribution. This level is between 0 and the skip list's maxLevel. Higher levels
// are exponentially less likely, helping keep the skip list balanced.
//
// Returns the generated level as an integer.
func (s *SkipListIndex[K, V]) randomLevel() int {
	level := 0
	for level < s.maxLevel && rand.Intn(2) == 0 {
		level++
	}
	return level
}

// Upsert inserts a new key or updates an existing key.
//
// The onUpsert callback receives the key, the current value (zero if new), and
// a boolean indicating whether the key exists. It must return the value to store.
//
// Returns true if the operation succeeded, or false with an error if the callback
// failed.
func (s *SkipListIndex[K, V]) Upsert(key K, onUpsert func(key K, currValue V, exists bool) (newValue V, err error)) (bool, error) {
	topLevel := s.randomLevel()

	for {
		// Check if key already exists
		levelFound, preds, succs := s.find(key)

		if levelFound != -1 {
			// Key exists
			found := succs[levelFound]

			if !found.marked.Load() {
				// Node is being added, wait for other insert to finish
				for !found.fullyLinked.Load() {
					// TODO: Doing nothing. Is this bad? This is what the slides do
					// Don't know, it seems like a waste of resoures to loop code
					// while waiting. But if slides argue for it...
					// Wait until the node is fully linked by another goroutine
					// before proceeding.

				}

				// Upsert, we want to update the existing node, so we will deviate from the
				// slides here. Let's lock this node to update it.
				found.mtx.Lock()

				// Check again after acquiring lock
				if found.marked.Load() {
					found.mtx.Unlock()
					continue
				}

				var currVal V
				if loaded := found.value.Load(); loaded != nil {
					currVal = loaded.(V)
				}
				newVal, err := onUpsert(key, currVal, true)
				if err != nil {
					found.mtx.Unlock()
					return false, err
				}

				// In our database, an update would mean we are pointing the node to
				// a different document / collection pointer.
				found.value.Store(newVal)
				found.mtx.Unlock()
				s.timestamp.Add(1)
				return true, nil
			}

			// Found node is being removed, try again
			continue
		}

		// Key not found, insert new node
		highestLocked := -1
		valid := true

		// Lock all predecessors from bottom to topLevel
		for level := 0; valid && level <= topLevel; level++ {
			pred := preds[level]

			// Check if we've already locked this node to prevent deadlock,
			// since Go does not have re-entrant locks
			alreadyLocked := false
			for i := 0; i < level; i++ {
				if preds[i] == pred {
					alreadyLocked = true
					break
				}
			}

			if !alreadyLocked {
				pred.mtx.Lock()
			}

			highestLocked = level

			// Check that predecessor and successor are still valid
			unmarked := !pred.marked.Load() && !succs[level].marked.Load()
			connected := pred.next[level].Load() == succs[level]
			valid = unmarked && connected
		}

		if !valid {
			// Predecessors or successors changed, unlock and try again
			unlockUniquePreds(preds, highestLocked)
			continue
		}

		// Create new node
		newNode := &node[K, V]{
			key:      key,
			topLevel: topLevel,
			next:     make([]atomic.Pointer[node[K, V]], topLevel+1),
		}

		// Call onUpsert callback
		var zeroValue V
		newVal, err := onUpsert(key, zeroValue, false)
		if err != nil {
			// Our callback returned an error
			// Unlock preds and return error
			unlockUniquePreds(preds, highestLocked)
			return false, err
		}
		newNode.value.Store(newVal)

		// Set next pointers
		for level := 0; level <= topLevel; level++ {
			newNode.next[level].Store(succs[level])
		}

		// Add to skip list from bottom up
		for level := 0; level <= topLevel; level++ {
			preds[level].next[level].Store(newNode)
		}

		// Node has been fully added
		newNode.fullyLinked.Store(true)

		// Unlock all predecessors
		unlockUniquePreds(preds, highestLocked)

		s.timestamp.Add(1)
		return true, nil
	}
}

// Remove deletes a key from the skip list if present.
//
// The optional onRemove callback is called with the current value before deletion.
//
// Returns the removed value (zero if not found), true if deletion succeeded,
// and any error from the callback.
func (s *SkipListIndex[K, V]) Remove(key K, onRemove func(key K, currValue V) error) (V, bool, error) {
	var victim *node[K, V]
	isMarked := false
	topLevel := -1
	var zeroValue V

	for {
		// Find victim (or fail), lock and mark it on first iteration
		levelFound, preds, succs := s.find(key)

		if levelFound != -1 {
			victim = succs[levelFound]
		}

		if !isMarked {
			// First time through

			if levelFound == -1 {
				// No matching node found
				return zeroValue, false, nil
			}

			if !victim.fullyLinked.Load() {
				// Victim not yet inserted
				return zeroValue, false, nil
			}

			if victim.marked.Load() {
				// Victim already being removed
				return zeroValue, false, nil
			}

			if victim.topLevel != levelFound {
				// Wasn't fullyLinked when found
				return zeroValue, false, nil
			}

			// Lock and mark!
			topLevel = victim.topLevel
			victim.mtx.Lock()

			// Check again after acquiring lock
			if victim.marked.Load() {
				// Another remove call beat us
				victim.mtx.Unlock()
				return zeroValue, false, nil
			}

			// Call onRemove callback before marking
			if onRemove != nil {
				var currVal V
				if loaded := victim.value.Load(); loaded != nil {
					currVal = loaded.(V)
				}
				if err := onRemove(key, currVal); err != nil {
					victim.mtx.Unlock()
					return zeroValue, false, err
				}
			}

			// Mark the node for deletion (linearization point)
			victim.marked.Store(true)
			isMarked = true
		}

		// Victim is locked and marked
		highestLocked := -1
		valid := true

		// Now lock predecessors
		for level := 0; valid && level <= topLevel; level++ {
			pred := preds[level]

			// Check if we've already locked this node at a lower level
			// to prevent deadlock since Go does not have re-entrant locks
			alreadyLocked := false
			for i := 0; i < level; i++ {
				if preds[i] == pred {
					alreadyLocked = true
					break
				}
			}

			if !alreadyLocked {
				pred.mtx.Lock()
			}
			highestLocked = level

			// Validate predecessor still points to victim
			successor := pred.next[level].Load() == victim
			valid = !pred.marked.Load() && successor
		}

		if !valid {
			// Predecessors changed, unlock and try again
			unlockUniquePreds(preds, highestLocked)
			// victim remains locked and marked
			continue
		}

		// All predecessors are locked and valid, unlink victim
		for level := topLevel; level >= 0; level-- {
			preds[level].next[level].Store(victim.next[level].Load())
		}

		// Unlock everything
		victim.mtx.Unlock()
		unlockUniquePreds(preds, highestLocked)

		s.timestamp.Add(1)
		var val V
		if loaded := victim.value.Load(); loaded != nil {
			val = loaded.(V)
		}
		return val, true, nil
	}
}

// find locates the position of a key in the skip list.
//
// This is a low-level helper used internally by Upsert, Remove, and Find. It
// provides all the pointers needed to safely insert or delete nodes.
// It is NOT safe for lock-free concurrent writes on its own.
//
// It returns three things:
//   - foundLevel: the highest level where the key exists, or -1 if not found
//   - preds: slice of predecessor nodes at each level
//   - succs: slice of successor nodes at each level
func (s *SkipListIndex[K, V]) find(key K) (int, []*node[K, V], []*node[K, V]) {
	preds := make([]*node[K, V], s.maxLevel+1)
	succs := make([]*node[K, V], s.maxLevel+1)
	foundLevel := -1

	pred := s.head
	for level := s.maxLevel; level >= 0; level-- {
		curr := pred.next[level].Load()

		// Traverse forward while key is greater than current node's key
		// but we want to stop at the tail, that's our "maximum"
		for curr != s.tail && curr.key < key {
			pred = curr
			curr = pred.next[level].Load()
		}

		// Record if we found the key at this level
		if foundLevel == -1 && curr != s.tail && curr.key == key {
			foundLevel = level
		}

		preds[level] = pred
		succs[level] = curr
	}

	return foundLevel, preds, succs
}

// Find looks up a key in the skip list. This is lock-free: it does not acquire any
// mutexes and only reads atomic values.
//
// Returns the value and true if the key exists, is fully linked, and not marked
// for deletion; otherwise returns the zero value and false.
func (s *SkipListIndex[K, V]) Find(key K) (V, bool) {
	levelFound, _, succs := s.find(key)

	// This is how we'll generate a zero value for type V
	var zeroValue V
	if levelFound == -1 {
		return zeroValue, false
	}

	found := succs[levelFound]
	// Only return true if node is fully linked and not marked for deletion
	val, _ := found.value.Load().(V)
	return val, found.fullyLinked.Load() && !found.marked.Load()
}

// Query performs a consistent range query over keys in [start, end].
//
// It returns an iterator (iter.Seq2) over key-value pairs in the inclusive
// range [start, end]. The function retries internally until a consistent snapshot
// is obtained.
//
// If the context is canceled, Query returns ctx.Err().
func (s *SkipListIndex[K, V]) Query(ctx context.Context, start K, end K) (iter.Seq2[K, V], error) {
	// Use timestamp-based approach for linearizability
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}

		timestamp1 := s.timestamp.Load()

		// Find start position by traversing from head
		var curr *node[K, V]
		pred := s.head

		// Navigate to approximately the right position
		// top down
		for level := s.maxLevel; level >= 0; level-- {
			curr = pred.next[level].Load()
			for curr != s.tail && curr.key < start {
				pred = curr
				curr = pred.next[level].Load()
			}
		}

		// Start traversal at level 0
		curr = pred.next[0].Load()

		// Collect nodes in range
		var results []struct {
			key   K
			value V
		}

		var zeroK K
		for curr != s.tail {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
			}

			// Check if we're past the start
			if start != zeroK && curr.key < start {
				curr = curr.next[0].Load()
				continue
			}

			// Check if we're past the end
			if end != zeroK && curr.key > end {
				break
			}

			// Only include nodes that are fully linked and not marked
			if curr.fullyLinked.Load() && !curr.marked.Load() {
				val, _ := curr.value.Load().(V)
				results = append(results, struct {
					key   K
					value V
				}{curr.key, val})
			}

			curr = curr.next[0].Load()
		}

		timestamp2 := s.timestamp.Load()

		// If timestamp unchanged, we have a consistent snapshot
		if timestamp1 == timestamp2 {
			// We need to return a iter.Seq2[K, V]
			// https://pkg.go.dev/iter
			// type Seq2[K, V any] func(yield func(K, V) bool)
			seq := func(yield func(K, V) bool) {
				for _, result := range results {
					if !yield(result.key, result.value) {
						return
					}
				}
			}
			return seq, nil
		}

		// Timestamp changed during traversal, retry
	}
}

// unlockUniquePreds is called as a helper by the Upsert and Remove functions.
//
// It unlocks only the unique node pointers in preds[0..highestLocked]. This
// prevents double-unlocking when the same node appears at multiple levels since
// Go does not have re-entrant lock.
func unlockUniquePreds[K cmp.Ordered, V any](preds []*node[K, V], highestLocked int) {
	seen := make(map[*node[K, V]]bool)
	for level := highestLocked; level >= 0; level-- {
		pred := preds[level]
		if !seen[pred] {
			pred.mtx.Unlock()
			seen[pred] = true
		}
	}
}
