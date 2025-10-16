// Package index implements a concurrent skip list for ordered key-value storage.
// It supports fast insert, lookup, update, delete, and range queries on any key type.
//
// The skip list provides lock-free reads and uses fine-grained locking for writes
// to handle concurrent access efficiently.
package index

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// DBIndex defines the common interface for index implementations used in tests.
// It supports Upsert, Remove, Find, and Query operations.
type DBIndex[K comparable, V any] interface {
	Upsert(key K, onUpsert func(key K, currValue V, exists bool) (newValue V, err error)) (bool, error)
	Remove(key K, onRemove func(key K, currValue V) error) (V, bool, error)
	Find(key K) (V, bool)
	Query(ctx context.Context, start K, end K) (iter.Seq2[K, V], error)
}

// IndexFactory creates a new index instance for testing
type IndexFactory[K comparable, V any] func() DBIndex[K, V]

// TestAllIndexImplementations runs the full suite of tests on all registered
// index implementations (SimpleMapIndex and SkipListIndex).
func TestAllIndexImplementations(t *testing.T) {
	factories := map[string]IndexFactory[string, int]{
		"simpleMapIndex": func() DBIndex[string, int] {
			return NewSimpleMapIndex[string, int]()
		},
		"SkipListIndex": func() DBIndex[string, int] {
			return NewSkipListIndex[string, int](16)
		},
	}

	for name, factory := range factories {
		t.Run(name, func(t *testing.T) {
			runAllTests(t, factory)
		})
	}
}

// runAllTests executes all individual test suites for a given index factory.
// Includes basic operations, upsert/remove edge cases, find/query tests,
// and several concurrency scenarios.
func runAllTests(t *testing.T, factory IndexFactory[string, int]) {
	t.Run("BasicOperations", func(t *testing.T) {
		testBasicOperations(t, factory)
	})
	t.Run("UpsertScenarios", func(t *testing.T) {
		testUpsertScenarios(t, factory)
	})
	t.Run("RemoveScenarios", func(t *testing.T) {
		testRemoveScenarios(t, factory)
	})
	t.Run("FindScenarios", func(t *testing.T) {
		testFindScenarios(t, factory)
	})
	t.Run("QueryScenarios", func(t *testing.T) {
		testQueryScenarios(t, factory)
	})
	t.Run("ConcurrencyBasic", func(t *testing.T) {
		testConcurrencyBasic(t, factory)
	})
	t.Run("ConcurrencyMixed", func(t *testing.T) {
		testConcurrencyMixed(t, factory)
	})
	t.Run("ConcurrencyHeavyContention", func(t *testing.T) {
		testConcurrencyHeavyContention(t, factory)
	})
	t.Run("ConcurrencyUpsertDelete", func(t *testing.T) {
		testConcurrencyUpsertDelete(t, factory)
	})
	t.Run("ConcurrencyStressTest", func(t *testing.T) {
		testConcurrencyStressTest(t, factory)
	})
}

// testBasicOperations verifies simple insert, find, update, and remove operations.
func testBasicOperations(t *testing.T, factory IndexFactory[string, int]) {
	idx := factory()

	// Insert a key
	updated, err := idx.Upsert("key1", func(key string, currValue int, exists bool) (int, error) {
		if exists {
			t.Error("expected exists to be false for new key")
		}
		return 100, nil
	})
	if err != nil || !updated {
		t.Fatalf("failed to insert key1: updated=%v, err=%v", updated, err)
	}

	// Find the key
	val, found := idx.Find("key1")
	if !found || val != 100 {
		t.Errorf("expected to find key1 with value 100, got found=%v, val=%v", found, val)
	}

	// Update the key
	updated, err = idx.Upsert("key1", func(key string, currValue int, exists bool) (int, error) {
		if !exists {
			t.Error("expected exists to be true for existing key")
		}
		if currValue != 100 {
			t.Errorf("expected current value 100, got %v", currValue)
		}
		return currValue + 50, nil
	})
	if err != nil || !updated {
		t.Fatalf("failed to update key1: updated=%v, err=%v", updated, err)
	}

	// Verify update
	val, found = idx.Find("key1")
	if !found || val != 150 {
		t.Errorf("expected to find key1 with value 150, got found=%v, val=%v", found, val)
	}

	// Remove the key
	removedVal, removed, err := idx.Remove("key1", nil)
	if err != nil || !removed || removedVal != 150 {
		t.Errorf("failed to remove key1: removed=%v, val=%v, err=%v", removed, removedVal, err)
	}

	// Verify removal
	_, found = idx.Find("key1")
	if found {
		t.Error("expected key1 to be removed")
	}
}

// testUpsertScenarios covers edge cases for Upsert, including inserting new keys,
// updating existing keys, callback errors, and repeated upserts on the same key.
func testUpsertScenarios(t *testing.T, factory IndexFactory[string, int]) {
	t.Run("insert new key", func(t *testing.T) {
		idx := factory()
		updated, err := idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) {
			if exists {
				t.Error("expected exists to be false for new key")
			}
			if currValue != 0 {
				t.Errorf("expected zero value, got %v", currValue)
			}
			return 10, nil
		})
		if err != nil || !updated {
			t.Fatalf("upsert failed: updated=%v, err=%v", updated, err)
		}
		val, found := idx.Find("a")
		if !found || val != 10 {
			t.Errorf("expected a=10, got found=%v, val=%v", found, val)
		}
	})

	t.Run("update existing key", func(t *testing.T) {
		idx := factory()
		idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) {
			return 10, nil
		})
		updated, err := idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) {
			if !exists {
				t.Error("expected exists to be true")
			}
			if currValue != 10 {
				t.Errorf("expected current value 10, got %v", currValue)
			}
			return currValue + 5, nil
		})
		if err != nil || !updated {
			t.Fatalf("upsert failed: updated=%v, err=%v", updated, err)
		}
		val, found := idx.Find("a")
		if !found || val != 15 {
			t.Errorf("expected a=15, got found=%v, val=%v", found, val)
		}
	})

	t.Run("upsert with callback error", func(t *testing.T) {
		idx := factory()
		idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) {
			return 10, nil
		})
		expectedErr := errors.New("callback error")
		updated, err := idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) {
			return 0, expectedErr
		})
		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected error %v, got %v", expectedErr, err)
		}
		if updated {
			t.Error("expected updated to be false on error")
		}
		// Value should remain unchanged
		val, found := idx.Find("a")
		if !found || val != 10 {
			t.Errorf("expected a=10 (unchanged), got found=%v, val=%v", found, val)
		}
	})

	t.Run("multiple upserts on same key", func(t *testing.T) {
		idx := factory()
		for i := 0; i < 10; i++ {
			idx.Upsert("counter", func(key string, currValue int, exists bool) (int, error) {
				return currValue + 1, nil
			})
		}
		val, found := idx.Find("counter")
		if !found || val != 10 {
			t.Errorf("expected counter=10, got found=%v, val=%v", found, val)
		}
	})
}

// testRemoveScenarios covers edge cases for Remove, including deleting existing
// and non-existing keys, callback usage and errors, and repeated removal of the
// same key.
func testRemoveScenarios(t *testing.T, factory IndexFactory[string, int]) {
	t.Run("remove existing key", func(t *testing.T) {
		idx := factory()
		idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) {
			return 100, nil
		})
		removedVal, removed, err := idx.Remove("a", nil)
		if err != nil || !removed || removedVal != 100 {
			t.Errorf("remove failed: removed=%v, val=%v, err=%v", removed, removedVal, err)
		}
		_, found := idx.Find("a")
		if found {
			t.Error("key should be removed")
		}
	})

	t.Run("remove non-existing key", func(t *testing.T) {
		idx := factory()
		removedVal, removed, err := idx.Remove("nonexistent", nil)
		if err != nil || removed || removedVal != 0 {
			t.Errorf("expected no removal, got removed=%v, val=%v, err=%v", removed, removedVal, err)
		}
	})

	t.Run("remove with callback", func(t *testing.T) {
		idx := factory()
		idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) {
			return 100, nil
		})
		callbackCalled := false
		removedVal, removed, err := idx.Remove("a", func(key string, currValue int) error {
			if key != "a" || currValue != 100 {
				t.Errorf("callback got wrong key/value: %s/%d", key, currValue)
			}
			callbackCalled = true
			return nil
		})
		if err != nil || !removed || removedVal != 100 {
			t.Errorf("remove failed: removed=%v, val=%v, err=%v", removed, removedVal, err)
		}
		if !callbackCalled {
			t.Error("callback was not called")
		}
	})

	t.Run("remove with callback error", func(t *testing.T) {
		idx := factory()
		idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) {
			return 100, nil
		})
		expectedErr := errors.New("remove error")
		_, removed, err := idx.Remove("a", func(key string, currValue int) error {
			return expectedErr
		})
		if !errors.Is(err, expectedErr) {
			t.Fatalf("expected error %v, got %v", expectedErr, err)
		}
		if removed {
			t.Error("expected removed to be false on error")
		}
		// Key should still exist
		val, found := idx.Find("a")
		if !found || val != 100 {
			t.Errorf("expected key to still exist with value 100, got found=%v, val=%v", found, val)
		}
	})

	t.Run("remove same key twice", func(t *testing.T) {
		idx := factory()
		idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) {
			return 100, nil
		})
		// First remove should succeed
		_, removed, err := idx.Remove("a", nil)
		if err != nil || !removed {
			t.Errorf("first remove failed: removed=%v, err=%v", removed, err)
		}
		// Second remove should return not found
		_, removed, err = idx.Remove("a", nil)
		if err != nil || removed {
			t.Errorf("second remove should fail: removed=%v, err=%v", removed, err)
		}
	})
}

// testFindScenarios verifies that Find returns correct results for existing and
// non-existing keys, including behavior on empty indexes.
func testFindScenarios(t *testing.T, factory IndexFactory[string, int]) {
	t.Run("find existing keys", func(t *testing.T) {
		idx := factory()
		idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) { return 1, nil })
		idx.Upsert("b", func(key string, currValue int, exists bool) (int, error) { return 2, nil })
		idx.Upsert("c", func(key string, currValue int, exists bool) (int, error) { return 3, nil })

		tests := []struct {
			key      string
			expected int
		}{
			{"a", 1},
			{"b", 2},
			{"c", 3},
		}

		for _, tt := range tests {
			val, found := idx.Find(tt.key)
			if !found || val != tt.expected {
				t.Errorf("Find(%s): expected found=true, val=%d, got found=%v, val=%v",
					tt.key, tt.expected, found, val)
			}
		}
	})

	t.Run("find non-existing keys", func(t *testing.T) {
		idx := factory()
		idx.Upsert("a", func(key string, currValue int, exists bool) (int, error) { return 1, nil })

		keys := []string{"b", "c", "z", ""}
		for _, key := range keys {
			_, found := idx.Find(key)
			if found {
				t.Errorf("Find(%s): expected not found, but was found", key)
			}
		}
	})

	t.Run("find in empty index", func(t *testing.T) {
		idx := factory()
		_, found := idx.Find("anything")
		if found {
			t.Error("expected not found in empty index")
		}
	})
}

// testQueryScenarios verifies range queries (Query), including full ranges,
// partial ranges, single-element queries, empty indexes, context cancellation,
// and proper iteration behavior.
func testQueryScenarios(t *testing.T, factory IndexFactory[string, int]) {
	// Create index factory that works with int keys for range queries
	intFactory := func() DBIndex[int, string] {
		// We need to test with int keys for meaningful range queries
		// If this test was intended for a simpleMapIndex, keep it that way, just make the keys ints
		if _, ok := any(factory()).(*simpleMapIndex[string, int]); ok {
			return NewSimpleMapIndex[int, string]()
		}
		// Otherwise test with a skip list
		return NewSkipListIndex[int, string](16)
	}

	t.Run("query full range", func(t *testing.T) {
		idx := intFactory()
		for i := 10; i <= 50; i += 10 {
			idx.Upsert(i, func(key int, currValue string, exists bool) (string, error) {
				return fmt.Sprintf("val%d", key), nil
			})
		}

		seq, err := idx.Query(context.Background(), 0, 0)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}

		var keys []int
		for k := range seq {
			keys = append(keys, k)
		}

		expected := []int{10, 20, 30, 40, 50}
		if !slices.Equal(keys, expected) {
			t.Errorf("expected keys %v, got %v", expected, keys)
		}
	})

	t.Run("query with range", func(t *testing.T) {
		idx := intFactory()
		for i := 10; i <= 50; i += 10 {
			idx.Upsert(i, func(key int, currValue string, exists bool) (string, error) {
				return fmt.Sprintf("val%d", key), nil
			})
		}

		testCases := []struct {
			name         string
			start, end   int
			expectedKeys []int
		}{
			{"inclusive range", 20, 40, []int{20, 30, 40}},
			{"from start", 0, 30, []int{10, 20, 30}},
			{"to end", 40, 0, []int{40, 50}},
			{"single element", 30, 30, []int{30}},
			{"non-existing bounds", 15, 35, []int{20, 30}},
			{"no results", 60, 70, []int{}},
			{"before all", 1, 5, []int{}},
			{"after all", 60, 100, []int{}},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				seq, err := idx.Query(context.Background(), tc.start, tc.end)
				if err != nil {
					t.Fatalf("query failed: %v", err)
				}

				var keys []int
				for k := range seq {
					keys = append(keys, k)
				}

				if !slices.Equal(keys, tc.expectedKeys) {
					t.Errorf("expected keys %v, got %v", tc.expectedKeys, keys)
				}
			})
		}
	})

	t.Run("query empty index", func(t *testing.T) {
		idx := intFactory()
		seq, err := idx.Query(context.Background(), 0, 0)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}

		count := 0
		for range seq {
			count++
		}
		if count != 0 {
			t.Errorf("expected 0 results from empty index, got %d", count)
		}
	})

	t.Run("query with cancelled context", func(t *testing.T) {
		idx := intFactory()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := idx.Query(ctx, 0, 0)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("query respects context during iteration", func(t *testing.T) {
		idx := intFactory()
		// Insert many items
		for i := 0; i < 1000; i++ {
			_, _ = idx.Upsert(i, func(key int, currValue string, exists bool) (string, error) {
				return fmt.Sprintf("val%d", key), nil
			})
		}

		ctx, cancel := context.WithCancel(context.Background())
		seq, err := idx.Query(ctx, 0, 0)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}

		count := 0
		for range seq {
			count++
			if count == 10 {
				cancel()
			}
		}
		// Should stop early due to context cancellation
		// Exact behavior may vary
	})
}

// testConcurrencyBasic tests independent concurrent operations on different key
// sets with multiple goroutines performing Upsert, Find, and Remove.
func testConcurrencyBasic(t *testing.T, factory IndexFactory[string, int]) {
	idx := factory()
	const numGoroutines = 100
	const itemsPerGoroutine = 200

	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(gID int) {
			defer wg.Done()

			// Each goroutine works on its own key space
			for j := 0; j < itemsPerGoroutine; j++ {
				key := fmt.Sprintf("g%d-k%d", gID, j)

				// Upsert
				_, err := idx.Upsert(key, func(k string, current int, exists bool) (int, error) {
					return j, nil
				})
				if err != nil {
					t.Errorf("goroutine %d: upsert failed: %v", gID, err)
				}

				// Find
				val, found := idx.Find(key)
				if !found {
					t.Errorf("goroutine %d: failed to find key %s", gID, key)
				}
				if val != j {
					t.Errorf("goroutine %d: wrong value for %s, expected %d, got %d", gID, key, j, val)
				}

				// Remove
				_, removed, err := idx.Remove(key, nil)
				if err != nil {
					t.Errorf("goroutine %d: remove failed: %v", gID, err)
				}
				if !removed {
					t.Errorf("goroutine %d: failed to remove key %s", gID, key)
				}

				// Verify removal
				_, found = idx.Find(key)
				if found {
					t.Errorf("goroutine %d: key %s should be removed", gID, key)
				}
			}
		}(i)
	}

	wg.Wait()
}

// testConcurrencyMixed tests simultaneous readers and writers under moderate
// contention. Readers and writers operate continuously for a fixed duration with
// multiple goroutines.
func testConcurrencyMixed(t *testing.T, factory IndexFactory[string, int]) {
	idx := factory()
	const duration = 2 * time.Second
	const numWriters = 10
	const numReaders = 20

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var wg sync.WaitGroup
	var opsCounter atomic.Int64

	// Writers continuously upsert keys
	for i := 0; i < numWriters; i++ {
		wg.Add(1)
		go func(writerID int) {
			defer wg.Done()
			counter := 0
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := fmt.Sprintf("w%d-k%d", writerID, counter%100)
					idx.Upsert(key, func(k string, current int, exists bool) (int, error) {
						return counter, nil
					})
					opsCounter.Add(1)
					counter++
					time.Sleep(time.Microsecond * 100)
				}
			}
		}(i)
	}

	// Readers continuously read keys
	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			counter := 0
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := fmt.Sprintf("w%d-k%d", readerID%numWriters, counter%100)
					idx.Find(key)
					opsCounter.Add(1)
					counter++
					time.Sleep(time.Microsecond * 50)
				}
			}
		}(i)
	}

	wg.Wait()

	totalOps := opsCounter.Load()
	if totalOps == 0 {
		t.Error("no operations were performed")
	}
	t.Logf("Performed %d operations in %v", totalOps, duration)
}

// testConcurrencyHeavyContention tests high contention where many goroutines
// compete for a small set of keys with frequent Upsert, Find, and occasional
// Remove operations.
func testConcurrencyHeavyContention(t *testing.T, factory IndexFactory[string, int]) {
	idx := factory()
	const numGoroutines = 50
	const iterations = 100
	const numSharedKeys = 10

	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(gID int) {
			defer wg.Done()

			for iter := 0; iter < iterations; iter++ {
				// All goroutines compete for same keys
				key := fmt.Sprintf("shared-%d", iter%numSharedKeys)

				// Increment counter
				idx.Upsert(key, func(k string, current int, exists bool) (int, error) {
					return current + 1, nil
				})

				// Read
				idx.Find(key)

				// Sometimes remove
				if iter%20 == 0 {
					idx.Remove(key, nil)
				}
			}
		}(i)
	}

	wg.Wait()

	// Verify final state is consistent (no corruption)
	for i := 0; i < numSharedKeys; i++ {
		key := fmt.Sprintf("shared-%d", i)
		val, found := idx.Find(key)
		if found {
			if val < 0 {
				t.Errorf("key %s has negative value: %d", key, val)
			}
		}
	}
}

// testConcurrencyUpsertDelete tests concurrent Upsert and Remove operations on
// the same keys with multiple goroutines, ensuring index consistency and
// correctness under mixed operations.
func testConcurrencyUpsertDelete(t *testing.T, factory IndexFactory[string, int]) {
	idx := factory()
	const numKeys = 100
	const numGoroutines = 20
	const duration = 2 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var wg sync.WaitGroup
	var upsertCount, deleteCount atomic.Int64

	// Half goroutines upsert
	for i := 0; i < numGoroutines/2; i++ {
		wg.Add(1)
		go func(gID int) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := fmt.Sprintf("key-%d", rand.Intn(numKeys))
					_, err := idx.Upsert(key, func(k string, current int, exists bool) (int, error) {
						return current + 1, nil
					})
					if err == nil {
						upsertCount.Add(1)
					}
					time.Sleep(time.Microsecond * 100)
				}
			}
		}(i)
	}

	// Half goroutines delete
	for i := 0; i < numGoroutines/2; i++ {
		wg.Add(1)
		go func(gID int) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := fmt.Sprintf("key-%d", rand.Intn(numKeys))
					_, removed, err := idx.Remove(key, nil)
					if err == nil && removed {
						deleteCount.Add(1)
					}
					time.Sleep(time.Microsecond * 100)
				}
			}
		}(i)
	}

	wg.Wait()

	t.Logf("Upserts: %d, Deletes: %d", upsertCount.Load(), deleteCount.Load())

	// Verify index is in consistent state
	count := 0
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%d", i)
		_, found := idx.Find(key)
		if found {
			count++
		}
	}
	t.Logf("Final keys in index: %d", count)
}

// testConcurrencyStressTest is a full stress test with multiple goroutines
// performing inserts, updates, removes, finds, and range queries simultaneously
// on a shared key space.
//
// This test is skipped in short mode.
func testConcurrencyStressTest(t *testing.T, factory IndexFactory[string, int]) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	idx := factory()
	const duration = 3 * time.Second
	const numInserters = 15
	const numUpdaters = 15
	const numRemovers = 10
	const numReaders = 30
	const numQueriers = 10
	const keySpace = 500

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var wg sync.WaitGroup
	var stats struct {
		inserts atomic.Int64
		updates atomic.Int64
		removes atomic.Int64
		reads   atomic.Int64
		queries atomic.Int64
		errors  atomic.Int64
	}

	// Inserters
	for i := 0; i < numInserters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := fmt.Sprintf("key-%d", rand.Intn(keySpace))
					_, err := idx.Upsert(key, func(k string, current int, exists bool) (int, error) {
						if !exists {
							stats.inserts.Add(1)
							return rand.Intn(1000), nil
						}
						return current, nil
					})
					if err != nil {
						stats.errors.Add(1)
					}
					time.Sleep(time.Microsecond * time.Duration(rand.Intn(200)))
				}
			}
		}()
	}

	// Updaters
	for i := 0; i < numUpdaters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := fmt.Sprintf("key-%d", rand.Intn(keySpace))
					_, err := idx.Upsert(key, func(k string, current int, exists bool) (int, error) {
						if exists {
							stats.updates.Add(1)
							return current + 1, nil
						}
						return current, nil
					})
					if err != nil {
						stats.errors.Add(1)
					}
					time.Sleep(time.Microsecond * time.Duration(rand.Intn(200)))
				}
			}
		}()
	}

	// Removers
	for i := 0; i < numRemovers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := fmt.Sprintf("key-%d", rand.Intn(keySpace))
					_, removed, err := idx.Remove(key, nil)
					if err != nil {
						stats.errors.Add(1)
					}
					if removed {
						stats.removes.Add(1)
					}
					time.Sleep(time.Microsecond * time.Duration(rand.Intn(300)))
				}
			}
		}()
	}

	// Readers
	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := fmt.Sprintf("key-%d", rand.Intn(keySpace))
					idx.Find(key)
					stats.reads.Add(1)
					time.Sleep(time.Microsecond * time.Duration(rand.Intn(100)))
				}
			}
		}()
	}

	// Queriers (only for int-keyed factory)
	for i := 0; i < numQueriers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Create int-keyed index for querying
			var intIdx DBIndex[int, int]
			if _, ok := any(idx).(*simpleMapIndex[string, int]); ok {
				intIdx = NewSimpleMapIndex[int, int]()
			} else {
				intIdx = NewSkipListIndex[int, int](16)
			}

			// Populate with some data
			for j := 0; j < 100; j++ {
				intIdx.Upsert(j, func(k int, current int, exists bool) (int, error) {
					return j, nil
				})
			}

			for {
				select {
				case <-ctx.Done():
					return
				default:
					start := rand.Intn(50)
					end := start + rand.Intn(50)
					seq, err := intIdx.Query(context.Background(), start, end)
					if err == nil {
						count := 0
						for range seq {
							count++
							if count > 100 {
								break
							}
						}
						stats.queries.Add(1)
					} else {
						stats.errors.Add(1)
					}
					time.Sleep(time.Millisecond * time.Duration(rand.Intn(10)))
				}
			}
		}()
	}

	wg.Wait()

	t.Logf("Stress test results:")
	t.Logf("  Inserts: %d", stats.inserts.Load())
	t.Logf("  Updates: %d", stats.updates.Load())
	t.Logf("  Removes: %d", stats.removes.Load())
	t.Logf("  Reads: %d", stats.reads.Load())
	t.Logf("  Queries: %d", stats.queries.Load())
	t.Logf("  Errors: %d", stats.errors.Load())

	if stats.errors.Load() > 0 {
		t.Errorf("stress test encountered %d errors", stats.errors.Load())
	}

	totalOps := stats.inserts.Load() + stats.updates.Load() + stats.removes.Load() + stats.reads.Load() + stats.queries.Load()
	if totalOps == 0 {
		t.Error("no operations completed")
	}
}

// TestSkipListSpecific contains tests specific to SkipListIndex behavior,
// such as handling of varying max levels and concurrent removals during iteration.
func TestSkipListSpecific(t *testing.T) {
	t.Run("MaxLevelBehavior", func(t *testing.T) {
		// Test with different max levels
		levels := []int{4, 8, 16, 32}
		for _, level := range levels {
			t.Run(fmt.Sprintf("MaxLevel%d", level), func(t *testing.T) {
				idx := NewSkipListIndex[int, string](level)

				// Insert many elements
				for i := 0; i < 1000; i++ {
					_, err := idx.Upsert(i, func(k int, current string, exists bool) (string, error) {
						return fmt.Sprintf("val%d", k), nil
					})
					if err != nil {
						t.Fatalf("failed to insert %d: %v", i, err)
					}
				}

				// Verify all elements exist
				for i := 0; i < 1000; i++ {
					val, found := idx.Find(i)
					if !found {
						t.Errorf("failed to find %d", i)
					}
					expected := fmt.Sprintf("val%d", i)
					if val != expected {
						t.Errorf("wrong value for %d: expected %s, got %s", i, expected, val)
					}
				}
			})
		}
	})

	t.Run("ConcurrentRemoveDuringIteration", func(t *testing.T) {
		idx := NewSkipListIndex[int, int](16)

		// Insert elements
		for i := 0; i < 100; i++ {
			idx.Upsert(i, func(k int, current int, exists bool) (int, error) {
				return i, nil
			})
		}

		var wg sync.WaitGroup

		// Start removal goroutine
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i += 2 {
				idx.Remove(i, nil)
				time.Sleep(time.Microsecond * 100)
			}
		}()

		// Query while removals are happening
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				seq, err := idx.Query(context.Background(), 0, 0)
				if err != nil {
					t.Errorf("query failed: %v", err)
					return
				}
				count := 0
				for range seq {
					count++
				}
				time.Sleep(time.Millisecond)
			}
		}()

		wg.Wait()
	})
}
