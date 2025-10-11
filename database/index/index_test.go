package index

import (
	"context"
	"errors"
	"iter"
	"slices"
	"sync"
	"testing"
)

// TestNewSimpleMapIndex verifies that the constructor creates a non-nil index with an initialized map.
func TestNewSimpleMapIndex(t *testing.T) {
	idx := NewSimpleMapIndex[string, int]()
	if idx == nil {
		t.Fatal("NewSimpleMapIndex returned nil")
	}
	if idx.m == nil {
		t.Error("NewSimpleMapIndex did not initialize the map")
	}
}

// TestSimpleMapIndex_Upsert covers various scenarios for the Upsert method.
func TestSimpleMapIndex_Upsert(t *testing.T) {
	t.Run("insert new key", func(t *testing.T) {
		idx := NewSimpleMapIndex[string, int]()
		updated, err := idx.Upsert("a", func(key string, currValue int, exists bool) (newValue int, err error) {
			if exists {
				t.Error("expected exists to be false for a new key")
			}
			if currValue != 0 {
				t.Errorf("expected current value to be zero value for new key, got %v", currValue)
			}
			return 10, nil
		})

		if err != nil {
			t.Fatalf("unexpected error during upsert: %v", err)
		}
		if !updated {
			t.Error("expected updated to be true")
		}
		if val, found := idx.m["a"]; !found || val != 10 {
			t.Errorf("map state is incorrect after upsert, got val: %v, found: %v", val, found)
		}
	})

	t.Run("update existing key", func(t *testing.T) {
		idx := NewSimpleMapIndex[string, int]()
		idx.m["a"] = 10

		updated, err := idx.Upsert("a", func(key string, currValue int, exists bool) (newValue int, err error) {
			if !exists {
				t.Error("expected exists to be true for an existing key")
			}
			if currValue != 10 {
				t.Errorf("expected current value to be 10, got %v", currValue)
			}
			return currValue + 5, nil
		})

		if err != nil {
			t.Fatalf("unexpected error during upsert: %v", err)
		}
		if !updated {
			t.Error("expected updated to be true")
		}
		if val, found := idx.m["a"]; !found || val != 15 {
			t.Errorf("map state is incorrect after update, got val: %v, found: %v", val, found)
		}
	})

	t.Run("upsert with error", func(t *testing.T) {
		idx := NewSimpleMapIndex[string, int]()
		idx.m["a"] = 10
		expectedErr := errors.New("callback error")

		updated, err := idx.Upsert("a", func(key string, currValue int, exists bool) (newValue int, err error) {
			return 0, expectedErr
		})

		if err != expectedErr {
			t.Fatalf("expected error '%v', got '%v'", expectedErr, err)
		}
		if updated {
			t.Error("expected updated to be false on error")
		}
		if val := idx.m["a"]; val != 10 {
			t.Errorf("map value should not have changed on error, still %v", val)
		}
	})
}

// TestSimpleMapIndex_Find tests finding existing and non-existing keys.
func TestSimpleMapIndex_Find(t *testing.T) {
	idx := NewSimpleMapIndex[string, int]()
	idx.m["a"] = 1
	idx.m["b"] = 2

	t.Run("find existing key", func(t *testing.T) {
		val, found := idx.Find("a")
		if !found {
			t.Fatal("expected to find key 'a'")
		}
		if val != 1 {
			t.Errorf("expected value 1 for key 'a', got %v", val)
		}
	})

	t.Run("find non-existing key", func(t *testing.T) {
		_, found := idx.Find("c")
		if found {
			t.Fatal("did not expect to find key 'c'")
		}
	})
}

// TestSimpleMapIndex_Remove covers scenarios for the Remove method.
func TestSimpleMapIndex_Remove(t *testing.T) {
	t.Run("remove existing key", func(t *testing.T) {
		idx := NewSimpleMapIndex[string, int]()
		idx.m["a"] = 100

		removedVal, removed, err := idx.Remove("a", nil)
		if err != nil {
			t.Fatalf("unexpected error on remove: %v", err)
		}
		if !removed {
			t.Fatal("expected removed to be true")
		}
		if removedVal != 100 {
			t.Errorf("expected removed value to be 100, got %v", removedVal)
		}
		if _, ok := idx.m["a"]; ok {
			t.Error("key 'a' should have been removed from the map")
		}
	})

	t.Run("remove non-existing key", func(t *testing.T) {
		idx := NewSimpleMapIndex[string, int]()
		removedVal, removed, err := idx.Remove("a", nil)
		if err != nil {
			t.Fatalf("unexpected error on remove: %v", err)
		}
		if removed {
			t.Error("expected removed to be false for a non-existing key")
		}
		if removedVal != 0 {
			t.Errorf("expected removed value to be zero, got %v", removedVal)
		}
	})

	t.Run("remove with onRemove callback", func(t *testing.T) {
		idx := NewSimpleMapIndex[string, int]()
		idx.m["a"] = 100
		callbackCalled := false
		_, _, err := idx.Remove("a", func(key string, currValue int) error {
			if key != "a" || currValue != 100 {
				t.Errorf("callback received wrong key/value: %s/%d", key, currValue)
			}
			callbackCalled = true
			return nil
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !callbackCalled {
			t.Error("expected onRemove callback to be called")
		}
	})

	t.Run("remove with onRemove error", func(t *testing.T) {
		idx := NewSimpleMapIndex[string, int]()
		idx.m["a"] = 100
		expectedErr := errors.New("onRemove error")
		_, removed, err := idx.Remove("a", func(key string, currValue int) error {
			return expectedErr
		})

		if err != expectedErr {
			t.Fatalf("expected error '%v', got '%v'", expectedErr, err)
		}
		if removed {
			t.Error("expected removed to be false on error")
		}
		if _, ok := idx.m["a"]; !ok {
			t.Error("key 'a' should not have been removed on error")
		}
	})
}

// TestSimpleMapIndex_Query tests the range query functionality.
func TestSimpleMapIndex_Query(t *testing.T) {
	idx := NewSimpleMapIndex[int, string]()
	idx.m[10] = "ten"
	idx.m[20] = "twenty"
	idx.m[30] = "thirty"
	idx.m[40] = "forty"
	idx.m[50] = "fifty"

	testCases := []struct {
		name         string
		start, end   int
		expectedKeys []int
	}{
		{"full range", 0, 0, []int{10, 20, 30, 40, 50}},
		{"inclusive start and end", 20, 40, []int{20, 30, 40}},
		{"from start", 0, 30, []int{10, 20, 30}},
		{"to end", 40, 0, []int{40, 50}},
		{"single element", 30, 30, []int{30}},
		{"non-existing start", 15, 35, []int{20, 30}},
		{"no results", 60, 70, []int{}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			seq, err := idx.Query(context.Background(), tc.start, tc.end)
			if err != nil {
				t.Fatalf("query failed: %v", err)
			}

			var gotKeys []int
			for k, _ := range seq {
				gotKeys = append(gotKeys, k)
			}

			if !slices.Equal(gotKeys, tc.expectedKeys) {
				t.Errorf("expected keys %v, got %v", tc.expectedKeys, gotKeys)
			}
		})
	}

	t.Run("query with cancelled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := idx.Query(ctx, 0, 0)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("expected context.Canceled error, got %v", err)
		}
	})

	t.Run("query empty index", func(t *testing.T) {
		emptyIdx := NewSimpleMapIndex[int, string]()
		seq, err := emptyIdx.Query(context.Background(), 0, 0)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
		// Try to pull one value, should immediately be done
		next, _ := iter.Pull2(seq)
		k, v, ok := next()
		if ok {
			t.Errorf("expected empty iterator, but got key/value: %v/%v", k, v)
		}
	})
}

// TestSimpleMapIndex_Concurrency tests thread-safety of the index operations.
func TestSimpleMapIndex_Concurrency(t *testing.T) {
	idx := NewSimpleMapIndex[int, int]()
	const numGoroutines = 100
	const itemsPerGoroutine = 50

	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(gID int) {
			defer wg.Done()

			// Upsert items
			for j := 0; j < itemsPerGoroutine; j++ {
				key := gID*1000 + j
				_, err := idx.Upsert(key, func(k int, current int, exists bool) (int, error) {
					return k, nil // value is same as key
				})
				if err != nil {
					t.Errorf("goroutine %d: unexpected error on upsert: %v", gID, err)
				}
			}

			// Find items
			for j := 0; j < itemsPerGoroutine; j++ {
				key := gID*1000 + j
				val, found := idx.Find(key)
				if !found {
					t.Errorf("goroutine %d: failed to find key %d", gID, key)
				}
				if val != key {
					t.Errorf("goroutine %d: wrong value for key %d, got %d", gID, key, val)
				}
			}

			// Query a small range
			start := gID * 1000
			end := start + itemsPerGoroutine/2
			seq, err := idx.Query(context.Background(), start, end)
			if err != nil {
				t.Errorf("goroutine %d: query failed: %v", gID, err)
				return
			}
			count := 0
			for range seq {
				count++
			}
			if count != (itemsPerGoroutine/2)+1 {
				t.Errorf("goroutine %d: query returned %d items, expected %d", gID, count, (itemsPerGoroutine/2)+1)
			}

			// Remove items
			for j := 0; j < itemsPerGoroutine; j++ {
				key := gID*1000 + j
				_, _, err := idx.Remove(key, nil)
				if err != nil {
					t.Errorf("goroutine %d: unexpected error on remove: %v", gID, err)
				}
			}
		}(i) // i is the gID
	}

	wg.Wait()

	// After all operations, the map should be empty.
	if len(idx.m) != 0 {
		t.Errorf("expected map to be empty after concurrent operations, but size is %d", len(idx.m))
	}
}
