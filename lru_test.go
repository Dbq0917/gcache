package gcache

import (
	"fmt"
	"testing"
	"time"
)

func TestLRUGet(t *testing.T) {
	size := 1000
	gc := buildTestCache(t, TYPE_LRU, size)
	testSetCache(t, gc, size)
	testGetCache(t, gc, size)
}

func TestLoadingLRUGet(t *testing.T) {
	size := 1000
	gc := buildTestLoadingCache(t, TYPE_LRU, size, loader)
	testGetCache(t, gc, size)
}

func TestLRULength(t *testing.T) {
	gc := buildTestLoadingCache(t, TYPE_LRU, 1000, loader)
	gc.Get("test1")
	gc.Get("test2")
	length := gc.Len(true)
	expectedLength := 2
	if length != expectedLength {
		t.Errorf("Expected length is %v, not %v", length, expectedLength)
	}
}

func TestLRUEvictItem(t *testing.T) {
	cacheSize := 10
	numbers := 11
	gc := buildTestLoadingCache(t, TYPE_LRU, cacheSize, loader)

	for i := 0; i < numbers; i++ {
		_, err := gc.Get(fmt.Sprintf("Key-%d", i))
		if err != nil {
			t.Errorf("Unexpected error: %v", err)
		}
	}
}

func TestLRUGetIFPresent(t *testing.T) {
	testGetIFPresent(t, TYPE_LRU)
}

func TestLRUShardedCapacity(t *testing.T) {
	cacheSize := 64
	gc := buildTestCache(t, TYPE_LRU, cacheSize)
	for i := 0; i < cacheSize*4; i++ {
		if err := gc.Set(fmt.Sprintf("key-%d", i), i); err != nil {
			t.Fatal(err)
		}
	}

	keys := gc.Keys(false)
	items := gc.GetALL(false)
	if length := gc.Len(false); length != cacheSize {
		t.Fatalf("Len = %d, want %d", length, cacheSize)
	}
	if len(keys) != cacheSize {
		t.Fatalf("len(Keys) = %d, want %d", len(keys), cacheSize)
	}
	if len(items) != cacheSize {
		t.Fatalf("len(GetALL) = %d, want %d", len(items), cacheSize)
	}
	for _, key := range keys {
		if _, ok := items[key]; !ok {
			t.Fatalf("GetALL is missing key %v returned by Keys", key)
		}
	}
}

func TestLRUShardedStats(t *testing.T) {
	cacheSize := 64
	gc := New(cacheSize).LRU().Build()
	for i := 0; i < cacheSize; i++ {
		gc.Set(i, i)
	}
	for i := 0; i < cacheSize; i++ {
		if _, err := gc.Get(i); err != nil {
			t.Fatal(err)
		}
	}
	for i := cacheSize; i < cacheSize+7; i++ {
		if _, err := gc.Get(i); err != KeyNotFoundError {
			t.Fatalf("Get(%d) error = %v, want KeyNotFoundError", i, err)
		}
	}

	if count := gc.HitCount(); count != uint64(cacheSize) {
		t.Fatalf("HitCount = %d, want %d", count, cacheSize)
	}
	if count := gc.MissCount(); count != 7 {
		t.Fatalf("MissCount = %d, want 7", count)
	}
	if count := gc.LookupCount(); count != uint64(cacheSize+7) {
		t.Fatalf("LookupCount = %d, want %d", count, cacheSize+7)
	}
}

func TestLRUHas(t *testing.T) {
	gc := buildTestLoadingCacheWithExpiration(t, TYPE_LRU, 2, 10*time.Millisecond)

	for i := 0; i < 10; i++ {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			gc.Get("test1")
			gc.Get("test2")

			if gc.Has("test0") {
				t.Fatal("should not have test0")
			}
			if !gc.Has("test1") {
				t.Fatal("should have test1")
			}
			if !gc.Has("test2") {
				t.Fatal("should have test2")
			}

			time.Sleep(20 * time.Millisecond)

			if gc.Has("test0") {
				t.Fatal("should not have test0")
			}
			if gc.Has("test1") {
				t.Fatal("should not have test1")
			}
			if gc.Has("test2") {
				t.Fatal("should not have test2")
			}
		})
	}
}
