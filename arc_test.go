package gcache

import (
	"fmt"
	"testing"
	"time"
)

func TestARCGet(t *testing.T) {
	size := 1000
	gc := buildTestCache(t, TYPE_ARC, size)
	testSetCache(t, gc, size)
	testGetCache(t, gc, size)
}

func TestLoadingARCGet(t *testing.T) {
	size := 1000
	numbers := 1000
	testGetCache(t, buildTestLoadingCache(t, TYPE_ARC, size, loader), numbers)
}

func TestARCLength(t *testing.T) {
	gc := buildTestLoadingCacheWithExpiration(t, TYPE_ARC, 2, time.Millisecond)
	gc.Get("test1")
	gc.Get("test2")
	gc.Get("test3")
	length := gc.Len(true)
	expectedLength := 2
	if length != expectedLength {
		t.Errorf("Expected length is %v, not %v", expectedLength, length)
	}
	time.Sleep(time.Millisecond)
	gc.Get("test4")
	length = gc.Len(true)
	expectedLength = 1
	if length != expectedLength {
		t.Errorf("Expected length is %v, not %v", expectedLength, length)
	}
}

func TestARCEvictItem(t *testing.T) {
	cacheSize := 10
	numbers := cacheSize + 1
	gc := buildTestLoadingCache(t, TYPE_ARC, cacheSize, loader)

	for i := 0; i < numbers; i++ {
		_, err := gc.Get(fmt.Sprintf("Key-%d", i))
		if err != nil {
			t.Errorf("Unexpected error: %v", err)
		}
	}
}

func TestARCPurgeCache(t *testing.T) {
	cacheSize := 10
	purgeCount := 0
	gc := New(cacheSize).
		ARC().
		LoaderFunc(loader).
		PurgeVisitorFunc(func(k, v interface{}) {
			purgeCount++
		}).
		Build()

	for i := 0; i < cacheSize; i++ {
		_, err := gc.Get(fmt.Sprintf("Key-%d", i))
		if err != nil {
			t.Errorf("Unexpected error: %v", err)
		}
	}

	gc.Purge()

	if purgeCount != cacheSize {
		t.Errorf("failed to purge everything")
	}
}

func TestARCGetIFPresent(t *testing.T) {
	testGetIFPresent(t, TYPE_ARC)
}

func TestARCRemoveRefillEntersT1(t *testing.T) {
	gc := New(4).ARC().Build().(*ARC)

	for i := 0; i < 4; i++ {
		if err := gc.Set(i, i); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		if _, err := gc.Get(i); err != nil {
			t.Fatal(err)
		}
	}

	for _, key := range []interface{}{0, 1, 2} {
		if !gc.t2.Has(key) {
			t.Fatalf("key %v should be in t2", key)
		}
	}
	if !gc.t1.Has(3) {
		t.Fatalf("key 3 should be in t1")
	}

	for _, key := range []interface{}{0, 3} {
		if !gc.Remove(key) {
			t.Fatalf("key %v should be removed", key)
		}
		if gc.b1.Has(key) || gc.b2.Has(key) {
			t.Fatalf("removed key %v should not be added to a ghost list", key)
		}
	}

	for _, key := range []interface{}{0, 3} {
		if err := gc.Set(key, key); err != nil {
			t.Fatal(err)
		}
		if !gc.t1.Has(key) || gc.t2.Has(key) {
			t.Fatalf("refilled key %v should enter t1", key)
		}
	}
}

func TestARCRemoveKeepsCapacityGhosts(t *testing.T) {
	gc := New(3).ARC().Build().(*ARC)

	for i := 0; i < 3; i++ {
		if err := gc.Set(i, i); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		if _, err := gc.Get(i); err != nil {
			t.Fatal(err)
		}
	}
	if err := gc.Set(3, 3); err != nil {
		t.Fatal(err)
	}
	if err := gc.Set(4, 4); err != nil {
		t.Fatal(err)
	}

	if !gc.b1.Has(3) {
		t.Fatalf("key 3 should be retained in b1")
	}
	if !gc.b2.Has(0) {
		t.Fatalf("key 0 should be retained in b2")
	}

	if !gc.Remove(2) {
		t.Fatalf("key 2 should be removed from t2")
	}
	if !gc.Remove(4) {
		t.Fatalf("key 4 should be removed from t1")
	}
	if gc.b1.Len() != 1 || !gc.b1.Has(3) || gc.b1.Has(4) {
		t.Fatalf("b1 should only contain the capacity eviction of key 3")
	}
	if gc.b2.Len() != 1 || !gc.b2.Has(0) || gc.b2.Has(2) {
		t.Fatalf("b2 should only contain the capacity eviction of key 0")
	}
}

func TestARCHas(t *testing.T) {
	gc := buildTestLoadingCacheWithExpiration(t, TYPE_ARC, 2, 10*time.Millisecond)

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
