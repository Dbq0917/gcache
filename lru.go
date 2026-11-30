package gcache

import (
	"container/list"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

const lruShardCount = 32

// Discards the least recently used items first.
type LRUCache struct {
	baseCache
	shards    []lruShard
	itemCount int64
}

type lruShard struct {
	mu        sync.RWMutex
	items     map[interface{}]*list.Element
	evictList *list.List
	hitCount  uint64
	missCount uint64
}

func newLRUCache(cb *CacheBuilder) *LRUCache {
	c := &LRUCache{}
	buildCache(&c.baseCache, cb)

	c.init()
	c.loadGroup.cache = c
	return c
}

func (c *LRUCache) init() {
	c.shards = make([]lruShard, lruShardCount)
	capacityHint := c.size/lruShardCount + 1
	for i := range c.shards {
		c.shards[i].items = make(map[interface{}]*list.Element, capacityHint)
		c.shards[i].evictList = list.New()
	}
	atomic.StoreInt64(&c.itemCount, 0)
}

func (c *LRUCache) put(key, value interface{}, expiration *time.Duration) (*lruItem, error) {
	var err error
	if c.serializeFunc != nil {
		value, err = c.serializeFunc(key, value)
		if err != nil {
			return nil, err
		}
	}

	if expiration == nil {
		expiration = c.expiration
	}

	for {
		shard := c.shardFor(key)
		shard.mu.Lock()

		if ent, ok := shard.items[key]; ok {
			shard.evictList.MoveToFront(ent)
			item := ent.Value.(*lruItem)
			item.value = value
			if expiration != nil {
				t := c.clock.Now().Add(*expiration)
				item.expiration = &t
			}

			if c.addedFunc != nil {
				c.addedFunc(key, value)
			}
			shard.mu.Unlock()
			return item, nil
		}

		if c.tryReserveItem() {
			item := &lruItem{
				clock: c.clock,
				key:   key,
				value: value,
			}
			if expiration != nil {
				t := c.clock.Now().Add(*expiration)
				item.expiration = &t
			}
			shard.items[key] = shard.evictList.PushFront(item)

			if c.addedFunc != nil {
				c.addedFunc(key, value)
			}
			shard.mu.Unlock()
			return item, nil
		}

		if shard.evictList.Len() > 0 {
			c.evict(shard, 1)
			shard.mu.Unlock()
			continue
		}
		shard.mu.Unlock()

		c.evictAnyShard()
	}
}

func (c *LRUCache) tryReserveItem() bool {
	for {
		count := atomic.LoadInt64(&c.itemCount)
		if count >= int64(c.size) {
			return false
		}
		if atomic.CompareAndSwapInt64(&c.itemCount, count, count+1) {
			return true
		}
	}
}

func (c *LRUCache) evictAnyShard() bool {
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		if shard.evictList.Len() > 0 {
			c.evict(shard, 1)
			shard.mu.Unlock()
			return true
		}
		shard.mu.Unlock()
	}
	return false
}

// Set inserts or updates the specified key-value pair.
func (c *LRUCache) Set(key, value interface{}) error {
	_, err := c.put(key, value, nil)
	return err
}

// SetWithExpire inserts or updates the specified key-value pair with an expiration time.
func (c *LRUCache) SetWithExpire(key, value interface{}, expiration time.Duration) error {
	_, err := c.put(key, value, &expiration)
	return err
}

// Get returns the value for the specified key if it is present in the cache.
// If the key is not present and the cache has a LoaderFunc, it invokes the
// LoaderFunc and inserts the returned value.
func (c *LRUCache) Get(key interface{}) (interface{}, error) {
	v, err := c.get(key, false)
	if err == KeyNotFoundError {
		return c.getWithLoader(key, true)
	}
	return v, err
}

// GetIFPresent returns the value for the specified key if it is present.
// If the key is not present, it returns KeyNotFoundError and may asynchronously
// refresh the value when a LoaderFunc is configured.
func (c *LRUCache) GetIFPresent(key interface{}) (interface{}, error) {
	v, err := c.get(key, false)
	if err == KeyNotFoundError {
		return c.getWithLoader(key, false)
	}
	return v, err
}

func (c *LRUCache) get(key interface{}, onLoad bool) (interface{}, error) {
	v, err := c.getValue(key, onLoad)
	if err != nil {
		return nil, err
	}
	if c.deserializeFunc != nil {
		return c.deserializeFunc(key, v)
	}
	return v, nil
}

func (c *LRUCache) getValue(key interface{}, onLoad bool) (interface{}, error) {
	shard := c.shardFor(key)
	shard.mu.Lock()
	if ent, ok := shard.items[key]; ok {
		item := ent.Value.(*lruItem)
		if !item.IsExpired(nil) {
			shard.evictList.MoveToFront(ent)
			v := item.value
			if !onLoad {
				shard.hitCount++
			}
			shard.mu.Unlock()
			return v, nil
		}
		c.removeElement(shard, ent)
	}
	if !onLoad {
		shard.missCount++
	}
	shard.mu.Unlock()
	return nil, KeyNotFoundError
}

func (c *LRUCache) getWithLoader(key interface{}, isWait bool) (interface{}, error) {
	if c.loaderExpireFunc == nil {
		return nil, KeyNotFoundError
	}
	value, _, err := c.load(key, func(v interface{}, expiration *time.Duration, e error) (interface{}, error) {
		if e != nil {
			return nil, e
		}
		if _, err := c.put(key, v, expiration); err != nil {
			return nil, err
		}
		return v, nil
	}, isWait)
	if err != nil {
		return nil, err
	}
	return value, nil
}

// evict removes the oldest item from a shard.
func (c *LRUCache) evict(shard *lruShard, count int) {
	for i := 0; i < count; i++ {
		ent := shard.evictList.Back()
		if ent == nil {
			return
		}
		c.removeElement(shard, ent)
	}
}

// Has checks if key exists in cache.
func (c *LRUCache) Has(key interface{}) bool {
	shard := c.shardFor(key)
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	return shard.has(key, c.clock.Now())
}

func (s *lruShard) has(key interface{}, now time.Time) bool {
	item, ok := s.items[key]
	if !ok {
		return false
	}
	return !item.Value.(*lruItem).IsExpired(&now)
}

// Remove removes the provided key from the cache.
func (c *LRUCache) Remove(key interface{}) bool {
	shard := c.shardFor(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	if ent, ok := shard.items[key]; ok {
		c.removeElement(shard, ent)
		return true
	}
	return false
}

func (c *LRUCache) removeElement(shard *lruShard, ent *list.Element) {
	shard.evictList.Remove(ent)
	entry := ent.Value.(*lruItem)
	delete(shard.items, entry.key)
	atomic.AddInt64(&c.itemCount, -1)
	if c.evictedFunc != nil {
		c.evictedFunc(entry.key, entry.value)
	}
}

func (c *LRUCache) keys() []interface{} {
	c.lockAllShardsRead()
	defer c.unlockAllShardsRead()

	keys := make([]interface{}, 0, c.itemCountLocked())
	for i := range c.shards {
		for k := range c.shards[i].items {
			keys = append(keys, k)
		}
	}
	return keys
}

// GetALL returns all key-value pairs in the cache.
func (c *LRUCache) GetALL(checkExpired bool) map[interface{}]interface{} {
	c.lockAllShardsRead()
	defer c.unlockAllShardsRead()

	items := make(map[interface{}]interface{}, c.itemCountLocked())
	now := c.clock.Now()
	for i := range c.shards {
		shard := &c.shards[i]
		for k, ent := range shard.items {
			if !checkExpired || shard.has(k, now) {
				items[k] = ent.Value.(*lruItem).value
			}
		}
	}
	return items
}

// Keys returns a slice of the keys in the cache.
func (c *LRUCache) Keys(checkExpired bool) []interface{} {
	c.lockAllShardsRead()
	defer c.unlockAllShardsRead()

	keys := make([]interface{}, 0, c.itemCountLocked())
	now := c.clock.Now()
	for i := range c.shards {
		shard := &c.shards[i]
		for k := range shard.items {
			if !checkExpired || shard.has(k, now) {
				keys = append(keys, k)
			}
		}
	}
	return keys
}

// Len returns the number of items in the cache.
func (c *LRUCache) Len(checkExpired bool) int {
	c.lockAllShardsRead()
	defer c.unlockAllShardsRead()

	if !checkExpired {
		return c.itemCountLocked()
	}

	var length int
	now := c.clock.Now()
	for i := range c.shards {
		shard := &c.shards[i]
		for k := range shard.items {
			if shard.has(k, now) {
				length++
			}
		}
	}
	return length
}

// Completely clear the cache.
func (c *LRUCache) Purge() {
	c.lockAllShardsWrite()
	defer c.unlockAllShardsWrite()

	if c.purgeVisitorFunc != nil {
		for i := range c.shards {
			shard := &c.shards[i]
			for key, ent := range shard.items {
				c.purgeVisitorFunc(key, ent.Value.(*lruItem).value)
			}
		}
	}

	capacityHint := c.size/lruShardCount + 1
	for i := range c.shards {
		c.shards[i].items = make(map[interface{}]*list.Element, capacityHint)
		c.shards[i].evictList.Init()
	}
	atomic.StoreInt64(&c.itemCount, 0)
}

// HitCount returns the number of cache hits.
func (c *LRUCache) HitCount() uint64 {
	hitCount, _ := c.snapshotStats()
	return hitCount
}

// MissCount returns the number of cache misses.
func (c *LRUCache) MissCount() uint64 {
	_, missCount := c.snapshotStats()
	return missCount
}

// LookupCount returns the number of cache lookups.
func (c *LRUCache) LookupCount() uint64 {
	hitCount, missCount := c.snapshotStats()
	return hitCount + missCount
}

// HitRate returns the cache hit rate.
func (c *LRUCache) HitRate() float64 {
	hitCount, missCount := c.snapshotStats()
	total := hitCount + missCount
	if total == 0 {
		return 0.0
	}
	return float64(hitCount) / float64(total)
}

func (c *LRUCache) snapshotStats() (uint64, uint64) {
	c.lockAllShardsRead()
	defer c.unlockAllShardsRead()

	var hitCount, missCount uint64
	for i := range c.shards {
		hitCount += c.shards[i].hitCount
		missCount += c.shards[i].missCount
	}
	return hitCount, missCount
}

func (c *LRUCache) itemCountLocked() int {
	var count int
	for i := range c.shards {
		count += len(c.shards[i].items)
	}
	return count
}

func (c *LRUCache) lockAllShardsRead() {
	for i := range c.shards {
		c.shards[i].mu.RLock()
	}
}

func (c *LRUCache) unlockAllShardsRead() {
	for i := len(c.shards) - 1; i >= 0; i-- {
		c.shards[i].mu.RUnlock()
	}
}

func (c *LRUCache) lockAllShardsWrite() {
	for i := range c.shards {
		c.shards[i].mu.Lock()
	}
}

func (c *LRUCache) unlockAllShardsWrite() {
	for i := len(c.shards) - 1; i >= 0; i-- {
		c.shards[i].mu.Unlock()
	}
}

func (c *LRUCache) shardFor(key interface{}) *lruShard {
	return &c.shards[hashKey(key)%uint32(len(c.shards))]
}

func hashKey(key interface{}) uint32 {
	switch k := key.(type) {
	case string:
		return hashString(k)
	case int:
		return hashUint64(uint64(k))
	case int8:
		return hashUint64(uint64(k))
	case int16:
		return hashUint64(uint64(k))
	case int32:
		return hashUint64(uint64(k))
	case int64:
		return hashUint64(uint64(k))
	case uint:
		return hashUint64(uint64(k))
	case uint8:
		return hashUint64(uint64(k))
	case uint16:
		return hashUint64(uint64(k))
	case uint32:
		return hashUint64(uint64(k))
	case uint64:
		return hashUint64(k)
	case uintptr:
		return hashUint64(uint64(k))
	case bool:
		if k {
			return 1
		}
		return 0
	default:
		return hashReflect(reflect.ValueOf(key))
	}
}

func hashReflect(v reflect.Value) uint32 {
	if !v.IsValid() {
		return 0
	}

	switch v.Kind() {
	case reflect.Bool:
		if v.Bool() {
			return 1
		}
		return 0
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return hashUint64(uint64(v.Int()))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return hashUint64(v.Uint())
	case reflect.Float32:
		return hashFloat32(float32(v.Float()))
	case reflect.Float64:
		return hashFloat64(v.Float())
	case reflect.Complex64:
		c := complex64(v.Complex())
		return hashCombine(hashFloat32(real(c)), hashFloat32(imag(c)))
	case reflect.Complex128:
		c := v.Complex()
		return hashCombine(hashFloat64(real(c)), hashFloat64(imag(c)))
	case reflect.String:
		return hashString(v.String())
	case reflect.Array:
		h := uint32(2166136261)
		for i := 0; i < v.Len(); i++ {
			h = hashCombine(h, hashReflect(v.Index(i)))
		}
		return h
	case reflect.Struct:
		h := uint32(2166136261)
		for i := 0; i < v.NumField(); i++ {
			h = hashCombine(h, hashReflect(v.Field(i)))
		}
		return h
	case reflect.Interface:
		if v.IsNil() {
			return 0
		}
		return hashReflect(v.Elem())
	case reflect.Chan, reflect.Ptr, reflect.UnsafePointer:
		if v.IsNil() {
			return 0
		}
		return hashUint64(uint64(v.Pointer()))
	default:
		return hashString(v.Type().String())
	}
}

func hashCombine(h, v uint32) uint32 {
	return h ^ (v + 0x9e3779b9 + (h << 6) + (h >> 2))
}

func hashFloat32(v float32) uint32 {
	if v == 0 {
		v = 0
	}
	return hashUint64(uint64(math.Float32bits(v)))
}

func hashFloat64(v float64) uint32 {
	if v == 0 {
		v = 0
	}
	return hashUint64(math.Float64bits(v))
}

func hashString(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}

func hashUint64(v uint64) uint32 {
	v ^= v >> 33
	v *= 0xff51afd7ed558ccd
	v ^= v >> 33
	v *= 0xc4ceb9fe1a85ec53
	v ^= v >> 33
	return uint32(v) ^ uint32(v>>32)
}

type lruItem struct {
	clock      Clock
	key        interface{}
	value      interface{}
	expiration *time.Time
}

// IsExpired returns boolean value whether this item is expired or not.
func (it *lruItem) IsExpired(now *time.Time) bool {
	if it.expiration == nil {
		return false
	}
	if now == nil {
		t := it.clock.Now()
		now = &t
	}
	return it.expiration.Before(*now)
}
