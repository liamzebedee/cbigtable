package lsm

import (
	"container/list"
	"sync"
)

// BlockCache implements an LRU cache for SSTable blocks
type BlockCache struct {
	capacity int
	cache    map[string]*list.Element
	lru      *list.List
	mu       sync.RWMutex
	stats    CacheStats
}

// CacheEntry represents a cached item
type CacheEntry struct {
	key   string
	value interface{}
}

// CacheStats tracks cache performance metrics
type CacheStats struct {
	hits   int64
	misses int64
	evictions int64
}

// NewBlockCache creates a new LRU cache with specified capacity (in MB)
func NewBlockCache(capacityMB int) *BlockCache {
	// Estimate ~4KB per block
	capacity := capacityMB * 1024 * 1024 / 4096
	
	return &BlockCache{
		capacity: capacity,
		cache:    make(map[string]*list.Element),
		lru:      list.New(),
	}
}

// Get retrieves a value from the cache
func (bc *BlockCache) Get(key string) (interface{}, bool) {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	
	if elem, exists := bc.cache[key]; exists {
		// Move to front (most recently used)
		bc.lru.MoveToFront(elem)
		bc.stats.hits++
		return elem.Value.(*CacheEntry).value, true
	}
	
	bc.stats.misses++
	return nil, false
}

// Put inserts a value into the cache
func (bc *BlockCache) Put(key string, value interface{}) {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	
	// Check if key already exists
	if elem, exists := bc.cache[key]; exists {
		// Update existing entry
		bc.lru.MoveToFront(elem)
		elem.Value.(*CacheEntry).value = value
		return
	}
	
	// Add new entry
	entry := &CacheEntry{key: key, value: value}
	elem := bc.lru.PushFront(entry)
	bc.cache[key] = elem
	
	// Evict if over capacity
	if bc.lru.Len() > bc.capacity {
		bc.evict()
	}
}

// evict removes the least recently used item
func (bc *BlockCache) evict() {
	elem := bc.lru.Back()
	if elem != nil {
		bc.lru.Remove(elem)
		entry := elem.Value.(*CacheEntry)
		delete(bc.cache, entry.key)
		bc.stats.evictions++
	}
}

// Remove deletes an entry from the cache
func (bc *BlockCache) Remove(key string) {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	
	if elem, exists := bc.cache[key]; exists {
		bc.lru.Remove(elem)
		delete(bc.cache, key)
	}
}

// Clear removes all entries from the cache
func (bc *BlockCache) Clear() {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	
	bc.lru.Init()
	bc.cache = make(map[string]*list.Element)
}

// Size returns the current number of cached items
func (bc *BlockCache) Size() int {
	bc.mu.RLock()
	defer bc.mu.RUnlock()
	
	return bc.lru.Len()
}

// Stats returns cache performance statistics
func (bc *BlockCache) Stats() CacheStats {
	bc.mu.RLock()
	defer bc.mu.RUnlock()
	
	return bc.stats
}

// HitRate returns the cache hit rate as a percentage
func (bc *BlockCache) HitRate() float64 {
	bc.mu.RLock()
	defer bc.mu.RUnlock()
	
	total := bc.stats.hits + bc.stats.misses
	if total == 0 {
		return 0
	}
	
	return float64(bc.stats.hits) / float64(total) * 100
}

// ResetStats resets the cache statistics
func (bc *BlockCache) ResetStats() {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	
	bc.stats = CacheStats{}
}