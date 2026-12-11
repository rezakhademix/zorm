package zorm

import (
	"container/list"
	"sync"
)

// bulkInsertQueryCache bounds both small statement shapes and large SQL texts.
// Statements exceeding the byte budget are returned without being retained.
type bulkInsertQueryCache struct {
	mu         sync.Mutex
	items      map[bulkInsertCacheKey]*list.Element
	lru        *list.List
	maxEntries int
	maxBytes   int
	bytes      int
}

type bulkInsertQueryEntry struct {
	key   bulkInsertCacheKey
	query string
	bytes int
}

func newBulkInsertQueryCache(maxEntries, maxBytes int) *bulkInsertQueryCache {
	return &bulkInsertQueryCache{
		items:      make(map[bulkInsertCacheKey]*list.Element),
		lru:        list.New(),
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
	}
}

func (c *bulkInsertQueryCache) Load(key bulkInsertCacheKey) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if element := c.items[key]; element != nil {
		c.lru.MoveToFront(element)
		return element.Value.(bulkInsertQueryEntry).query, true
	}
	return "", false
}

// Store returns the existing statement if a concurrent builder won the insert.
func (c *bulkInsertQueryCache) Store(key bulkInsertCacheKey, query string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if element := c.items[key]; element != nil {
		c.lru.MoveToFront(element)
		return element.Value.(bulkInsertQueryEntry).query
	}
	size := len(query) + len(key.table) + len(key.cols) + len(key.pk)
	if c.maxEntries <= 0 || size > c.maxBytes {
		return query
	}
	for len(c.items) >= c.maxEntries || c.bytes+size > c.maxBytes {
		oldest := c.lru.Back()
		entry := oldest.Value.(bulkInsertQueryEntry)
		delete(c.items, entry.key)
		c.lru.Remove(oldest)
		c.bytes -= entry.bytes
	}
	c.items[key] = c.lru.PushFront(bulkInsertQueryEntry{key: key, query: query, bytes: size})
	c.bytes += size
	return query
}
