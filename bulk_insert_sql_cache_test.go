package zorm

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestBulkInsertSQLCache_BoundedEntriesAndBytes(t *testing.T) {
	for _, workload := range []string{"table-names", "batch-sizes"} {
		t.Run(workload, func(t *testing.T) {
			columns := []string{"c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9", "c10"}
			for i := 1; i <= 1000; i++ {
				table, rows := "bounded_insert_rows", i
				if workload == "table-names" {
					table, rows = fmt.Sprintf("bounded_insert_%d", i), 1
				}
				buildBulkInsertSQL(table, "id", columns, rows, DialectPostgres)
			}
			var entries, bytes int
			bulkInsertSQLCache.mu.Lock()
			for k, element := range bulkInsertSQLCache.items {
				entries++
				bytes += len(element.Value.(bulkInsertQueryEntry).query) + len(k.table) + len(k.cols) + len(k.pk)
			}
			bookkeepingBytes, listEntries := bulkInsertSQLCache.bytes, bulkInsertSQLCache.lru.Len()
			bulkInsertSQLCache.mu.Unlock()
			if bytes != bookkeepingBytes || entries != listEntries {
				t.Errorf("cache bookkeeping disagrees: bytes=%d/%d entries=%d/%d", bytes, bookkeepingBytes, entries, listEntries)
			}
			if entries > 128 {
				t.Errorf("cache retained %d shapes, want at most 128", entries)
			}
			if bytes > 4<<20 {
				t.Errorf("cache retained %d bytes, want at most 4 MiB", bytes)
			}
		})
	}
}

func TestBulkInsertSQLCache_EvictionAndOversizedStatements(t *testing.T) {
	a, b, c := bulkInsertCacheKey{table: "a"}, bulkInsertCacheKey{table: "b"}, bulkInsertCacheKey{table: "c"}
	t.Run("entry-limit-and-recency", func(t *testing.T) {
		cache := newBulkInsertQueryCache(2, 100)
		cache.Store(a, "first")
		cache.Store(b, "second")
		if got, ok := cache.Load(a); !ok || got != "first" {
			t.Fatalf("cached statement=%q, found=%v", got, ok)
		}
		cache.Store(c, "third")
		if _, ok := cache.Load(b); ok {
			t.Error("least recently used entry was retained")
		}
		if got := cache.Store(a, "discard concurrent duplicate"); got != "first" {
			t.Errorf("same-key race replaced canonical SQL: %q", got)
		}
		if cache.bytes != 12 || len(cache.items) != 2 {
			t.Errorf("duplicate changed accounting: bytes=%d entries=%d", cache.bytes, len(cache.items))
		}
	})
	t.Run("byte-limit", func(t *testing.T) {
		cache := newBulkInsertQueryCache(10, 10)
		cache.Store(a, "1234")
		cache.Store(b, "5678")
		cache.Store(c, "abcd")
		if _, ok := cache.Load(a); ok || cache.bytes != 10 || len(cache.items) != 2 {
			t.Errorf("byte budget not enforced: found=%v bytes=%d entries=%d", ok, cache.bytes, len(cache.items))
		}
		if got := cache.Store(a, "1234567890"); got != "1234567890" {
			t.Errorf("oversized SQL was changed: %q", got)
		}
		if _, ok := cache.Load(a); ok || cache.bytes != 10 || len(cache.items) != 2 {
			t.Error("oversized statement was cached or evicted reusable entries")
		}
	})
	t.Run("key-bytes", func(t *testing.T) {
		cache := newBulkInsertQueryCache(10, 8)
		key := bulkInsertCacheKey{table: "table", cols: "cols", pk: "id"}
		cache.Store(key, "q")
		if _, ok := cache.Load(key); ok || cache.bytes != 0 {
			t.Error("cache budget omitted key strings")
		}
	})
	t.Run("multiple-evictions", func(t *testing.T) {
		cache := newBulkInsertQueryCache(10, 10)
		cache.Store(a, "123")
		cache.Store(b, "456")
		cache.Store(c, "12345678")
		if cache.bytes != 9 || len(cache.items) != 1 {
			t.Errorf("large insertion did not evict enough entries: bytes=%d entries=%d", cache.bytes, len(cache.items))
		}
		if got, ok := cache.Load(c); !ok || got != "12345678" {
			t.Errorf("replacement missing: %q %v", got, ok)
		}
	})
}

func TestBulkInsertSQLCache_StatementIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, table, pk string
		columns         []string
		rows            int
		dialect         Dialect
		want            string
	}{
		{"postgres", "cache_items", "id", []string{"value"}, 1, DialectPostgres, "INSERT INTO cache_items (value) VALUES ($1) RETURNING id"},
		{"sqlite", "cache_items", "id", []string{"value"}, 1, DialectSQLite, "INSERT INTO cache_items (value) VALUES (?) RETURNING id"},
		{"columns", "cache_items", "id", []string{"name", "value"}, 2, DialectPostgres, "INSERT INTO cache_items (name, value) VALUES ($1, $2), ($3, $4) RETURNING id"},
		{"table", "cache_other", "id", []string{"value"}, 1, DialectPostgres, "INSERT INTO cache_other (value) VALUES ($1) RETURNING id"},
		{"primary", "cache_items", "code", []string{"value"}, 1, DialectPostgres, "INSERT INTO cache_items (value) VALUES ($1) RETURNING code"},
		{"default-postgres", "cache_items", "id", nil, 2, DialectPostgres, "INSERT INTO cache_items (id) VALUES (DEFAULT), (DEFAULT) RETURNING id"},
		{"default-sqlite", "cache_items", "id", nil, 2, DialectSQLite, "INSERT INTO cache_items (id) VALUES (NULL), (NULL) RETURNING id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 2 {
				if got := buildBulkInsertSQL(tc.table, tc.pk, tc.columns, tc.rows, tc.dialect); got != tc.want {
					t.Errorf("SQL=%q, want %q", got, tc.want)
				}
			}
		})
	}
}

func TestBulkInsertSQLCache_ConcurrentGeneration(t *testing.T) {
	var workers sync.WaitGroup
	for worker := range 12 {
		workers.Go(func() {
			for i := range 100 {
				table := fmt.Sprintf("concurrent_insert_%d", (worker*100+i)%300)
				got := buildBulkInsertSQL(table, "id", []string{"value"}, 2, DialectPostgres)
				want := "INSERT INTO " + table + " (value) VALUES ($1), ($2) RETURNING id"
				if got != want || strings.Contains(got, "?") {
					t.Errorf("concurrent SQL=%q, want %q", got, want)
					return
				}
			}
		})
	}
	workers.Wait()
}
