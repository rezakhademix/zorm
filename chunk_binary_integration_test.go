package zorm

import (
	"context"
	"database/sql"
	"fmt"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type chunkBinaryRow struct {
	ID   int
	Data []byte
}

func (chunkBinaryRow) TableName() string { return "chunk_binary_rows" }

type chunkBinaryPointerRow struct {
	ID   int
	Data *[]byte
}

func (chunkBinaryPointerRow) TableName() string { return "chunk_binary_rows" }

type chunkBinaryRawRow struct {
	ID   int
	Data sql.RawBytes
}

func (chunkBinaryRawRow) TableName() string { return "chunk_binary_rows" }

func TestChunk_BinaryCursorPreservesNullAndEmpty(t *testing.T) {
	for _, direction := range []string{"ASC", "DESC"} {
		for _, size := range []int{1, 2, 10} {
			for _, mode := range []string{"all", "non-null", "bounded", "cached", "transaction", "mutate-buffer"} {
				t.Run(fmt.Sprintf("%s/size=%d/%s", direction, size, mode), func(t *testing.T) {
					db, err := sql.Open("sqlite3", ":memory:")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					db.SetMaxOpenConns(1)
					if _, err := db.Exec(`CREATE TABLE chunk_binary_rows(id INTEGER PRIMARY KEY,data BLOB);
						INSERT INTO chunk_binary_rows VALUES(1,NULL),(2,X''),(3,X''),(4,X'00'),(5,X'01'),(6,NULL),(7,X'0100')`); err != nil {
						t.Fatal(err)
					}
					t.Run("bytes", func(t *testing.T) { checkBinaryChunk[chunkBinaryRow](t, db, direction, size, mode) })
					t.Run("pointer", func(t *testing.T) { checkBinaryChunk[chunkBinaryPointerRow](t, db, direction, size, mode) })
					t.Run("raw-bytes", func(t *testing.T) { checkBinaryChunk[chunkBinaryRawRow](t, db, direction, size, mode) })
				})
			}
		}
	}
}

func checkBinaryChunk[T any](t *testing.T, db *sql.DB, direction string, size int, mode string) {
	t.Helper()
	ctx := context.Background()
	scope := NewTrackingScope()
	defer scope.Close()
	q := New[T]().SetDB(db).WithTrackingScope(scope).OrderBy("data", direction)
	want := []int{1, 6, 2, 3, 4, 5, 7}
	if direction == "DESC" {
		want = []int{7, 5, 4, 2, 3, 1, 6}
	}
	if detectDialect(db) == DialectPostgres {
		want = []int{2, 3, 4, 5, 7, 1, 6}
		if direction == "DESC" {
			want = []int{1, 6, 7, 5, 4, 2, 3}
		}
	}
	if mode == "non-null" {
		q.WhereNotNull("data")
		filtered := make([]int, 0, len(want))
		for _, id := range want {
			if id != 1 && id != 6 {
				filtered = append(filtered, id)
			}
		}
		want = filtered
	} else if mode == "bounded" {
		q.Offset(1).Limit(4)
		want = want[1:5]
	} else if mode == "cached" {
		cache := NewStmtCache(8)
		defer cache.Close()
		q.WithStmtCache(cache)
	}
	var seen []int
	callback := func(rows []*T) error {
		for _, row := range rows {
			value := reflect.ValueOf(row).Elem()
			seen = append(seen, int(value.FieldByName("ID").Int()))
			if mode == "mutate-buffer" {
				data := value.FieldByName("Data")
				if data.Kind() == reflect.Pointer {
					if data.IsNil() {
						continue
					}
					data = data.Elem()
				}
				if data.Len() > 0 {
					data.Index(0).SetUint(255)
				}
			}
		}
		if len(seen) > len(want) {
			return fmt.Errorf("cursor repeated rows: %v", seen)
		}
		return nil
	}
	var err error
	if mode == "transaction" {
		err = q.Transaction(ctx, func(tx *Tx) error { return q.WithTx(tx).Chunk(ctx, size, callback) })
	} else {
		err = q.Chunk(ctx, size, callback)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(seen, want) {
		t.Fatalf("processed IDs=%v, want %v", seen, want)
	}
}
