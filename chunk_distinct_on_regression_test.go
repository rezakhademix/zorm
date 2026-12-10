package zorm

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type chunkDistinctOnRow struct {
	ID   int
	Name string
}

func (chunkDistinctOnRow) TableName() string { return "chunk_distinct_on_rows" }

func TestChunkDistinctOn_RejectBeforeQuery(t *testing.T) {
	for _, shape := range []string{"unordered", "ordered", "projected", "distinct", "bounded", "scoped", "clone"} {
		for _, mode := range []string{"direct", "cached", "transaction"} {
			t.Run(shape+"/"+mode, func(t *testing.T) {
				queries := 0
				db := openFailureDB(t, &failureDB{query: func(string) (driver.Rows, error) {
					queries++
					return &failureRows{columns: []string{"id", "name"}}, nil
				}})
				q := New[chunkDistinctOnRow]().SetDB(db).DistinctBy("name")
				switch shape {
				case "ordered":
					q.OrderBy("name", "ASC").OrderBy("id", "ASC")
				case "projected":
					q.Select("name")
				case "distinct":
					q.Distinct()
				case "bounded":
					q.Limit(1).Offset(1)
				case "scoped":
					q.Where("id", ">", 0)
				case "clone":
					q = q.Clone()
				}
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				run := func(q *Model[chunkDistinctOnRow]) error {
					before, args := q.Print()
					called := false
					err := q.Chunk(context.Background(), 1, func([]*chunkDistinctOnRow) error { called = true; return nil })
					if !errors.Is(err, ErrInvalidModel) {
						t.Errorf("DISTINCT ON was not explicitly rejected: %v", err)
					}
					if called || queries != 0 {
						t.Errorf("invalid cursor reached callback=%v, queries=%d", called, queries)
					}
					after, afterArgs := q.Print()
					if before != after || !reflect.DeepEqual(args, afterArgs) {
						t.Error("rejected Chunk mutated query")
					}
					return nil
				}
				if mode == "transaction" {
					if err := q.Transaction(context.Background(), func(tx *Tx) error { return run(q.WithTx(tx)) }); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := run(q); err != nil {
						t.Fatal(err)
					}
				}
			})
		}
	}
}

func TestChunkDistinctOn_OrdinaryDistinctStillWorks(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE chunk_distinct_on_rows(id INTEGER PRIMARY KEY,name TEXT); INSERT INTO chunk_distinct_on_rows VALUES(1,'A'),(2,'A'),(3,'B')"); err != nil {
		t.Fatal(err)
	}
	for _, distinct := range []bool{false, true} {
		q := New[chunkDistinctOnRow]().SetDB(db).Select("id", "name").OrderBy("id", "ASC")
		if distinct {
			q.Distinct()
		}
		var ids []int
		if err := q.Chunk(context.Background(), 1, func(rows []*chunkDistinctOnRow) error {
			for _, row := range rows {
				ids = append(ids, row.ID)
				ClearOriginals(row)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(ids, []int{1, 2, 3}) {
			t.Errorf("ordinary Chunk returned %v", ids)
		}
	}
}
