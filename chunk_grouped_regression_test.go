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

func TestChunkGrouped_RejectsBeforeSQL(t *testing.T) {
	for _, shape := range []string{"group", "having", "both", "rollup", "cube", "grouping sets"} {
		for _, mode := range []string{"direct", "cached", "transaction"} {
			t.Run(shape+"/"+mode, func(t *testing.T) {
				queries := 0
				db := openFailureDB(t, &failureDB{query: func(string) (driver.Rows, error) { queries++; return &failureRows{columns: []string{"id"}}, nil }})
				q := New[saveItem]().SetDB(db).Select("name", "COUNT(*) AS value").Where("id", ">", 0).Limit(4).Offset(1)
				switch shape {
				case "group":
					q.GroupBy("name")
				case "having":
					q.Having("COUNT(*) > ?", 1)
				case "both":
					q.GroupBy("name").Having("COUNT(*) > ?", 1)
				case "rollup":
					q.GroupByRollup("name")
				case "cube":
					q.GroupByCube("name")
				case "grouping sets":
					q.GroupByGroupingSets([]string{"name"}, nil)
				}
				if mode == "cached" {
					cache := NewStmtCache(8)
					defer cache.Close()
					q.WithStmtCache(cache)
				}
				run := func(q *Model[saveItem]) error {
					before, args := q.Print()
					err := q.Chunk(context.Background(), 1, func([]*saveItem) error { t.Error("grouped callback ran"); return nil })
					if !errors.Is(err, ErrInvalidModel) {
						t.Errorf("grouped query accepted: %v", err)
					}
					after, afterArgs := q.Print()
					if before != after || !reflect.DeepEqual(args, afterArgs) {
						t.Error("Chunk changed query state")
					}
					return nil
				}
				if mode == "transaction" {
					if err := q.Transaction(context.Background(), func(tx *Tx) error { return run(q.WithTx(tx)) }); err != nil {
						t.Fatal(err)
					}
				} else {
					_ = run(q)
				}
				if queries != 0 {
					t.Errorf("grouped Chunk executed %d queries", queries)
				}
			})
		}
	}
}

type groupedChunkRow struct {
	ID       int
	Category string
	Total    int
}

func (groupedChunkRow) TableName() string { return "grouped_chunk_rows" }

func TestChunkGrouped_DoesNotProcessPartialGroups(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE grouped_chunk_rows(id INTEGER PRIMARY KEY,category TEXT);INSERT INTO grouped_chunk_rows VALUES(1,'A'),(2,'A'),(3,'B')`); err != nil {
		t.Fatal(err)
	}
	q := New[groupedChunkRow]().SetDB(db).Select("category", "COUNT(*) AS total").GroupBy("category").OrderBy("category", "ASC")
	rows, err := q.Get(context.Background())
	if err != nil || len(rows) != 2 || rows[0].Total != 2 || rows[1].Total != 1 {
		t.Fatalf("invalid grouped control: %v %v", rows, err)
	}
	for _, row := range rows {
		defer ClearOriginals(row)
	}
	err = q.Chunk(context.Background(), 1, func([]*groupedChunkRow) error { t.Error("partial aggregate reached callback"); return nil })
	if !errors.Is(err, ErrInvalidModel) {
		t.Fatalf("expected rejection, got %v", err)
	}
}
