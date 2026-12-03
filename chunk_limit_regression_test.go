package zorm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

type chunkLimitRecord struct{ ID int }

func (chunkLimitRecord) TableName() string { return "chunk_limit_records" }

func TestChunk_PreservesTotalLimit(t *testing.T) {
	for _, mode := range []string{"direct", "cached", "transaction"} {
		for _, size := range []int{1, 2, 10} {
			for _, limit := range []int{0, 1, 2, 3, 7, 9} {
				for _, offset := range []int{0, 2} {
					for _, direction := range []string{"ASC", "DESC"} {
						t.Run(fmt.Sprintf("%s/size%d/limit%d/offset%d/%s", mode, size, limit, offset, direction), func(t *testing.T) {
							db, err := sql.Open("sqlite3", ":memory:")
							if err != nil {
								t.Fatal(err)
							}
							defer db.Close()
							db.SetMaxOpenConns(1)
							if _, err := db.Exec(`CREATE TABLE chunk_limit_records(id INTEGER PRIMARY KEY); INSERT INTO chunk_limit_records VALUES(1),(2),(3),(4),(5),(6),(7)`); err != nil {
								t.Fatal(err)
							}
							ctx := context.Background()
							q := New[chunkLimitRecord]().SetDB(db).Limit(limit).Offset(offset).OrderBy("id", direction)
							if mode == "cached" {
								cache := NewStmtCache(8)
								defer cache.Close()
								q.WithStmtCache(cache)
							}
							beforeSQL, beforeArgs := q.Print()
							var ids []int
							callback := func(rows []*chunkLimitRecord) error {
								if len(rows) > size {
									t.Error("chunk exceeded batch size")
								}
								for _, row := range rows {
									ids = append(ids, row.ID)
									ClearOriginals(row)
								}
								return nil
							}
							if mode == "transaction" {
								err = q.Transaction(ctx, func(tx *Tx) error { return q.WithTx(tx).Chunk(ctx, size, callback) })
							} else {
								err = q.Chunk(ctx, size, callback)
							}
							if err != nil {
								t.Fatal(err)
							}
							want := []int{1, 2, 3, 4, 5, 6, 7}
							if direction == "DESC" {
								want = []int{7, 6, 5, 4, 3, 2, 1}
							}
							want = want[offset:]
							if limit > 0 && limit < len(want) {
								want = want[:limit]
							}
							if !reflect.DeepEqual(ids, want) {
								t.Errorf("processed %v, want %v", ids, want)
							}
							afterSQL, afterArgs := q.Print()
							if beforeSQL != afterSQL || !reflect.DeepEqual(beforeArgs, afterArgs) {
								t.Error("Chunk changed the receiver")
							}
						})
					}
				}
			}
		}
	}
}

func TestChunk_LimitWithDeletingCallbackAndEarlyError(t *testing.T) {
	for _, stop := range []bool{false, true} {
		t.Run(fmt.Sprint(stop), func(t *testing.T) {
			db, err := sql.Open("sqlite3", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(`CREATE TABLE chunk_limit_records(id INTEGER PRIMARY KEY); INSERT INTO chunk_limit_records VALUES(1),(2),(3),(4),(5)`); err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			abort := errors.New("stop after first batch")
			processed := 0
			err = New[chunkLimitRecord]().SetDB(db).Limit(3).Chunk(ctx, 2, func(rows []*chunkLimitRecord) error {
				for _, row := range rows {
					processed++
					ClearOriginals(row)
					if _, err := db.Exec("DELETE FROM chunk_limit_records WHERE id=?", row.ID); err != nil {
						return err
					}
				}
				if stop {
					return abort
				}
				return nil
			})
			want := 3
			if stop {
				want = 2
				if !errors.Is(err, abort) {
					t.Fatalf("callback error lost: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if processed != want {
				t.Errorf("processed %d, want %d", processed, want)
			}
		})
	}
}
